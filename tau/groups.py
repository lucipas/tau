"""Durable group roster store: private group DMs with fixed membership.

A group is a fixed roster — the creator plus named peers.  The group id
is derived from the creator, name and roster (see
:func:`tau.protocol.derive_group_id`), so the id commits to the roster:
a message carrying a different roster for the same id cannot verify.
The roster is created locally with ``tau group create`` and travels in
every group message, so a recipient that has never seen the group learns
it from the first message and pins it.  Locally created groups and
remotely learned ones are capped separately and neither cap evicts, so
a peer flooding group ids can never push out a group this node created;
``tau group delete`` frees capacity when a cap is reached.

The creator can replace the roster with :meth:`GroupStore.update_members`
(``tau group add-member`` / ``remove-member``): the successor group —
same name, new id — replaces the old record, and the old id is retired,
so a removed peer cannot restore the retired roster by replaying an old
group message.  A roster learned from a message likewise supersedes a
learned group from the same creator under the same name — but only when
the message comes from the creator themself, since the creator field is
only a claim in the payload: a successor carried by another member is
pinned alongside instead of replacing the predecessor, so no member can
forge a successor and hijack sends by group name.  A creator message
whose ``sent_at`` predates the message that pinned the successor is
stale — a queued copy sent before the roster changed, delivered late —
and pins alongside instead of replacing it, so sends by name keep
resolving to the successor; an intentional creator restore is sent
after the change, so its ``sent_at`` is newer and it still replaces.
Both timestamps come from the creator's own clock, so the comparison
holds regardless of the recipient's clock.  While both versions
coexist, :meth:`GroupStore.find` keeps resolving the name to the roster
this node has known longest (a locally created group first), so sends
by name keep working until the creator themself sends the successor.
The superseded predecessor is only deleted, not retired, because the
old roster may still be live elsewhere and its messages should be able
to pin it again.

The creator can also set a short topic (:meth:`GroupStore.set_topic`,
``tau group topic``): it is metadata, not part of the group id, so it
survives a roster change into the successor, and it travels in group
messages — a recipient pins it only from the creator, with the same
``sent_at`` staleness rule as the roster, so a queued copy cannot
overwrite a newer topic.
A member can leave a group they did not create with
:meth:`GroupStore.leave` (``tau group leave``): the record is deleted
and the id is remembered as left, so a later group message for it
cannot re-pin the group — unlike :meth:`GroupStore.delete`, whose
removal the next message undoes.  A successor roster for the same
creator and name that was already pinned alongside leaves with it: it
is the same group under a new roster, and leaving one version while
the other keeps receiving would not be leaving the group.  Leaving is
local only: the creator is not told and keeps the member on the
roster, so the messages keep coming and are rejected on arrival.
:meth:`GroupStore.rejoin` (``tau group rejoin``) clears a left id, so
the next message pins the group again; a re-invite under a changed
roster is a new id and pins without a rejoin.
"""

from __future__ import annotations

import logging
import math
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set, Union

try:  # POSIX only; Windows locks through msvcrt instead (see below).
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]

try:  # Windows only; the lock uses msvcrt there, as identity.py does.
    import msvcrt
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None  # type: ignore[assignment]

from .protocol import (
    MAX_GROUP_MEMBERS,
    MAX_GROUP_TOPIC_LENGTH,
    MIN_GROUP_MEMBERS,
    ProtocolError,
    _clean_member_list,
    clean_group_topic,
    derive_group_id,
    generate_group_id,
    mint_roster_attestation,
    roster_attestation_matches,
    sanitize_group_name,
    verify_roster_attestation,
)
from .util import atomic_write_json, read_json

log = logging.getLogger(__name__)

GROUPS_FILE_NAME = "groups.json"
# Locally created groups and remotely learned groups are capped
# separately, and neither cap evicts: a peer that floods group ids can
# only fill its own quota and can never push out a group this node
# created or one it already pinned.  `tau group delete` frees capacity
# when a cap is reached.
MAX_GROUPS = 100
MAX_LEARNED_GROUPS = 50
# A rename lineage is capped, newest first: each predecessor id is 32
# hex chars (~35 bytes on the wire), so an unbounded chain would
# eventually push even a short group message past the 8 KiB request
# budget and make the group unsendable.  32 ids (~1.1 KiB) leaves room
# for a full 32-member roster and a 2000-character message; a member
# that missed more renames than that still retires same-name
# predecessors through the supersede path.
MAX_RENAME_LINEAGE = 32
# Retired group ids (rosters replaced by their creator) are kept so a
# removed peer cannot restore one by replaying an old group message.
# The list is capped like the groups themselves; the oldest retirement
# is forgotten first, so a very old roster can be pinned again.
MAX_RETIRED_GROUPS = MAX_GROUPS + MAX_LEARNED_GROUPS
# Groups this node has left are remembered the same way, so a later
# message cannot re-pin one: the oldest departure is forgotten first,
# so a very old group can be pinned again.
MAX_LEFT_GROUPS = MAX_RETIRED_GROUPS


def _valid_group(raw: Any) -> Optional[Dict[str, Any]]:
    """Normalize one stored group, or ``None`` when it is unusable."""
    if not isinstance(raw, dict):
        return None
    group_id = raw.get("id")
    if not isinstance(group_id, str) or len(group_id) != 32:
        return None
    try:
        bytes.fromhex(group_id)
    except ValueError:
        return None
    # The family id links a group to its successors across renames and
    # roster changes (see GroupStore.successor): a random 128-bit token
    # minted at creation, carried into every successor.  A record that
    # predates family ids — or carries a corrupt one — simply has none:
    # the successor lookup then fails open for it instead of trusting
    # the creation timestamp, which two groups can share.
    family_id = raw.get("family_id")
    if family_id is not None:
        if not isinstance(family_id, str) or len(family_id) != 32:
            family_id = None
        else:
            try:
                bytes.fromhex(family_id)
            except ValueError:
                family_id = None
            else:
                family_id = family_id.lower()
    members = raw.get("members")
    if not isinstance(members, list):
        return None
    cleaned: List[str] = []
    for member in members:
        if not isinstance(member, str) or len(member) != 32:
            return None
        try:
            bytes.fromhex(member)
        except ValueError:
            return None
        cleaned.append(member.lower())
    if (
        len(cleaned) < MIN_GROUP_MEMBERS
        or len(cleaned) > MAX_GROUP_MEMBERS
        or len(set(cleaned)) != len(cleaned)
    ):
        return None
    # Canonical roster order: the id derives from the sorted roster, so
    # a stored record must too, or the same group recreated with the
    # members in a different order would look like a different roster.
    cleaned = sorted(cleaned)
    creator = raw.get("creator")
    if creator is None:
        # Groups written before the creator field existed carry no
        # derivation to check; treat them as learned.
        creator = ""
    elif not isinstance(creator, str) or len(creator) != 32:
        return None
    else:
        try:
            bytes.fromhex(creator)
        except ValueError:
            return None
        creator = creator.lower()
    name = sanitize_group_name(raw.get("name"))
    # A secret group carries a creator-signed roster attestation
    # instead of a derived id (see tau.protocol.mint_roster_attestation):
    # the attestation must verify and bind this id, name and roster,
    # and it replaces the derivation check below.  A record with a
    # broken or mismatched attestation is corrupt (or hand-edited) and
    # is dropped, exactly like one whose id does not derive.
    attestation = None
    raw_attestation = raw.get("roster_attestation")
    if raw_attestation is not None:
        attestation = verify_roster_attestation(raw_attestation)
        if attestation is None or not roster_attestation_matches(
            attestation,
            group_id=group_id,
            name=name,
            creator=creator,
            members=cleaned,
        ):
            return None
    secret = attestation is not None
    if creator and not secret:
        if creator not in cleaned:
            return None
        try:
            expected = derive_group_id(creator, name, cleaned)
        except (ProtocolError, ValueError):
            return None
        if group_id.lower() != expected:
            # The id must commit to the roster; a stored record that
            # does not verify is corrupt (or hand-edited) and is dropped.
            return None
    elif creator and creator not in cleaned:
        return None
    created_at = raw.get("created_at")
    try:
        created_at = float(created_at) if created_at is not None else time.time()
    except (TypeError, ValueError):
        return None
    # The sent_at of the creator message that last pinned this roster, or
    # None when unknown (locally created groups, member-carried pins, and
    # records written before this field existed).  Only creator messages
    # stamp it: the comparison that tells a stale creator message from an
    # intentional restore is only meaningful between two timestamps from
    # the creator's own clock.
    roster_sent_at = raw.get("roster_sent_at")
    if roster_sent_at is not None:
        try:
            roster_sent_at = float(roster_sent_at)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(roster_sent_at):
            return None
    # When this node retired the group (its own clock), or None when
    # never retired — or retired before this field existed.  A late
    # poll for a retired group is accepted only when a relay stored
    # it before this stamp (see tau.node._accept_retired_group_poll):
    # the stamp and the relay's deposit time are the two clocks the
    # poll's author controls neither of.
    retired_at = raw.get("retired_at")
    if retired_at is not None:
        try:
            retired_at = float(retired_at)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(retired_at):
            return None
    # The creator-set topic, and the sent_at of the creator message that
    # last pinned it (None when never set or set locally before any
    # message carried it).  Same staleness rule as the roster: only a
    # creator message stamps it, so a queued copy sent before a newer
    # topic cannot overwrite the newer one.
    topic_sent_at = raw.get("topic_sent_at")
    if topic_sent_at is not None:
        try:
            topic_sent_at = float(topic_sent_at)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(topic_sent_at):
            return None
    # Whether only the creator may post, and the sent_at of the
    # creator message that last pinned it (None when never set).  Same
    # staleness rule as the topic: only a creator message stamps it,
    # so a queued copy sent before a newer setting cannot overwrite
    # the newer one.  A non-boolean value is not a setting at all —
    # the group reads as open, like a record written before this
    # field existed.
    announcements_only = raw.get("announcements_only") is True
    announcements_sent_at = raw.get("announcements_sent_at")
    if announcements_sent_at is not None:
        try:
            announcements_sent_at = float(announcements_sent_at)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(announcements_sent_at):
            return None
    # Rename lineage: predecessor ids, newest first.  The lineage is
    # not part of the id derivation, so a stored record with a malformed
    # entry keeps only the usable ids instead of dropping the group.
    renamed_from: List[str] = []
    lineage = raw.get("renamed_from")
    if isinstance(lineage, list):
        seen_ids = set()
        for entry in lineage:
            if not isinstance(entry, str) or len(entry) != 32:
                continue
            try:
                bytes.fromhex(entry)
            except ValueError:
                continue
            entry = entry.lower()
            if entry not in seen_ids:
                seen_ids.add(entry)
                renamed_from.append(entry)
    # Banned members: destination hashes the creator barred from the
    # group (see GroupStore.ban).  Like the rename lineage it is not
    # part of the id derivation, so a stored record with a malformed
    # entry keeps only the usable hashes instead of dropping the group.
    # A banned hash that is also a current member is dropped: the
    # roster is authoritative, and the ban is enforced when the roster
    # changes, so a record that names a member as banned can only be
    # stale or hand-edited.
    banned: List[str] = []
    raw_banned = raw.get("banned")
    if isinstance(raw_banned, list):
        seen_banned = set()
        for entry in raw_banned:
            if not isinstance(entry, str) or len(entry) != 32:
                continue
            try:
                bytes.fromhex(entry)
            except ValueError:
                continue
            entry = entry.lower()
            if entry in seen_banned or entry in cleaned:
                continue
            seen_banned.add(entry)
            banned.append(entry)
    return {
        "id": group_id.lower(),
        "name": name,
        "members": cleaned,
        "created_at": created_at,
        "family_id": family_id,
        "creator": creator,
        "created_by": creator,
        "local": bool(raw.get("local", False)),
        "secret": secret,
        "roster_attestation": attestation,
        "roster_sent_at": roster_sent_at,
        "retired_at": retired_at,
        "topic": clean_group_topic(raw.get("topic")),
        "topic_sent_at": topic_sent_at,
        "announcements_only": announcements_only,
        "announcements_sent_at": announcements_sent_at,
        "renamed_from": renamed_from,
        "banned": banned,
    }


class GroupStore:
    """Known groups, persisted in the node data directory.

    A node without a data directory (tests, embeds) keeps groups in
    memory only.  Writes are atomic and the file is mode 0600, like the
    peer registry and mailbox; a failed write only logs a warning.
    """

    def __init__(self, path: Optional[Union[str, Path]] = None) -> None:
        self.path = Path(path).expanduser() if path is not None else None
        self._lock = threading.Lock()
        self._groups: Dict[str, Dict[str, Any]] = {}
        self._retired: List[str] = []
        self._retired_groups: Dict[str, Dict[str, Any]] = {}
        self._left: List[Dict[str, Any]] = []
        # Retired group id -> its creator, for verifying rename
        # lineage after the retired record itself is evicted (see
        # :meth:`lineage`).  One small entry per retirement; it is
        # never capped, unlike the full retired records.
        self._lineage_creators: Dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        if self.path is None:
            return
        raw = read_json(self.path, default=None)
        if not isinstance(raw, dict):
            return
        entries = raw.get("groups")
        if not isinstance(entries, list):
            return
        loaded: Dict[str, Dict[str, Any]] = {}
        for entry in entries:
            group = _valid_group(entry)
            if group is not None:
                loaded[group["id"]] = group
        self._groups = loaded
        retired = raw.get("retired")
        self._retired = []
        if isinstance(retired, list):
            seen = set()
            for entry in retired:
                if not isinstance(entry, str) or len(entry) != 32:
                    continue
                try:
                    bytes.fromhex(entry)
                except ValueError:
                    continue
                entry = entry.lower()
                if entry not in seen:
                    seen.add(entry)
                    self._retired.append(entry)
        retired_groups = raw.get("retired_groups")
        self._retired_groups = {}
        if isinstance(retired_groups, list):
            for entry in retired_groups:
                group = _valid_group(entry)
                # Only a record whose id is still retired is kept: a
                # roster that came back to life is live again, and a
                # record from a file that predates retention (or one
                # whose id was never retired) must not linger.
                if group is not None and group["id"] in self._retired:
                    self._retired_groups[group["id"]] = group
        left = raw.get("left")
        self._left = []
        if isinstance(left, list):
            seen = set()
            for entry in left:
                if not isinstance(entry, dict):
                    continue
                entry_id = entry.get("id")
                left_at = entry.get("left_at")
                if not isinstance(entry_id, str) or len(entry_id) != 32:
                    continue
                try:
                    bytes.fromhex(entry_id)
                except ValueError:
                    continue
                if not isinstance(left_at, (int, float)) or not math.isfinite(
                    left_at
                ):
                    continue
                entry_id = entry_id.lower()
                if entry_id not in seen:
                    seen.add(entry_id)
                    self._left.append({"id": entry_id, "left_at": float(left_at)})
        creators = raw.get("lineage_creators")
        self._lineage_creators = {}
        if isinstance(creators, dict):
            for group_id, creator in creators.items():
                if (
                    not isinstance(group_id, str)
                    or len(group_id) != 32
                    or not isinstance(creator, str)
                    or len(creator) != 32
                ):
                    continue
                try:
                    bytes.fromhex(group_id)
                    bytes.fromhex(creator)
                except ValueError:
                    continue
                self._lineage_creators[group_id.lower()] = creator.lower()

    def _save(self) -> None:
        """Persist the store; raises :class:`OSError` when the write fails."""
        if self.path is None:
            return
        atomic_write_json(
            self.path,
            {
                "groups": list(self._groups.values()),
                "retired": self._retired,
                "retired_groups": list(self._retired_groups.values()),
                "left": self._left,
                "lineage_creators": self._lineage_creators,
            },
            mode=0o600,
        )

    def _snapshot(
        self,
    ) -> "tuple[Dict[str, Dict[str, Any]], List[str], Dict[str, Dict[str, Any]], List[Dict[str, Any]], Dict[str, str]]":
        """In-memory state before a mutation, for rollback on a failed save.

        A shallow copy is enough: mutations replace whole records, they
        never edit a stored group dict in place.
        """
        return (
            dict(self._groups),
            list(self._retired),
            dict(self._retired_groups),
            list(self._left),
            dict(self._lineage_creators),
        )

    def _restore(
        self,
        snapshot: "tuple[Dict[str, Dict[str, Any]], List[str], Dict[str, Dict[str, Any]], List[Dict[str, Any]], Dict[str, str]]",
    ) -> None:
        """Restore the state captured by :meth:`_snapshot`.

        Reloading from disk cannot do this when the file is missing or
        unreadable — :meth:`_load` then leaves the mutated in-memory
        state in place, so a group whose first write failed would stay
        visible until restart.
        """
        groups, retired, retired_groups, left, lineage_creators = snapshot
        self._groups = dict(groups)
        self._retired = list(retired)
        self._retired_groups = dict(retired_groups)
        self._left = list(left)
        self._lineage_creators = dict(lineage_creators)

    def _retire(self, group: Dict[str, Any]) -> None:
        """Remember a replaced group's roster for retracts of its messages.

        Called with the lock held, inside a transaction: the id joins
        ``_retired`` (so a replayed old message cannot re-pin the
        roster) and the full record joins ``_retired_groups`` (so a
        message sent under that id can still be retracted — the
        fan-out needs that exact roster, never the successor's, whose
        recipients may differ).  The oldest retirement is forgotten
        first when the cap is hit, record and id together.
        """
        group_id = group["id"]
        if group_id not in self._retired:
            self._retired.append(group_id)
            if len(self._retired) > MAX_RETIRED_GROUPS:
                dropped = self._retired[: len(self._retired) - MAX_RETIRED_GROUPS]
                del self._retired[: len(self._retired) - MAX_RETIRED_GROUPS]
                for old_id in dropped:
                    self._retired_groups.pop(old_id, None)
        retired = dict(group)
        # Stamp the retirement on this node's own clock: a late poll
        # is accepted only when a relay stored it before this moment
        # (see tau.node._accept_retired_group_poll), so the stamp is
        # taken here, where the retirement happens — never read back
        # from a clock the poll's author controls.  A group retired
        # twice keeps its first stamp: the second call only re-asserts
        # the same retirement, and a later stamp would refuse a poll
        # that was genuinely in flight at the first one.
        previous = self._retired_groups.get(group_id)
        previous_at = previous.get("retired_at") if previous else None
        if (
            isinstance(previous_at, (int, float))
            and not isinstance(previous_at, bool)
            and math.isfinite(previous_at)
        ):
            retired["retired_at"] = float(previous_at)
        else:
            retired["retired_at"] = time.time()
        self._retired_groups[group_id] = retired
        # Keep the creator evidence even after the record itself is
        # evicted: lineage verification (see :meth:`lineage`) needs
        # it long after the roster is forgotten.
        if group.get("creator"):
            self._lineage_creators[group_id] = group["creator"]

    def _unretire(self, group_id: str) -> None:
        """Lift a retirement: the id is live again, so its retained record goes too.

        Called with the lock held, inside a transaction.
        """
        if group_id in self._retired:
            self._retired.remove(group_id)
        self._retired_groups.pop(group_id, None)

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        """Serialise a read-modify-write of the store across processes.

        Mirrors :meth:`Inbox._transaction`: each mutation takes an
        exclusive lock on a sidecar lock file and reloads the latest
        on-disk state first, so a serving process and a CLI command
        cannot interleave a load and a save.  The lock is ``flock``
        on POSIX and ``msvcrt.locking`` on the first byte on Windows,
        as :mod:`tau.ignored_groups` does — without it, a ``record()``
        that loaded before a concurrent ``leave()`` could save after
        it and silently drop the left marker, letting the next
        message re-pin the group.
        """
        with self._lock:
            if self.path is None:
                yield
                return
            if fcntl is None and msvcrt is None:
                # pragma: no cover - neither platform offers a
                # cross-process lock; best effort only.
                self._load()
                yield
                return
            lock_path = self.path.with_name(self.path.name + ".lock")
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            with open(lock_path, "a+") as handle:
                if fcntl is not None:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                else:  # pragma: no cover - exercised on Windows
                    handle.seek(0, os.SEEK_END)
                    if handle.tell() == 0:
                        handle.write(" ")
                        handle.flush()
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
                try:
                    self._load()
                    yield
                finally:
                    if fcntl is not None:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    else:  # pragma: no cover - exercised on Windows
                        handle.seek(0)
                        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)

    def _mint_opaque_id(self) -> str:
        """Mint a random group id no stored or retired group uses.

        A secret group's id is opaque — it must not collide with a
        live group (that would merge two rosters) or a retired one
        (that would resurrect it).  Random 128-bit ids make a
        collision negligible; the loop only guards the pathological
        case.
        """
        for _ in range(8):
            group_id = generate_group_id()
            if group_id not in self._groups and group_id not in self._retired:
                return group_id
        raise ValueError("could not mint a fresh group id")

    def create(
        self,
        name: str,
        members: List[str],
        *,
        created_by: str = "",
        secret: bool = False,
        identity: Any = None,
    ) -> Dict[str, Any]:
        """Create a group and persist it.

        The id is derived from the creator, name and roster, so creating
        the same group twice returns the same record.  Raises
        :class:`ValueError` when the group is invalid or the local cap
        is reached, and :class:`OSError` when the write fails (the
        in-memory store is left as it was on disk).

        ``secret`` mints a secret group instead: the id is an opaque
        random token that reveals nothing about the creator, name or
        roster, bound to them by a creator-signed roster attestation
        (see :func:`tau.protocol.mint_roster_attestation`).  It needs
        the creator's *identity* to sign with, and the signer must be
        the creator — a secret group created twice is two groups, since
        no id can be re-derived.  Roster changes and renames mint a
        fresh opaque id plus a fresh attestation, exactly like the
        derived successor a roster change makes today.
        """
        attestation = None
        if secret:
            if identity is None:
                raise ValueError(
                    "a secret group needs the creator identity to sign "
                    "its roster attestation"
                )
            group_id = self._mint_opaque_id()
            try:
                attestation = mint_roster_attestation(
                    identity,
                    group_id=group_id,
                    name=name,
                    creator=created_by,
                    members=members,
                )
            except ProtocolError as exc:
                raise ValueError(f"invalid group: {exc}") from exc
        else:
            try:
                group_id = derive_group_id(created_by, name, members)
            except ProtocolError as exc:
                raise ValueError(f"invalid group: {exc}") from exc
        group = _valid_group(
            {
                "id": group_id,
                "name": name,
                "members": members,
                "created_at": time.time(),
                "family_id": generate_group_id(),
                "creator": created_by,
                "created_by": created_by,
                "local": True,
                "secret": secret,
                "roster_attestation": attestation,
            }
        )
        if group is None:  # pragma: no cover - create() validates first
            raise ValueError("invalid group")
        with self._transaction():
            existing = self._groups.get(group["id"])
            if existing is not None:
                if existing["members"] != group["members"]:
                    raise ValueError("group id already exists with another roster")
                return dict(existing)
            created = sum(1 for g in self._groups.values() if g["local"])
            if created >= MAX_GROUPS:
                raise ValueError(
                    f"group limit reached ({MAX_GROUPS} created groups;"
                    " delete one with `tau group delete`)"
                )
            snapshot = self._snapshot()
            self._groups[group["id"]] = group
            if group["id"] in self._retired:
                # The roster is live again (recreated after a roster
                # change), so it must not stay retired.
                self._unretire(group["id"])
            try:
                self._save()
            except OSError:
                # Restore the pre-mutation state: reloading cannot do
                # this when the file is missing or unreadable yet.
                self._restore(snapshot)
                raise
        return dict(group)

    def _clean_banned(self, raw_banned: Any) -> List[str]:
        """Validate a caller-supplied ban list (strict: bad input fails).

        Unlike the lenient load path in :func:`_valid_group`, a caller
        passing a ban list gets an error for a malformed hash instead
        of a silently dropped entry.
        """
        if not isinstance(raw_banned, list):
            raise ValueError("banned must be a list of destination hashes")
        cleaned: List[str] = []
        for entry in raw_banned:
            if not isinstance(entry, str) or len(entry) != 32:
                raise ValueError(f"invalid banned hash: {entry!r}")
            try:
                bytes.fromhex(entry)
            except ValueError:
                raise ValueError(f"invalid banned hash: {entry!r}") from None
            entry = entry.lower()
            if entry not in cleaned:
                cleaned.append(entry)
        return cleaned

    def _apply_roster_change(
        self,
        existing: Dict[str, Any],
        members: List[str],
        *,
        created_by: str,
        banned: List[str],
        identity: Any = None,
    ) -> Dict[str, Any]:
        """Swap a group for its roster successor inside a held transaction.

        The caller holds :meth:`_transaction` and has already checked
        that this node created the group.  A roster change is the same
        group continuing: the successor keeps the topic, the ban list,
        and the rename lineage — plus the predecessor id at its head,
        so a member learning the successor retires the old roster
        (see #703).  When the roster is unchanged the
        call is a no-op — except a changed ban list, which is saved
        onto the same id, so banning a peer who is not a member needs
        no successor at all.  A secret group's successor gets a fresh
        opaque id plus a fresh roster attestation (it needs the
        creator's *identity* to sign with); a legacy group's successor
        id derives as before.
        """
        secret = bool(existing.get("secret"))
        if secret:
            if identity is None:
                raise ValueError(
                    "a secret group needs the creator identity to sign "
                    "its successor's roster attestation"
                )
            try:
                roster_unchanged = sorted(
                    _clean_member_list(members)
                ) == list(existing["members"])
            except ProtocolError:
                roster_unchanged = False
            if roster_unchanged:
                # An unchanged roster is a no-op, exactly like the
                # derived-id path below: keep the id and attestation,
                # so a ban-list-only change needs no successor.
                new_id = existing["id"]
                attestation = existing.get("roster_attestation")
            else:
                new_id = self._mint_opaque_id()
                try:
                    attestation = mint_roster_attestation(
                        identity,
                        group_id=new_id,
                        name=existing["name"],
                        creator=existing["creator"],
                        members=members,
                    )
                except ProtocolError as exc:
                    raise ValueError(f"invalid group: {exc}") from exc
        else:
            attestation = None
            try:
                new_id = derive_group_id(
                    existing["creator"], existing["name"], members
                )
            except ProtocolError as exc:
                raise ValueError(f"invalid group: {exc}") from exc
        if new_id == existing["id"]:
            if banned == list(existing.get("banned") or []):
                return dict(existing)
            snapshot = self._snapshot()
            self._groups[existing["id"]] = {**existing, "banned": banned}
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
            return dict(self._groups[existing["id"]])
        if new_id in self._groups:  # pragma: no cover - hash collision
            raise ValueError("group id already exists with another roster")
        # The successor continues the same group family: it inherits
        # the predecessor's family id, minted here when the predecessor
        # predates family ids, so the successor lookup can still tell
        # it apart from an unrelated group created in the same clock
        # tick.  The retired copy is stamped with the same id, so the
        # fallback can match them.
        family_id = existing.get("family_id") or generate_group_id()
        candidate = _valid_group(
            {
                "id": new_id,
                "name": existing["name"],
                "members": members,
                "created_at": existing["created_at"],
                "family_id": family_id,
                "creator": existing["creator"],
                "created_by": existing["creator"],
                "local": True,
                # A roster change is the same group continuing: the
                # topic, the announcements setting, the rename
                # lineage, and the ban list carry into the successor.
                "topic": existing.get("topic", ""),
                "topic_sent_at": existing.get("topic_sent_at"),
                "announcements_only": existing.get("announcements_only", False),
                "announcements_sent_at": existing.get("announcements_sent_at"),
                # The successor also names its predecessor, newest
                # first, exactly like a rename does: a member that
                # learns the successor from a creator message retires
                # the predecessor, so a removed member cannot restore
                # the old roster by sending under the old id — without
                # this the predecessor is only deleted, and one old
                # message re-pins it (see #703).  The lineage never
                # names the successor itself, and it is capped so
                # repeated roster changes can never make the group
                # unsendable (see MAX_RENAME_LINEAGE).
                "renamed_from": (
                    [existing["id"]]
                    + [
                        pred
                        for pred in (existing.get("renamed_from") or [])
                        if pred != new_id
                    ]
                )[:MAX_RENAME_LINEAGE],
                "banned": banned,
                "secret": secret,
                "roster_attestation": attestation,
            }
        )
        if candidate is None:
            raise ValueError("invalid group: the creator must be a member")
        snapshot = self._snapshot()
        del self._groups[existing["id"]]
        self._groups[new_id] = candidate
        self._retire({**existing, "family_id": family_id})
        if new_id in self._retired:
            # The roster is live again (a member re-added restores
            # the original roster), so it must not stay retired.
            self._unretire(new_id)
        try:
            self._save()
        except OSError:
            self._restore(snapshot)
            raise
        return dict(candidate)

    def update_members(
        self,
        group_id: str,
        members: List[str],
        *,
        created_by: str,
        banned: Optional[List[str]] = None,
        identity: Any = None,
    ) -> Dict[str, Any]:
        """Replace the roster of a group this node created.

        The group id derives from the roster, so a changed roster is a
        new group: the successor (same name, new id, same ``created_at``)
        is created and the old record deleted inside one transaction,
        so the local cap cannot block a net-zero change and a failure
        cannot leave both groups or neither.  The old id is retired
        (persisted): a removed peer cannot restore the retired roster
        by replaying an old group message, and the retirement is lifted
        if the roster is ever changed back to it.  A secret group's
        successor gets a fresh opaque id plus a fresh roster
        attestation, so it needs the creator's *identity* to sign
        with; a legacy group's successor needs none.

        ``banned`` replaces the group's ban list; when omitted the
        existing list carries into the successor, so a roster change
        never unbans anyone.  A banned peer cannot be added: the new
        roster is refused when it names one.

        Raises :class:`ValueError` when the group is unknown, was not
        created by this node, or the new roster is invalid, and
        :class:`OSError` when the write fails (the store is left as it
        was on disk).
        """
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError("only the creator can change a group's members")
            if banned is None:
                new_banned = list(existing.get("banned") or [])
            else:
                new_banned = self._clean_banned(banned)
            banned_set = set(new_banned)
            for member in members:
                if isinstance(member, str) and member.lower() in banned_set:
                    raise ValueError(
                        f"cannot add {member.lower()[:8]} to group"
                        f" {existing['name']!r}: that peer is banned"
                    )
            return self._apply_roster_change(
                existing,
                members,
                created_by=created_by,
                banned=new_banned,
                identity=identity,
            )
        # pragma: no cover - _apply_roster_change always returns

    def ban(
        self, group_id: str, member_hash: str, *, created_by: str, identity: Any = None
    ) -> Dict[str, Any]:
        """Ban a peer from a group this node created.

        The peer is removed from the roster when they are a member —
        a roster change, so the successor group id applies — and is
        recorded on the group's ban list either way, so banning a
        peer who is not a member still bars them from being added or
        approved later.  Banning the creator is refused, and banning
        a peer who is already banned changes nothing.

        Raises :class:`ValueError` when the group is unknown, was not
        created by this node, the hash is malformed, or the peer is
        the creator, and :class:`OSError` when the write fails (the
        store is left as it was on disk).
        """
        if not isinstance(member_hash, str) or len(member_hash.strip()) != 32:
            raise ValueError(f"invalid peer hash: {member_hash!r}")
        try:
            cleaned = member_hash.strip().lower()
            bytes.fromhex(cleaned)
        except ValueError:
            raise ValueError(f"invalid peer hash: {member_hash!r}") from None
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError("only the creator can ban members of a group")
            if cleaned == created_by.lower():
                raise ValueError("cannot ban the creator from the group")
            banned = list(existing.get("banned") or [])
            if cleaned in banned and cleaned not in existing["members"]:
                return dict(existing)
            members = [m for m in existing["members"] if m != cleaned]
            if (
                cleaned in existing["members"]
                and len(members) < MIN_GROUP_MEMBERS
            ):
                # A group needs at least two members: banning the last
                # other member would leave only the creator, which the
                # protocol forbids — delete the group instead.
                raise ValueError(
                    "cannot ban the last other member of the group;"
                    " delete the group instead"
                )
            if cleaned not in banned:
                banned.append(cleaned)
            return self._apply_roster_change(
                existing,
                members,
                created_by=created_by,
                banned=banned,
                identity=identity,
            )
        # pragma: no cover - _apply_roster_change always returns

    def unban(
        self, group_id: str, member_hash: str, *, created_by: str
    ) -> Dict[str, Any]:
        """Lift a ban on a group this node created.

        Only the ban list changes, so the group id is untouched and
        the peer is not re-added to the roster — they can join again
        afterwards, but only through the normal paths.  Unbanning a
        peer who is not banned changes nothing.

        Raises :class:`ValueError` when the group is unknown, was not
        created by this node, or the hash is malformed, and
        :class:`OSError` when the write fails (the store is left as it
        was on disk).
        """
        if not isinstance(member_hash, str) or len(member_hash.strip()) != 32:
            raise ValueError(f"invalid peer hash: {member_hash!r}")
        try:
            cleaned = member_hash.strip().lower()
            bytes.fromhex(cleaned)
        except ValueError:
            raise ValueError(f"invalid peer hash: {member_hash!r}") from None
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError("only the creator can unban members of a group")
            banned = list(existing.get("banned") or [])
            if cleaned not in banned:
                return dict(existing)
            banned.remove(cleaned)
            snapshot = self._snapshot()
            self._groups[existing["id"]] = {**existing, "banned": banned}
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return dict(self._groups[group_id.lower()])

    def set_topic(
        self, group_id: str, topic: str, *, created_by: str
    ) -> Dict[str, Any]:
        """Set the topic of a group this node created (``""`` clears it).

        Only the creator can set it, mirroring roster changes: a
        member, or the creator of a learned group, is refused.  An
        over-long topic is refused rather than silently truncated.
        The local clock stamps the change, so the next message the
        creator sends carries a newer ``sent_at`` and recipients accept
        it over any older topic they hold.

        Raises :class:`ValueError` when the group is unknown, was not
        created by this node, or the topic is too long, and
        :class:`OSError` when the write fails (the store is left as it
        was on disk).
        """
        if not isinstance(topic, str):
            raise ValueError("topic must be text")
        if len(" ".join(topic.split())) > MAX_GROUP_TOPIC_LENGTH:
            raise ValueError(
                f"topic is longer than {MAX_GROUP_TOPIC_LENGTH} characters"
            )
        cleaned = clean_group_topic(topic)
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError("only the creator can change a group's topic")
            if existing.get("topic", "") == cleaned:
                return dict(existing)
            snapshot = self._snapshot()
            self._groups[existing["id"]] = {
                **existing,
                "topic": cleaned,
                "topic_sent_at": time.time(),
            }
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return dict(self._groups[group_id.lower()])

    def set_announcements_only(
        self, group_id: str, value: bool, *, created_by: str
    ) -> Dict[str, Any]:
        """Switch a group this node created to (or from) announcements-only.

        Only the creator can change it, mirroring roster changes and
        the topic: a member, or the creator of a learned group, is
        refused.  The local clock stamps the change, so the next
        message the creator sends carries a newer ``sent_at`` and
        recipients accept it over any older setting they hold.

        Raises :class:`ValueError` when the group is unknown or was
        not created by this node, and :class:`OSError` when the write
        fails (the store is left as it was on disk).
        """
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError(
                    "only the creator can change a group's announcements setting"
                )
            if existing.get("announcements_only", False) == bool(value):
                return dict(existing)
            snapshot = self._snapshot()
            self._groups[existing["id"]] = {
                **existing,
                "announcements_only": bool(value),
                "announcements_sent_at": time.time(),
            }
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return dict(self._groups[group_id.lower()])

    def rename(
        self, group_id: str, new_name: str, *, created_by: str, identity: Any = None
    ) -> Dict[str, Any]:
        """Rename a group this node created.

        The group id derives from the name, so a renamed group is a new
        group: the successor (same roster, new name, new id, same
        ``created_at``) is created and the old record deleted inside
        one transaction, so the local cap cannot block a net-zero
        change and a failure cannot leave both groups or neither.  The
        old id is retired (persisted): a replayed old message cannot
        restore the pre-rename name, and the retirement is lifted if
        the name is ever changed back to it.  The new name is
        sanitized exactly as :func:`tau.protocol.sanitize_group_name`
        sanitizes it at creation, so a blank name becomes ``"group"``.
        A secret group's successor gets a fresh opaque id plus a fresh
        roster attestation for the new name, so it needs the creator's
        *identity* to sign with.

        Raises :class:`ValueError` when the group is unknown or was
        not created by this node, and :class:`OSError` when the write
        fails (the store is left as it was on disk).
        """
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                raise ValueError(f"unknown group: {group_id!r}")
            if not existing["local"] or existing["creator"] != created_by.lower():
                raise ValueError("only the creator can rename a group")
            name = sanitize_group_name(new_name)
            secret = bool(existing.get("secret"))
            if secret:
                if name == existing["name"]:
                    return dict(existing)
                if identity is None:
                    raise ValueError(
                        "a secret group needs the creator identity to sign "
                        "its successor's roster attestation"
                    )
                new_id = self._mint_opaque_id()
                try:
                    attestation = mint_roster_attestation(
                        identity,
                        group_id=new_id,
                        name=name,
                        creator=existing["creator"],
                        members=existing["members"],
                    )
                except ProtocolError as exc:
                    raise ValueError(f"invalid group: {exc}") from exc
            else:
                attestation = None
                try:
                    new_id = derive_group_id(
                        existing["creator"], name, existing["members"]
                    )
                except ProtocolError as exc:
                    raise ValueError(f"invalid group: {exc}") from exc
                if new_id == existing["id"]:
                    return dict(existing)
                if new_id in self._groups:  # pragma: no cover - hash collision
                    raise ValueError("group id already exists with another roster")
            # The successor continues the same group family: it
            # inherits the predecessor's family id, minted here when
            # the predecessor predates family ids, so the successor
            # lookup can still tell it apart from an unrelated group
            # created in the same clock tick.  The retired copy is
            # stamped with the same id, so the fallback can match them.
            family_id = existing.get("family_id") or generate_group_id()
            candidate = _valid_group(
                {
                    "id": new_id,
                    "name": name,
                    "members": existing["members"],
                    "created_at": existing["created_at"],
                    "family_id": family_id,
                    "creator": existing["creator"],
                    "created_by": existing["creator"],
                    "local": True,
                    "roster_sent_at": existing.get("roster_sent_at"),
                    # A rename is the same group continuing: the
                    # announcements setting carries into the successor,
                    # so renaming cannot silently re-open a group the
                    # creator restricted — and the ban list carries
                    # too, so renaming cannot silently unban anyone.
                    "announcements_only": existing.get(
                        "announcements_only", False
                    ),
                    "announcements_sent_at": existing.get(
                        "announcements_sent_at"
                    ),
                    "banned": existing.get("banned") or [],
                    # The successor remembers the newest predecessors,
                    # newest first, so a member that missed an
                    # intermediate rename still retires them, and group
                    # history can span the renames.  The lineage never
                    # names the successor itself: renaming back to an
                    # earlier name drops that name from the chain.  It
                    # is capped so repeated renames can never make the
                    # group unsendable (see MAX_RENAME_LINEAGE).
                    "renamed_from": (
                        [existing["id"]]
                        + [
                            pred
                            for pred in (existing.get("renamed_from") or [])
                            if pred != new_id
                        ]
                    )[:MAX_RENAME_LINEAGE],
                    "secret": secret,
                    "roster_attestation": attestation,
                }
            )
            if candidate is None:
                raise ValueError("invalid group: the creator must be a member")
            snapshot = self._snapshot()
            del self._groups[existing["id"]]
            self._groups[new_id] = candidate
            self._retire({**existing, "family_id": family_id})
            if new_id in self._retired:
                # The name is live again (renamed back to it), so the
                # old id must not stay retired.
                self._unretire(new_id)
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return dict(candidate)

    def record(
        self,
        group_id: str,
        name: str,
        members: List[str],
        *,
        creator: str,
        sender: str = "",
        sent_at: Optional[float] = None,
        topic: Optional[str] = None,
        topic_sent_at: Optional[float] = None,
        announcements_only: Optional[bool] = None,
        announcements_sent_at: Optional[float] = None,
        renamed_from: Optional[List[str]] = None,
        roster_attestation: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Pin a roster learned from an incoming group message.

        The id must derive from the creator, name and roster — or, for
        a secret group, carry a creator-signed roster attestation that
        binds them (see :func:`tau.protocol.verify_roster_attestation`)
        — so a message carrying a different roster for the same id
        returns ``None``: a changed roster means a new group, and a
        member cannot fork an id onto a recipient that has not seen it.  A
        learned group is also refused when the learned cap is full
        (delete a group to make room); locally created groups are never
        evicted to make room for one.  A roster the creator retired
        with a membership change is refused as well, so a removed peer
        cannot restore it by replaying an old group message — and so is
        a group this node left, so leaving cannot be undone by the next
        message for it.

        ``sender`` is the authenticated sender of the message.  A new
        roster supersedes a learned group from the same creator under
        the same name only when the sender *is* the creator: the
        creator field is only a claim in the payload, so a successor
        carried by another member is pinned alongside the predecessor
        instead of replacing it — otherwise any member could forge a
        successor naming the real creator, drop other members from the
        roster, and hijack sends by group name.  The message itself is
        still accepted and pinned either way; only the replacement
        needs the creator's proof.  While both versions coexist,
        :meth:`find` keeps resolving the name to the roster known
        longest (a locally created group first), so sends by name keep
        working until the creator sends the successor themself.

        ``renamed_from`` is the successor's rename lineage (predecessor
        ids, newest first).  A creator-authorized message carrying it
        retires those predecessors the same way: a learned predecessor
        from the same creator is deleted and its id retired, so a
        member that still holds the old name stops sending to an id
        the creator retired, and a queued copy of an old message
        cannot re-pin it.  A member-carried message never retires
        anything — and its lineage is not stored at all: the lineage
        is only a claim until the creator themself sends under the new
        name, and storing it would let this node's later sends
        retransmit it under the creator's authenticated identity
        (``send_group_message`` and the sealed re-send both read the
        stored lineage), retiring a group the creator never retired.

        ``sent_at`` is the message's send time on the creator's clock.
        A creator message sent before the successor was learned is
        stale — a queued copy that predates the roster change — and
        pins alongside instead of replacing the successor, so later
        sends by name cannot include a removed member.  A roster whose
        pinning message carried no ``sent_at``, or a candidate with
        none, cannot prove staleness and is superseded as before, so
        an intentional creator restore (sent after the change, with a
        newer ``sent_at``) still replaces the successor.

        ``topic`` is the topic the message carried, or ``None`` when
        the sender predates topics.  It is pinned only from the
        creator: a member's message carries whatever topic that member
        knows, which must not let a member set the group's topic.  The
        same staleness rule applies — a queued creator copy sent before
        a newer topic was set must not overwrite it — with the stamp
        left alone when the message carries no ``sent_at``.
        ``topic_sent_at`` is the time the carried topic was set on the
        sender's clock (``None`` falls back to ``sent_at``): a retried
        message re-reads the current topic, whose set time can postdate
        the queued message's send time, so the topic is judged by its
        own timestamp, not the message's.

        ``announcements_only`` is the announcements setting the
        message carried, or ``None`` when the sender predates it: it
        is pinned only from the creator, judged by
        ``announcements_sent_at`` exactly like the topic — a queued
        creator copy sent before a newer setting was made must not
        overwrite it.
        """
        if sent_at is not None:
            try:
                sent_at = float(sent_at)
            except (TypeError, ValueError, OverflowError):
                sent_at = None
            if sent_at is not None and not math.isfinite(sent_at):
                sent_at = None
        # Normalize the carried topic the same way the wire does: a
        # non-text value is not a topic at all, and a present string
        # (including "") is authoritative.
        topic = clean_group_topic(topic) if isinstance(topic, str) else None
        # A retried topic carries the time it was set, which can be later
        # than the queued message's send time; the topic is judged by that.
        if topic_sent_at is not None:
            try:
                topic_sent_at = float(topic_sent_at)
            except (TypeError, ValueError, OverflowError):
                topic_sent_at = None
            if topic_sent_at is not None and not math.isfinite(topic_sent_at):
                topic_sent_at = None
        if topic_sent_at is None:
            topic_sent_at = sent_at
        # Normalize the carried announcements setting the same way the
        # wire does: a non-boolean value is not a setting at all, and a
        # present boolean is authoritative.  A retried message re-reads
        # the current setting, whose set time can postdate the queued
        # message's send time; the setting is judged by that.
        if not isinstance(announcements_only, bool):
            announcements_only = None
        if announcements_sent_at is not None:
            try:
                announcements_sent_at = float(announcements_sent_at)
            except (TypeError, ValueError, OverflowError):
                announcements_sent_at = None
            if announcements_sent_at is not None and not math.isfinite(
                announcements_sent_at
            ):
                announcements_sent_at = None
        if announcements_sent_at is None:
            announcements_sent_at = sent_at
        candidate = _valid_group(
            {
                "id": group_id,
                "name": name,
                "members": members,
                "created_at": time.time(),
                "creator": creator,
                "created_by": creator,
                "local": False,
                "renamed_from": list(renamed_from or [])[:MAX_RENAME_LINEAGE],
                "roster_attestation": roster_attestation,
            }
        )
        if candidate is None:
            return None
        creator_authorized = bool(sender) and sender.lower() == candidate["creator"]
        if not creator_authorized:
            # A member-carried lineage is only a claim: never store it.
            # Otherwise a later send to this group would retransmit it
            # under the creator's authenticated identity (the send and
            # sealed re-send paths read the stored lineage), and other
            # members would retire a group the creator never retired.
            # The creator's own message adopts the authoritative
            # lineage on the existing record below.
            candidate["renamed_from"] = []
        if creator_authorized:
            # Only a creator message stamps the roster: the staleness
            # comparison is only meaningful between two timestamps from
            # the creator's own clock.
            candidate["roster_sent_at"] = sent_at
            if topic is not None:
                # A first sighting from the creator carries the topic;
                # one from a member keeps "" — members cannot set it.
                candidate["topic"] = topic
                candidate["topic_sent_at"] = topic_sent_at
            if announcements_only is not None:
                # A first sighting from the creator carries the
                # announcements setting; one from a member keeps
                # False — members cannot set it.
                candidate["announcements_only"] = announcements_only
                candidate["announcements_sent_at"] = announcements_sent_at
        with self._transaction():
            existing = self._groups.get(candidate["id"])
            restored = False
            if existing is not None:
                if existing["members"] != candidate["members"]:
                    return None
                if existing["creator"] != candidate["creator"]:
                    # The pinned id names its creator: a leg claiming a
                    # different creator for it is a forgery, and must
                    # not be judged creator-authorized against the claim.
                    return None
                if existing["name"] != candidate["name"]:
                    # The pinned id binds its name by attestation: a leg
                    # claiming a different name for it is a forgery (or
                    # a creator bug), and merging it would silently drop
                    # the leg's name.
                    return None
            elif candidate["id"] in self._retired or self.is_left(
                candidate["id"]
            ):
                # A retired id stays refused — except a creator restore:
                # the creator renamed back to this name, so their
                # message carries the lineage naming the successor this
                # node currently holds, sent after that successor was
                # pinned.  A queued copy of an old message carries no
                # lineage, and a stale successor copy predates the
                # successor's pin, so neither can pass this gate.
                # A group this node left stays refused: no restore path.
                restored = (
                    candidate["id"] in self._retired
                    and not self.is_left(candidate["id"])
                    and creator_authorized
                    and sent_at is not None
                    and any(
                        (other := self._groups.get(pred_id)) is not None
                        and not other["local"]
                        and other["creator"] == candidate["creator"]
                        and (
                            other.get("roster_sent_at") is None
                            or sent_at >= other["roster_sent_at"]
                        )
                        for pred_id in dict.fromkeys(
                            candidate.get("renamed_from") or []
                        )
                    )
                )
                if not restored:
                    return None
            superseded = []
            predecessors = []
            if creator_authorized:
                superseded = [
                    other
                    for other in self._groups.values()
                    if (
                        not other["local"]
                        and other["creator"] == candidate["creator"]
                        and other["name"] == candidate["name"]
                        and other["id"] != candidate["id"]
                    )
                ]
                # A rename successor names its predecessors: learned
                # predecessors from the same creator are retired, so
                # the member stops sending to an id the creator no
                # longer accepts.  A predecessor this node created
                # itself is never touched — only the creator retires
                # their own groups, and a local copy means this node
                # is the creator.
                for pred_id in dict.fromkeys(renamed_from or []):
                    other = self._groups.get(pred_id)
                    if (
                        other is None
                        or other["local"]
                        or other["creator"] != candidate["creator"]
                        or other["id"] == candidate["id"]
                    ):
                        continue
                    predecessors.append(other)
                if sent_at is not None:
                    # A queued creator message sent before the successor
                    # was learned must not replace it.  Supersede only
                    # the rosters the candidate is not older than; a
                    # roster with no recorded sent_at cannot prove the
                    # candidate stale, so it is superseded as before.
                    # The rest are pinned alongside the candidate, and
                    # find() keeps resolving the name to the roster
                    # known longest — the successor.
                    stale_for = [
                        other
                        for other in superseded + predecessors
                        if other.get("roster_sent_at") is not None
                        and sent_at < other["roster_sent_at"]
                    ]
                    if stale_for:
                        # Log the name, never the id: a secret group's
                        # id is its opaque token, and even a prefix of
                        # it is still derived from the secret — CodeQL
                        # flags any slice of it as clear-text logging.
                        # The name is human-readable and reveals nothing
                        # about the token.
                        log.info(
                            "Stale creator message for group %s: sent "
                            "before the successor roster was learned; "
                            "pinning alongside instead of replacing it",
                            candidate["name"],
                        )
                        superseded = [
                            other
                            for other in superseded
                            if other not in stale_for
                        ]
                        predecessors = [
                            other
                            for other in predecessors
                            if other not in stale_for
                        ]
                if superseded:
                    # The topic is judged independently of the roster:
                    # a successor whose message omits the topic, or
                    # carries an older one, must not wipe a newer topic
                    # a predecessor already holds.  Take the newest
                    # topic among the predecessors being replaced and
                    # adopt it when the incoming one is older or absent
                    # (an unstamped incoming topic cannot prove itself
                    # newer; a tie keeps the incoming message, like the
                    # same-id rule below).  The candidate is only stored
                    # when it is a new id; when it re-pins an existing
                    # one the branch below decides instead.
                    best_topic = None
                    best_at = float("-inf")
                    for other in superseded:
                        if other.get("topic") is None:
                            continue
                        other_at = other.get("topic_sent_at")
                        other_key = (
                            other_at
                            if isinstance(other_at, (int, float))
                            else float("-inf")
                        )
                        if best_topic is None or other_key > best_at:
                            best_topic = other["topic"]
                            best_at = other_key
                    cand_at = (
                        topic_sent_at
                        if isinstance(topic_sent_at, (int, float))
                        else float("-inf")
                    )
                    if best_topic is not None and (
                        topic is None or cand_at < best_at
                    ):
                        candidate["topic"] = best_topic
                        candidate["topic_sent_at"] = (
                            None if best_at == float("-inf") else best_at
                        )
                        # The same reconciled topic governs the
                        # existing branch below: a successor pinned
                        # earlier by a member message carries no topic
                        # of its own, so without this the branch would
                        # keep the incoming older (or empty) topic
                        # while the predecessor holding the newer one
                        # is deleted.
                        topic = best_topic
                        topic_sent_at = (
                            None if best_at == float("-inf") else best_at
                        )
                    # The announcements setting is judged independently
                    # of the roster, exactly like the topic: a
                    # successor whose message omits the setting, or
                    # carries an older one, must not wipe a newer
                    # setting a predecessor already holds.
                    best_announcements = None
                    best_ann_at = float("-inf")
                    for other in superseded:
                        if other.get("announcements_only") is None:
                            continue
                        other_at = other.get("announcements_sent_at")
                        other_key = (
                            other_at
                            if isinstance(other_at, (int, float))
                            else float("-inf")
                        )
                        if (
                            best_announcements is None
                            or other_key > best_ann_at
                        ):
                            best_announcements = other["announcements_only"]
                            best_ann_at = other_key
                    cand_ann_at = (
                        announcements_sent_at
                        if isinstance(announcements_sent_at, (int, float))
                        else float("-inf")
                    )
                    if best_announcements is not None and (
                        announcements_only is None
                        or cand_ann_at < best_ann_at
                    ):
                        candidate["announcements_only"] = best_announcements
                        candidate["announcements_sent_at"] = (
                            None
                            if best_ann_at == float("-inf")
                            else best_ann_at
                        )
                        announcements_only = best_announcements
                        announcements_sent_at = (
                            None
                            if best_ann_at == float("-inf")
                            else best_ann_at
                        )
            # A group named in both lists is replaced once: a
            # predecessor that also shares the successor's name
            # (a rename back) must not be deleted twice or counted
            # twice against the learned cap.
            replaced = {other["id"]: other for other in superseded}
            for other in predecessors:
                replaced.setdefault(other["id"], other)
            if existing is None:
                learned = sum(1 for g in self._groups.values() if not g["local"])
                if learned - len(replaced) >= MAX_LEARNED_GROUPS:
                    log.info(
                        "Refusing to pin group %s: learned-group limit reached",
                        candidate["name"],
                    )
                    return None
            snapshot = self._snapshot()
            for other in replaced.values():
                del self._groups[other["id"]]
            for other in predecessors:
                self._retire(other)
            if existing is not None:
                refreshed = False
                updates: Dict[str, Any] = {}
                if (
                    creator_authorized
                    and sent_at is not None
                    and (
                        existing.get("roster_sent_at") is None
                        or sent_at > existing["roster_sent_at"]
                    )
                ):
                    # A creator message carrying this roster again stamps
                    # it with its send time, so a later queued copy of an
                    # older roster cannot replace it — including one the
                    # node first learned from a member-carried message,
                    # which carries no creator timestamp of its own.
                    updates["roster_sent_at"] = sent_at
                if creator_authorized and topic is not None:
                    # Only the creator sets the topic, and a queued copy
                    # sent before the topic now held must not overwrite
                    # it.  A message with no sent_at cannot prove
                    # staleness, so it pins the text but leaves the
                    # stamp alone — clearing it would let an older
                    # queued copy win afterwards.  An update that
                    # changes neither the text nor the stamp writes
                    # nothing, so an ordinary creator message does not
                    # rewrite the groups file.
                    existing_topic_at = existing.get("topic_sent_at")
                    stale = (
                        existing_topic_at is not None
                        and topic_sent_at is not None
                        and topic_sent_at < existing_topic_at
                    )
                    if not stale and (
                        existing.get("topic", "") != topic
                        or (
                            topic_sent_at is not None
                            and topic_sent_at != existing_topic_at
                        )
                    ):
                        updates["topic"] = topic
                        if topic_sent_at is not None:
                            updates["topic_sent_at"] = topic_sent_at
                if creator_authorized and announcements_only is not None:
                    # Only the creator sets the announcements flag, and
                    # a queued copy sent before the setting now held
                    # must not overwrite it — the same staleness rule
                    # as the topic above.
                    existing_ann_at = existing.get("announcements_sent_at")
                    stale = (
                        existing_ann_at is not None
                        and announcements_sent_at is not None
                        and announcements_sent_at < existing_ann_at
                    )
                    if not stale and (
                        existing.get("announcements_only", False)
                        != announcements_only
                        or (
                            announcements_sent_at is not None
                            and announcements_sent_at != existing_ann_at
                        )
                    ):
                        updates["announcements_only"] = announcements_only
                        if announcements_sent_at is not None:
                            updates["announcements_sent_at"] = (
                                announcements_sent_at
                            )
                if (
                    existing.get("roster_attestation") is None
                    and candidate.get("roster_attestation") is not None
                ):
                    # First attestation seen for this id pins it: a
                    # later leg carrying a different signature for
                    # the same roster does not replace it.  Applied
                    # before the merge below so it is actually stored.
                    updates["roster_attestation"] = candidate[
                        "roster_attestation"
                    ]
                    updates["secret"] = True
                if updates:
                    self._groups[existing["id"]] = {**existing, **updates}
                    refreshed = True
                if creator_authorized and renamed_from:
                    # A creator message carries the authoritative
                    # lineage: a successor first pinned from a
                    # member-carried message has none, so adopt it
                    # here (a message without lineage never wipes
                    # one already known).
                    current = self._groups[existing["id"]]
                    merged = list(
                        dict.fromkeys(
                            list(renamed_from)
                            + list(current.get("renamed_from") or [])
                        )
                    )[:MAX_RENAME_LINEAGE]
                    if merged != list(current.get("renamed_from") or []):
                        self._groups[existing["id"]] = {
                            **current,
                            "renamed_from": merged,
                        }
                        refreshed = True
                if replaced or refreshed:
                    try:
                        self._save()
                    except OSError as exc:
                        # Restore the groups the reconcile above deleted.
                        self._restore(snapshot)
                        log.warning(
                            "Could not persist groups to %s: %s", self.path, exc
                        )
                        return None
                return dict(self._groups[existing["id"]])
            self._groups[candidate["id"]] = candidate
            if restored and candidate["id"] in self._retired:
                # A creator restore brings the id back to life.
                self._unretire(candidate["id"])
            try:
                self._save()
            except OSError as exc:
                # Do not acknowledge a pin that would be lost on restart.
                # Restore the groups the reconcile above deleted.
                self._restore(snapshot)
                log.warning("Could not persist groups to %s: %s", self.path, exc)
                return None
        return dict(candidate)

    def delete(self, group_id: str) -> bool:
        """Delete a known group; ``False`` when it was not stored.

        Raises :class:`OSError` when the write fails, leaving the
        in-memory store as it was on disk.
        """
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                return False
            snapshot = self._snapshot()
            del self._groups[group_id.lower()]
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return True

    def is_left(self, group_id: str) -> bool:
        """Whether *group_id* was left and must not be re-pinned.

        Reads the in-memory list; callers that need a fresh read go
        through :meth:`find` or :meth:`list_groups` first, which reload
        from disk.  Must not take the lock: it is called from
        :meth:`record`, which already holds it.
        """
        group_id = group_id.lower()
        return any(entry["id"] == group_id for entry in self._left)

    def leave(self, group_id: str) -> List[str]:
        """Leave a known group; ``[]`` when it was not stored.

        Returns the ids left: the resolved group plus any successor
        roster for the same creator and name already pinned alongside
        it — the same group under a new roster, which would keep
        receiving if it stayed.  Each id is remembered as left, so a
        later group message for it cannot re-pin the group (see
        :meth:`record`) — unlike :meth:`delete`, whose removal the next
        message undoes.  A genuinely new roster arriving after the
        leave is a new id and pins normally.  Raises :class:`OSError`
        when the write fails, leaving the in-memory store as it was on
        disk.
        """
        with self._transaction():
            existing = self._groups.get(group_id.lower())
            if existing is None:
                return []
            snapshot = self._snapshot()
            family = [existing] + [
                other
                for other in self._groups.values()
                if other["id"] != existing["id"]
                and not other["local"]
                and other["creator"] == existing["creator"]
                and other["name"] == existing["name"]
            ]
            left_ids = []
            for group in family:
                del self._groups[group["id"]]
                left_ids.append(group["id"])
                if not self.is_left(group["id"]):
                    self._left.append(
                        {"id": group["id"], "left_at": time.time()}
                    )
                    if len(self._left) > MAX_LEFT_GROUPS:
                        del self._left[: len(self._left) - MAX_LEFT_GROUPS]
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return left_ids

    def rejoin(self, group_id: str) -> bool:
        """Clear a left group id, so the next message can pin it again.

        ``False`` when the id was never left.  Raises :class:`OSError`
        when the write fails, leaving the in-memory store as it was on
        disk.
        """
        with self._transaction():
            group_id = group_id.lower()
            remaining = [
                entry for entry in self._left if entry["id"] != group_id
            ]
            if len(remaining) == len(self._left):
                return False
            snapshot = self._snapshot()
            self._left = remaining
            try:
                self._save()
            except OSError:
                self._restore(snapshot)
                raise
        return True

    def left_groups(self) -> List[Dict[str, Any]]:
        """Groups this node has left, oldest first.

        Reloads from disk first, so a leave in another process is seen.
        Each entry carries the group ``id`` and the ``left_at`` time it
        was left.
        """
        with self._transaction():
            return [dict(entry) for entry in self._left]

    def get(self, group_id: str) -> Optional[Dict[str, Any]]:
        """One group by id, or ``None``."""
        with self._lock:
            group = self._groups.get(group_id.lower())
        return dict(group) if group is not None else None

    def get_retired(self, group_id: str) -> Optional[Dict[str, Any]]:
        """The retained record of a retired group, or ``None``.

        Reloads from disk first, so a retirement by another process
        is seen.  Retract paths use this when the live lookup misses:
        a roster change retires the old id, but messages sent under
        it still carry it, and the fan-out needs that exact historical
        roster — never the successor's, whose recipients may differ.
        This is an exact-id lookup only: a retired id that also
        matches a live group's name never resolves to that other
        group.  A group retired before retention landed carries no
        record and still returns ``None``.
        """
        with self._transaction():
            group = self._retired_groups.get(group_id.lower())
        return dict(group) if group is not None else None

    def lineage(self, group_id: str) -> List[str]:
        """This group's id plus its verified rename predecessors.

        A predecessor counts only when its creator can be verified
        against this group's creator: from its live record, its
        retained retired record, or the creator evidence kept when
        it was retired (see :meth:`_retire`), which survives the
        retirement cap evicting the record itself.  A claimed id
        with no surviving evidence is dropped — including a
        predecessor from a store written before that evidence was
        kept, whose posts stay visible in unfiltered listings and
        search but no longer join the successor's scoped views.
        A creator cannot borrow another group's history by naming
        its id in a message's lineage, and a read, pin, or badge
        scoped to the lineage never touches that other group's mail.
        Reloads from disk first, so a rename in another process is
        seen.  An unknown id has no lineage: it stands alone.  A
        group with no creator on record keeps no predecessors
        either — there is nothing to verify them against.
        """
        with self._transaction():
            found = self._groups.get(str(group_id).lower())
            if found is None:
                return [group_id]
            creator = found.get("creator") or ""
            if not creator:
                return [found["id"]]
            ids = [found["id"]]
            for pred_id in dict.fromkeys(found.get("renamed_from") or []):
                pred = self._groups.get(str(pred_id).lower())
                if pred is None:
                    pred = self._retired_groups.get(str(pred_id).lower())
                if pred is not None:
                    if (pred.get("creator") or "") != creator:
                        continue
                elif self._lineage_creators.get(str(pred_id).lower()) != creator:
                    continue
                ids.append(pred["id"] if pred is not None else str(pred_id).lower())
            return ids

    def lineage_for(self, group_id: str) -> List[str]:
        """The verified rename lineage containing *group_id*.

        A poll posted under a predecessor id tallies votes recorded
        under the successor id, so the lineage must be found from
        either end: a live id resolves through :meth:`lineage`, a
        retired id through its live successor first.  An id with no
        live successor stands alone, like an unknown id in
        :meth:`lineage` — the group may have been deleted, its
        successor never learned, or its record may predate the
        evidence that verifies the link.
        """
        live = self.successor(group_id)
        if live is not None:
            return self.lineage(live["id"])
        return [group_id]

    def record_imported_lineage(self, group_id: str, entries: Any) -> int:
        """Record rename-lineage evidence restored from a group export.

        ``entries`` is the ``group_lineage`` section of an export
        document: one ``{"id", "name", "members"}`` entry per rename
        predecessor, plus ``"roster_attestation"`` for a secret
        group's predecessor.  An entry is recorded only when it
        verifies against the known group: the predecessor id must
        re-derive from this group's creator, the entry's name and
        roster — or, for a secret group, its carried attestation
        must verify and bind them.  An unsigned claim in an export
        file is never trusted blindly: a creator cannot borrow
        another group's history by naming its id, and a forged or
        mistyped entry is skipped without failing the rest.

        A verified predecessor is recorded only as creator
        evidence (``_lineage_creators``) — and only when this
        group's own record already names it in ``renamed_from``.
        The link itself must already be in this node's record,
        put there by a local rename or a creator-authorized
        message, never by the file: the derivation (or
        attestation) only proves this creator once had such a
        group, not that they renamed it into this one, so a
        crafted export must not be able to join two independent
        groups of one creator.  The file supplies the missing
        verification for a link the destination already holds —
        the usual shape of the gap, where a successor learned
        from the creator's message names a predecessor nothing on
        disk can verify.  A destination whose record names no
        predecessor at all still does not heal from an import:
        that needs a creator-signed rename link, which the export
        format does not carry yet.  Message ids are never
        rewritten, so the retract guard — keyed by the original
        group id — is untouched.

        Returns the number of entries verified and recorded.
        Unknown groups, groups with no creator on record, and
        malformed entries record nothing.  Re-importing the same
        file is a no-op: recording an already-recorded entry
        changes nothing and still counts it.
        """
        if not isinstance(entries, list):
            return 0
        with self._transaction():
            group = self._groups.get(str(group_id).lower())
            if group is None:
                return 0
            creator = group.get("creator") or ""
            if not creator:
                return 0
            named = {
                str(item).lower() for item in (group.get("renamed_from") or [])
            }
            recorded = 0
            changed = False
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                pred_id = entry.get("id")
                name = entry.get("name")
                members = entry.get("members")
                if (
                    not isinstance(pred_id, str)
                    or len(pred_id) != 32
                    or not isinstance(name, str)
                    or not isinstance(members, list)
                ):
                    continue
                try:
                    pred_id = pred_id.lower()
                    bytes.fromhex(pred_id)
                    members = _clean_member_list(members)
                except (ValueError, ProtocolError):
                    continue
                if pred_id == group["id"]:
                    continue
                if pred_id not in named:
                    # The destination's record never named this id
                    # as a predecessor: the file alone cannot create
                    # the link (see the docstring above).
                    continue
                attestation = entry.get("roster_attestation")
                if attestation is not None:
                    verified = verify_roster_attestation(attestation)
                    if verified is None or not roster_attestation_matches(
                        verified,
                        group_id=pred_id,
                        name=name,
                        creator=creator,
                        members=members,
                    ):
                        continue
                else:
                    try:
                        expected = derive_group_id(creator, name, members)
                    except (ProtocolError, ValueError):
                        continue
                    if expected != pred_id:
                        continue
                if self._lineage_creators.get(pred_id) != creator:
                    self._lineage_creators[pred_id] = creator
                    changed = True
                recorded += 1
            if changed:
                snapshot = self._snapshot()
                try:
                    self._save()
                except OSError:
                    self._restore(snapshot)
                    raise
            return recorded

    def successor(self, group_id: str) -> Optional[Dict[str, Any]]:
        """The live group continuing *group_id*, or ``None``.

        The id itself when it is still live; otherwise the live group
        whose rename lineage names it, falling back to the retired
        record's family id, and then to walking the rename chain
        forward through the retired records.  A lineage candidate only
        counts when its creator matches the id's own creator — from
        the retired record, or the creator evidence kept when it was
        retired — so a member's unrelated group cannot claim this id as
        its predecessor and hijack the lookup.  The fallback needs the
        same creator match plus the same family id, a random token
        minted at creation and carried into every successor: the
        creation timestamp it replaces is not unique — two groups
        from one creator can share a clock tick — and matching on it
        could return an unrelated group whose roster excludes a
        still-current recipient.  The walk covers groups renamed
        more than 32 times before family ids existed, whose retired
        records carry no family id: each successor names its
        predecessor in ``renamed_from``, and each retired record is a
        frozen copy of the group it replaced, so following those
        links forward reaches the live group.  Reloads from disk
        first, so a roster change in another process is seen.
        ``None`` means no live successor is known: the group may have
        been deleted, its successor never learned, its chain may have
        outgrown the retired store, or its record may predate family
        ids with a broken chain — callers must fail open on it, never
        treat it as a removal.  A retired record evicted after many
        roster changes leaves only the lineage scan, whose creator
        evidence survives eviction.
        """
        with self._transaction():
            wanted = str(group_id).lower()
            live = self._groups.get(wanted)
            if live is not None:
                return dict(live)
            retired = self._retired_groups.get(wanted)
            creator = ""
            if retired is not None:
                creator = retired.get("creator") or ""
            if not creator:
                creator = self._lineage_creators.get(wanted) or ""
            if not creator:
                # No surviving evidence of who this id belonged to:
                # no candidate can be verified, so the lookup misses
                # rather than trusting a lineage claim.
                return None
            for candidate in self._groups.values():
                if wanted in [
                    str(entry).lower()
                    for entry in (candidate.get("renamed_from") or [])
                ]:
                    if (candidate.get("creator") or "") == creator:
                        return dict(candidate)
            if retired is not None:
                family_id = retired.get("family_id")
                if family_id:
                    for candidate in self._groups.values():
                        if (
                            candidate.get("family_id") == family_id
                            and (candidate.get("creator") or "") == creator
                        ):
                            return dict(candidate)
            # Legacy chains: a group renamed past the lineage cap
            # before family ids existed leaves no family id on its
            # retired records, so the fallback above cannot link
            # them — but the chain is still recoverable step by step.
            # Each successor names its predecessor in renamed_from,
            # and each retired record is a frozen copy of the group
            # it replaced, so following those links forward from the
            # wanted id reaches the live group.  Each step needs the
            # same creator match as the lineage scan: the walk trusts
            # renamed_from no further than the scan already does.
            # It runs last because a family-id match is stronger
            # evidence than a walked link, and it only fires when
            # both earlier lookups missed.  The walk is bounded by
            # the retired store, and a visited set stops a cycle (a
            # rename back to an earlier name can re-link an id).
            # The predecessor index is built once per lookup: live
            # records first, so a live successor wins a tie, and
            # only same-creator records — rescanning both lists at
            # every step made a lookup near the 150-record
            # retirement limit examine tens of thousands of
            # candidates while the store lock is held (Qodo Warning
            # on PR #712).
            by_predecessor: Dict[str, Dict[str, Any]] = {}
            for candidate in list(self._groups.values()) + list(
                self._retired_groups.values()
            ):
                if (candidate.get("creator") or "") != creator:
                    continue
                for entry in candidate.get("renamed_from") or []:
                    key = str(entry).lower()
                    if key not in by_predecessor:
                        by_predecessor[key] = candidate
            seen = {wanted}
            current = wanted
            while True:
                nxt = by_predecessor.get(current)
                if nxt is None:
                    break
                nxt_id = str(nxt["id"]).lower()
                if nxt_id in self._groups:
                    return dict(self._groups[nxt_id])
                if nxt_id in seen:
                    break
                seen.add(nxt_id)
                current = nxt_id
            return None

    def find(self, query: str) -> Optional[Dict[str, Any]]:
        """Resolve a group by id, id prefix, or exact name.

        Raises :class:`ValueError` when the query is ambiguous or
        matches nothing, so callers can report it plainly.  Same-name
        groups from one creator are not ambiguous: a locally created
        group wins, otherwise the roster this node has known longest
        wins, so a member-carried successor neither hijacks sends by
        name nor blocks them until the creator sends it themself.
        """
        query = query.strip()
        # Reload from disk first, so a group created by another process
        # (for example `tau group create` while `tau serve` runs) resolves.
        with self._transaction():
            groups = [dict(group) for group in self._groups.values()]
        if len(query) == 32:
            group = self.get(query)
            if group is not None:
                return group
            # A 32-character name is also possible: fall through to the
            # name match below instead of erroring here.  An actual id
            # still wins — get() above already checked it.
        by_name = [
            group for group in groups if group["name"].casefold() == query.casefold()
        ]
        if len(by_name) == 1:
            return dict(by_name[0])
        if len(by_name) > 1:
            creators = {group["creator"] for group in by_name}
            if len(creators) == 1:
                local = [group for group in by_name if group["local"]]
                if len(local) == 1:
                    return dict(local[0])
                if not local:
                    return dict(
                        sorted(by_name, key=lambda group: group["created_at"])[0]
                    )
            raise ValueError(f"{len(by_name)} groups are named {query!r}")
        if len(query) >= 4:
            matches = [
                group for group in groups if group["id"].startswith(query.lower())
            ]
            if len(matches) == 1:
                return dict(matches[0])
            if len(matches) > 1:
                raise ValueError(
                    f"{len(matches)} groups match the id prefix {query!r}"
                )
        raise ValueError(f"unknown group: {query!r}")

    def list_groups(self) -> List[Dict[str, Any]]:
        """All known groups, oldest first.

        Reloads from disk first, so groups created by another process
        (for example ``tau group create`` while ``tau serve`` runs) are seen.
        """
        with self._transaction():
            return [dict(group) for group in self._groups.values()]

    def __len__(self) -> int:
        with self._lock:
            return len(self._groups)


def pinned_group(
    groups: "GroupStore", group_id: str
) -> Optional[Dict[str, Any]]:
    """The pinned record for *group_id*, by exact id only.

    ``GroupStore.find`` falls back to a name match when the id lookup
    misses, so a retired id that is also another group's name would
    resolve to that group.  Authorization and roster filtering must
    never use the wrong group's roster, so a record whose id does not
    match the requested id is treated as no roster at all.  A retired
    id falls back to its retained record: a message sent under the
    old roster is still authorized against the roster it was sent
    to — otherwise a retract after a roster change could never reach
    the members still holding the message, even though the sender
    fanned it out to them.  Returns ``None`` when nothing is pinned
    for that exact id.
    """
    try:
        group = groups.find(group_id)
    except ValueError:
        group = None
    if isinstance(group, dict):
        if str(group.get("id") or "").lower() == str(group_id).lower():
            return group
    return groups.get_retired(group_id)


def pinned_rosters(
    groups: "GroupStore", group_ids: Iterable[str]
) -> Dict[str, Optional[Set[str]]]:
    """Pinned rosters for *group_ids*, resolved once each.

    Each value is the group's pinned member set, or ``None`` when
    nothing is pinned for that id — there is no roster to check
    against, so readers pass reactions through unchanged.  ``find``
    reloads from disk, so a group pinned by another process is
    seen.  Resolving once per listing keeps a large history from
    re-reading the store once per entry.
    """
    rosters: Dict[str, Optional[Set[str]]] = {}
    for group_id in group_ids:
        group = pinned_group(groups, group_id)
        rosters[group_id] = (
            set(group.get("members") or []) if group is not None else None
        )
    return rosters


def visible_reactions(
    reactions: List[Dict[str, Any]], members: Optional[Set[str]]
) -> List[Dict[str, Any]]:
    """The reactions on a group message that a reader may display.

    A reaction stored before its target's copy arrived — or left
    behind when an authorization recheck or its cleanup failed —
    can sit in the inbox from a reactor who is not on the group's
    pinned roster.  It must never be displayed on that message, so
    readers filter stored reactions here instead of trusting them.
    *members* is ``None`` when no roster is pinned: there is no
    membership to verify, so nothing is displayed — a reaction on
    a message whose group was deleted, or whose copy was imported
    without its roster, stays hidden until a roster pins.  This is
    the same fail-closed rule the handler applies on receipt.  A
    reaction record carries its reactor under ``reactor`` (console
    overlay) or ``destination`` (inbox).
    """
    if members is None:
        return []
    return [
        reaction
        for reaction in reactions
        if str(reaction.get("reactor") or reaction.get("destination") or "")
        in members
    ]
