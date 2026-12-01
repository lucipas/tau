"""Persistent store-and-forward mail for tau.

Direct messages are live-only: both nodes must be reachable at the same
moment.  This module adds the missing half — a small persistent mailbox in
the node's data directory holding three collections:

``outbox``
    Messages this node owes a peer that was unreachable when they were
    sent.  Entries are retried whenever the peer is heard from again and
    expire after a TTL.  Failed attempts back off exponentially (60s,
    doubling, capped at an hour), so a dead peer does not cost a link
    attempt on every sweep; a peer (re)announcing bypasses the wait.
``held``
    Sealed envelopes other nodes asked this node to hold for a third
    peer.  An envelope is encrypted to the recipient and signed by the
    sender, so a holder can neither read nor forge what it carries; it
    only knows the recipient hash, the message id and the expiry.
    Held mail is also capped per depositing peer (see the
    ``HELD_QUOTA_*`` constants): one sender cannot fill a relay's
    storage, and when a deposit would push a sender over quota the
    relay sheds that sender's oldest envelopes first.
``seen``
    Ids of messages already delivered to the user, so a message that
    arrives twice — once directly, once via a holder — is shown once.
``sent``
    Messages this node sent, keyed by message id, with the recipient
    and the time they were read (``read_at``).  A read receipt is only
    believed when it names an id here *and* its reader is the recorded
    recipient — that is what stops a forged receipt.
``receipts``
    Signed read receipts this node owes a sender that was unreachable
    when the message was read.  They ride the same store-and-forward
    machinery as the outbox: direct delivery when the sender is
    reachable, sealed deposits with holders when it is not.

The file format and locking mirror the peer registry: one JSON document,
atomic writes, thread-safe access.
"""

from __future__ import annotations

import base64
import logging
import math
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, Union

try:  # POSIX only; mailbox cross-process locking is a no-op without it.
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]

import RNS

from .identity import (
    destination_hash as tau_destination_hash,
    load_public_key,
)
from .protocol import (
    DEFAULT_MESSAGE_KIND,
    MAX_MAIL_BLOB_BYTES,
    MAX_MAIL_TTL,
    ProtocolError,
    _clean_group_poll_options_or_none,
    _clean_group_poll_target_or_none,
    _clean_group_poll_unvote_or_none,
    _clean_group_poll_vote_or_none,
    clean_beacon,
    clean_contact,
    clean_group_poll_target,
    clean_group_poll_unvote,
    clean_group_poll_unvote_op,
    clean_group_poll_vote,
    clean_group_topic,
    clean_in_reply_to,
    clean_location,
    clean_reaction,
    decode,
    encode,
    generate_message_id,
    kind_from_wire,
    normalize_message,
    normalize_message_kind,
    roster_attestation_matches,
    sanitize_group_name,
    sanitize_name,
    verify_roster_attestation,
)
from .util import atomic_write_json, read_json

log = logging.getLogger(__name__)

MAILBOX_VERSION = 1
DEFAULT_TTL = 7 * 24 * 60 * 60
SEEN_RETENTION = 30 * 24 * 60 * 60
# Retraction markers: (sender hash, message id) -> expiry.  A retract
# deletes the inbox copy, but a sealed relay copy can still arrive
# afterwards — and the bounded seen-id cache can evict the id — so the
# marker outlives both, for the possible delivery lifetime of the
# message (the 7-day mail TTL), then expires.
RETRACTED_RETENTION = DEFAULT_TTL
# How far past now + RETRACTED_RETENTION a persisted marker may sit
# and still load: a backward wall-clock correction after the marker
# was written leaves it that far past the bound. One day covers an
# NTP step or a manual clock change while keeping the sanity check
# meaningful — a marker suppresses a message at most a day past its
# delivery lifetime, and anything further out is still malformed.
RETRACTED_CLOCK_SKEW_TOLERANCE = 24 * 60 * 60
MAX_OUTBOX = 256
MAX_HELD_TOTAL = 512
MAX_HELD_PER_RECIPIENT = 64
MAX_SEEN = 1024
MAX_HOLDERS_PER_MESSAGE = 3
# Retraction markers are capped like the seen set, but higher: a
# marker must outlive the seen entry for the same message, so evicting
# markers as eagerly as seen ids would defeat them.  Eviction is
# earliest-expiry first, as in mark_seen.
MAX_RETRACTED = 4096
# Group-retraction markers (see record_group_retraction) are rarer —
# one per retracted group message, not per leg — so their own smaller
# cap keeps the same earliest-expiry eviction without sharing the
# per-message marker budget.
MAX_GROUP_RETRACTED = 1024
# Pending group-edit markers (see record_group_pending_edit) are rarer —
# one per edited group message, not per leg — so their own smaller cap
# keeps the same earliest-expiry eviction without sharing the
# per-message marker budget.
MAX_GROUP_PENDING_EDITS = 1024
# Aborted local edits (see abort_pending_local_edit) are rarer still —
# one per group edit aborted after a leg delivered — so their own
# smaller cap keeps the same earliest-expiry eviction.
MAX_ABORTED_LOCAL_EDITS = 1024
# One sender may hold at most this many pending edits: an allow-listed
# peer flooding the pool with edits for absent copies must not evict
# another sender's live markers (see _evict_group_pending_edits).
MAX_GROUP_PENDING_EDITS_PER_SENDER = 64
# Group-poll identities (see record_group_poll_identity) are rarer —
# one per received group poll — so their own smaller cap keeps the
# same earliest-expiry eviction without sharing the per-message
# marker budget.
MAX_GROUP_POLL_IDENTITIES = 1024
# One author may hold at most this many poll identities: a peer
# flooding the pool with polls must not evict another author's live
# identities (see _evict_group_poll_identities).
MAX_GROUP_POLL_IDENTITIES_PER_AUTHOR = 64
# A poll identity must outlive both windows a close for that poll can
# still arrive in: the close may be scheduled up to a week after the
# poll (see tau.poll_closes.MAX_POLL_CLOSE_AFTER), and its leg may
# take the 7-day mail TTL to arrive — so the identity lives twice the
# mail TTL from when it was recorded.
GROUP_POLL_IDENTITY_RETENTION = 2 * DEFAULT_TTL
# Retired-group poll unvotes (see record_retired_group_poll_unvote)
# are rarer still — one per withdrawal accepted under a retired id —
# so their own smaller cap keeps the same earliest-expiry eviction
# without sharing the poll-identity budget.
MAX_RETIRED_GROUP_POLL_UNVOTES = 1024
# One sender may hold at most this many retired-group unvote markers:
# a removed member flooding the pool with withdrawals must not evict
# another sender's live markers (see
# _evict_retired_group_poll_unvotes).
MAX_RETIRED_GROUP_POLL_UNVOTES_PER_SENDER = 64
# An unvote marker must outlive the window a repeat copy of that
# withdrawal can still arrive in: the leg may take the mail TTL to
# arrive, and a close for the same poll may be scheduled up to a week
# after it — so the marker lives twice the mail TTL from when it was
# recorded, like a poll identity.
RETIRED_GROUP_POLL_UNVOTE_RETENTION = 2 * DEFAULT_TTL
# Sent-message history (for read receipts) and queued receipts waiting
# on an unreachable sender.  Both are small metadata records, capped
# like the seen set; sent entries also keep the text so `tau messages
# --sent` can show what was read.
MAX_SENT = 256
MAX_RECEIPTS = 256
SENT_RETENTION = 30 * 24 * 60 * 60
# Sent-retraction markers (see record_sent_retraction): the owner
# retracted their own sent message.  They guard the console history,
# not the import path — the bridge drops an outbound entry carrying
# one at load, so a CLI retract that ran while `tau serve` was down
# still leaves the feed agreeing with the inbox.  They live as long
# as a sent record (SENT_RETENTION), not just a delivery lifetime:
# the console log has no time-based expiry of its own, so a
# seven-day marker could let a retracted entry resurface after a
# long gap between the retract and the next serve start.
SENT_RETRACTED_RETENTION = SENT_RETENTION
MAX_SENT_RETRACTED = 1024
MAX_SENT_GROUP_RETRACTED = 1024
MAX_RETRACT_CLEANUP_BLOCKED = 1024


def _retraction_key(sender_hash: str, message_id: str) -> str:
    """One flat key for a (sender, message id) pair; both parts are hex."""
    return f"{sender_hash}:{message_id}"


def _group_retraction_key(
    sender_hash: str, group_id: str, sent_at: float
) -> str:
    """One flat key for a (sender, group, send time) triple.

    Group legs carry a different wire id per recipient, so no single
    message id names the logical message for every member — the shared
    send time does.  The float is keyed by repr so the exact value a
    sender signed round-trips through the marker store.
    """
    return f"{sender_hash}:{group_id}:{float(sent_at)!r}"


def _retired_group_poll_unvote_key(
    sender_hash: str,
    group_id: str,
    author_hash: str,
    sent_at: float,
    unvote_sent_at: float,
    unvote_seq: int,
    unvote_op: Optional[str] = None,
) -> str:
    """One flat key for a retired-group unvote.

    (sender, group, poll target, withdrawal time, withdrawal
    sequence): the poll target is the poll author's hash plus the
    poll's shared send time, so one key names one member's
    withdrawal from one poll in one retired group — another member's
    withdrawal, another poll, or another group never collides — and
    the withdrawal time is the leg send time of the stored copy, so
    a later withdrawal after an intervening vote records under its
    own later time instead of being mistaken for a repeat of the
    earlier one.  The sequence is the stored copy's inbox sequence
    (see :meth:`tau.inbox.Inbox.append`): the tally's latest-word
    rule orders by (send time, sequence), so the marker must carry
    the same tie-breaker — a vote at the same send time but a later
    sequence is still standing, and an equal-time marker must not
    suppress the withdrawal that follows it.  Both floats are keyed
    by repr so the exact values a sender signed round-trip through
    the marker store (see :func:`_group_retraction_key`).
    ``unvote_op`` is the withdrawal attempt's operation id when the
    sender minted one (see
    :func:`tau.protocol.clean_group_poll_unvote_op`): it rides as a
    ``:op:<id>`` suffix, so a repeat copy of the same attempt —
    fresh wire id, same attempt — matches its marker even after an
    equal-time revote outranks the marker in (send time, sequence)
    order, while a genuinely new withdrawal mints a fresh id and
    never matches.  A legacy marker carries no suffix.
    """
    key = (
        f"{sender_hash}:{group_id}:{author_hash}:{float(sent_at)!r}"
        f":{float(unvote_sent_at)!r}:{int(unvote_seq)}"
    )
    if unvote_op is not None:
        key += f":op:{unvote_op}"
    return key


def _retired_group_poll_unvote_key_for(
    sender_hash: Any,
    group_id: Any,
    target: Any,
    unvote_sent_at: Any,
    unvote_seq: Any = None,
) -> Optional[str]:
    """The marker key for a retired-group unvote, or ``None``.

    The target must be a cleaned poll target — a dict carrying the
    poll author's hash and the poll's shared send time — and the
    withdrawal time must be numeric.  The sequence is the stored
    copy's inbox sequence; an unknown one reads as 0, the earliest
    possible, so it never claims to outrank a standing vote.  When
    the target carries the withdrawal attempt's operation id it
    rides in the key (see :func:`_retired_group_poll_unvote_key`),
    so the marker names the attempt, not just its time and
    sequence.  Anything else cannot name a withdrawal and never
    matches a marker.
    """
    if not isinstance(sender_hash, str) or not isinstance(group_id, str):
        return None
    if unvote_seq is None:
        unvote_seq = 0
    if (
        isinstance(unvote_seq, bool)
        or not isinstance(unvote_seq, int)
        or unvote_seq < 0
    ):
        return None
    if not isinstance(target, dict):
        return None
    author = target.get("author")
    sent_at = target.get("sent_at")
    if not isinstance(author, str):
        return None
    try:
        return _retired_group_poll_unvote_key(
            sender_hash.lower(),
            group_id.lower(),
            author.lower(),
            float(sent_at),
            float(unvote_sent_at),
            unvote_seq,
            clean_group_poll_unvote_op(target.get("op")),
        )
    except (TypeError, ValueError, OverflowError):
        return None


def _retired_group_poll_unvote_prefix(
    sender_hash: Any, group_id: Any, target: Any
) -> Optional[str]:
    """The key prefix shared by one withdrawal's markers, or ``None``.

    One withdrawal can hold several markers — one per withdrawal
    time — so a duplicate check scans this prefix instead of one
    key (see :meth:`Mailbox.has_retired_group_poll_unvote`).  A
    malformed target never matches a marker.
    """
    if not isinstance(sender_hash, str) or not isinstance(group_id, str):
        return None
    if not isinstance(target, dict):
        return None
    author = target.get("author")
    sent_at = target.get("sent_at")
    if not isinstance(author, str):
        return None
    try:
        return (
            f"{sender_hash.lower()}:{group_id.lower()}:{author.lower()}"
            f":{float(sent_at)!r}:"
        )
    except (TypeError, ValueError, OverflowError):
        return None


def _sent_group_retraction_key(group_id: str, sent_at: float) -> str:
    """One flat key for a retracted own group message.

    Same shape as :func:`_group_retraction_key` without the sender:
    a sent marker always names this node's own message, so no sender
    is needed to disambiguate it.
    """
    return f"{group_id}:{float(sent_at)!r}"


def _parse_retraction_markers(
    raw_value: Any, *, retention: float = RETRACTED_RETENTION
) -> Dict[str, float]:
    """Parse one retraction-marker map from a mailbox document.

    A marker is written as now + *retention*, so any expiry
    beyond that (or non-finite, or too large to convert) is malformed:
    drop it rather than let it suppress a message indefinitely or
    abort the load. A bounded backward wall-clock correction (an NTP
    step, a manual change) can leave a live marker slightly past
    that bound, so allow RETRACTED_CLOCK_SKEW_TOLERANCE of slack —
    a marker can then outlive its delivery lifetime by at most that
    much, and anything further out is still dropped.
    """
    markers: Dict[str, float] = {}
    if not isinstance(raw_value, dict):
        return markers
    latest = time.time() + retention + RETRACTED_CLOCK_SKEW_TOLERANCE
    for key, value in raw_value.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        try:
            until = float(value)
        except OverflowError:
            continue
        if math.isfinite(until) and until <= latest:
            markers[str(key)] = until
    return markers


def _parse_pending_edit_markers(
    raw_value: Any, *, retention: float = RETRACTED_RETENTION
) -> Dict[str, Dict[str, Any]]:
    """Parse pending group-edit markers from a mailbox document.

    A marker is ``key -> {"text", "edited_at", "until"}``: the
    replacement text, the edit's signed send time, and the time the
    marker expires.  Malformed entries — a non-dict value, a non-text
    body, a non-numeric edit time or expiry, or an expiry past the
    retention bound (see :func:`_parse_retraction_markers`) — are
    dropped rather than letting a bad marker rewrite a message or
    abort the load.
    """
    markers: Dict[str, Dict[str, Any]] = {}
    if not isinstance(raw_value, dict):
        return markers
    latest = time.time() + retention + RETRACTED_CLOCK_SKEW_TOLERANCE
    for key, value in raw_value.items():
        if not isinstance(value, dict):
            continue
        text = value.get("text")
        edited_at = value.get("edited_at")
        until = value.get("until")
        if not isinstance(text, str):
            continue
        if (
            isinstance(edited_at, bool)
            or not isinstance(edited_at, (int, float))
            or isinstance(until, bool)
            or not isinstance(until, (int, float))
        ):
            continue
        try:
            edited = float(edited_at)
            expiry = float(until)
        except OverflowError:
            continue
        if math.isfinite(edited) and math.isfinite(expiry) and expiry <= latest:
            markers[str(key)] = {
                "text": text,
                "edited_at": edited,
                "until": expiry,
            }
    return markers


def _parse_pending_local_edits(raw_value: Any) -> List[Dict[str, Any]]:
    """Parse deferred local-edit applies from a mailbox document.

    A record is ``{"edit_id", "target", "text", "sent_at",
    "peer_hex"}``: a confirmed edit whose final-sibling check timed
    out, so the sender's own copies still hold the old text (see
    ``Mailbox.add_pending_local_edit``).  Malformed entries are
    dropped rather than letting a bad record rewrite a message.
    """
    records: List[Dict[str, Any]] = []
    if not isinstance(raw_value, list):
        return records
    for value in raw_value:
        if not isinstance(value, dict):
            continue
        edit_id = value.get("edit_id")
        target = value.get("target")
        text = value.get("text")
        sent_at = value.get("sent_at")
        peer_hex = value.get("peer_hex")
        if (
            not isinstance(edit_id, str)
            or not edit_id
            or not isinstance(target, str)
            or not target
            or not isinstance(text, str)
            or isinstance(sent_at, bool)
            or not isinstance(sent_at, (int, float))
            or not isinstance(peer_hex, str)
            or len(peer_hex) != 32
        ):
            continue
        try:
            bytes.fromhex(peer_hex)
            when = float(sent_at)
        except (ValueError, OverflowError):
            continue
        if not math.isfinite(when):
            continue
        records.append(
            {
                "edit_id": edit_id,
                "target": target,
                "text": text,
                "sent_at": when,
                "peer_hex": peer_hex.lower(),
            }
        )
    return records


def _env_int(name: str, default: int) -> int:
    """Read an integer quota override from the environment, or *default*."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        return default


# Held-mail fairness quotas (issue #89): one sender may not fill a
# relay's storage with envelopes for many recipients.  A holder can only
# see the peer that asked it to hold an envelope — the sealed blob hides
# the inner sender — so quotas are keyed by that depositing peer, and
# deposits over an unidentified link share one "unknown" bucket.  When a
# deposit would push a sender over quota, the relay sheds that sender's
# oldest envelopes first; only a single envelope that cannot fit even on
# its own is refused.  Long-standing known peers with a delivered
# history get the higher tier.
HELD_QUOTA_UNKNOWN_COUNT = _env_int("TAU_HELD_QUOTA_UNKNOWN_COUNT", 16)
HELD_QUOTA_KNOWN_COUNT = _env_int("TAU_HELD_QUOTA_KNOWN_COUNT", 128)
HELD_QUOTA_UNKNOWN_BYTES = _env_int(
    "TAU_HELD_QUOTA_UNKNOWN_BYTES", 128 * 1024
)
HELD_QUOTA_KNOWN_BYTES = _env_int("TAU_HELD_QUOTA_KNOWN_BYTES", 1024 * 1024)
# A peer counts as long-standing once it has been in the local registry
# this long (and was heard directly, not via exchange).
TRUSTED_PEER_MIN_AGE_SECONDS = _env_int(
    "TAU_TRUSTED_PEER_MIN_AGE_SECONDS", 24 * 3600
)

# Direct-delivery retry pacing: after a failed attempt, wait 60s, then
# double after each further failure, up to an hour.  An announce from the
# recipient bypasses the wait (see TauNode._mail_round_for_peer).
DELIVERY_BACKOFF_BASE_SECONDS = 60.0
DELIVERY_BACKOFF_MAX_SECONDS = 3600.0

_DESTINATION_BYTES = 16
_PUBLIC_KEY_BYTES = 64


def _is_hex(value: str) -> bool:
    try:
        bytes.fromhex(value)
    except ValueError:
        return False
    return True


def _clean_group_renamed_from(raw: Any) -> Optional[List[str]]:
    """A stored group lineage: 32-hex ids, lowercased, deduped.

    Returns ``None`` for a missing, empty or wholly corrupt value, so
    callers fall back to the live group record instead.
    """
    if not isinstance(raw, list):
        return None
    cleaned: List[str] = []
    for entry in raw:
        if not isinstance(entry, str) or len(entry) != 32:
            continue
        lowered = entry.lower()
        if lowered in cleaned:
            continue
        if not _is_hex(lowered):
            continue
        cleaned.append(lowered)
    return cleaned or None


def clean_queued_edit(raw: Any) -> Optional[Dict[str, Any]]:
    """Validate one queued edit, or ``None`` when it is unusable.

    A queued edit is the pre-signed ``/tau/dm/edit`` payload a retry
    re-sends verbatim: the target wire id, the replacement text, the
    signed edit id and send time, the group context (author and send
    time of the edited copy, when the target is a group message), and
    the signed bytes as base64.  A corrupt value drops the edit — the
    entry keeps kind "edit" and ``_deliver_entry`` drops it instead of
    ever sending the display text as chat.
    """
    if not isinstance(raw, dict):
        return None
    target = raw.get("target")
    if not isinstance(target, str) or not target or len(target) > 64:
        return None
    text = raw.get("text")
    if not isinstance(text, str) or not text.strip():
        return None
    edit_id = raw.get("edit_id")
    if not isinstance(edit_id, str) or not edit_id:
        return None
    sent_at = raw.get("sent_at")
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        return None
    try:
        sent_at = float(sent_at)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(sent_at):
        return None
    payload_b64 = raw.get("payload_b64")
    if not isinstance(payload_b64, str) or not payload_b64:
        return None
    try:
        base64.b64decode(payload_b64, validate=True)
    except Exception:
        return None
    target_author = raw.get("target_author")
    if target_author is not None and (
        not isinstance(target_author, str)
        or len(target_author) != 32
        or not _is_hex(target_author)
    ):
        return None
    target_sent_at = raw.get("target_sent_at")
    if target_sent_at is not None:
        if isinstance(target_sent_at, bool) or not isinstance(
            target_sent_at, (int, float)
        ):
            return None
        try:
            target_sent_at = float(target_sent_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(target_sent_at):
            return None
    cleaned: Dict[str, Any] = {
        "target": target,
        "text": text,
        "edit_id": edit_id,
        "sent_at": sent_at,
        "payload_b64": payload_b64,
    }
    if target_author is not None:
        cleaned["target_author"] = target_author.lower()
    if target_sent_at is not None:
        cleaned["target_sent_at"] = target_sent_at
    return cleaned

def _raw_edit_id(raw: Any) -> Optional[str]:
    """The edit id of a stored edit payload that failed validation.

    ``clean_queued_edit`` drops the whole payload; the signed edit id
    is still needed to tell which group edit the leg belongs to.
    """
    if not isinstance(raw, dict):
        return None
    edit_id = raw.get("edit_id")
    if isinstance(edit_id, str) and edit_id:
        return edit_id
    return None


def _raw_retract_id(raw: Any) -> Optional[str]:
    """The retract id of a stored retract payload that failed validation.

    ``clean_queued_retract`` drops the whole payload; the signed
    retract id is still needed to tell which group retract the leg
    belongs to.
    """
    if not isinstance(raw, dict):
        return None
    retract_id = raw.get("retract_id")
    if isinstance(retract_id, str) and retract_id:
        return retract_id
    return None


def clean_queued_reaction(raw: Any) -> Optional[Dict[str, Any]]:
    """Validate one queued reaction, or ``None`` when it is unusable.

    A queued reaction is the pre-signed ``/tau/react`` payload a retry
    re-sends verbatim: the target wire id, the token (empty for a
    clear), the signed reaction id and send time, the group context
    (author and send time of the reacted-to copy, when the target is
    a group message), and the signed bytes as base64.  A corrupt
    value drops the reaction — the entry keeps kind "reaction" and
    ``_deliver_entry`` drops it instead of ever sending the display
    text as chat.
    """
    if not isinstance(raw, dict):
        return None
    target = raw.get("target")
    if not isinstance(target, str) or not target or len(target) > 64:
        return None
    token = raw.get("token")
    if not isinstance(token, str):
        return None
    reaction_id = raw.get("reaction_id")
    if not isinstance(reaction_id, str) or not reaction_id:
        return None
    sent_at = raw.get("sent_at")
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        return None
    try:
        sent_at = float(sent_at)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(sent_at):
        return None
    payload_b64 = raw.get("payload_b64")
    if not isinstance(payload_b64, str) or not payload_b64:
        return None
    try:
        base64.b64decode(payload_b64, validate=True)
    except Exception:
        return None
    target_author = raw.get("target_author")
    if target_author is not None and (
        not isinstance(target_author, str)
        or len(target_author) != 32
        or not _is_hex(target_author)
    ):
        return None
    target_sent_at = raw.get("target_sent_at")
    if target_sent_at is not None:
        if isinstance(target_sent_at, bool) or not isinstance(
            target_sent_at, (int, float)
        ):
            return None
        try:
            target_sent_at = float(target_sent_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(target_sent_at):
            return None
    cleaned: Dict[str, Any] = {
        "target": target,
        "token": token,
        "reaction_id": reaction_id,
        "sent_at": sent_at,
        "payload_b64": payload_b64,
    }
    if target_author is not None:
        cleaned["target_author"] = target_author.lower()
    if target_sent_at is not None:
        cleaned["target_sent_at"] = target_sent_at
    return cleaned


def clean_queued_retract(raw: Any) -> Optional[Dict[str, Any]]:
    """Validate one queued retract, or ``None`` when it is unusable.

    A queued retract is the pre-signed ``/tau/retract`` payload a retry
    re-sends verbatim: the target wire id, the signed retract id and
    send time, and the signed bytes as base64.  A corrupt value drops
    the retract — the entry keeps kind "retract" and ``_deliver_entry``
    drops it instead of ever sending the display text as chat.  A
    group retract also carries the group context (author and send time
    of the retracted copy), so a sealed relay copy names the copy the
    recipient holds even though wire ids differ per leg.
    """
    if not isinstance(raw, dict):
        return None
    target = raw.get("target")
    if not isinstance(target, str) or not target or len(target) > 64:
        return None
    retract_id = raw.get("retract_id")
    if not isinstance(retract_id, str) or not retract_id:
        return None
    sent_at = raw.get("sent_at")
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        return None
    try:
        sent_at = float(sent_at)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(sent_at):
        return None
    payload_b64 = raw.get("payload_b64")
    if not isinstance(payload_b64, str) or not payload_b64:
        return None
    try:
        base64.b64decode(payload_b64, validate=True)
    except Exception:
        return None
    target_author = raw.get("target_author")
    if target_author is not None and (
        not isinstance(target_author, str)
        or len(target_author) != 32
        or not _is_hex(target_author)
    ):
        return None
    target_sent_at = raw.get("target_sent_at")
    if target_sent_at is not None:
        if isinstance(target_sent_at, bool) or not isinstance(
            target_sent_at, (int, float)
        ):
            return None
        try:
            target_sent_at = float(target_sent_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(target_sent_at):
            return None
    cleaned: Dict[str, Any] = {
        "target": target,
        "retract_id": retract_id,
        "sent_at": sent_at,
        "payload_b64": payload_b64,
    }
    if target_author is not None:
        cleaned["target_author"] = target_author.lower()
    if target_sent_at is not None:
        cleaned["target_sent_at"] = target_sent_at
    return cleaned


class MailboxError(RuntimeError):
    """Raised when a mailbox or sealed-message operation fails."""


class MailboxFull(MailboxError):
    """Raised when a mailbox collection is at its capacity limit."""


@dataclass
class OutboxEntry:
    """A message this node still owes one of its peers."""

    id: str
    to: bytes
    text: str
    created_at: float
    expires_at: float
    to_name: str = ""
    kind: str = DEFAULT_MESSAGE_KIND
    attempts: int = 0
    last_attempt_at: Optional[float] = None
    last_error: Optional[str] = None
    held_by: Dict[str, float] = field(default_factory=dict)
    # Group DM context: when present, this entry is one leg of a group
    # message — the payload is a /tau/group request carrying this roster
    # instead of a plain /tau/message.  ``members`` is the full roster
    # (destination hashes, hex) so a retry re-sends the same group.
    group_id: Optional[str] = None
    group_name: str = ""
    group_creator: str = ""
    group_members: List[str] = field(default_factory=list)
    # The roster attestation bound to this leg's original group id,
    # name, creator and roster.  A retry or sealed relay copy re-sends
    # it, so the leg stays valid even after the live group record has
    # rotated to a new id.  ``None`` means none was recorded.
    group_roster_attestation: Optional[Dict[str, Any]] = None
    # The rename lineage bound to this leg's own group id: a retry or
    # sealed relay copy re-sends it, so the leg still retires the
    # predecessor even after the live group record has rotated to a
    # new id (see #703).  ``None`` means the leg predates the field —
    # the live record is consulted instead.
    group_renamed_from: Optional[List[str]] = None
    # Sender-set expiry of the message itself, if any.  Distinct from
    # ``expires_at`` (when the queue entry itself expires): a relayed
    # copy is sealed with this deadline so the recipient purges the
    # message on schedule, while a message with no sender-set expiry
    # stays in the recipient's inbox even though its queue entry still
    # has a TTL.
    message_expires_at: Optional[float] = None
    # Earliest delivery time for a scheduled message (``tau send
    # --delay``), epoch seconds.  ``None`` means send as soon as the
    # peer is reachable; a future value holds the entry back from
    # every delivery path, including backoff-ignoring flushes — the
    # not-before time is the sender's instruction, not retry pacing.
    send_after: Optional[float] = None
    in_reply_to: Optional[Dict[str, Any]] = None
    # Static location pin this entry carries (``tau send --location``):
    # a retry or a sealed relay copy re-sends the same pin, exactly
    # like the quote above.  ``None`` means no pin — the common case.
    location: Optional[Dict[str, Any]] = None
    # Shared contact card this entry carries (``tau send --contact``):
    # a retry or a sealed relay copy re-sends the same card, exactly
    # like the pin above.  ``None`` means no card — the common case.
    contact: Optional[Dict[str, Any]] = None
    # Live-beacon marker this entry carries (``tau beacon``): the
    # beacon id, its expiry and the update sequence (see
    # ``tau.protocol.clean_beacon``).  A retry or a sealed relay copy
    # re-sends the same marker with the same pin, so the receiver
    # still recognises the update as live.  ``None`` means the
    # message is not a beacon update — the common case.
    beacon: Optional[Dict[str, Any]] = None
    # Logical send time every copy of this message carries on the wire.
    # A group fan-out records its shared send time here (see
    # ``TauNode.send_group_message``), so a reaction can name the
    # logical message by (group, author, sent_at) and every leg's copy
    # resolves to it.  ``None`` means no logical time was recorded —
    # the send had a single leg, or the entry predates this field —
    # and the enqueue time is the send time.
    sent_at: Optional[float] = None
    # The signed send time of the edit that rewrote this entry's text
    # (``tau edit --group`` cancelling and re-queueing a leg): the
    # recipient stores it as the record's ``edited_at``, so a replayed
    # older edit cannot rewind it (see ``TauNode.send_group_edit``).
    # ``None`` means the text was never edited — the common case.
    edited_at: Optional[float] = None
    # Group-poll context: when present, this leg is a poll, a vote on
    # one, a withdrawal of a vote, or a close — a retry re-sends the
    # same poll payload instead of plain chat (see
    # ``TauNode._deliver_entry``).  ``poll_multiple`` marks a poll
    # multiple-choice; it only rides with ``poll_options``.
    poll_options: Optional[List[str]] = None
    poll_multiple: Optional[bool] = None
    poll_vote: Optional[Dict[str, Any]] = None
    poll_unvote: Optional[Dict[str, Any]] = None
    poll_close: Optional[Dict[str, Any]] = None
    # Queued-edit context: when present, this entry is an edit of a DM
    # or group message, not chat — a retry re-sends the same pre-signed
    # ``/tau/dm/edit`` bytes (see ``TauNode.send_edit``), so the edit
    # id and signed send time never change across retries.  The
    # entry's ``text`` is the replacement text; ``kind`` is "edit",
    # and an edit entry never carries poll, location, contact, beacon or reply
    # fields.  Shape: {"target", "text", "edit_id", "sent_at",
    # "target_author"?, "target_sent_at"?, "payload_b64"}.
    edit: Optional[Dict[str, Any]] = None
    # Group-edit identity kept when the stored ``edit`` payload fails
    # validation (``edit`` is then ``None``).  A corrupt leg still
    # belongs to its edit, so aborting the edit can find its siblings.
    edit_id_hint: Optional[str] = None
    # Queued-reaction context: when present, this entry is a reaction
    # to a DM or group message, not chat — a retry re-sends the same
    # pre-signed ``/tau/react`` bytes (see ``TauNode.send_reaction``),
    # so the reaction id and signed send time never change across
    # retries.  The entry's ``text`` is only a display string (the
    # token, or "reaction cleared"); ``kind`` is "reaction", and a
    # reaction entry never carries poll, location, contact, beacon or reply
    # fields.  Shape: {"target", "token", "reaction_id", "sent_at",
    # "target_author"?, "target_sent_at"?, "payload_b64"}.
    reaction: Optional[Dict[str, Any]] = None
    # Queued-retract context: when present, this entry is a retract of
    # a DM, not chat — a retry re-sends the same pre-signed
    # ``/tau/retract`` bytes (see ``TauNode.send_retraction``), so the
    # retract id and signed send time never change across retries.
    # The entry's ``text`` is only a display string ("retraction");
    # ``kind`` is "retract", and a retract entry never carries poll,
    # location, contact, beacon or reply fields.  Shape: {"target",
    # "retract_id", "sent_at", "payload_b64"}.
    retract: Optional[Dict[str, Any]] = None
    # Group-retract identity kept when the stored ``retract`` payload
    # fails validation (``retract`` is then ``None``).  A corrupt leg
    # still belongs to its retract, so pruning it can block the
    # fan-out's local cleanup and the sweep can find its siblings.
    retract_id_hint: Optional[str] = None

    @property
    def to_hex(self) -> str:
        return self.to.hex()

    @property
    def group_edit_id(self) -> Optional[str]:
        """The edit id this entry is a leg of, or ``None``.

        Read from the validated ``edit`` payload, else from the id kept
        for a corrupt payload.
        """
        if isinstance(self.edit, dict):
            edit_id = self.edit.get("edit_id")
            if isinstance(edit_id, str) and edit_id:
                return edit_id
        return self.edit_id_hint

    @property
    def group_retract_id(self) -> Optional[str]:
        """The retract id this entry is a leg of, or ``None``.

        Read from the validated ``retract`` payload, else from the id
        kept for a corrupt payload.
        """
        if isinstance(self.retract, dict):
            retract_id = self.retract.get("retract_id")
            if isinstance(retract_id, str) and retract_id:
                return retract_id
        return self.retract_id_hint

    @property
    def wire_sent_at(self) -> float:
        """Timestamp a retry or relay sealing stamps on this message.

        The logical send time recorded at enqueue time, else the
        enqueue time — which is the send time for a single-leg message
        and for entries written before the field existed.
        """
        return self.sent_at if self.sent_at is not None else self.created_at

    @property
    def next_attempt_at(self) -> Optional[float]:
        """Earliest time this entry may be attempted again.

        ``None`` when the entry has never been attempted (always due).
        Otherwise the last attempt plus an exponential backoff — 60s
        after the first failure, doubling per failure, capped at an hour.
        """
        if self.attempts <= 0 or self.last_attempt_at is None:
            return None
        # Clamp the exponent before exponentiating: an entry that
        # accumulated attempts under the old fixed retry interval can
        # carry a huge stored count, and 2 ** attempts would overflow
        # before the cap below could apply.  60s * 2**6 already exceeds
        # the one-hour cap, so anything larger is indistinguishable.
        exponent = min(self.attempts - 1, 6)
        delay = min(
            DELIVERY_BACKOFF_BASE_SECONDS * (2 ** exponent),
            DELIVERY_BACKOFF_MAX_SECONDS,
        )
        return self.last_attempt_at + delay

    def is_due(self, now: Optional[float] = None) -> bool:
        """True when the entry may be attempted at *now* (default: now)."""
        if self.is_scheduled(now):
            return False
        target = self.next_attempt_at
        if target is None:
            return True
        return (now if now is not None else time.time()) >= target

    def is_scheduled(self, now: Optional[float] = None) -> bool:
        """True when a scheduled send time is still in the future."""
        if self.send_after is None:
            return False
        return (now if now is not None else time.time()) < self.send_after

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "id": self.id,
            "to": self.to_hex,
            "to_name": self.to_name,
            "text": self.text,
            "kind": self.kind,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "attempts": self.attempts,
            "last_attempt_at": self.last_attempt_at,
            "last_error": self.last_error,
            "next_attempt_at": self.next_attempt_at,
            "held_by": dict(self.held_by),
            "message_expires_at": self.message_expires_at,
            "send_after": self.send_after,
            "sent_at": self.sent_at,
            "edited_at": self.edited_at,
        }
        if self.group_id is not None:
            payload["group"] = {
                "id": self.group_id,
                "name": self.group_name,
                "creator": self.group_creator,
                "members": list(self.group_members),
            }
            if self.group_roster_attestation is not None:
                payload["group"]["roster_attestation"] = dict(
                    self.group_roster_attestation
                )
            if self.group_renamed_from is not None:
                payload["group"]["renamed_from"] = list(self.group_renamed_from)
        if self.in_reply_to is not None:
            payload["in_reply_to"] = dict(self.in_reply_to)
        if self.location is not None:
            payload["location"] = dict(self.location)
        if self.contact is not None:
            payload["contact"] = dict(self.contact)
        if self.beacon is not None:
            payload["beacon"] = dict(self.beacon)
        if self.poll_options is not None:
            payload["poll_options"] = list(self.poll_options)
        if self.poll_options is not None and self.poll_multiple:
            payload["poll_multiple"] = True
        if self.poll_vote is not None:
            payload["poll_vote"] = dict(self.poll_vote)
        if self.poll_unvote is not None:
            payload["poll_unvote"] = dict(self.poll_unvote)
        if self.poll_close is not None:
            payload["poll_close"] = dict(self.poll_close)
        if self.edit is not None:
            payload["edit"] = dict(self.edit)
        elif self.edit_id_hint is not None:
            # Keep the identity of a corrupt leg across a save, so a
            # reload still knows which edit it belongs to.
            payload["edit"] = {"edit_id": self.edit_id_hint}
        if self.reaction is not None:
            payload["reaction"] = dict(self.reaction)
        if self.retract is not None:
            payload["retract"] = dict(self.retract)
        elif self.retract_id_hint is not None:
            # Keep the identity of a corrupt leg across a save, so a
            # reload still knows which retract it belongs to.
            payload["retract"] = {"retract_id": self.retract_id_hint}
        return payload

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "OutboxEntry":
        to_hex = raw.get("to")
        if not isinstance(to_hex, str) or len(to_hex) != 32:
            raise ValueError("invalid outbox destination")
        destination = bytes.fromhex(to_hex)
        if len(destination) != _DESTINATION_BYTES:
            raise ValueError("invalid outbox destination length")
        message_id = raw.get("id")
        if not isinstance(message_id, str) or not message_id:
            raise ValueError("invalid outbox message id")
        created_at = raw.get("created_at")
        expires_at = raw.get("expires_at")
        if not isinstance(created_at, (int, float)) or not isinstance(
            expires_at, (int, float)
        ):
            raise ValueError("invalid outbox timestamps")
        if not math.isfinite(created_at) or not math.isfinite(expires_at):
            raise ValueError("non-finite outbox timestamps")
        held_by = raw.get("held_by")
        if not isinstance(held_by, dict):
            held_by = {}
        attempts = raw.get("attempts")
        try:
            kind = normalize_message_kind(raw.get("kind"))
        except ProtocolError:
            # A hand-edited or corrupt entry keeps its text; the kind
            # falls back to plain chat rather than dropping the message.
            kind = DEFAULT_MESSAGE_KIND
        group_raw = raw.get("group")
        group_id: Optional[str] = None
        group_name = ""
        group_creator = ""
        group_members: List[str] = []
        group_roster_attestation: Optional[Dict[str, Any]] = None
        group_renamed_from: Optional[List[str]] = None
        if isinstance(group_raw, dict):
            candidate_id = group_raw.get("id")
            candidate_creator = group_raw.get("creator")
            candidate_members = group_raw.get("members")
            if (
                isinstance(candidate_id, str)
                and len(candidate_id) == 32
                and isinstance(candidate_creator, str)
                and len(candidate_creator) == 32
                and isinstance(candidate_members, list)
                and all(
                    isinstance(m, str) and len(m) == 32 for m in candidate_members
                )
            ):
                try:
                    bytes.fromhex(candidate_id)
                    bytes.fromhex(candidate_creator)
                    for member in candidate_members:
                        bytes.fromhex(member)
                except ValueError:
                    pass
                else:
                    group_id = candidate_id.lower()
                    group_name = sanitize_group_name(group_raw.get("name"))
                    group_creator = candidate_creator.lower()
                    group_members = [m.lower() for m in candidate_members]
                    raw_attestation = group_raw.get("roster_attestation")
                    if isinstance(raw_attestation, dict):
                        group_roster_attestation = dict(raw_attestation)
                    group_renamed_from = _clean_group_renamed_from(
                        group_raw.get("renamed_from")
                    )
        message_expires_at = raw.get("message_expires_at")
        if isinstance(message_expires_at, bool) or not isinstance(
            message_expires_at, (int, float)
        ):
            message_expires_at = None
        else:
            try:
                message_expires_at = float(message_expires_at)
            except (OverflowError, ValueError):
                message_expires_at = None
            if message_expires_at is not None and not math.isfinite(
                message_expires_at
            ):
                message_expires_at = None
        try:
            in_reply_to = clean_in_reply_to(raw.get("in_reply_to"))
        except ValueError:
            # A corrupt reference on an already-queued entry must not
            # make the outbox unreadable; the message still delivers,
            # just without its quote.
            in_reply_to = None
        send_after = raw.get("send_after")
        if isinstance(send_after, bool) or not isinstance(
            send_after, (int, float)
        ):
            send_after = None
        else:
            try:
                send_after = float(send_after)
            except (OverflowError, ValueError):
                send_after = None
            if send_after is not None and not math.isfinite(send_after):
                send_after = None
        sent_at = raw.get("sent_at")
        if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
            # An entry written before the field existed, or a corrupt
            # value: the enqueue time is the send time (see wire_sent_at).
            sent_at = None
        else:
            try:
                sent_at = float(sent_at)
            except (OverflowError, ValueError):
                sent_at = None
            if sent_at is not None and not math.isfinite(sent_at):
                sent_at = None
        edited_at = raw.get("edited_at")
        if isinstance(edited_at, bool) or not isinstance(
            edited_at, (int, float)
        ):
            # An entry written before the field existed, or a corrupt
            # value: the text was never edited.
            edited_at = None
        else:
            try:
                edited_at = float(edited_at)
            except (OverflowError, ValueError):
                edited_at = None
            if edited_at is not None and not math.isfinite(edited_at):
                edited_at = None
        # Poll fields from an entry written before they existed are
        # absent; a corrupt value drops the field instead of the
        # entry — the leg still delivers, just as plain chat.
        poll_options = _clean_group_poll_options_or_none(
            raw.get("poll_options")
        )
        # A multiple-choice flag without options is meaningless: a
        # corrupt or stale entry drops it instead of the entry.
        poll_multiple = (
            True
            if poll_options is not None and raw.get("poll_multiple") is True
            else None
        )
        try:
            poll_vote = clean_group_poll_vote(raw.get("poll_vote"))
        except ProtocolError:
            poll_vote = None
        try:
            poll_unvote = clean_group_poll_unvote(raw.get("poll_unvote"))
        except ProtocolError:
            poll_unvote = None
        try:
            poll_close = clean_group_poll_target(raw.get("poll_close"))
        except ProtocolError:
            poll_close = None
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_unvote, poll_close)
        ) > 1:
            poll_options = poll_vote = poll_unvote = poll_close = None
        # A corrupt edit drops the payload but keeps kind "edit", so
        # the entry is dropped at delivery instead of ever sending its
        # display text as chat.
        edit = clean_queued_edit(raw.get("edit"))
        # A corrupt reaction drops the payload but keeps kind
        # "reaction", so the entry is dropped at delivery instead of
        # ever sending its display text as chat.
        reaction = clean_queued_reaction(raw.get("reaction"))
        # A corrupt retract drops the payload but keeps kind
        # "retract", so the entry is dropped at delivery instead of
        # ever sending its display text as chat.  That only holds
        # while the stored kind itself is intact: when the kind is
        # also corrupt or missing, the fallback above would turn the
        # entry into plain chat — so a record that still carries a
        # retract field keeps kind "retract" regardless, and the
        # delivery path drops it as unusable.
        retract = clean_queued_retract(raw.get("retract"))
        if retract is None and isinstance(raw.get("retract"), dict):
            kind = "retract"
        # A corrupt pin on an already-queued entry must not make the
        # outbox unreadable; the message still delivers, just without it.
        location = clean_location(raw.get("location"))
        # Same for a corrupt contact card: the message still delivers
        # as plain text instead of breaking the outbox read.
        contact = clean_contact(raw.get("contact"))
        # Same for a corrupt beacon marker: the update still delivers
        # as a plain pin instead of breaking the outbox read.
        beacon = clean_beacon(raw.get("beacon"))
        return cls(
            id=message_id,
            to=destination,
            text=normalize_message(raw.get("text")),
            created_at=float(created_at),
            expires_at=float(expires_at),
            to_name=sanitize_name(raw.get("to_name"), fallback="")
            if isinstance(raw.get("to_name"), str)
            else "",
            kind=kind,
            attempts=int(attempts) if isinstance(attempts, int) else 0,
            last_attempt_at=raw.get("last_attempt_at")
            if isinstance(raw.get("last_attempt_at"), (int, float))
            else None,
            last_error=raw.get("last_error")
            if isinstance(raw.get("last_error"), str)
            else None,
            held_by={
                str(k): float(v)
                for k, v in held_by.items()
                if isinstance(v, (int, float))
            },
            group_id=group_id,
            group_name=group_name,
            group_creator=group_creator,
            group_members=group_members,
            group_roster_attestation=group_roster_attestation,
            group_renamed_from=group_renamed_from,
            message_expires_at=message_expires_at,
            send_after=send_after,
            sent_at=sent_at,
            edited_at=edited_at,
            in_reply_to=in_reply_to,
            location=location,
            contact=contact,
            beacon=beacon,
            poll_options=poll_options,
            poll_multiple=poll_multiple,
            poll_vote=poll_vote,
            poll_unvote=poll_unvote,
            poll_close=poll_close,
            edit=edit,
            edit_id_hint=None if edit is not None else _raw_edit_id(raw.get("edit")),
            reaction=reaction,
            retract=retract,
            retract_id_hint=(
                None
                if retract is not None
                else _raw_retract_id(raw.get("retract"))
            ),
        )


@dataclass
class ReceiptEntry:
    """A read receipt this node owes a sender that was unreachable.

    Mirrors :class:`OutboxEntry` (same backoff, same holder deposits),
    but the payload is a signed list of message ids the reader has
    seen rather than a text message.  A receipt entry is removed once
    the sender acknowledges it; receipts are never receipted.
    """

    id: str
    to: bytes
    message_ids: List[str]
    read_at: float
    created_at: float
    expires_at: float
    attempts: int = 0
    last_attempt_at: Optional[float] = None
    held_by: Dict[str, float] = field(default_factory=dict)

    @property
    def to_hex(self) -> str:
        return self.to.hex()

    @property
    def next_attempt_at(self) -> Optional[float]:
        if self.attempts <= 0 or self.last_attempt_at is None:
            return None
        exponent = min(self.attempts - 1, 6)
        delay = min(
            DELIVERY_BACKOFF_BASE_SECONDS * (2 ** exponent),
            DELIVERY_BACKOFF_MAX_SECONDS,
        )
        return self.last_attempt_at + delay

    def is_due(self, now: Optional[float] = None) -> bool:
        target = self.next_attempt_at
        if target is None:
            return True
        return (now if now is not None else time.time()) >= target

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "to": self.to_hex,
            "message_ids": list(self.message_ids),
            "read_at": self.read_at,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "attempts": self.attempts,
            "last_attempt_at": self.last_attempt_at,
            "next_attempt_at": self.next_attempt_at,
            "held_by": dict(self.held_by),
        }

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "ReceiptEntry":
        to_hex = raw.get("to")
        if not isinstance(to_hex, str) or len(to_hex) != 32:
            raise ValueError("invalid receipt destination")
        destination = bytes.fromhex(to_hex)
        if len(destination) != _DESTINATION_BYTES:
            raise ValueError("invalid receipt destination length")
        receipt_id = raw.get("id")
        if not isinstance(receipt_id, str) or not receipt_id:
            raise ValueError("invalid receipt id")
        message_ids = raw.get("message_ids")
        if not isinstance(message_ids, list) or not message_ids:
            raise ValueError("invalid receipt message ids")
        cleaned_ids = []
        for message_id in message_ids:
            if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
                raise ValueError("invalid receipt message id")
            if message_id not in cleaned_ids:
                cleaned_ids.append(message_id)
        created_at = raw.get("created_at")
        expires_at = raw.get("expires_at")
        read_at = raw.get("read_at")
        if not isinstance(created_at, (int, float)) or not isinstance(
            expires_at, (int, float)
        ) or not isinstance(read_at, (int, float)):
            raise ValueError("invalid receipt timestamps")
        held_by = raw.get("held_by")
        if not isinstance(held_by, dict):
            held_by = {}
        attempts = raw.get("attempts")
        return cls(
            id=receipt_id,
            to=destination,
            message_ids=cleaned_ids,
            read_at=float(read_at),
            created_at=float(created_at),
            expires_at=float(expires_at),
            attempts=int(attempts) if isinstance(attempts, int) else 0,
            last_attempt_at=raw.get("last_attempt_at")
            if isinstance(raw.get("last_attempt_at"), (int, float))
            else None,
            held_by={
                str(k): float(v)
                for k, v in held_by.items()
                if isinstance(v, (int, float))
            },
        )


@dataclass
class HeldEnvelope:
    """A sealed message this node is holding for another peer."""

    id: str
    to: bytes
    blob: bytes
    stored_at: float
    expires_at: float
    # Hex destination hash of the peer that asked this node to hold the
    # envelope ("" when the deposit arrived over an unidentified link).
    # The sealed blob hides the inner sender, so this is the only
    # attribution a holder has — and the key for per-sender quotas.
    depositor: str = ""

    @property
    def to_hex(self) -> str:
        return self.to.hex()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "to": self.to_hex,
            "blob": base64.b64encode(self.blob).decode("ascii"),
            "stored_at": self.stored_at,
            "expires_at": self.expires_at,
            "depositor": self.depositor,
        }

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "HeldEnvelope":
        to_hex = raw.get("to")
        if not isinstance(to_hex, str) or len(to_hex) != 32:
            raise ValueError("invalid held destination")
        destination = bytes.fromhex(to_hex)
        if len(destination) != _DESTINATION_BYTES:
            raise ValueError("invalid held destination length")
        message_id = raw.get("id")
        if not isinstance(message_id, str) or not message_id:
            raise ValueError("invalid held message id")
        blob_text = raw.get("blob")
        if not isinstance(blob_text, str):
            raise ValueError("invalid held blob")
        try:
            blob = base64.b64decode(blob_text, validate=True)
        except ValueError as exc:
            raise ValueError("invalid held blob encoding") from exc
        if len(blob) > MAX_MAIL_BLOB_BYTES:
            raise ValueError("held blob too large")
        stored_at = raw.get("stored_at")
        expires_at = raw.get("expires_at")
        if not isinstance(stored_at, (int, float)) or not isinstance(
            expires_at, (int, float)
        ):
            raise ValueError("invalid held timestamps")
        if not math.isfinite(stored_at) or not math.isfinite(expires_at):
            raise ValueError("non-finite held timestamps")
        depositor = raw.get("depositor")
        if (
            not isinstance(depositor, str)
            or (depositor and len(depositor) != 32)
            or (depositor and not _is_hex(depositor))
        ):
            # Envelopes stored before per-sender quotas carry no
            # attribution; they join the unknown bucket.
            depositor = ""
        return cls(
            id=message_id,
            to=destination,
            blob=blob,
            stored_at=float(stored_at),
            expires_at=float(expires_at),
            depositor=depositor,
        )


def _lock_file(handle: Any, timeout: Optional[float]) -> None:
    """Take the exclusive flock on a mailbox lock file.

    With no timeout this blocks, as before.  With a timeout the wait
    is bounded by it: the lock is tried non-blocking in a short loop
    and a ``TimeoutError`` is raised once the budget is spent, so a
    stalled holder cannot block a caller that has its own deadline.
    """
    if timeout is None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        return
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise TimeoutError("mailbox lock is held by another process")
            time.sleep(0.005)


class Mailbox:
    """Thread-safe store-and-forward storage, optionally JSON backed.

    ``defer_load`` leaves the in-memory collections empty until the
    caller loads them (``load()`` or a ``transaction()``, which
    reloads from disk first).  It exists for callers that must not
    block on the mailbox lock before their own bounded wait begins:
    :meth:`load` rewrites a file carrying duplicate ids under an
    unbounded transaction, so constructing a mailbox eagerly can hang
    indefinitely while another process holds the lock (see #744).
    Callers that defer the load must read state only inside a
    transaction, which reloads it first.
    """

    def __init__(
        self,
        path: Optional[Union[str, Path]] = None,
        *,
        defer_load: bool = False,
    ) -> None:
        self.path = Path(path).expanduser() if path is not None else None
        self._lock = threading.RLock()
        self._txn_depth = 0
        self._outbox: Dict[str, OutboxEntry] = {}
        self._held: Dict[str, HeldEnvelope] = {}
        self._seen: Dict[str, float] = {}
        self._sent: Dict[str, Dict[str, Any]] = {}
        self._receipts: Dict[str, ReceiptEntry] = {}
        self._pending_acks: Dict[str, List[str]] = {}
        # Ids the owner dropped with `tau outbox drop-held`, with the
        # expiry of the envelope that was dropped: a sender retrying its
        # deposit must not resurrect the copy until the original would
        # have expired anyway.
        self._dropped_held: Dict[str, float] = {}
        # Retraction markers, keyed by (sender hash, message id), with
        # the time the marker expires (see RETRACTED_RETENTION).
        # Confirmed markers guard a retraction that deleted a stored
        # copy; unknown markers guard a retract for an id the node never
        # held.  They are separate pools so a flood of unknown markers
        # cannot evict a confirmed retraction (see _evict_retracted).
        self._retracted: Dict[str, float] = {}
        self._retracted_unknown: Dict[str, float] = {}
        # Group-retraction markers, keyed by (sender hash, group id,
        # shared send time), with the time the marker expires (see
        # RETRACTED_RETENTION).  A group retract names a logical
        # message, not one leg's wire id, so a member that has not
        # received its copy yet records the context here; a copy
        # arriving later — live, relayed, or held — still loses to
        # it (see is_group_retracted).  Confirmed markers guard a
        # retraction the node verified — against a stored copy, or
        # against a pinned roster naming the caller; unknown markers
        # guard a retract for a group the node has no roster for.
        # They are separate pools so a flood of unknown-group markers
        # cannot evict a confirmed retraction (see
        # _evict_group_retracted).
        self._group_retracted: Dict[str, float] = {}
        self._group_retracted_unknown: Dict[str, float] = {}
        # Pending group edits, keyed by (sender hash, group id, shared
        # send time) like the group-retraction markers above, with the
        # replacement text, the edit's signed send time, and the time
        # the marker expires (see RETRACTED_RETENTION).  A live edit
        # answered against a copy this node has not seen yet is
        # remembered here instead of forgotten: a copy arriving later
        # — live, relayed, or held — lands already edited, so the old
        # text never reaches the inbox (see record_group_pending_edit).
        # Only the newest edit per message is kept: an older edit
        # never rewinds a newer marker.
        self._group_pending_edits: Dict[str, Dict[str, Any]] = {}
        # Group-poll identities (see record_group_poll_identity): the
        # logical identity — (author, group, shared send time) — of
        # every group poll this node received, so a retired-group close
        # arriving after inbox retention evicted the poll record
        # itself still validates.  Keyed like the group-retraction
        # markers, with the expiry as the value.
        self._group_poll_identities: Dict[str, float] = {}
        # Retired-group poll unvotes (see
        # record_retired_group_poll_unvote): the logical identity —
        # (sender, group, poll target) — of every withdrawal accepted
        # under a retired group id, so a repeat copy with a fresh wire
        # id is acknowledged without appending another record and
        # evicting unrelated inbox history.  Keyed like the
        # group-retraction markers, with the expiry as the value.
        self._retired_group_poll_unvotes: Dict[str, float] = {}
        # Confirmed edits whose local apply is deferred: the delivery
        # was confirmed but the final-sibling check timed out, so the
        # sender's own copies still hold the old text.  The next
        # flush retries the check and applies the edit once no
        # sibling legs remain queued — without resending it.  An edit
        # aborted since (its legs expired, refused, or cancelled) has
        # its record dropped by the abort path, so it never applies
        # here (see add_pending_local_edit).
        self._pending_local_edits: List[Dict[str, Any]] = []
        # Edits whose local apply was aborted: edit id -> expiry.  A
        # fan-out that can no longer complete marks its edit here when
        # its legs go — expired, refused, or cancelled — so a pending
        # record inserted afterwards for the same edit is refused, and
        # a failed apply is never restored for it (see
        # abort_pending_local_edit).  The mark lives for the possible
        # delivery lifetime of the message (RETRACTED_RETENTION), like
        # a retraction marker; an aborted edit's legs are gone by
        # then, so no later delivery can insert for it.
        self._aborted_local_edits: Dict[str, float] = {}
        # Sent-retraction markers, keyed by message id (DM) or by
        # (group id, shared send time) for a group message (see
        # _sent_group_retraction_key).  The owner recorded them when
        # retracting their own sent message; the bridge consults them
        # at load so a retract that ran while `tau serve` was down
        # still drops the console's outbound entry (see
        # record_sent_retraction).  No sender is keyed: a sent marker
        # always names this node's own message.
        self._sent_retracted: Dict[str, float] = {}
        self._sent_group_retracted: Dict[str, float] = {}
        # Retract ids whose fan-out can never complete: a leg of the
        # retract was finally refused, rejected, or expired, so a
        # member still holds the message and the sender's local copies
        # must survive even after the last queued leg delivers (see
        # TauNode._deliver_queued_retract). Keyed by retract id, with
        # the same retention as the sent-retraction markers — long
        # enough to outlive any queued leg of the same retract.
        self._retract_cleanup_blocked: Dict[str, float] = {}
        if self.path is not None and not defer_load:
            self.load()

    @contextmanager
    def _transaction(self, timeout: Optional[float] = None) -> Iterator[None]:
        """Serialise a read-modify-write of the mailbox across processes.

        ``tau serve`` and one-shot commands such as ``tau send`` share the
        same ``mailbox.json``.  Each mutation takes an exclusive ``flock`` on
        a sidecar lock file, reloads the latest on-disk state, and then
        applies its change, so a process never overwrites another's writes.

        With ``timeout`` set, the wait for both the in-process lock and
        the flock is bounded by it (a ``TimeoutError`` is raised once
        the budget is spent), so a stalled holder cannot block a caller
        that has its own deadline.  With no timeout the wait is
        unbounded, as before.
        """
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        if deadline is None:
            self._lock.acquire()
        elif not self._lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            raise TimeoutError("mailbox lock is held by another thread")
        try:
            if self._txn_depth:
                # Nested transaction: the outer one already holds the
                # flock and reloaded state, so just join it.  (A second
                # flock from this process would block on the first.)
                yield
                return
            self._txn_depth = 1
            try:
                if self.path is None or fcntl is None:
                    if self.path is not None:
                        self._apply_document()
                    yield
                    return
                lock_path = self.path.with_name(self.path.name + ".lock")
                lock_path.parent.mkdir(parents=True, exist_ok=True)
                with open(lock_path, "a") as handle:
                    _lock_file(
                        handle,
                        None if deadline is None else max(0.0, deadline - time.monotonic()),
                    )
                    try:
                        self._apply_document()
                        yield
                    finally:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                self._txn_depth = 0
        finally:
            self._lock.release()

    def transaction(self, timeout: Optional[float] = None) -> Iterator[None]:
        """Public handle on the cross-process mailbox lock (see ``_transaction``)."""
        return self._transaction(timeout=timeout)

    # -- persistence -------------------------------------------------------

    def load(self) -> Dict[str, int]:
        """Load the mailbox from disk, dropping duplicate message ids.

        ``mailbox.json`` is a list per collection, so a restored, merged
        or hand-edited file can carry the same message id twice.  The
        in-memory collections are keyed by id and already collapse such
        duplicates, but the file itself never shrank back — every restart
        re-read the stale copies.  Loading now keeps the newest copy of
        each duplicated id (by ``created_at`` / ``stored_at``, later in
        the file winning ties) and, when anything was dropped, rewrites
        the file so the duplicates are gone for good.

        Returns how many duplicate entries were dropped per collection.
        """
        dropped = self._apply_document()
        if not sum(dropped.values()):
            return dropped
        log.info(
            "Found duplicate mailbox entries at %s: %s",
            self.path,
            {k: v for k, v in dropped.items() if v},
        )
        try:
            # Re-read and rewrite under the cross-process lock so a write
            # from another process between our read and write is not lost.
            with self._transaction():
                dropped = self._apply_document()
                if sum(dropped.values()):
                    self._write_deduplicated()
        except OSError as exc:
            # The in-memory state is already deduplicated; a read-only
            # mailbox must still load.
            log.warning("Could not persist mailbox dedupe at %s: %s", self.path, exc)
        return dropped

    def _apply_document(self) -> Dict[str, int]:
        """Read the mailbox file and replace the in-memory state with it."""
        empty: Dict[str, int] = {"outbox": 0, "held": 0, "pending_acks": 0}
        if self.path is None:
            return dict(empty)
        raw = read_json(self.path)
        if raw is None:
            return dict(empty)
        if not isinstance(raw, dict):
            log.warning("Ignoring mailbox at %s: unexpected format", self.path)
            return dict(empty)
        state, dropped, _, _ = self._parse_document(raw)
        with self._lock:
            self._outbox = state["outbox"]
            self._held = state["held"]
            self._seen = state["seen"]
            self._pending_acks = state["pending_acks"]
            self._dropped_held = state["dropped_held"]
            self._retracted = state["retracted"]
            self._retracted_unknown = state["retracted_unknown"]
            self._group_retracted = state["group_retracted"]
            self._group_retracted_unknown = state["group_retracted_unknown"]
            self._sent_retracted = state["sent_retracted"]
            self._sent_group_retracted = state["sent_group_retracted"]
            self._retract_cleanup_blocked = state["retract_cleanup_blocked"]
            self._group_pending_edits = state["group_pending_edits"]
            self._group_poll_identities = state["group_poll_identities"]
            self._retired_group_poll_unvotes = state[
                "retired_group_poll_unvotes"
            ]
            self._pending_local_edits = state["pending_local_edits"]
            self._aborted_local_edits = state["aborted_local_edits"]
            self._sent = state["sent"]
            self._receipts = state["receipts"]
        log.debug(
            "Loaded mailbox from %s: %d outbox, %d held",
            self.path,
            len(self._outbox),
            len(self._held),
        )
        return dropped

    def _write_deduplicated(self) -> None:
        """Rewrite the file minus only the duplicate copies.

        Everything else in the on-disk document (invalid entries, full
        pending-ack lists) is preserved verbatim rather than being
        replaced by the filtered in-memory view.
        """
        raw = read_json(self.path)
        if not isinstance(raw, dict):
            return
        _, dropped, outbox_drop, held_drop = self._parse_document(raw)
        if not sum(dropped.values()):
            return
        cleaned = dict(raw)
        if isinstance(raw.get("outbox"), list):
            cleaned["outbox"] = [
                e for i, e in enumerate(raw["outbox"]) if i not in outbox_drop
            ]
        if isinstance(raw.get("held"), list):
            cleaned["held"] = [
                e for i, e in enumerate(raw["held"]) if i not in held_drop
            ]
        if isinstance(raw.get("pending_acks"), dict):
            cleaned_acks: Dict[str, Any] = {}
            for holder, ids in raw["pending_acks"].items():
                if isinstance(ids, list):
                    seen_ids: Set[str] = set()
                    unique: List[Any] = []
                    for mid in ids:
                        if isinstance(mid, str):
                            if mid in seen_ids:
                                continue
                            seen_ids.add(mid)
                        unique.append(mid)
                    cleaned_acks[holder] = unique
                else:
                    cleaned_acks[holder] = ids
            cleaned["pending_acks"] = cleaned_acks
        atomic_write_json(self.path, cleaned, mode=0o600)
        log.info("Dropped duplicate mailbox entries at %s", self.path)

    def _parse_document(
        self, raw: Dict[str, Any]
    ) -> Tuple[Dict[str, Any], Dict[str, int], Set[int], Set[int]]:
        """Parse a raw mailbox document.

        Returns ``(state, dropped, outbox_drop, held_drop)`` where ``state``
        holds the parsed collections and the two index sets name the list
        positions of duplicate copies in the raw ``outbox`` / ``held`` lists.
        """
        empty: Dict[str, int] = {"outbox": 0, "held": 0, "pending_acks": 0}
        dropped: Dict[str, int] = dict(empty)
        outbox_drop: Set[int] = set()
        held_drop: Set[int] = set()
        outbox: Dict[str, OutboxEntry] = {}
        outbox_index: Dict[str, int] = {}
        entries = raw.get("outbox")
        if isinstance(entries, list):
            for index, entry in enumerate(entries):
                if not isinstance(entry, dict):
                    continue
                try:
                    parsed = OutboxEntry.from_dict(entry)
                except (TypeError, ValueError) as exc:
                    log.debug("Skipping invalid outbox entry: %s", exc)
                    continue
                existing = outbox.get(parsed.id)
                if existing is not None:
                    dropped["outbox"] += 1
                    if parsed.created_at < existing.created_at:
                        outbox_drop.add(index)
                        continue
                    outbox_drop.add(outbox_index[parsed.id])
                outbox[parsed.id] = parsed
                outbox_index[parsed.id] = index

        held: Dict[str, HeldEnvelope] = {}
        held_index: Dict[str, int] = {}
        envelopes = raw.get("held")
        if isinstance(envelopes, list):
            for index, entry in enumerate(envelopes):
                if not isinstance(entry, dict):
                    continue
                try:
                    parsed_held = HeldEnvelope.from_dict(entry)
                except (TypeError, ValueError) as exc:
                    log.debug("Skipping invalid held envelope: %s", exc)
                    continue
                existing_held = held.get(parsed_held.id)
                if existing_held is not None:
                    dropped["held"] += 1
                    if parsed_held.stored_at < existing_held.stored_at:
                        held_drop.add(index)
                        continue
                    held_drop.add(held_index[parsed_held.id])
                held[parsed_held.id] = parsed_held
                held_index[parsed_held.id] = index

        seen: Dict[str, float] = {}
        raw_seen = raw.get("seen")
        if isinstance(raw_seen, dict):
            seen = {
                str(k): float(v)
                for k, v in raw_seen.items()
                if isinstance(v, (int, float))
            }

        acks: Dict[str, List[str]] = {}
        raw_acks = raw.get("pending_acks")
        if isinstance(raw_acks, dict):
            for holder, ids in raw_acks.items():
                if isinstance(ids, list):
                    kept: List[str] = []
                    seen_ids: Set[str] = set()
                    for mid in ids:
                        if not isinstance(mid, str):
                            continue
                        if mid in seen_ids:
                            dropped["pending_acks"] += 1
                            continue
                        seen_ids.add(mid)
                        kept.append(mid)
                    acks[str(holder)] = kept[:100]

        dropped_held: Dict[str, float] = {}
        raw_dropped = raw.get("dropped_held")
        if isinstance(raw_dropped, dict):
            dropped_held = {
                str(k): float(v)
                for k, v in raw_dropped.items()
                if isinstance(v, (int, float))
            }

        retracted = _parse_retraction_markers(raw.get("retracted"))
        retracted_unknown = _parse_retraction_markers(raw.get("retracted_unknown"))
        group_retracted = _parse_retraction_markers(raw.get("group_retracted"))
        group_retracted_unknown = _parse_retraction_markers(
            raw.get("group_retracted_unknown")
        )
        sent_retracted = _parse_retraction_markers(
            raw.get("sent_retracted"), retention=SENT_RETRACTED_RETENTION
        )
        sent_group_retracted = _parse_retraction_markers(
            raw.get("sent_group_retracted"),
            retention=SENT_RETRACTED_RETENTION,
        )
        retract_cleanup_blocked = _parse_retraction_markers(
            raw.get("retract_cleanup_blocked"),
            retention=SENT_RETRACTED_RETENTION,
        )
        group_pending_edits = _parse_pending_edit_markers(
            raw.get("group_pending_edits")
        )
        group_poll_identities = _parse_retraction_markers(
            raw.get("group_poll_identities"),
            retention=GROUP_POLL_IDENTITY_RETENTION,
        )
        retired_group_poll_unvotes = _parse_retraction_markers(
            raw.get("retired_group_poll_unvotes"),
            retention=RETIRED_GROUP_POLL_UNVOTE_RETENTION,
        )
        pending_local_edits = _parse_pending_local_edits(
            raw.get("pending_local_edits")
        )
        aborted_local_edits = _parse_retraction_markers(
            raw.get("aborted_local_edits")
        )

        sent: Dict[str, Dict[str, Any]] = {}
        raw_sent = raw.get("sent")
        if isinstance(raw_sent, dict):
            for message_id, record in raw_sent.items():
                if not isinstance(record, dict):
                    continue
                to_hex = record.get("to")
                sent_at = record.get("sent_at")
                read_at = record.get("read_at")
                delivered_at = record.get("delivered_at")
                text = record.get("text")
                if (
                    not isinstance(message_id, str)
                    or not isinstance(to_hex, str)
                    or len(to_hex) != 32
                    or not isinstance(sent_at, (int, float))
                    or (
                        read_at is not None
                        and not isinstance(read_at, (int, float))
                    )
                    or (
                        delivered_at is not None
                        and not isinstance(delivered_at, (int, float))
                    )
                    or (
                        record.get("edited_at") is not None
                        and not isinstance(record.get("edited_at"), (int, float))
                    )
                    or not isinstance(text, str)
                ):
                    continue
                try:
                    bytes.fromhex(to_hex)
                except ValueError:
                    continue
                parsed = {
                    "to": to_hex.lower(),
                    "sent_at": float(sent_at),
                    "read_at": float(read_at) if read_at is not None else None,
                    "text": text,
                }
                if "delivered_at" in record:
                    # Delivery confirmation must survive a reload: the
                    # queued-to-delivered flip and the sent-messages
                    # display both read it after one. Records written
                    # before it was tracked carry no such key and keep
                    # counting as delivered.
                    parsed["delivered_at"] = (
                        float(delivered_at)
                        if delivered_at is not None
                        else None
                    )
                delivered_via = record.get("delivered_via")
                if delivered_via in ("direct", "lxmf"):
                    # Which transport confirmed the delivery: a copy
                    # delivered over LXMF is stored by the recipient
                    # under an LXMF id, so a retract naming the tau
                    # wire id cannot reach it. Records written before
                    # the route was tracked carry no such key.
                    parsed["delivered_via"] = delivered_via


                if "edited_at" in record:
                    # An edit's timestamp must survive a reload: the
                    # staleness check in update_sent_text compares
                    # against it after the transaction reloads.
                    edited_at = record.get("edited_at")
                    parsed["edited_at"] = (
                        float(edited_at) if edited_at is not None else None
                    )
                sent[message_id] = parsed

        receipts: Dict[str, ReceiptEntry] = {}
        raw_receipts = raw.get("receipts")
        if isinstance(raw_receipts, list):
            for entry in raw_receipts:
                if not isinstance(entry, dict):
                    continue
                try:
                    parsed_receipt = ReceiptEntry.from_dict(entry)
                except (TypeError, ValueError) as exc:
                    log.debug("Skipping invalid receipt entry: %s", exc)
                    continue
                receipts[parsed_receipt.id] = parsed_receipt

        state: Dict[str, Any] = {
            "outbox": outbox,
            "held": held,
            "seen": seen,
            "pending_acks": acks,
            "dropped_held": dropped_held,
            "retracted": retracted,
            "retracted_unknown": retracted_unknown,
            "group_retracted": group_retracted,
            "group_retracted_unknown": group_retracted_unknown,
            "sent_retracted": sent_retracted,
            "sent_group_retracted": sent_group_retracted,
            "retract_cleanup_blocked": retract_cleanup_blocked,
            "group_pending_edits": group_pending_edits,
            "group_poll_identities": group_poll_identities,
            "retired_group_poll_unvotes": retired_group_poll_unvotes,
            "pending_local_edits": pending_local_edits,
            "aborted_local_edits": aborted_local_edits,
            "sent": sent,
            "receipts": receipts,
        }
        return state, dropped, outbox_drop, held_drop

    def save(self) -> bool:
        if self.path is None:
            return False
        with self._lock:
            payload = {
                "version": MAILBOX_VERSION,
                "saved_at": time.time(),
                "outbox": [entry.to_dict() for entry in self._outbox.values()],
                "held": [env.to_dict() for env in self._held.values()],
                "seen": dict(self._seen),
                "sent": {
                    message_id: dict(record)
                    for message_id, record in self._sent.items()
                },
                "receipts": [
                    entry.to_dict() for entry in self._receipts.values()
                ],
                "dropped_held": dict(self._dropped_held),
                "retracted": dict(self._retracted),
                "retracted_unknown": dict(self._retracted_unknown),
                "group_retracted": dict(self._group_retracted),
                "group_retracted_unknown": dict(
                    self._group_retracted_unknown
                ),
                "sent_retracted": dict(self._sent_retracted),
                "sent_group_retracted": dict(self._sent_group_retracted),
                "retract_cleanup_blocked": dict(self._retract_cleanup_blocked),
                "group_pending_edits": {
                    key: dict(marker)
                    for key, marker in self._group_pending_edits.items()
                },
                "group_poll_identities": dict(self._group_poll_identities),
                "retired_group_poll_unvotes": dict(
                    self._retired_group_poll_unvotes
                ),
                "pending_local_edits": [
                    dict(record) for record in self._pending_local_edits
                ],
                "aborted_local_edits": dict(self._aborted_local_edits),
                "pending_acks": {
                    holder: list(ids)
                    for holder, ids in self._pending_acks.items()
                    if ids
                },
            }
        atomic_write_json(self.path, payload, mode=0o600)
        return True

    def counts(self) -> Dict[str, int]:
        with self._lock:
            return {
                "outbox": len(self._outbox),
                "held": len(self._held),
                "seen": len(self._seen),
                "sent": len(self._sent),
                "receipts": len(self._receipts),
                "retracted": len(self._retracted)
                + len(self._retracted_unknown)
                + len(self._group_retracted)
                + len(self._group_retracted_unknown),
                "sent_retracted": len(self._sent_retracted)
                + len(self._sent_group_retracted),
            }

    # -- outbox ------------------------------------------------------------

    def enqueue(
        self,
        *,
        to: bytes,
        text: str,
        to_name: str = "",
        kind: Optional[str] = None,
        ttl: float = DEFAULT_TTL,
        message_id: Optional[str] = None,
        expires_at: Optional[float] = None,
        now: Optional[float] = None,
        group: Optional[Dict[str, Any]] = None,
        in_reply_to: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        beacon: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        send_after: Optional[float] = None,
        sent_at: Optional[float] = None,
        edited_at: Optional[float] = None,
        poll_options: Optional[List[str]] = None,
        poll_multiple: Optional[bool] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        edit: Optional[Dict[str, Any]] = None,
        reaction: Optional[Dict[str, Any]] = None,
        retract: Optional[Dict[str, Any]] = None,
    ) -> OutboxEntry:
        """Queue *text* for delivery to destination *to*.

        ``group`` (``{"id", "name", "creator", "members"}``) marks this entry as one
        leg of a group message, so a retry re-sends the group payload
        instead of a plain direct message.

        ``expires_at`` is a sender-set message expiry (epoch seconds):
        the entry expires at the earlier of the queue TTL and the
        message expiry, so a queued ephemeral message — and any sealed
        copy a holder deposits from it — is dropped at its deadline
        instead of lingering for the full TTL.

        ``sent_at`` is the message's logical send time (epoch seconds):
        the timestamp every copy carries on the wire.  A group fan-out
        passes its shared send time so all legs agree; otherwise the
        enqueue time is the send time.

        ``edited_at`` is the signed send time of the edit that rewrote
        this text (epoch seconds): a group edit re-queueing a leg
        passes its edit time, so the recipient stores it as the
        record's ``edited_at`` and a replayed older edit cannot
        rewind it.

        ``poll_options`` / ``poll_vote`` / ``poll_unvote`` / ``poll_close``
        mark this entry as one of a group or DM poll: a retry re-sends
        the same poll payload instead of plain chat.  At most one may
        be set.  ``poll_multiple`` marks a poll multiple-choice; it
        only rides with ``poll_options``.

        ``edit`` marks this entry as a queued edit (see
        ``OutboxEntry.edit``): a retry re-sends the same pre-signed
        ``/tau/dm/edit`` bytes.  An edit entry carries no poll,
        location, contact, beacon or reply fields, and its kind is forced to
        "edit" however the caller tagged it.

        ``reaction`` marks this entry as a queued reaction (see
        ``OutboxEntry.reaction``): a retry re-sends the same pre-signed
        ``/tau/react`` bytes.  A reaction entry carries no poll,
        location, contact, beacon or reply fields, and its kind is forced to
        "reaction" however the caller tagged it.

        ``retract`` marks this entry as a queued retract (see
        ``OutboxEntry.retract``): a retry re-sends the same pre-signed
        ``/tau/retract`` bytes.  A retract entry carries no poll,
        location, contact, beacon or reply fields, and its kind is forced to
        "retract" however the caller tagged it.
        """
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_unvote, poll_close)
        ) > 1:
            raise MailboxError(
                "an outbox entry can carry only one of poll_options, "
                "poll_vote, poll_unvote, poll_close"
            )
        clean_edit: Optional[Dict[str, Any]] = None
        if edit is not None:
            clean_edit = clean_queued_edit(edit)
            if clean_edit is None:
                raise MailboxError("invalid queued edit")
            if (
                poll_options is not None
                or poll_vote is not None
                or poll_unvote is not None
                or poll_close is not None
                or location is not None
                or contact is not None
                or beacon is not None
                or in_reply_to is not None
            ):
                raise MailboxError(
                    "a queued edit cannot carry poll, location, "
                    "contact, beacon or reply fields"
                )
        clean_reaction: Optional[Dict[str, Any]] = None
        if reaction is not None:
            clean_reaction = clean_queued_reaction(reaction)
            if clean_reaction is None:
                raise MailboxError("invalid queued reaction")
            if (
                poll_options is not None
                or poll_vote is not None
                or poll_unvote is not None
                or poll_close is not None
                or location is not None
                or contact is not None
                or beacon is not None
                or in_reply_to is not None
            ):
                raise MailboxError(
                    "a queued reaction cannot carry poll, location, "
                    "contact, beacon or reply fields"
                )
        clean_retract: Optional[Dict[str, Any]] = None
        if retract is not None:
            clean_retract = clean_queued_retract(retract)
            if clean_retract is None:
                raise MailboxError("invalid queued retract")
            if (
                poll_options is not None
                or poll_vote is not None
                or poll_unvote is not None
                or poll_close is not None
                or location is not None
                or contact is not None
                or beacon is not None
                or in_reply_to is not None
            ):
                raise MailboxError(
                    "a queued retract cannot carry poll, location, "
                    "contact, beacon or reply fields"
                )
        clean_options: Optional[List[str]] = None
        if poll_options is not None:
            clean_options = _clean_group_poll_options_or_none(poll_options)
            if clean_options is None:
                raise MailboxError(
                    "poll options must be a list of short strings"
                )
        if poll_multiple and poll_options is None:
            raise MailboxError(
                "poll_multiple needs poll_options: only a poll can be "
                "multiple-choice"
            )
        clean_vote: Optional[Dict[str, Any]] = None
        if poll_vote is not None:
            try:
                clean_vote = clean_group_poll_vote(poll_vote)
            except ProtocolError as exc:
                raise MailboxError(f"invalid poll vote: {exc}") from exc
        clean_close: Optional[Dict[str, Any]] = None
        if poll_close is not None:
            try:
                clean_close = clean_group_poll_target(poll_close)
            except ProtocolError as exc:
                raise MailboxError(f"invalid poll close: {exc}") from exc
        clean_unvote: Optional[Dict[str, Any]] = None
        if poll_unvote is not None:
            try:
                clean_unvote = clean_group_poll_unvote(poll_unvote)
            except ProtocolError as exc:
                raise MailboxError(f"invalid poll unvote: {exc}") from exc
        if len(to) != _DESTINATION_BYTES:
            raise MailboxError("destination hash must be 16 bytes")
        timestamp = now if now is not None else time.time()
        clean_text = normalize_message(text)
        clean_kind = (
            "edit"
            if clean_edit is not None
            else "reaction"
            if clean_reaction is not None
            else "retract"
            if clean_retract is not None
            else normalize_message_kind(kind)
        )
        entry_id = message_id or generate_message_id()
        group_id: Optional[str] = None
        group_name = ""
        group_creator = ""
        group_members: List[str] = []
        group_roster_attestation: Optional[Dict[str, Any]] = None
        group_renamed_from: Optional[List[str]] = None
        if group is not None:
            candidate_id = group.get("id")
            candidate_creator = group.get("creator")
            candidate_members = group.get("members")
            if not (
                isinstance(candidate_id, str)
                and len(candidate_id) == 32
                and isinstance(candidate_creator, str)
                and len(candidate_creator) == 32
                and isinstance(candidate_members, list)
                and all(
                    isinstance(m, str) and len(m) == 32 for m in candidate_members
                )
            ):
                raise MailboxError(
                    "group context needs an id, a creator and member hashes"
                )
            try:
                bytes.fromhex(candidate_id)
                bytes.fromhex(candidate_creator)
                for member in candidate_members:
                    bytes.fromhex(member)
            except ValueError as exc:
                raise MailboxError("group context has a non-hex hash") from exc
            group_id = candidate_id.lower()
            group_name = sanitize_group_name(group.get("name"))
            group_creator = candidate_creator.lower()
            group_members = [m.lower() for m in candidate_members]
            raw_attestation = group.get("roster_attestation")
            if isinstance(raw_attestation, dict):
                group_roster_attestation = dict(raw_attestation)
            group_renamed_from = _clean_group_renamed_from(
                group.get("renamed_from")
            )
        if expires_at is not None:
            if isinstance(expires_at, bool) or not isinstance(
                expires_at, (int, float)
            ):
                raise MailboxError("expires_at must be a finite number")
            try:
                expires_at = float(expires_at)
            except (OverflowError, ValueError) as exc:
                raise MailboxError("expires_at must be a finite number") from exc
            if not math.isfinite(expires_at):
                raise MailboxError("expires_at must be a finite number")
        reply_to = clean_in_reply_to(in_reply_to)
        cleaned_location = clean_location(location)
        if location is not None and cleaned_location is None:
            raise MailboxError(
                "location must have a latitude -90..90 and a longitude -180..180"
            )
        cleaned_contact = clean_contact(contact)
        if contact is not None and cleaned_contact is None:
            raise MailboxError(
                "contact must have a name and a 32 character hex destination hash"
            )
        cleaned_beacon = clean_beacon(beacon)
        if beacon is not None and cleaned_beacon is None:
            raise MailboxError(
                "beacon must have an id, an expiry and a sequence number"
            )
        send_after_value: Optional[float] = None
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise MailboxError("send_after must be a finite number")
            try:
                send_after_value = float(send_after)
            except (OverflowError, ValueError) as exc:
                raise MailboxError("send_after must be a finite number") from exc
            if not math.isfinite(send_after_value):
                raise MailboxError("send_after must be a finite number")
            if expires_at is not None and send_after_value >= expires_at:
                raise MailboxError(
                    "send_after must be before the message expiry — "
                    "the message would expire before it is sent"
                )
            if send_after_value > timestamp + MAX_MAIL_TTL - 3600.0:
                raise MailboxError(
                    "send_after leaves no delivery window before the mail TTL"
                )
        sent_at_value: Optional[float] = None
        if sent_at is not None:
            if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
                raise MailboxError("sent_at must be a finite number")
            try:
                sent_at_value = float(sent_at)
            except (OverflowError, ValueError) as exc:
                raise MailboxError("sent_at must be a finite number") from exc
            if not math.isfinite(sent_at_value):
                raise MailboxError("sent_at must be a finite number")
        edited_at_value: Optional[float] = None
        if edited_at is not None:
            if isinstance(edited_at, bool) or not isinstance(
                edited_at, (int, float)
            ):
                raise MailboxError("edited_at must be a finite number")
            try:
                edited_at_value = float(edited_at)
            except (OverflowError, ValueError) as exc:
                raise MailboxError("edited_at must be a finite number") from exc
            if not math.isfinite(edited_at_value):
                raise MailboxError("edited_at must be a finite number")
        with self._transaction():
            existing = self._outbox.get(entry_id)
            if existing is not None:
                return existing
            if len(self._outbox) >= MAX_OUTBOX:
                raise MailboxFull(f"outbox is full ({MAX_OUTBOX} messages)")
            entry_expires_at = timestamp + max(
                60.0, min(float(ttl), MAX_MAIL_TTL)
            )
            if send_after_value is not None:
                # A scheduled message must still be in the outbox when
                # its time comes: stretch the entry TTL past the
                # scheduled time, with an hour of slack for the sweep.
                entry_expires_at = max(
                    entry_expires_at,
                    min(send_after_value + 3600.0, timestamp + MAX_MAIL_TTL),
                )
            if expires_at is not None:
                # The message's own expiry still wins: the stretch
                # above must never keep a dead message in the outbox
                # past the deadline the sender set for it.
                entry_expires_at = min(entry_expires_at, expires_at)
            entry = OutboxEntry(
                id=entry_id,
                to=bytes(to),
                text=clean_text,
                created_at=timestamp,
                expires_at=entry_expires_at,
                to_name=sanitize_name(to_name, fallback="")
                if to_name
                else "",
                kind=clean_kind,
                group_id=group_id,
                group_name=group_name,
                group_creator=group_creator,
                group_members=group_members,
                group_roster_attestation=group_roster_attestation,
                group_renamed_from=group_renamed_from,
                message_expires_at=expires_at,
                send_after=send_after_value,
                sent_at=sent_at_value,
                edited_at=edited_at_value,
                in_reply_to=reply_to,
                location=cleaned_location,
                contact=cleaned_contact,
                beacon=cleaned_beacon,
                poll_options=clean_options,
                poll_multiple=True if poll_multiple else None,
                poll_vote=clean_vote,
                poll_unvote=clean_unvote,
                poll_close=clean_close,
                edit=clean_edit,
                reaction=clean_reaction,
                retract=clean_retract,
            )
            self._outbox[entry.id] = entry
            self.save()
            return entry

    def get_outbox(self, message_id: str) -> Optional[OutboxEntry]:
        with self._lock:
            return self._outbox.get(message_id)

    def resolve_outbox(self, ref: str) -> OutboxEntry:
        """Resolve a full message id or a unique prefix to its outbox entry.

        ``tau outbox`` shows only the first 8 characters of each id, so a
        short prefix is the usual way to name a queued message.
        """
        if not isinstance(ref, str) or not ref.strip():
            raise MailboxError("message reference must not be empty")
        value = ref.strip().lower()
        with self._lock:
            if len(value) == 32:
                entry = self._outbox.get(value)
                if entry is None:
                    raise MailboxError(f"unknown queued message: {ref!r}")
                return entry
            matches = [e for e in self._outbox.values() if e.id.startswith(value)]
        if not matches:
            raise MailboxError(f"unknown queued message: {ref!r}")
        if len(matches) > 1:
            raise MailboxError(
                f"{len(matches)} queued messages match prefix {ref!r}"
            )
        return matches[0]

    def outbox_list(
        self, to: Optional[bytes] = None, *, timeout: Optional[float] = None
    ) -> List[OutboxEntry]:
        """Outbox entries, oldest first.

        With ``timeout`` set, the wait for the in-process lock is bounded
        by it (a ``TimeoutError`` is raised once the budget is spent), so
        a caller with its own deadline — a delivery wait, say — is not
        held past it by a stalled lock holder.  With no timeout the wait
        is unbounded, as before.
        """
        if timeout is None:
            with self._lock:
                entries = list(self._outbox.values())
        else:
            acquired = self._lock.acquire(timeout=max(0.0, timeout))
            if not acquired:
                raise TimeoutError("mailbox lock is held by another thread")
            try:
                entries = list(self._outbox.values())
            finally:
                self._lock.release()
        if to is not None:
            entries = [e for e in entries if e.to == to]
        entries.sort(key=lambda e: e.created_at)
        return entries

    def due_outbox(
        self,
        to: Optional[bytes] = None,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> List[OutboxEntry]:
        """Outbox entries whose delivery backoff has elapsed, oldest first."""
        timestamp = now if now is not None else time.time()
        return [
            entry
            for entry in self.outbox_list(to=to, timeout=timeout)
            if entry.is_due(timestamp)
        ]

    def _group_edit_sibling_ids(
        self, edit_id: str, *, exclude: Optional[str] = None
    ) -> List[str]:
        """Ids of still-queued entries carrying the same edit id.

        Group-edit legs share one edit id, so the siblings of a leg
        are the other members' legs for the same edit.  A DM edit has
        no siblings: one peer, one leg.  Callers hold the mailbox
        transaction; this only reads the in-memory outbox.
        """
        return [
            entry.id
            for entry in self._outbox.values()
            if entry.id != exclude and entry.group_edit_id == edit_id
        ]

    def remove_outbox(
        self,
        message_id: str,
        *,
        timeout: Optional[float] = None,
        abort_group_edit: bool = False,
        discard_sent: bool = False,
    ) -> bool:
        """Remove one queued entry; True when it was present.

        With *discard_sent*, the sent record for the same id is
        forgotten in the same save as the removal, so a failed save
        leaves both the leg and its record for a later attempt instead
        of stranding the record with no leg to retry.

        With *abort_group_edit*, removing one leg of a queued group
        edit also removes its sibling legs: the edit can no longer
        complete its fan-out, so the remaining legs must not linger
        until their TTL — and a later delivery must not apply the
        local edit for a partial fan-out.  A delivered leg never
        takes this path (see ``TauNode._remove_queued_version``), so
        a confirmed delivery still leaves the other legs queued.
        """
        with self._transaction(timeout=timeout):
            entry = self._outbox.get(message_id)
            if entry is None:
                return False
            del self._outbox[message_id]
            if discard_sent:
                self._sent.pop(message_id, None)
            siblings: List[str] = []
            edit_id = entry.group_edit_id
            if abort_group_edit and edit_id is not None:
                siblings = self._group_edit_sibling_ids(
                    edit_id, exclude=message_id
                )
                for sibling_id in siblings:
                    del self._outbox[sibling_id]
                # The edit can no longer complete its fan-out: a
                # deferred local apply for it must never land — and a
                # record inserted afterwards for the same edit is
                # refused.
                self.abort_pending_local_edit(edit_id)
            self.save()
            if siblings:
                log.info(
                    "Cancelled %d sibling leg(s) of queued group edit %s "
                    "with %s",
                    len(siblings),
                    edit_id,
                    message_id,
                )
            return True

    def edit_scheduled_outbox(
        self,
        ref: str,
        *,
        text: Optional[str] = None,
        send_after: Optional[float] = None,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> List[OutboxEntry]:
        """Change the text and/or send time of a still-scheduled outbox entry.

        At least one of *text* / *send_after* must be given.  The new text
        gets the same validation as sending (``normalize_message``), so an
        edit cannot queue a message that could never be sent.  A new send
        time must be in the future, within the same 29d23h cap as
        ``tau send --delay`` (the 30d mail TTL less an hour of delivery
        slack), and before the message's own expiry when one is set.

        Only an entry still waiting on its not-before time can be edited:
        a due, retry-queued, or already-attempted entry is refused —
        cancel or retry it instead.  Poll/vote/unvote/close/beacon legs are
        refused too: their payload is not plain text.  A scheduled group
        message fans out to one leg per member, so the edit applies to
        every leg sharing the message's (group_id, wire send time) and
        returns them all — members still receive identical text.  A leg
        already delivered keeps its original text (it left the outbox,
        exactly like a sealed copy of a cancelled message); the edit
        reports how many legs it changed, so the caller can say so.

        The edit is safe to make this late: a still-scheduled entry has
        no sealed relay copy yet (scheduled entries are excluded from
        relay bundles), and the payload is built from the entry at
        delivery time, so the new text is what goes out.  The logical
        send time is left untouched, so reactions and retracts still
        name the message; ``edited_at`` is not set — the recipient never
        saw the original text, so there is nothing to mark as edited.
        """
        if text is None and send_after is None:
            raise MailboxError(
                "nothing to change — pass a new text and/or a new send time"
            )
        at = now if now is not None else time.time()
        clean_text: Optional[str] = None
        if text is not None:
            try:
                clean_text = normalize_message(text)
            except ProtocolError as exc:
                raise MailboxError(str(exc)) from exc
        clean_send_after: Optional[float] = None
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise MailboxError("send time must be a number of epoch seconds")
            clean_send_after = float(send_after)
            if not math.isfinite(clean_send_after):
                raise MailboxError("send time must be a finite number")
            if clean_send_after <= at:
                raise MailboxError("send time must be in the future")
            if clean_send_after - at > MAX_MAIL_TTL - 3600.0:
                raise MailboxError(
                    "send time must be at most 29d23h from now (the 30d "
                    "mail TTL less an hour of delivery slack)"
                )
        with self._transaction(timeout=timeout):
            entry = self.resolve_outbox(ref)
            if not entry.is_scheduled(at):
                raise MailboxError(
                    "that message is no longer scheduled — cancel it or "
                    "retry it instead of editing it"
                )
            if (
                entry.poll_options is not None
                or entry.poll_vote is not None
                or entry.poll_unvote is not None
                or entry.poll_close is not None
                or entry.beacon is not None
            ):
                raise MailboxError(
                    "that queued message is a poll or beacon update, not "
                    "plain text — cancel it instead of editing it"
                )
            if (
                entry.message_expires_at is not None
                and clean_send_after is not None
                and clean_send_after >= entry.message_expires_at
            ):
                raise MailboxError(
                    "send time must be before the message expiry — the "
                    "message would expire before it is sent"
                )
            if entry.group_id is not None:
                sent_at = entry.wire_sent_at
                targets = [
                    other
                    for other in self._outbox.values()
                    if other.group_id == entry.group_id
                    and other.wire_sent_at == sent_at
                ]
            else:
                targets = [entry]
            for target in targets:
                if clean_text is not None:
                    target.text = clean_text
                if clean_send_after is not None:
                    target.send_after = clean_send_after
            self.save()
            return list(targets)

    def record_attempt(
        self,
        message_id: str,
        *,
        error: Optional[str] = None,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> None:
        with self._transaction(timeout=timeout):
            entry = self._outbox.get(message_id)
            if entry is None:
                return
            entry.attempts += 1
            entry.last_attempt_at = now if now is not None else time.time()
            entry.last_error = error[:200] if error else None
            self.save()

    def record_deposit(
        self,
        message_id: str,
        holder_hexhash: str,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> None:
        with self._transaction(timeout=timeout):
            entry = self._outbox.get(message_id)
            if entry is None:
                return
            entry.held_by[holder_hexhash] = (
                now if now is not None else time.time()
            )
            self.save()

    # -- sent messages and read receipts ------------------------------------

    def record_sent(
        self,
        message_id: str,
        *,
        to: bytes,
        text: str,
        sent_at: Optional[float] = None,
    ) -> None:
        """Remember a message this node sent, for read receipts.

        The record is what authorises a later receipt: only a reader
        matching ``to`` can mark this id read.  Re-recording an id
        (a retry) keeps the first send time and any read already
        recorded.
        """
        if len(to) != _DESTINATION_BYTES:
            raise MailboxError("destination hash must be 16 bytes")
        timestamp = sent_at if sent_at is not None else time.time()
        with self._transaction():
            existing = self._sent.get(message_id)
            if existing is not None:
                return
            if len(self._sent) >= MAX_SENT:
                # Messages still queued for delivery keep their record: a
                # receipt for them may arrive long after newer sends.
                evictable = sorted(
                    (
                        kv
                        for kv in self._sent.items()
                        if kv[0] not in self._outbox
                    ),
                    key=lambda kv: kv[1]["sent_at"],
                )
                for key, _ in evictable[: len(self._sent) - MAX_SENT + 1]:
                    del self._sent[key]
            self._sent[message_id] = {
                "to": to.hex(),
                "sent_at": float(timestamp),
                "read_at": None,
                "delivered_at": None,
                "delivered_via": None,
                "text": normalize_message(text),
            }
            self.save()

    def record_delivered(
        self,
        message_id: str,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
        via: Optional[str] = None,
    ) -> None:
        """Mark a sent message as having reached its recipient.

        ``via`` names the transport that confirmed the delivery
        (``"direct"`` or ``"lxmf"``) and is stored on the sent record
        alongside the timestamp, so a later retract can tell whether
        the recipient holds the copy under this node's wire id.
        """
        with self._transaction(timeout=timeout):
            record = self._sent.get(message_id)
            if record is None:
                return
            if record.get("delivered_at") is not None:
                # A second confirmation still matters when it rode
                # LXMF: the recipient now also holds an `lxmf:` copy,
                # so the route must become "lxmf" or a later retract
                # would read the stale "direct" route and miss that
                # copy. "lxmf" is sticky — a direct confirmation
                # never erases it — and the first delivery time
                # stands.
                if (
                    via == "lxmf"
                    and record.get("delivered_via") != "lxmf"
                ):
                    record["delivered_via"] = "lxmf"
                    self.save()
                return
            record["delivered_at"] = now if now is not None else time.time()
            if via is not None:
                record["delivered_via"] = via
            self.save()

    def discard_sent(self, message_id: str) -> None:
        """Forget a sent record whose send was refused or never went out."""
        with self._transaction():
            if self._sent.pop(message_id, None) is not None:
                self.save()

    def update_sent_text(
        self, message_id: str, text: str, *, edited_at: Optional[float] = None
    ) -> None:
        """Replace a sent record's text after an applied edit.

        ``tau messages --sent`` reads its text from the sent record, not
        the inbox, so an edit that only rewrote the inbox copy would
        leave the sender's own history showing the original text.  A
        missing record (pruned since the send) is not an error.  When
        ``edited_at`` is given, an older edit never overwrites a newer
        stored one: two overlapping sends can finish their local writes
        out of order, and the receiver keeps the newer edit.
        """
        with self._transaction():
            record = self._sent.get(message_id)
            if record is None:
                return
            if edited_at is not None:
                stored = record.get("edited_at")
                if (
                    isinstance(stored, (int, float))
                    and float(edited_at) <= float(stored)
                ):
                    return
            previous = dict(record)
            record["text"] = normalize_message(text)
            if edited_at is not None:
                record["edited_at"] = float(edited_at)
            try:
                self.save()
            except Exception:
                # Do not keep an unpersisted edit in memory: a retry must
                # see the old record and be able to apply the edit again.
                record.clear()
                record.update(previous)
                raise

    def sent_record(self, message_id: str) -> Optional[Dict[str, Any]]:
        """A copy of one sent record, or ``None`` when unknown."""
        with self._lock:
            record = self._sent.get(message_id)
            return dict(record) if record is not None else None

    def read_at(self, message_id: str) -> Optional[float]:
        """When *message_id* was read, or ``None`` (unknown, not unread)."""
        with self._lock:
            record = self._sent.get(message_id)
            return record["read_at"] if record is not None else None

    def record_read(
        self, message_id: str, read_at: float, *, reader_hash: str
    ) -> bool:
        """Mark *message_id* read at *read_at*, if *reader_hash* may.

        Returns ``True`` when the record changed.  ``False`` when the
        id was never sent by this node, or the reader is not the
        recorded recipient — a forged receipt for a message the sender
        never sent, or from a peer who is not the recipient, is
        rejected here.  Absence of a receipt stays unknown: a first
        read keeps the earliest time, never a later re-read.
        """
        if not math.isfinite(read_at):
            return False
        with self._transaction():
            record = self._sent.get(message_id)
            if record is None:
                return False
            if record["to"] != reader_hash.lower():
                return False
            previous = record["read_at"]
            if previous is None or read_at < previous:
                record["read_at"] = float(read_at)
                self.save()
                return True
            return False

    def sent_list(self) -> List[Dict[str, Any]]:
        """Sent messages, oldest first, with their read state."""
        with self._lock:
            entries = [
                {"id": message_id, **dict(record)}
                for message_id, record in self._sent.items()
            ]
        entries.sort(key=lambda entry: entry["sent_at"])
        return entries

    def queue_receipt(
        self,
        *,
        to: bytes,
        message_ids: List[str],
        read_at: float,
        now: Optional[float] = None,
    ) -> ReceiptEntry:
        """Queue a signed read receipt for a sender we cannot reach.

        The receipt rides the same store-and-forward machinery as the
        outbox: a direct ``/tau/read`` when the sender is reachable,
        sealed deposits with holders when it is not.
        """
        if len(to) != _DESTINATION_BYTES:
            raise MailboxError("destination hash must be 16 bytes")
        cleaned_ids = []
        for message_id in message_ids:
            if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
                raise MailboxError("invalid receipt message id")
            if message_id not in cleaned_ids:
                cleaned_ids.append(message_id)
        if not cleaned_ids:
            raise MailboxError("read receipt must name at least one message")
        if len(cleaned_ids) > 100:
            raise MailboxError("read receipt names too many messages")
        if not math.isfinite(read_at):
            raise MailboxError("read_at must be a finite number")
        timestamp = now if now is not None else time.time()
        with self._transaction():
            if len(self._receipts) >= MAX_RECEIPTS:
                raise MailboxFull(f"receipt queue is full ({MAX_RECEIPTS} receipts)")
            entry = ReceiptEntry(
                id=generate_message_id(),
                to=bytes(to),
                message_ids=cleaned_ids,
                read_at=float(read_at),
                created_at=timestamp,
                expires_at=timestamp + max(60.0, min(float(DEFAULT_TTL), MAX_MAIL_TTL)),
            )
            self._receipts[entry.id] = entry
            self.save()
            return entry

    def get_receipt_outbox(self, receipt_id: str) -> Optional[ReceiptEntry]:
        with self._lock:
            return self._receipts.get(receipt_id)

    def receipt_outbox_list(
        self, to: Optional[bytes] = None
    ) -> List[ReceiptEntry]:
        with self._lock:
            entries = list(self._receipts.values())
        if to is not None:
            entries = [e for e in entries if e.to == to]
        entries.sort(key=lambda e: e.created_at)
        return entries

    def due_receipts(
        self, to: Optional[bytes] = None, *, now: Optional[float] = None
    ) -> List[ReceiptEntry]:
        """Queued receipts whose delivery backoff has elapsed."""
        timestamp = now if now is not None else time.time()
        return [
            entry
            for entry in self.receipt_outbox_list(to=to)
            if entry.is_due(timestamp)
        ]

    def remove_receipt_outbox(self, receipt_id: str) -> bool:
        with self._transaction():
            if receipt_id not in self._receipts:
                return False
            del self._receipts[receipt_id]
            self.save()
            return True

    def record_receipt_attempt(
        self, receipt_id: str, *, error: Optional[str] = None, now: Optional[float] = None
    ) -> None:
        with self._transaction():
            entry = self._receipts.get(receipt_id)
            if entry is None:
                return
            entry.attempts += 1
            entry.last_attempt_at = now if now is not None else time.time()
            self.save()

    def record_receipt_deposit(
        self, receipt_id: str, holder_hexhash: str, *, now: Optional[float] = None
    ) -> None:
        with self._transaction():
            entry = self._receipts.get(receipt_id)
            if entry is None:
                return
            entry.held_by[holder_hexhash] = (
                now if now is not None else time.time()
            )
            self.save()

    # -- held envelopes ------------------------------------------------------

    def hold(
        self,
        *,
        to: bytes,
        blob: bytes,
        message_id: str,
        expires_at: float,
        now: Optional[float] = None,
        depositor: Optional[bytes] = None,
        trusted: bool = False,
    ) -> bool:
        """Store a sealed envelope for *to*.

        Returns ``True`` when the envelope was newly stored, ``False``
        when an envelope with the same id was already held.

        *depositor* is the destination hash of the peer that asked this
        node to hold the envelope (``None`` for an unidentified link);
        it is recorded on the envelope and keys the per-sender fairness
        quota.  A *trusted* depositor — a long-standing known peer with
        a delivered history — gets the higher quota tier.  When a
        deposit would push its sender over quota, that sender's oldest
        envelopes are shed first, so one sender can crowd out only its
        own mail.  A deposit that cannot fit even on its own is refused
        before anything is shed.
        """
        if len(to) != _DESTINATION_BYTES:
            raise MailboxError("destination hash must be 16 bytes")
        if depositor is not None and len(depositor) != _DESTINATION_BYTES:
            raise MailboxError("depositor hash must be 16 bytes")
        if len(blob) > MAX_MAIL_BLOB_BYTES:
            raise MailboxError("sealed message is too large to hold")
        if not math.isfinite(expires_at):
            raise MailboxError("expiry must be a finite time")
        timestamp = now if now is not None else time.time()
        depositor_hex = depositor.hex() if depositor is not None else ""
        with self._transaction():
            if message_id in self._held:
                return False
            dropped_until = self._dropped_held.get(message_id)
            if dropped_until is not None:
                if dropped_until > timestamp:
                    # The owner dropped this envelope: a sender retrying
                    # its deposit must not resurrect it before it would
                    # have expired anyway.
                    return False
                del self._dropped_held[message_id]
            quota_count = (
                HELD_QUOTA_KNOWN_COUNT if trusted else HELD_QUOTA_UNKNOWN_COUNT
            )
            quota_bytes = (
                HELD_QUOTA_KNOWN_BYTES if trusted else HELD_QUOTA_UNKNOWN_BYTES
            )
            if 1 > quota_count or len(blob) > quota_bytes:
                # A single envelope that cannot fit even on its own is
                # refused before anything is shed: shedding first would
                # destroy the sender's existing mail for a deposit that
                # is rejected anyway.
                raise MailboxFull("mailbox is full for this sender")
            own = sorted(
                (e for e in self._held.values() if e.depositor == depositor_hex),
                key=lambda e: e.stored_at,
            )
            own_count = len(own)
            own_bytes = sum(len(e.blob) for e in own)
            victims: List[HeldEnvelope] = []
            while own and (
                own_count + 1 > quota_count
                or own_bytes + len(blob) > quota_bytes
            ):
                victim = own.pop(0)
                victims.append(victim)
                own_count -= 1
                own_bytes -= len(victim.blob)
            # Plan first, then apply: every refusal happens before any
            # envelope is deleted, so a rejected deposit hides no mail.
            # Both caps net the planned victims: a sender whose own
            # oldest envelopes are shed frees those slots, including
            # slots for this recipient.
            per_recipient = sum(1 for e in self._held.values() if e.to == to)
            freed_for_recipient = sum(1 for v in victims if v.to == to)
            if per_recipient - freed_for_recipient >= MAX_HELD_PER_RECIPIENT:
                raise MailboxFull(
                    f"mailbox is full for this recipient ({MAX_HELD_PER_RECIPIENT})"
                )
            if len(self._held) - len(victims) >= MAX_HELD_TOTAL:
                raise MailboxFull(f"mailbox is full ({MAX_HELD_TOTAL} envelopes)")
            for victim in victims:
                del self._held[victim.id]
            if victims:
                log.info(
                    "Shed %d held envelope(s) from %s to stay within quota",
                    len(victims),
                    depositor_hex or "unknown sender",
                )
            self._held[message_id] = HeldEnvelope(
                id=message_id,
                to=bytes(to),
                blob=bytes(blob),
                stored_at=timestamp,
                expires_at=min(float(expires_at), timestamp + MAX_MAIL_TTL),
                depositor=depositor_hex,
            )
            self.save()
            return True

    def is_held(self, message_id: str, *, to: Optional[bytes] = None) -> bool:
        """Whether a held envelope is still stored, without dropping it.

        The local-held sweep checks this before delivering a copy it
        listed: the owner may have dropped the envelope after the
        listing, and a delivered copy must not be surfaced once it
        is no longer held.  Unlike :meth:`drop_held` this leaves the
        copy in place, so a delivery that fails transiently can keep
        it held for a later sweep.
        """
        with self._lock:
            envelope = self._held.get(message_id)
            if envelope is None:
                return False
            if to is not None and envelope.to != to:
                return False
            return True

    def held_for(self, to: bytes) -> List[HeldEnvelope]:
        with self._lock:
            envelopes = [e for e in self._held.values() if e.to == to]
        envelopes.sort(key=lambda e: e.stored_at)
        return envelopes

    def held_list(self) -> List[HeldEnvelope]:
        """All held envelopes, oldest first."""
        with self._lock:
            envelopes = list(self._held.values())
        envelopes.sort(key=lambda e: e.stored_at)
        return envelopes

    def held_usage(self) -> List[Dict[str, Any]]:
        """Held-mail usage per depositing peer, busiest first.

        Each entry is ``{"sender": <hex hash or "">, "count": n,
        "bytes": b}``; ``sender == ""`` is the shared bucket for
        deposits that arrived over an unidentified link.  Operators use
        it to see quota pressure (``tau outbox held``).
        """
        with self._lock:
            usage: Dict[str, Dict[str, Any]] = {}
            for envelope in self._held.values():
                entry = usage.setdefault(
                    envelope.depositor,
                    {"sender": envelope.depositor, "count": 0, "bytes": 0},
                )
                entry["count"] += 1
                entry["bytes"] += len(envelope.blob)
        return sorted(
            usage.values(),
            key=lambda row: (row["count"], row["bytes"]),
            reverse=True,
        )

    def resolve_held(self, ref: str) -> HeldEnvelope:
        """Resolve a full message id or a unique prefix to its held envelope.

        ``tau outbox held`` shows only the first 8 characters of each id, so a
        short prefix is the usual way to name a held envelope. Matching is
        case-insensitive, and a 32-character reference is tried as an exact
        id first and then as a prefix: a remote sender may store an id in
        any case, and mail-store ids can be up to 64 characters long.
        """
        if not isinstance(ref, str) or not ref.strip():
            raise MailboxError("message reference must not be empty")
        value = ref.strip()
        lowered = value.lower()
        with self._lock:
            if len(value) == 32:
                envelope = self._held.get(value)
                if envelope is not None:
                    return envelope
            matches = [
                e for e in self._held.values() if e.id.lower().startswith(lowered)
            ]
        if not matches:
            raise MailboxError(f"unknown held message: {ref!r}")
        if len(matches) > 1:
            raise MailboxError(
                f"{len(matches)} held messages match prefix {ref!r}"
            )
        return matches[0]

    def drop_held(
        self, message_id: str, *, to: Optional[bytes] = None, tombstone: bool = False
    ) -> bool:
        """Drop a held envelope.

        With ``tombstone=True`` (the owner's explicit drop), the id is
        remembered until the envelope would have expired, so a sender
        retrying its deposit cannot resurrect it; protocol-driven drops
        (fetch acks, local delivery) leave no marker.
        """
        with self._transaction():
            envelope = self._held.get(message_id)
            if envelope is None:
                return False
            if to is not None and envelope.to != to:
                return False
            del self._held[message_id]
            if tombstone:
                self._dropped_held[message_id] = envelope.expires_at
            self.save()
            return True

    # -- dedupe --------------------------------------------------------------

    def is_seen(self, message_id: str) -> bool:
        with self._lock:
            return message_id in self._seen

    def mark_seen(self, message_id: str, *, now: Optional[float] = None) -> None:
        with self._transaction():
            self._seen[message_id] = now if now is not None else time.time()
            if len(self._seen) > MAX_SEEN:
                oldest = sorted(self._seen.items(), key=lambda kv: kv[1])
                for key, _ in oldest[: len(self._seen) - MAX_SEEN]:
                    del self._seen[key]
            self.save()

    # -- retraction markers -------------------------------------------------

    def record_retraction(
        self,
        sender_hash: str,
        message_id: str,
        *,
        confirmed: bool = False,
        now: Optional[float] = None,
    ) -> None:
        """Remember that *sender_hash* retracted *message_id*.

        The marker lives for the possible delivery lifetime of the
        message (RETRACTED_RETENTION), independently of the bounded
        seen-id cache, so a relayed copy arriving after the retract —
        or after the id leaves the seen cache — is still dropped,
        unless the marker is evicted early when the marker cap is
        reached (see :meth:`_evict_retracted`). Recording the same
        retraction again refreshes the marker.

        With ``confirmed=True`` the retract deleted a stored copy, so
        the marker goes in the confirmed pool; otherwise it guards an
        id the node never held.  A confirmed marker is never
        downgraded by a later unconfirmed record for the same message
        (a retried retract), and eviction at the cap spends unknown
        markers first (see :meth:`_evict_retracted`).
        """
        timestamp = now if now is not None else time.time()
        key = _retraction_key(sender_hash, message_id)
        with self._transaction():
            if confirmed:
                self._retracted_unknown.pop(key, None)
                self._retracted[key] = timestamp + RETRACTED_RETENTION
            elif key in self._retracted:
                # Already confirmed (e.g. a retried retract): refresh
                # the confirmed marker, never downgrade it.
                self._retracted[key] = timestamp + RETRACTED_RETENTION
            else:
                self._retracted_unknown[key] = timestamp + RETRACTED_RETENTION
            self._evict_retracted()
            self.save()

    def _evict_retracted(self) -> None:
        """Drop earliest-expiry markers until the pools fit the cap.

        Unknown-ID markers go first: they guard messages the node
        never held, while confirmed markers guard retractions the
        sender saw succeed.  Only when no unknown marker remains does
        a confirmed marker give way.  Call with the transaction held.
        """
        while (
            len(self._retracted) + len(self._retracted_unknown) > MAX_RETRACTED
        ):
            if self._retracted_unknown:
                oldest = min(
                    self._retracted_unknown.items(), key=lambda kv: kv[1]
                )
                del self._retracted_unknown[oldest[0]]
            else:
                oldest = min(self._retracted.items(), key=lambda kv: kv[1])
                del self._retracted[oldest[0]]

    def is_retracted(
        self, sender_hash: str, message_id: str, *, now: Optional[float] = None
    ) -> bool:
        """True while a live retraction marker covers this message.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away; a marker for another sender never matches.
        """
        with self._lock:
            timestamp = now if now is not None else time.time()
            for pool in (self._retracted, self._retracted_unknown):
                until = pool.get(_retraction_key(sender_hash, message_id))
                if until is not None and timestamp < until:
                    return True
            return False

    def record_group_retraction(
        self,
        sender_hash: str,
        group_id: str,
        sent_at: float,
        *,
        confirmed: bool = False,
        now: Optional[float] = None,
    ) -> None:
        """Remember that *sender_hash* retracted a group message.

        The marker is keyed by the logical message — (sender, group,
        shared send time) — because legs carry different wire ids, so
        no per-leg id can guard a copy that has not arrived yet.  It
        lives for the possible delivery lifetime of the message
        (RETRACTED_RETENTION), like a per-message marker, and
        recording the same retraction again refreshes it.

        With ``confirmed=True`` the retract was verified — it deleted
        a stored copy, or a pinned roster named the caller — so the
        marker goes in the confirmed pool; otherwise it guards a
        group the node has no roster for.  A confirmed marker is
        never downgraded by a later unconfirmed record for the same
        message (a retried retract), and eviction at the cap spends
        unknown markers first (see :meth:`_evict_group_retracted`),
        so a flood of unknown-group retracts cannot evict another
        sender's confirmed marker.
        """
        timestamp = now if now is not None else time.time()
        key = _group_retraction_key(sender_hash, group_id, sent_at)
        with self._transaction():
            if confirmed:
                self._group_retracted_unknown.pop(key, None)
                self._group_retracted[key] = timestamp + RETRACTED_RETENTION
            elif key in self._group_retracted:
                # Already confirmed (e.g. a retried retract): refresh
                # the confirmed marker, never downgrade it.
                self._group_retracted[key] = timestamp + RETRACTED_RETENTION
            else:
                self._group_retracted_unknown[key] = (
                    timestamp + RETRACTED_RETENTION
                )
            self._evict_group_retracted()
            self.save()

    def _evict_group_retracted(self) -> None:
        """Drop earliest-expiry group markers until the pools fit the cap.

        Unknown-group markers go first: they guard retracts for
        groups the node has no roster for, while confirmed markers
        guard retractions the node verified.  Only when no unknown
        marker remains does a confirmed marker give way.  Call with
        the transaction held.
        """
        while (
            len(self._group_retracted) + len(self._group_retracted_unknown)
            > MAX_GROUP_RETRACTED
        ):
            if self._group_retracted_unknown:
                oldest = min(
                    self._group_retracted_unknown.items(),
                    key=lambda kv: kv[1],
                )
                del self._group_retracted_unknown[oldest[0]]
            else:
                oldest = min(
                    self._group_retracted.items(), key=lambda kv: kv[1]
                )
                del self._group_retracted[oldest[0]]

    def is_group_retracted(
        self,
        sender_hash: str,
        group_id: str,
        sent_at: float,
        *,
        now: Optional[float] = None,
    ) -> bool:
        """True while a live group-retraction marker covers this message.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away; a marker for another sender, group, or send
        time never matches.  A non-numeric send time cannot match a
        recorded marker.
        """
        with self._lock:
            timestamp = now if now is not None else time.time()
            try:
                key = _group_retraction_key(
                    sender_hash, group_id, float(sent_at)
                )
            except (TypeError, ValueError, OverflowError):
                return False
            for pool in (self._group_retracted, self._group_retracted_unknown):
                until = pool.get(key)
                if until is not None and timestamp < until:
                    return True
            return False

    # -- pending group edits -------------------------------------------

    def record_group_pending_edit(
        self,
        sender_hash: str,
        group_id: str,
        sent_at: float,
        text: str,
        edited_at: float,
        *,
        now: Optional[float] = None,
    ) -> bool:
        """Remember an edit for a group message that has not arrived yet.

        The marker is keyed by the logical message — (sender, group,
        shared send time) — because legs carry different wire ids, so
        no per-leg id can guard a copy that has not arrived yet.  It
        lives for the possible delivery lifetime of the message
        (RETRACTED_RETENTION), like a group-retraction marker, and
        recording a newer edit replaces the marker.  An older edit
        never rewinds a newer one: recording it returns False and
        leaves the marker — including its expiry — untouched, so a
        replayed older edit cannot extend a stale marker either.
        Returns True when the marker was recorded or replaced.
        """
        timestamp = now if now is not None else time.time()
        key = _group_retraction_key(sender_hash, group_id, sent_at)
        with self._transaction():
            current = self._group_pending_edits.get(key)
            if (
                current is not None
                and timestamp < float(current["until"])
                and float(edited_at) <= float(current["edited_at"])
            ):
                return False
            self._group_pending_edits[key] = {
                "text": text,
                "edited_at": float(edited_at),
                "until": timestamp + RETRACTED_RETENTION,
            }
            self._evict_group_pending_edits(sender_hash)
            self.save()
            return True

    def _evict_group_pending_edits(self, sender_hash: str) -> None:
        """Keep the pending-edit pool within its caps, sender-fairly.

        First the sender that just recorded a marker drops its own
        earliest-expiry markers past its per-sender share.  Then the
        global cap is enforced by evicting the earliest-expiry marker
        of whichever sender holds the most markers, so a flood from one
        sender never displaces another sender's live marker.

        Call with the transaction held.
        """
        pool = self._group_pending_edits

        def owner(key: str) -> str:
            return key.partition(":")[0]

        own = [key for key in pool if owner(key) == sender_hash]
        while len(own) > MAX_GROUP_PENDING_EDITS_PER_SENDER:
            oldest = min(own, key=lambda key: pool[key]["until"])
            own.remove(oldest)
            del pool[oldest]
        while len(pool) > MAX_GROUP_PENDING_EDITS:
            counts: Dict[str, int] = {}
            for key in pool:
                counts[owner(key)] = counts.get(owner(key), 0) + 1
            heaviest = max(counts, key=lambda s: counts[s])
            oldest = min(
                (key for key in pool if owner(key) == heaviest),
                key=lambda key: pool[key]["until"],
            )
            del pool[oldest]

    # -- deferred local edit applies ---------------------------------

    def add_pending_local_edit(
        self, record: Dict[str, Any], *, timeout: Optional[float] = None
    ) -> bool:
        """Remember a confirmed edit whose local apply is deferred.

        The delivery was confirmed but the final-sibling check timed
        out, so the sender's own copies still hold the old text.  The
        record (``edit_id``, ``target``, ``text``, ``sent_at``,
        ``peer_hex``) survives restarts: the next flush retries the
        check and applies the edit once no sibling legs remain
        queued, without resending it.  A record for the same edit
        already deferred keeps standing — the first leg's peer is
        enough for the console callback.  An edit aborted since its
        legs went is refused: no record is inserted for it, so a
        cancellation that landed between the timed-out check and this
        insertion cannot resurrect the edit.  Returns True when the
        record was inserted.  With a timeout the wait for the mailbox
        lock is bounded by it.
        """
        with self._transaction(timeout=timeout):
            edit_id = record.get("edit_id")
            if (
                isinstance(edit_id, str)
                and edit_id in self._aborted_local_edits
                and time.time() < self._aborted_local_edits[edit_id]
            ):
                return False
            if any(
                item.get("edit_id") == edit_id
                for item in self._pending_local_edits
            ):
                return False
            self._pending_local_edits.append(
                {
                    "edit_id": str(record["edit_id"]),
                    "target": str(record["target"]),
                    "text": str(record["text"]),
                    "sent_at": float(record["sent_at"]),
                    "peer_hex": str(record["peer_hex"]),
                }
            )
            self.save()
            return True

    def pending_local_edits(self) -> List[Dict[str, Any]]:
        """Copies of the deferred local-edit applies, oldest first."""
        with self._lock:
            return [dict(record) for record in self._pending_local_edits]

    def abort_pending_local_edit(
        self,
        edit_id: str,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> None:
        """Abort a deferred local apply and remember the edit as aborted.

        The fan-out can no longer complete — a leg expired, was
        refused, or was cancelled — so the deferred apply must never
        land: the sender's copies must not show an edit a member
        never received.  The pending record goes, and the edit id is
        marked aborted (see ``_aborted_local_edits``) so a record
        inserted afterwards for the same edit — a delivery whose
        sibling check timed out before the abort landed — is refused
        instead of resurrecting it.  The mark lives for the possible
        delivery lifetime of the message (RETRACTED_RETENTION).  With
        a timeout the wait for the mailbox lock is bounded by it.
        """
        timestamp = now if now is not None else time.time()
        with self._transaction(timeout=timeout):
            before = len(self._pending_local_edits)
            self._pending_local_edits = [
                record
                for record in self._pending_local_edits
                if record.get("edit_id") != edit_id
            ]
            mark = self._aborted_local_edits.get(edit_id)
            changed = len(self._pending_local_edits) != before
            if mark is None or timestamp + RETRACTED_RETENTION > mark:
                self._aborted_local_edits[edit_id] = (
                    timestamp + RETRACTED_RETENTION
                )
                self._evict_aborted_local_edits()
                changed = True
            if changed:
                self.save()

    def is_local_edit_aborted(
        self, edit_id: str, *, now: Optional[float] = None
    ) -> bool:
        """True when *edit_id* is marked aborted and the mark is live.

        Reads the loaded state; callers inside a mailbox transaction
        see the freshly reloaded marks.
        """
        with self._lock:
            until = self._aborted_local_edits.get(edit_id)
            if until is None:
                return False
            timestamp = now if now is not None else time.time()
            return timestamp < until

    def _evict_aborted_local_edits(self) -> None:
        """Drop earliest-expiry aborted-edit marks until the pool fits.

        Call with the transaction held.
        """
        while len(self._aborted_local_edits) > MAX_ABORTED_LOCAL_EDITS:
            oldest = min(
                self._aborted_local_edits,
                key=lambda key: self._aborted_local_edits[key],
            )
            del self._aborted_local_edits[oldest]

    def drop_pending_local_edit(
        self, edit_id: str, *, timeout: Optional[float] = None
    ) -> None:
        """Drop a deferred local apply, e.g. when its edit is aborted.

        An edit whose legs expired, were refused, or were cancelled
        can no longer complete its fan-out, so a deferred apply for
        it must never land: the sender's copies must not show an
        edit a member never received.
        """
        with self._transaction(timeout=timeout):
            before = len(self._pending_local_edits)
            self._pending_local_edits = [
                record
                for record in self._pending_local_edits
                if record.get("edit_id") != edit_id
            ]
            if len(self._pending_local_edits) != before:
                self.save()

    def drop_pending_local_edits_by_text(
        self, text: str, sent_at: float, *, timeout: Optional[float] = None
    ) -> None:
        """Drop deferred local applies matching an edit's text and time.

        For a corrupt leg whose edit id did not survive, the id is
        unknown — but the replacement text and the edit's signed send
        time still identify it.  Two different edits sharing both is
        not a realistic collision (the send time is a float timestamp).
        Each dropped record's edit is marked aborted, so a record
        inserted afterwards for it is refused like any other abort.
        """
        with self._transaction(timeout=timeout):
            doomed = [
                record
                for record in self._pending_local_edits
                if record.get("text") == text
                and record.get("sent_at") == float(sent_at)
            ]
            if not doomed:
                return
            doomed_ids = {
                str(record["edit_id"])
                for record in doomed
                if isinstance(record.get("edit_id"), str)
            }
            self._pending_local_edits = [
                record
                for record in self._pending_local_edits
                if not (
                    record.get("text") == text
                    and record.get("sent_at") == float(sent_at)
                )
            ]
            timestamp = time.time()
            for edit_id in doomed_ids:
                mark = self._aborted_local_edits.get(edit_id)
                if mark is None or timestamp + RETRACTED_RETENTION > mark:
                    self._aborted_local_edits[edit_id] = (
                        timestamp + RETRACTED_RETENTION
                    )
            self._evict_aborted_local_edits()
            self.save()

    def pending_group_edit(
        self,
        sender_hash: str,
        group_id: str,
        sent_at: float,
        *,
        now: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """The pending edit for a group message, if one is live.

        Returns a copy of ``{"text", "edited_at"}`` for the newest edit
        recorded for this logical message, or None when no marker
        covers it.  An expired marker reads as absent even before
        :meth:`prune` sweeps it away; a marker for another sender,
        group, or send time never matches.  A non-numeric send time
        cannot match a recorded marker.
        """
        with self._lock:
            timestamp = now if now is not None else time.time()
            try:
                key = _group_retraction_key(
                    sender_hash, group_id, float(sent_at)
                )
            except (TypeError, ValueError, OverflowError):
                return None
            marker = self._group_pending_edits.get(key)
            if marker is None or timestamp >= float(marker["until"]):
                return None
            return {
                "text": marker["text"],
                "edited_at": float(marker["edited_at"]),
            }

    # -- group-poll identities --------------------------------------------

    def record_group_poll_identity(
        self,
        author_hash: str,
        group_id: str,
        sent_at: float,
        *,
        now: Optional[float] = None,
    ) -> bool:
        """Remember a received group poll's identity past inbox eviction.

        The marker is keyed by the poll's logical identity — (author,
        group, shared send time) — the same triple a retired-group
        close names, so a close arriving after retention evicted the
        poll record itself still validates (see
        :meth:`has_group_poll_identity`).  It lives for the possible
        arrival lifetime of a close for that poll
        (GROUP_POLL_IDENTITY_RETENTION), like a retraction marker.
        Recording the same poll again refreshes its expiry: a
        re-delivered leg means the poll is still in flight, so its
        closes may still arrive.  Returns False when the identity
        cannot be formed (a non-hex author or group, or a non-numeric
        send time).
        """
        if not isinstance(author_hash, str) or not isinstance(group_id, str):
            return False
        try:
            key = _group_retraction_key(
                author_hash.lower(), group_id.lower(), float(sent_at)
            )
        except (TypeError, ValueError, OverflowError):
            return False
        timestamp = now if now is not None else time.time()
        with self._transaction():
            self._group_poll_identities[key] = (
                timestamp + GROUP_POLL_IDENTITY_RETENTION
            )
            self._evict_group_poll_identities(author_hash.lower())
            self.save()
            return True

    def _evict_group_poll_identities(self, author_hash: str) -> None:
        """Keep the poll-identity pool within its caps, author-fairly.

        First the author that just recorded an identity drops its own
        earliest-expiry identities past its per-author share.  Then
        the global cap is enforced by evicting the earliest-expiry
        identity of whichever author holds the most identities, so a
        flood from one author never displaces another author's live
        identity.

        Call with the transaction held.
        """
        pool = self._group_poll_identities

        def owner(key: str) -> str:
            return key.partition(":")[0]

        own = [key for key in pool if owner(key) == author_hash]
        while len(own) > MAX_GROUP_POLL_IDENTITIES_PER_AUTHOR:
            oldest = min(own, key=lambda key: pool[key])
            own.remove(oldest)
            del pool[oldest]
        while len(pool) > MAX_GROUP_POLL_IDENTITIES:
            counts: Dict[str, int] = {}
            for key in pool:
                counts[owner(key)] = counts.get(owner(key), 0) + 1
            heaviest = max(counts, key=lambda s: counts[s])
            oldest = min(
                (key for key in pool if owner(key) == heaviest),
                key=lambda key: pool[key],
            )
            del pool[oldest]

    def has_group_poll_identity(
        self,
        author_hash: str,
        group_id: str,
        sent_at: float,
        *,
        now: Optional[float] = None,
    ) -> bool:
        """True when a live poll-identity marker covers this poll.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away; a marker for another author, group, or send
        time never matches.  A non-numeric send time cannot match a
        recorded marker.
        """
        with self._lock:
            timestamp = now if now is not None else time.time()
            if not isinstance(author_hash, str) or not isinstance(
                group_id, str
            ):
                return False
            try:
                key = _group_retraction_key(
                    author_hash.lower(), group_id.lower(), float(sent_at)
                )
            except (TypeError, ValueError, OverflowError):
                return False
            until = self._group_poll_identities.get(key)
            return until is not None and timestamp < float(until)

    def record_retired_group_poll_unvote(
        self,
        sender_hash: str,
        group_id: str,
        target: Dict[str, Any],
        unvote_sent_at: float,
        unvote_seq: Optional[int] = None,
        *,
        now: Optional[float] = None,
    ) -> bool:
        """Remember a withdrawal accepted under a retired group id.

        The marker is keyed by the withdrawal's logical identity —
        (sender, group, poll target) — plus the leg send time and
        the inbox sequence of the stored copy, so a repeat copy of
        the same withdrawal with a fresh wire id is acknowledged
        without appending another record (see
        :meth:`has_retired_group_poll_unvote`), while a later
        withdrawal after an intervening vote records under its own
        later time and is not mistaken for a repeat.  The sequence
        is the tally's tie-breaker: a vote at the same send time
        but a later sequence is still standing, so the marker must
        carry it to say whether the stored withdrawal outranks that
        vote.  When the target carries the withdrawal attempt's
        operation id (see
        :func:`tau.protocol.clean_group_poll_unvote_op`) it rides
        in the key too, so a replayed copy of that attempt matches
        its marker even after an equal-time revote outranks the
        marker in (send time, sequence) order — while a genuinely
        new withdrawal, with a fresh id, records under its own key.
        It lives for the possible arrival lifetime of a duplicate
        copy (RETIRED_GROUP_POLL_UNVOTE_RETENTION), like a
        retraction marker.  Recording the same withdrawal again
        refreshes its expiry.  Returns False when the identity
        cannot be formed (a non-hex sender or group, a malformed
        target, or a non-numeric withdrawal time).
        """
        key = _retired_group_poll_unvote_key_for(
            sender_hash, group_id, target, unvote_sent_at, unvote_seq
        )
        if key is None:
            return False
        timestamp = now if now is not None else time.time()
        with self._transaction():
            self._retired_group_poll_unvotes[key] = (
                timestamp + RETIRED_GROUP_POLL_UNVOTE_RETENTION
            )
            self._evict_retired_group_poll_unvotes(sender_hash.lower())
            self.save()
            return True

    def _evict_retired_group_poll_unvotes(self, sender_hash: str) -> None:
        """Keep the retired-unvote marker pool within its caps, sender-fairly.

        First the sender that just recorded a marker drops its own
        earliest-expiry markers past its per-sender share.  Then the
        global cap is enforced by evicting the earliest-expiry marker
        of whichever sender holds the most markers, so a flood from
        one sender never displaces another sender's live marker.

        Call with the transaction held.
        """
        pool = self._retired_group_poll_unvotes

        def owner(key: str) -> str:
            return key.partition(":")[0]

        own = [key for key in pool if owner(key) == sender_hash]
        while len(own) > MAX_RETIRED_GROUP_POLL_UNVOTES_PER_SENDER:
            oldest = min(own, key=lambda key: pool[key])
            own.remove(oldest)
            del pool[oldest]
        while len(pool) > MAX_RETIRED_GROUP_POLL_UNVOTES:
            counts: Dict[str, int] = {}
            for key in pool:
                counts[owner(key)] = counts.get(owner(key), 0) + 1
            heaviest = max(counts, key=lambda s: counts[s])
            oldest = min(
                (key for key in pool if owner(key) == heaviest),
                key=lambda key: pool[key],
            )
            del pool[oldest]

    def has_retired_group_poll_unvote(
        self,
        sender_hash: str,
        group_id: str,
        target: Dict[str, Any],
        *,
        latest_vote_sent_at: Optional[float] = None,
        latest_vote_seq: Optional[int] = None,
        now: Optional[float] = None,
    ) -> bool:
        """True when a live unvote marker covers this withdrawal.

        A marker covers the withdrawal when the copy it recorded is
        at least as new as the sender's latest vote for the poll,
        ordered the way the tally orders it — by (send time,
        sequence): a repeat copy with no vote since the stored
        withdrawal is a duplicate, while a withdrawal after an
        intervening vote is not — the marker for the earlier
        withdrawal predates that vote.  A vote at the same send time
        but a later sequence is still standing, so an equal-time
        marker does not cover it.  With no vote on record any live
        marker for the withdrawal counts.  An expired marker reads
        as absent even before :meth:`prune` sweeps it away; a marker
        for another sender, group, or poll target never matches.  A
        malformed target, or a non-numeric vote time, cannot match
        a recorded marker.  A marker recorded without a sequence
        reads as sequence 0, the earliest possible.

        A withdrawal that carries an operation id (see
        :func:`tau.protocol.clean_group_poll_unvote_op`) is also
        covered when a live marker names the same attempt: the id
        survives copies with different wire ids, so a replayed
        copy of that withdrawal is a duplicate independently of
        the vote-order comparison — even when an equal-time revote
        outranks the marker in (send time, sequence) order.  A
        genuinely new withdrawal mints a fresh id and never
        matches the earlier attempt's marker.
        """
        prefix = _retired_group_poll_unvote_prefix(
            sender_hash, group_id, target
        )
        if prefix is None:
            return False
        unvote_op = None
        if isinstance(target, dict):
            unvote_op = clean_group_poll_unvote_op(target.get("op"))
        try:
            vote_at = (
                float(latest_vote_sent_at)
                if latest_vote_sent_at is not None
                else None
            )
            vote_seq = (
                0
                if latest_vote_seq is None
                else latest_vote_seq
            )
            if (
                isinstance(vote_seq, bool)
                or not isinstance(vote_seq, int)
                or vote_seq < 0
            ):
                return False
        except (TypeError, ValueError, OverflowError):
            return False
        with self._lock:
            timestamp = now if now is not None else time.time()
            for key, until in self._retired_group_poll_unvotes.items():
                if not key.startswith(prefix):
                    continue
                if timestamp >= float(until):
                    continue
                try:
                    rest = key[len(prefix):]
                    parts = rest.split(":")
                    unvote_at = float(parts[0])
                    unvote_seq = int(parts[1]) if len(parts) > 1 and parts[1] else 0
                    marker_op = (
                        parts[3]
                        if len(parts) > 3 and parts[2] == "op"
                        else None
                    )
                except (TypeError, ValueError, OverflowError, IndexError):
                    continue
                if (
                    unvote_op is not None
                    and marker_op is not None
                    and marker_op == unvote_op
                ):
                    return True
                if vote_at is None or (unvote_at, unvote_seq) >= (
                    vote_at,
                    vote_seq,
                ):
                    return True
            return False

    # -- sent-retraction markers -------------------------------------------

    def record_sent_retraction(
        self, message_id: str, *, now: Optional[float] = None
    ) -> None:
        """Remember that this node retracted its own sent message.

        The marker is the durable half of a CLI retract: the retract
        deletes the inbox copy and drops the sent record, but the
        console's outbound entry lives in a separate log
        (``messages.json``) that a retract running while ``tau serve``
        is down cannot reach.  The bridge drops an outbound entry
        carrying a live marker when it loads (see
        :meth:`tau.webapi.WebBridge._load_messages`), so the feed
        agrees with the inbox at the next serve start.  It lives for
        SENT_RETRACTED_RETENTION, as long as a sent record, and
        recording the same retraction again refreshes it.
        """
        timestamp = now if now is not None else time.time()
        with self._transaction():
            self._sent_retracted[message_id] = (
                timestamp + SENT_RETRACTED_RETENTION
            )
            self._evict_sent_retracted()
            self.save()

    def is_sent_retracted(
        self, message_id: str, *, now: Optional[float] = None
    ) -> bool:
        """True while a live sent-retraction marker covers this message.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away.
        """
        with self._lock:
            timestamp = now if now is not None else time.time()
            until = self._sent_retracted.get(message_id)
            return until is not None and timestamp < until

    def _evict_sent_retracted(self) -> None:
        """Drop earliest-expiry sent markers until the pool fits the cap.

        Call with the transaction held.
        """
        while len(self._sent_retracted) > MAX_SENT_RETRACTED:
            oldest = min(self._sent_retracted.items(), key=lambda kv: kv[1])
            del self._sent_retracted[oldest[0]]

    def record_sent_group_retraction(
        self, group_id: str, sent_at: float, *, now: Optional[float] = None
    ) -> None:
        """Remember that this node retracted its own sent group message.

        Keyed by the logical message — (group id, shared send time) —
        because legs carry different wire ids, like
        :meth:`record_group_retraction`.  The bridge drops every
        outbound leg carrying a live marker when it loads.  Recording
        the same retraction again refreshes the marker.
        """
        timestamp = now if now is not None else time.time()
        key = _sent_group_retraction_key(group_id, sent_at)
        with self._transaction():
            self._sent_group_retracted[key] = (
                timestamp + SENT_RETRACTED_RETENTION
            )
            self._evict_sent_group_retracted()
            self.save()

    def is_sent_group_retracted(
        self,
        group_id: str,
        sent_at: float,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> bool:
        """True while a live sent group-retraction marker covers this send.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away; a non-numeric send time cannot match a
        recorded marker. With ``timeout`` set, the wait for the
        in-process lock is bounded by it (a ``TimeoutError`` is raised
        once the budget is spent), so a caller with its own deadline
        is not held past it by a stalled lock holder.
        """
        timestamp = now if now is not None else time.time()
        try:
            key = _sent_group_retraction_key(group_id, float(sent_at))
        except (TypeError, ValueError, OverflowError):
            return False
        if timeout is None:
            with self._lock:
                until = self._sent_group_retracted.get(key)
        else:
            acquired = self._lock.acquire(timeout=max(0.0, timeout))
            if not acquired:
                raise TimeoutError("mailbox lock is held by another thread")
            try:
                until = self._sent_group_retracted.get(key)
            finally:
                self._lock.release()
        return until is not None and timestamp < until

    def _evict_sent_group_retracted(self) -> None:
        """Drop earliest-expiry sent group markers until the pool fits.

        Call with the transaction held.
        """
        while len(self._sent_group_retracted) > MAX_SENT_GROUP_RETRACTED:
            oldest = min(
                self._sent_group_retracted.items(), key=lambda kv: kv[1]
            )
            del self._sent_group_retracted[oldest[0]]

    def record_retract_cleanup_blocked(
        self,
        retract_id: str,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> None:
        """Remember that a group retract's fan-out can never complete.

        A leg of the retract was finally refused, rejected, or expired,
        so a member still holds the message: the sender's local copies
        must survive even after the last queued leg delivers (see
        :meth:`tau.node.TauNode._deliver_queued_retract`). Recording the
        same retract again refreshes the marker. With ``timeout`` set,
        the wait for the mailbox lock is bounded by it (a
        ``TimeoutError`` is raised once the budget is spent), so a
        caller with its own deadline — a delivery sweep, say — is not
        held past it by a stalled lock holder.
        """
        with self._transaction(timeout=timeout):
            self._record_retract_cleanup_blocked_locked(
                retract_id, now=now
            )
            self.save()

    def _record_retract_cleanup_blocked_locked(
        self, retract_id: str, *, now: Optional[float] = None
    ) -> None:
        """Record a cleanup block; call with the transaction held.

        The caller saves: this only mutates the in-memory marker pool,
        so a removal in the same transaction (see
        :meth:`tau.node.TauNode._remove_queued_version`) is persisted
        with it atomically.
        """
        timestamp = now if now is not None else time.time()
        self._retract_cleanup_blocked[retract_id] = (
            timestamp + SENT_RETRACTED_RETENTION
        )
        self._evict_retract_cleanup_blocked()

    def is_retract_cleanup_blocked(
        self,
        retract_id: str,
        *,
        now: Optional[float] = None,
        timeout: Optional[float] = None,
    ) -> bool:
        """True while a live cleanup-blocked marker covers this retract.

        An expired marker reads as absent even before :meth:`prune`
        sweeps it away. With ``timeout`` set, the wait for the
        in-process lock is bounded by it (a ``TimeoutError`` is raised
        once the budget is spent), so a caller with its own deadline
        is not held past it by a stalled lock holder; with no timeout
        the wait is unbounded, as before.
        """
        timestamp = now if now is not None else time.time()
        if timeout is None:
            with self._lock:
                until = self._retract_cleanup_blocked.get(retract_id)
        else:
            acquired = self._lock.acquire(timeout=max(0.0, timeout))
            if not acquired:
                raise TimeoutError("mailbox lock is held by another thread")
            try:
                until = self._retract_cleanup_blocked.get(retract_id)
            finally:
                self._lock.release()
        return until is not None and timestamp < until

    def _evict_retract_cleanup_blocked(self) -> None:
        """Drop earliest-expiry cleanup-blocked markers until the pool fits.

        Call with the transaction held. A marker whose retract still
        has a queued leg is never evicted: evicting it would let the
        surviving leg's delivery delete the sender's copies while a
        member still holds the message. The pool can grow past the cap
        while legs are outstanding — at most one marker per queued leg,
        and the outbox itself is capped.
        """
        live = {
            entry.group_retract_id
            for entry in self._outbox.values()
            if entry.group_retract_id is not None
        }
        while len(self._retract_cleanup_blocked) > MAX_RETRACT_CLEANUP_BLOCKED:
            candidates = [
                (retract_id, until)
                for retract_id, until in self._retract_cleanup_blocked.items()
                if retract_id not in live
            ]
            if not candidates:
                break
            oldest = min(candidates, key=lambda kv: kv[1])
            del self._retract_cleanup_blocked[oldest[0]]

    # -- pending fetch acknowledgements --------------------------------------

    def add_pending_acks(self, holder_hexhash: str, message_ids: List[str]) -> None:
        if not message_ids:
            return
        with self._transaction():
            current = self._pending_acks.setdefault(holder_hexhash, [])
            for mid in message_ids:
                if mid not in current:
                    current.append(mid)
            self._pending_acks[holder_hexhash] = current[:100]
            self.save()

    def take_pending_acks(self, holder_hexhash: str) -> List[str]:
        with self._transaction():
            ids = self._pending_acks.pop(holder_hexhash, [])
            if ids:
                self.save()
            return list(ids)

    def pending_ack_holders(self) -> List[str]:
        """Hex destination hashes with mail acknowledgements still owed."""
        with self._lock:
            return [holder for holder, ids in self._pending_acks.items() if ids]

    # -- maintenance -----------------------------------------------------------

    def prune(
        self, *, now: Optional[float] = None, timeout: Optional[float] = None
    ) -> Dict[str, int]:
        """Drop expired outbox entries, held envelopes and stale seen ids.

        With ``timeout`` set, the wait for the mailbox lock is bounded
        by it (see ``_transaction``); with no timeout it is unbounded,
        as before.
        """
        timestamp = now if now is not None else time.time()
        with self._transaction(timeout=timeout):
            dead_outbox = [
                key
                for key, entry in self._outbox.items()
                if entry.expires_at <= timestamp
            ]
            # An expired leg of a queued group edit aborts the whole
            # edit: the remaining legs can no longer complete the
            # fan-out, so they go with it instead of lingering until
            # their TTL — and a later delivery must not apply the
            # local edit for a partial fan-out.
            aborted = 0
            for key in list(dead_outbox):
                entry = self._outbox.get(key)
                if entry is None:
                    continue
                edit_id = entry.group_edit_id
                if edit_id is None:
                    continue
                for sibling_id in self._group_edit_sibling_ids(
                    edit_id, exclude=key
                ):
                    if sibling_id not in dead_outbox:
                        dead_outbox.append(sibling_id)
                        aborted += 1
            if aborted:
                log.info(
                    "Pruned %d sibling leg(s) of expired queued group edits",
                    aborted,
                )
            aborted_edit_ids = {
                entry.group_edit_id
                for key in dead_outbox
                if (entry := self._outbox.get(key)) is not None
                and entry.group_edit_id is not None
            }
            # An expired leg of a queued group retract blocks the
            # fan-out's local cleanup: the member never got the
            # retract, so the sender's copies must survive even after
            # the surviving legs deliver (see
            # TauNode._deliver_queued_retract). The marker is written
            # inline, before the dead legs are deleted below — prune
            # saves at the end, since dead_outbox is non-empty
            # whenever a leg expired.
            for key in dead_outbox:
                entry = self._outbox.get(key)
                if entry is None or entry.kind != "retract":
                    continue
                if getattr(entry, "group_id", None) is None:
                    continue
                # The retract id survives a corrupt payload as a hint
                # (see OutboxEntry.group_retract_id), so a damaged leg
                # still blocks the cleanup its fan-out can never finish.
                retract_id = entry.group_retract_id
                if not retract_id:
                    continue
                self._retract_cleanup_blocked[retract_id] = (
                    timestamp + SENT_RETRACTED_RETENTION
                )
            self._evict_retract_cleanup_blocked()
            for key in dead_outbox:
                del self._outbox[key]
            # An expired leg aborts its edit: a deferred local apply
            # for it must never land — and a record inserted
            # afterwards for the same edit is refused.
            for edit_id in aborted_edit_ids:
                self.abort_pending_local_edit(edit_id)
            dead_held = [
                key
                for key, env in self._held.items()
                if env.expires_at <= timestamp
            ]
            for key in dead_held:
                del self._held[key]
            dead_seen = [
                key
                for key, seen_at in self._seen.items()
                if timestamp - seen_at > SEEN_RETENTION
            ]
            for key in dead_seen:
                del self._seen[key]
            dead_sent = [
                key
                for key, record in self._sent.items()
                if timestamp - record["sent_at"] > SENT_RETENTION
            ]
            for key in dead_sent:
                del self._sent[key]
            dead_receipts = [
                key
                for key, entry in self._receipts.items()
                if entry.expires_at <= timestamp
            ]
            for key in dead_receipts:
                del self._receipts[key]
            dead_dropped = [
                key
                for key, until in self._dropped_held.items()
                if until <= timestamp
            ]
            for key in dead_dropped:
                del self._dropped_held[key]
            dead_retracted = [
                key
                for key, until in self._retracted.items()
                if until <= timestamp
            ]
            for key in dead_retracted:
                del self._retracted[key]
            dead_retracted_unknown = [
                key
                for key, until in self._retracted_unknown.items()
                if until <= timestamp
            ]
            for key in dead_retracted_unknown:
                del self._retracted_unknown[key]
            dead_group_retracted = [
                key
                for key, until in self._group_retracted.items()
                if until <= timestamp
            ]
            for key in dead_group_retracted:
                del self._group_retracted[key]
            dead_group_retracted_unknown = [
                key
                for key, until in self._group_retracted_unknown.items()
                if until <= timestamp
            ]
            for key in dead_group_retracted_unknown:
                del self._group_retracted_unknown[key]
            dead_sent_retracted = [
                key
                for key, until in self._sent_retracted.items()
                if until <= timestamp
            ]
            for key in dead_sent_retracted:
                del self._sent_retracted[key]
            dead_sent_group_retracted = [
                key
                for key, until in self._sent_group_retracted.items()
                if until <= timestamp
            ]
            for key in dead_sent_group_retracted:
                del self._sent_group_retracted[key]
            dead_group_pending_edits = [
                key
                for key, marker in self._group_pending_edits.items()
                if marker["until"] <= timestamp
            ]
            for key in dead_group_pending_edits:
                del self._group_pending_edits[key]
            dead_group_poll_identities = [
                key
                for key, until in self._group_poll_identities.items()
                if until <= timestamp
            ]
            for key in dead_group_poll_identities:
                del self._group_poll_identities[key]
            dead_retired_group_poll_unvotes = [
                key
                for key, until in self._retired_group_poll_unvotes.items()
                if until <= timestamp
            ]
            for key in dead_retired_group_poll_unvotes:
                del self._retired_group_poll_unvotes[key]
            dead_aborted_local_edits = [
                key
                for key, until in self._aborted_local_edits.items()
                if until <= timestamp
            ]
            for key in dead_aborted_local_edits:
                del self._aborted_local_edits[key]
            dead_retract_cleanup_blocked = [
                key
                for key, until in self._retract_cleanup_blocked.items()
                if until <= timestamp
            ]
            for key in dead_retract_cleanup_blocked:
                del self._retract_cleanup_blocked[key]
            if (
                dead_outbox
                or dead_held
                or dead_seen
                or dead_sent
                or dead_receipts
                or dead_dropped
                or dead_retracted
                or dead_retracted_unknown
                or dead_group_retracted
                or dead_group_retracted_unknown
                or dead_sent_retracted
                or dead_sent_group_retracted
                or dead_group_pending_edits
                or dead_group_poll_identities
                or dead_retired_group_poll_unvotes
                or dead_aborted_local_edits
                or dead_retract_cleanup_blocked
            ):
                self.save()
            return {
                "outbox": len(dead_outbox),
                "held": len(dead_held),
                "seen": len(dead_seen),
                "sent": len(dead_sent),
                "receipts": len(dead_receipts),
                "dropped_held": len(dead_dropped),
                "retracted": len(dead_retracted)
                + len(dead_retracted_unknown)
                + len(dead_group_retracted)
                + len(dead_group_retracted_unknown),
                "sent_retracted": len(dead_sent_retracted)
                + len(dead_sent_group_retracted),
            }


# -- sealed envelopes --------------------------------------------------------


def seal_message(
    sender_identity: RNS.Identity,
    *,
    sender_name: str,
    recipient_public_key: bytes,
    message_id: str,
    text: str,
    sent_at: float,
    group: Optional[Dict[str, Any]] = None,
    expires_at: Optional[float] = None,
    in_reply_to: Optional[Dict[str, Any]] = None,
    location: Optional[Dict[str, Any]] = None,
    contact: Optional[Dict[str, Any]] = None,
    beacon: Optional[Dict[str, Any]] = None,
    kind: Optional[str] = None,
    edited_at: Optional[float] = None,
    reaction: Optional[Dict[str, Any]] = None,
    retract: Optional[Dict[str, Any]] = None,
    poll_options: Optional[List[str]] = None,
    poll_multiple: Optional[bool] = None,
    poll_vote: Optional[Dict[str, Any]] = None,
    poll_unvote: Optional[Dict[str, Any]] = None,
    poll_close: Optional[Dict[str, Any]] = None,
) -> bytes:
    """Encrypt *text* to a recipient and sign it as the sender.

    The plaintext envelope carries the sender's public key and a signature
    over every other field, so the recipient can authenticate the message
    without trusting whichever peer happened to hold it.  ``group``
    (``{"id", "name", "creator", "members"}``, plus ``"renamed_from"``
    when the group was renamed) marks the envelope as one leg of a group
    message; it is covered by the same signature.
    without trusting whichever peer happened to hold it.  ``expires_at``
    (when given) travels inside that signed envelope, so a holder cannot
    extend a disappearing message's deadline.
    ``edited_at`` (when given) is the signed send time of the edit
    that rewrote this text; it travels inside the same signed
    envelope, so a relayed copy initializes the recipient's edit
    ordering state exactly like a direct one.  ``beacon`` (when
    given) marks the message as one update of a live beacon; it
    travels inside the same signed envelope, so a relayed copy still
    recognises the update as live — and a beacon without a pin is
    rejected, like a direct one.
    ``contact`` (when given) is a shared contact card — the peer's
    name and destination hash — travelling inside the same signed
    envelope, so a relayed copy still renders as a card exactly
    like a direct one; a malformed card is refused to seal, like a
    malformed pin.
    ``poll_options`` / ``poll_vote`` / ``poll_unvote`` / ``poll_close``
    (at most one) mark the envelope as a poll, a vote, an unvote, or
    a close; they travel inside the same signed envelope, so a relayed
    vote still counts exactly like a direct one — without them a
    member's queued vote to an announcements-only group arrives as a
    plain post and the recipient drops it.  ``poll_multiple`` marks a
    poll multiple-choice; it only rides with ``poll_options``.
    ``reaction`` (``{\"token\", \"reaction_id\"}``) marks the envelope
    as a reaction leg of the message named by ``message_id``: the
    token, the signed reaction id and the signed send time (``sent_at``)
    travel inside the same signed envelope, so a relayed reaction
    still applies exactly like a direct one — the recipient keys
    dedupe and ordering on the reaction id and send time, and the
    envelope's own signature proves who reacted.
    ``retract`` (``{\"retract_id\"}``) marks the envelope as a retract
    leg of the message named by ``message_id``: the signed retract id
    and the signed send time (``sent_at``) travel inside the same
    signed envelope, so a relayed retract still applies exactly like
    a direct one — the recipient keys dedupe on the retract id, and
    the envelope's own signature proves who retracted.  A group
    retract also carries ``target_author`` / ``target_sent_at``: the
    recipient resolves its own leg copy from that context, since the
    target id alone only matches the author's sent record.
    """
    if len(recipient_public_key) != _PUBLIC_KEY_BYTES:
        raise MailboxError("recipient public key must be 64 bytes")
    sender_hash = tau_destination_hash(sender_identity)
    inner: Dict[str, Any] = {
        "type": "sealed_message",
        "v": 1,
        "id": message_id,
        "from": sender_hash.hex(),
        "from_name": sanitize_name(sender_name),
        "from_key": sender_identity.get_public_key().hex(),
        "text": normalize_message(text),
        "kind": normalize_message_kind(kind),
        "sent_at": float(sent_at),
    }
    if group is not None:
        group_id = group.get("id")
        group_creator = group.get("creator")
        group_members = group.get("members")
        if not (
            isinstance(group_id, str)
            and len(group_id) == 32
            and isinstance(group_creator, str)
            and len(group_creator) == 32
            and isinstance(group_members, list)
            and all(isinstance(m, str) and len(m) == 32 for m in group_members)
        ):
            raise MailboxError(
                "group context needs an id, a creator and member hashes"
            )
        try:
            bytes.fromhex(group_id)
            bytes.fromhex(group_creator)
            for member in group_members:
                bytes.fromhex(member)
        except ValueError as exc:
            raise MailboxError("group context has a non-hex hash") from exc
        sealed_group = {
            "id": group_id.lower(),
            "name": sanitize_group_name(group.get("name")),
            "creator": group_creator.lower(),
            "members": [m.lower() for m in group_members],
        }
        lineage = group.get("renamed_from")
        if lineage:
            if not isinstance(lineage, list) or any(
                not isinstance(entry, str) or len(entry) != 32
                for entry in lineage
            ):
                raise MailboxError(
                    "group context renamed_from must be a list of group ids"
                )
            try:
                for entry in lineage:
                    bytes.fromhex(entry)
            except ValueError as exc:
                raise MailboxError(
                    "group context renamed_from has a non-hex hash"
                ) from exc
            cleaned = list(dict.fromkeys(e.lower() for e in lineage))
            if len(cleaned) != len(lineage):
                raise MailboxError("group context renamed_from repeats a group id")
            sealed_group["renamed_from"] = cleaned
        inner["group"] = sealed_group
        # The roster attestation rides inside the signed envelope, so
        # a relayed leg of a secret group verifies exactly like a
        # direct one.  A present attestation must verify and match the
        # sealed group, or the message is refused to seal.
        raw_attestation = group.get("roster_attestation")
        if raw_attestation is not None:
            attestation = verify_roster_attestation(raw_attestation)
            if attestation is None or not roster_attestation_matches(
                attestation,
                group_id=sealed_group["id"],
                name=sealed_group["name"],
                creator=sealed_group["creator"],
                members=sealed_group["members"],
            ):
                raise MailboxError(
                    "roster attestation does not verify for this group"
                )
            inner["group"]["roster_attestation"] = attestation
        # The topic is covered by the signature.  Present "" is an
        # explicit clear; absent means the sender predates topics.
        group_topic = group.get("topic")
        if isinstance(group_topic, str):
            inner["group"]["topic"] = clean_group_topic(group_topic)
            topic_at = group.get("topic_sent_at")
            if isinstance(topic_at, bool) or not isinstance(
                topic_at, (int, float)
            ):
                topic_at = None
            else:
                try:
                    topic_at = float(topic_at)
                except OverflowError:
                    topic_at = None
                if topic_at is not None and not math.isfinite(topic_at):
                    topic_at = None
            if topic_at is not None:
                inner["group"]["topic_sent_at"] = topic_at
        # The announcements setting is covered by the signature too.
        # Present True/False is authoritative; absent means the sender
        # predates announcements-only groups.  The stamp always rides
        # with the flag — 0.0 when the group was never toggled, older
        # than any real change, so a later toggle still wins (see
        # GroupStore.record and encode_group_message).
        group_announcements = group.get("announcements_only")
        if isinstance(group_announcements, bool):
            inner["group"]["announcements_only"] = group_announcements
            ann_at = group.get("announcements_sent_at")
            if isinstance(ann_at, bool) or not isinstance(
                ann_at, (int, float)
            ):
                ann_at = None
            else:
                try:
                    ann_at = float(ann_at)
                except OverflowError:
                    ann_at = None
                if ann_at is not None and not math.isfinite(ann_at):
                    ann_at = None
            inner["group"]["announcements_sent_at"] = (
                ann_at if ann_at is not None else 0.0
            )
    if expires_at is not None:
        if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
            raise MailboxError("expires_at must be a finite number")
        try:
            expires_at = float(expires_at)
        except (OverflowError, ValueError) as exc:
            raise MailboxError("expires_at must be a finite number") from exc
        if not math.isfinite(expires_at):
            raise MailboxError("expires_at must be a finite number")
        inner["expires_at"] = expires_at
    if edited_at is not None:
        if isinstance(edited_at, bool) or not isinstance(edited_at, (int, float)):
            raise MailboxError("edited_at must be a finite number")
        try:
            edited_at_value = float(edited_at)
        except (OverflowError, ValueError) as exc:
            raise MailboxError("edited_at must be a finite number") from exc
        if not math.isfinite(edited_at_value):
            raise MailboxError("edited_at must be a finite number")
        inner["edited_at"] = edited_at_value
    if reaction is not None:
        if not isinstance(reaction, dict):
            raise MailboxError("reaction must be a dict")
        reaction_id = reaction.get("reaction_id")
        if (
            not isinstance(reaction_id, str)
            or not reaction_id
            or len(reaction_id) > 64
        ):
            raise MailboxError(
                "reaction id must be a 1-64 character string"
            )
        if "token" not in reaction or not isinstance(reaction["token"], str):
            # An absent token must not become an empty-token clear:
            # clean_reaction turns None into "" (a retraction), so a
            # reaction dict without a token would seal as a leg that
            # clears the sender's reaction.  An explicit "" stays a
            # valid clear — it is a string, so it passes this check.
            raise MailboxError("reaction token must be a string")
        try:
            token = clean_reaction(reaction["token"])
        except ProtocolError as exc:
            raise MailboxError(f"invalid reaction token: {exc}") from exc
        inner["reaction"] = {"token": token, "reaction_id": reaction_id}
    if retract is not None:
        if not isinstance(retract, dict):
            raise MailboxError("retract must be a dict")
        retract_id = retract.get("retract_id")
        if (
            not isinstance(retract_id, str)
            or not retract_id
            or len(retract_id) > 64
        ):
            raise MailboxError(
                "retract id must be a 1-64 character string"
            )
        sealed_retract: Dict[str, Any] = {"retract_id": retract_id}
        # The group context names the retracted copy: group legs carry
        # a different wire id per member, so the target id alone only
        # matches the author's sent record — the recipient resolves its
        # own copy from the author and shared send time instead.
        target_author = retract.get("target_author")
        if target_author is not None:
            if (
                not isinstance(target_author, str)
                or len(target_author) != 32
                or not _is_hex(target_author)
            ):
                raise MailboxError(
                    "retract target author must be a 32-hex hash"
                )
            sealed_retract["target_author"] = target_author.lower()
        target_sent_at = retract.get("target_sent_at")
        if target_sent_at is not None:
            if isinstance(target_sent_at, bool) or not isinstance(
                target_sent_at, (int, float)
            ):
                raise MailboxError(
                    "retract target send time must be a number"
                )
            try:
                target_sent_at = float(target_sent_at)
            except (OverflowError, ValueError) as exc:
                raise MailboxError(
                    "retract target send time must be a number"
                ) from exc
            if not math.isfinite(target_sent_at):
                raise MailboxError(
                    "retract target send time must be finite"
                )
            sealed_retract["target_sent_at"] = target_sent_at
        inner["retract"] = sealed_retract
    reply_to = clean_in_reply_to(in_reply_to)
    if reply_to is not None:
        inner["in_reply_to"] = reply_to
    cleaned_location = clean_location(location)
    if location is not None and cleaned_location is None:
        raise MailboxError(
            "location must have a latitude -90..90 and a longitude -180..180"
        )
    if cleaned_location is not None:
        inner["location"] = cleaned_location
    cleaned_contact = clean_contact(contact)
    if contact is not None and cleaned_contact is None:
        raise MailboxError(
            "contact must have a name and a 32 character hex "
            "destination hash"
        )
    if cleaned_contact is not None:
        inner["contact"] = cleaned_contact
    cleaned_beacon = clean_beacon(beacon)
    if beacon is not None and cleaned_beacon is None:
        raise MailboxError(
            "beacon must have an id, an expiry and a sequence number"
        )
    if cleaned_beacon is not None:
        if cleaned_location is None:
            raise MailboxError("a beacon update must carry a location pin")
        inner["beacon"] = cleaned_beacon
    # At most one poll field may ride: a message carrying more than
    # one is contradictory, so all of them are dropped and the
    # envelope reads as plain chat — the same rule the direct path
    # applies (see parse_group_message).
    cleaned_options = _clean_group_poll_options_or_none(poll_options)
    cleaned_vote = _clean_group_poll_vote_or_none(poll_vote)
    cleaned_unvote = _clean_group_poll_unvote_or_none(poll_unvote)
    cleaned_close = _clean_group_poll_target_or_none(poll_close)
    if sum(
        field is not None
        for field in (cleaned_options, cleaned_vote, cleaned_unvote, cleaned_close)
    ) > 1:
        cleaned_options = cleaned_vote = cleaned_unvote = cleaned_close = None
    if cleaned_options is not None:
        inner["poll_options"] = cleaned_options
    if cleaned_options is not None and poll_multiple:
        inner["poll_multiple"] = True
    if cleaned_vote is not None:
        inner["poll_vote"] = cleaned_vote
    if cleaned_unvote is not None:
        inner["poll_unvote"] = cleaned_unvote
    if cleaned_close is not None:
        inner["poll_close"] = cleaned_close
    canonical = encode(inner)
    signature = sender_identity.sign(canonical)
    if signature is None:  # pragma: no cover - identity without private keys
        raise MailboxError("sender identity cannot sign")
    inner["sig"] = base64.b64encode(signature).decode("ascii")
    plaintext = encode(inner, max_bytes=MAX_MAIL_BLOB_BYTES)

    recipient = RNS.Identity(create_keys=False)
    if not load_public_key(recipient, recipient_public_key):
        raise MailboxError("could not load recipient public key")
    blob = recipient.encrypt(plaintext)
    if not blob:
        raise MailboxError("could not encrypt sealed message")
    if len(blob) > MAX_MAIL_BLOB_BYTES:
        raise MailboxError("sealed message is too large to store or forward")
    return blob


def open_message(recipient_identity: RNS.Identity, blob: bytes) -> Dict[str, Any]:
    """Decrypt and authenticate a sealed message addressed to this node."""
    kind, message = open_sealed_envelope(recipient_identity, blob)
    if kind != "sealed_message":
        raise MailboxError("unexpected sealed payload type")
    return message


def seal_receipt(
    sender_identity: RNS.Identity,
    *,
    sender_name: str,
    recipient_public_key: bytes,
    receipt_id: str,
    message_ids: List[str],
    read_at: float,
) -> bytes:
    """Encrypt a signed read receipt to the original sender.

    Same envelope shape as :func:`seal_message` — the plaintext
    carries the reader's public key and a signature over every other
    field — but the payload names message ids instead of carrying
    text.  A holder can neither read nor forge what it carries; the
    recipient verifies the signature and then checks each id against
    the messages it actually sent (see ``Mailbox.record_read``).
    """
    if len(recipient_public_key) != _PUBLIC_KEY_BYTES:
        raise MailboxError("recipient public key must be 64 bytes")
    cleaned_ids = []
    for message_id in message_ids:
        if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
            raise MailboxError("sealed receipt has an invalid message id")
        if message_id not in cleaned_ids:
            cleaned_ids.append(message_id)
    if not cleaned_ids:
        raise MailboxError("sealed receipt must name at least one message")
    if not math.isfinite(read_at):
        raise MailboxError("sealed receipt read_at must be a finite number")
    sender_hash = tau_destination_hash(sender_identity)
    inner: Dict[str, Any] = {
        "type": "sealed_receipt",
        "v": 1,
        "id": receipt_id,
        "from": sender_hash.hex(),
        "from_name": sanitize_name(sender_name),
        "from_key": sender_identity.get_public_key().hex(),
        "ids": cleaned_ids,
        "read_at": float(read_at),
    }
    canonical = encode(inner)
    signature = sender_identity.sign(canonical)
    if signature is None:  # pragma: no cover - identity without private keys
        raise MailboxError("sender identity cannot sign")
    inner["sig"] = base64.b64encode(signature).decode("ascii")
    plaintext = encode(inner, max_bytes=MAX_MAIL_BLOB_BYTES)

    recipient = RNS.Identity(create_keys=False)
    if not load_public_key(recipient, recipient_public_key):
        raise MailboxError("could not load recipient public key")
    blob = recipient.encrypt(plaintext)
    if not blob:
        raise MailboxError("could not encrypt sealed receipt")
    if len(blob) > MAX_MAIL_BLOB_BYTES:
        raise MailboxError("sealed receipt is too large to store or forward")
    return blob


def open_receipt(recipient_identity: RNS.Identity, blob: bytes) -> Dict[str, Any]:
    """Decrypt and authenticate a sealed read receipt addressed to this node."""
    kind, receipt = open_sealed_envelope(recipient_identity, blob)
    if kind != "sealed_receipt":
        raise MailboxError("unexpected sealed payload type")
    return receipt


def open_sealed_envelope(
    recipient_identity: RNS.Identity, blob: bytes
) -> Tuple[str, Dict[str, Any]]:
    """Decrypt and authenticate any sealed envelope addressed to this node.

    Returns ``(kind, payload)`` where kind is ``"sealed_message"`` or
    ``"sealed_receipt"`` and the payload is the validated dict that
    :func:`open_message` / :func:`open_receipt` return.  An envelope
    of any other type raises :class:`MailboxError`.
    """
    payload = _open_sealed(recipient_identity, blob)
    kind = payload.get("type")
    if kind == "sealed_message":
        return kind, _validated_sealed_message(payload)
    if kind == "sealed_receipt":
        return kind, _validated_sealed_receipt(payload)
    raise MailboxError("unexpected sealed payload type")


def _open_sealed(recipient_identity: RNS.Identity, blob: bytes) -> Dict[str, Any]:
    """Decrypt a sealed envelope and verify its signature.

    Shared by sealed messages and sealed receipts: the plaintext
    carries the sender's public key and a signature over every other
    field, so the recipient can authenticate the payload without
    trusting whichever peer happened to hold it.
    """
    try:
        plaintext = recipient_identity.decrypt(bytes(blob))
    except Exception as exc:
        raise MailboxError(f"could not decrypt sealed message: {exc}") from exc
    if not plaintext:
        raise MailboxError("sealed message was not addressed to this identity")
    try:
        payload = decode(plaintext, max_bytes=MAX_MAIL_BLOB_BYTES)
    except ProtocolError as exc:
        raise MailboxError(f"invalid sealed message: {exc}") from exc

    signature_text = payload.get("sig")
    if not isinstance(signature_text, str):
        raise MailboxError("sealed message is missing its signature")
    try:
        signature = base64.b64decode(signature_text, validate=True)
    except ValueError as exc:
        raise MailboxError("sealed message signature is not valid base64") from exc

    from_key = payload.get("from_key")
    if not isinstance(from_key, str):
        raise MailboxError("sealed message is missing its sender key")
    try:
        sender_key = bytes.fromhex(from_key)
    except ValueError as exc:
        raise MailboxError("sealed message sender key is not hex") from exc
    if len(sender_key) != _PUBLIC_KEY_BYTES:
        raise MailboxError("sealed message sender key has the wrong length")

    sender = RNS.Identity(create_keys=False)
    if not load_public_key(sender, sender_key):
        raise MailboxError("could not load the sender public key")
    claimed_from = payload.get("from")
    if (
        not isinstance(claimed_from, str)
        or tau_destination_hash(sender).hex() != claimed_from.lower()
    ):
        raise MailboxError("sender key does not match the claimed sender")

    unsigned = {k: v for k, v in payload.items() if k != "sig"}
    try:
        verified = sender.validate(signature, encode(unsigned))
    except Exception as exc:
        raise MailboxError(f"could not verify sealed message: {exc}") from exc
    if not verified:
        raise MailboxError("sealed message signature does not verify")
    return payload


def _validated_sealed_message(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Field checks for a verified sealed-message payload."""
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        raise MailboxError("sealed message has an invalid id")
    try:
        text = normalize_message(payload.get("text"))
    except ProtocolError as exc:
        raise MailboxError(f"sealed message text is invalid: {exc}") from exc
    try:
        kind = kind_from_wire(payload)
    except ProtocolError as exc:
        raise MailboxError(f"sealed message kind is invalid: {exc}") from exc
    sent_at = payload.get("sent_at")
    # A huge JSON integer overflows float(): guard the conversion the
    # same way expires_at is guarded below, so a crafted envelope
    # cannot jam mail collection with an OverflowError.
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        sent_at = None
    else:
        try:
            sent_at = float(sent_at)
        except OverflowError:
            sent_at = None
        if sent_at is not None and not math.isfinite(sent_at):
            sent_at = None
    expires_at = payload.get("expires_at")
    if expires_at is not None:
        if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
            raise MailboxError("sealed message expires_at is invalid")
        try:
            expires_at = float(expires_at)
        except (OverflowError, ValueError) as exc:
            raise MailboxError("sealed message expires_at is invalid") from exc
        if not math.isfinite(expires_at):
            raise MailboxError("sealed message expires_at is invalid")
    edited_at = payload.get("edited_at")
    # A sealed copy of an edited leg carries the edit's send time so
    # the recipient initializes its edit ordering state; absent — or
    # garbage — means the text was never edited.
    if isinstance(edited_at, bool) or not isinstance(edited_at, (int, float)):
        edited_at = None
    else:
        try:
            edited_at = float(edited_at)
        except OverflowError:
            edited_at = None
        if edited_at is not None and not math.isfinite(edited_at):
            edited_at = None
    try:
        in_reply_to = clean_in_reply_to(payload.get("in_reply_to"))
    except ProtocolError as exc:
        raise MailboxError(f"sealed message reply is invalid: {exc}") from exc
    result: Dict[str, Any] = {
        "id": message_id,
        "from": payload["from"].lower(),
        "from_name": sanitize_name(payload.get("from_name")),
        "text": text,
        "kind": kind,
        "sent_at": sent_at,
        "expires_at": expires_at,
        "edited_at": edited_at,
        "in_reply_to": in_reply_to,
        "location": clean_location(payload.get("location")),
        "contact": clean_contact(payload.get("contact")),
        "beacon": clean_beacon(payload.get("beacon")),
    }
    # Poll fields ride the same way: a sealed vote that lost them
    # would arrive as a plain post and be dropped by an
    # announcements-only recipient.  The same >1 rule as the direct
    # path applies — contradictory poll fields all drop.
    sealed_options = _clean_group_poll_options_or_none(
        payload.get("poll_options")
    )
    sealed_vote = _clean_group_poll_vote_or_none(payload.get("poll_vote"))
    sealed_unvote = _clean_group_poll_unvote_or_none(
        payload.get("poll_unvote")
    )
    sealed_close = _clean_group_poll_target_or_none(
        payload.get("poll_close")
    )
    if sum(
        field is not None
        for field in (sealed_options, sealed_vote, sealed_unvote, sealed_close)
    ) > 1:
        sealed_options = sealed_vote = sealed_unvote = sealed_close = None
    if sealed_options is not None:
        result["poll_options"] = sealed_options
    if sealed_options is not None and payload.get("poll_multiple") is True:
        result["poll_multiple"] = True
    if sealed_vote is not None:
        result["poll_vote"] = sealed_vote
    if sealed_unvote is not None:
        result["poll_unvote"] = sealed_unvote
    if sealed_close is not None:
        result["poll_close"] = sealed_close
    # A reaction leg rides the same way: without the token and the
    # signed reaction id the recipient could not apply it, and the
    # leg would read as chat.  Malformed reaction data drops the
    # field, never the message — the delivery path refuses a leg
    # with no reaction payload.
    reaction_raw = payload.get("reaction")
    if isinstance(reaction_raw, dict):
        reaction_id = reaction_raw.get("reaction_id")
        # An absent token must not become an empty-token clear:
        # clean_reaction turns None into "" (a retraction), so a leg
        # carrying an id without a token would clear the sender's
        # reaction instead of dropping its reaction payload.  An
        # explicit "" stays a valid clear — it is a string.
        token = None
        if "token" in reaction_raw and isinstance(reaction_raw["token"], str):
            try:
                token = clean_reaction(reaction_raw["token"])
            except ProtocolError:
                token = None
        if (
            isinstance(reaction_id, str)
            and reaction_id
            and len(reaction_id) <= 64
            and token is not None
        ):
            result["reaction"] = {"token": token, "reaction_id": reaction_id}
    # A retract leg rides the same way: without the signed retract id
    # the recipient could not dedupe it, and the leg would read as
    # chat.  Malformed retract data drops the field, never the message
    # — the delivery path refuses a leg with no retract payload.  A
    # group retract also carries the author and shared send time of
    # the retracted copy, so the recipient resolves its own leg copy;
    # malformed context drops just those fields, and the leg is then
    # refused for lack of anything to resolve by.
    retract_raw = payload.get("retract")
    if isinstance(retract_raw, dict):
        retract_id = retract_raw.get("retract_id")
        if (
            isinstance(retract_id, str)
            and retract_id
            and len(retract_id) <= 64
        ):
            sealed_retract: Dict[str, Any] = {"retract_id": retract_id}
            target_author = retract_raw.get("target_author")
            if (
                isinstance(target_author, str)
                and len(target_author) == 32
                and _is_hex(target_author)
            ):
                sealed_retract["target_author"] = target_author.lower()
            target_sent_at = retract_raw.get("target_sent_at")
            if isinstance(target_sent_at, bool) or not isinstance(
                target_sent_at, (int, float)
            ):
                target_sent_at = None
            else:
                try:
                    target_sent_at = float(target_sent_at)
                except (OverflowError, ValueError):
                    target_sent_at = None
                if target_sent_at is not None and not math.isfinite(
                    target_sent_at
                ):
                    target_sent_at = None
            if target_sent_at is not None:
                sealed_retract["target_sent_at"] = target_sent_at
            result["retract"] = sealed_retract
    group_raw = payload.get("group")
    if group_raw is not None:
        if not isinstance(group_raw, dict):
            raise MailboxError("sealed message group must be an object")
        group_id = group_raw.get("id")
        group_creator = group_raw.get("creator")
        group_members = group_raw.get("members")
        if not (
            isinstance(group_id, str)
            and len(group_id) == 32
            and isinstance(group_creator, str)
            and len(group_creator) == 32
            and isinstance(group_members, list)
            and all(isinstance(m, str) and len(m) == 32 for m in group_members)
        ):
            raise MailboxError("sealed message group is invalid")
        try:
            bytes.fromhex(group_id)
            bytes.fromhex(group_creator)
            for member in group_members:
                bytes.fromhex(member)
        except ValueError as exc:
            raise MailboxError("sealed message group has a non-hex hash") from exc
        sealed_group = {
            "id": group_id.lower(),
            "name": sanitize_group_name(group_raw.get("name")),
            "creator": group_creator.lower(),
            "members": [m.lower() for m in group_members],
        }
        lineage = group_raw.get("renamed_from")
        if lineage is not None:
            if not isinstance(lineage, list) or any(
                not isinstance(entry, str) or len(entry) != 32
                for entry in lineage
            ):
                raise MailboxError("sealed message group renamed_from is invalid")
            try:
                for entry in lineage:
                    bytes.fromhex(entry)
            except ValueError as exc:
                raise MailboxError(
                    "sealed message group renamed_from has a non-hex hash"
                ) from exc
            cleaned = list(dict.fromkeys(e.lower() for e in lineage))
            if len(cleaned) != len(lineage):
                raise MailboxError(
                    "sealed message group renamed_from repeats a group id"
                )
            sealed_group["renamed_from"] = cleaned
        result["group"] = sealed_group
        # The roster attestation rides in the sealed envelope, so a
        # relayed leg of a secret group verifies exactly like a direct
        # one.  A present attestation must verify and match the sealed
        # group, or the envelope is refused — a sealed leg with a
        # broken binding must not reach the acceptance path.
        raw_attestation = group_raw.get("roster_attestation")
        if raw_attestation is not None:
            attestation = verify_roster_attestation(raw_attestation)
            if attestation is None or not roster_attestation_matches(
                attestation,
                group_id=sealed_group["id"],
                name=sealed_group["name"],
                creator=sealed_group["creator"],
                members=sealed_group["members"],
            ):
                raise MailboxError(
                    "sealed message roster attestation is invalid"
                )
            result["group"]["roster_attestation"] = attestation
        # The topic rides in the sealed envelope with its own set time,
        # so a relayed copy is judged exactly like a direct one.  A
        # present "" is an explicit clear; absent means the sender
        # predates topics and the local topic is left alone.
        group_topic = group_raw.get("topic")
        if isinstance(group_topic, str):
            result["group"]["topic"] = clean_group_topic(group_topic)
            topic_at = group_raw.get("topic_sent_at")
            if isinstance(topic_at, bool) or not isinstance(
                topic_at, (int, float)
            ):
                topic_at = None
            else:
                try:
                    topic_at = float(topic_at)
                except OverflowError:
                    topic_at = None
                if topic_at is not None and not math.isfinite(topic_at):
                    topic_at = None
            if topic_at is not None:
                result["group"]["topic_sent_at"] = topic_at
        # The announcements setting rides the same way: a present
        # boolean is authoritative; absent means the sender predates
        # announcements-only groups and the local setting is left alone.
        group_announcements = group_raw.get("announcements_only")
        if isinstance(group_announcements, bool):
            result["group"]["announcements_only"] = group_announcements
            ann_at = group_raw.get("announcements_sent_at")
            if isinstance(ann_at, bool) or not isinstance(
                ann_at, (int, float)
            ):
                ann_at = None
            else:
                try:
                    ann_at = float(ann_at)
                except OverflowError:
                    ann_at = None
                if ann_at is not None and not math.isfinite(ann_at):
                    ann_at = None
            if ann_at is not None:
                result["group"]["announcements_sent_at"] = ann_at
    return result


def _validated_sealed_receipt(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Field checks for a verified sealed-receipt payload."""
    receipt_id = payload.get("id")
    if not isinstance(receipt_id, str) or not receipt_id or len(receipt_id) > 64:
        raise MailboxError("sealed receipt has an invalid id")
    ids = payload.get("ids")
    if not isinstance(ids, list) or not ids:
        raise MailboxError("sealed receipt must name at least one message")
    cleaned_ids = []
    for message_id in ids:
        if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
            raise MailboxError("sealed receipt has an invalid message id")
        if message_id not in cleaned_ids:
            cleaned_ids.append(message_id)
    read_at = payload.get("read_at")
    if not isinstance(read_at, (int, float)) or not math.isfinite(float(read_at)):
        raise MailboxError("sealed receipt has an invalid read_at")
    return {
        "id": receipt_id,
        "from": payload["from"].lower(),
        "from_name": sanitize_name(payload.get("from_name")),
        "ids": cleaned_ids,
        "read_at": float(read_at),
    }
