"""Scheduled channel poll closes: close a channel poll when its deadline arrives.

The counterpart of ``tau channel close-poll`` for polls that should end
on their own: ``tau channel poll ... --close-after 3d`` schedules the
close, and a serving node sends the author's close record to the
channel when the deadline arrives, freezing the tally and showing the
poll as closed to every member — the same close a manual
``tau channel close-poll`` sends, gossiped through the same channel
publish path (members that sync the channel later pick it up too).

The deadline is local scheduling state, not wire state: the close
schedule lives in the data directory (``channel-poll-closes.json``),
keyed by the poll's logical identity — the channel name, the author's
destination hash, and the send time (``created_at``) every copy of the
poll shares — so a close scheduled on this node fires on this node
even when the poll itself was posted to members that never heard of
the deadline.  A manual close before the deadline wins: the sweep
drops a schedule whose poll is already closed (or gone) instead of
sending a second close.  A duplicate close is harmless in any case —
the tally takes the earliest close from the poll's author — so the
sweep needs no lock against a manual close racing it; it re-reads
the tally right before sending.

Only a node serving with ``--channels`` can close channel polls: the
close is a channel message, so the sweep needs the serving node's
channel app.  Without one the schedule simply waits, like a queued
scheduled channel message.

The store is a plain JSON object, validated on load the way the
other small JSON stores are: a malformed file raises rather than
silently dropping scheduled closes, and the mail-loop sweep treats a
corrupt file as nothing-due (with a warning) so one bad file cannot
stall mail.  Each entry carries the channel, author, send time and
close time; the key is those fields joined, and the sweep reads the
entry, never the key, so a send time survives its round trip exactly.

A close that reaches no member is not retried on every pass at a
fixed cadence: each failure backs off — 30s, then 60s, 120s, ...
doubling up to 30 minutes — and the close is skipped by
``due_channel_poll_closes`` until its next attempt time.  The backoff
is in-memory, keyed by schedule file and poll key, so the schedule
file keeps its shape; a restart simply retries at the base delay
again.  Backoff only spaces retries: the close keeps its original
deadline, so it still fires at the time it was scheduled for, and a
close that lands or is dropped clears its backoff.  The cap is a
spacing, not a give-up: like the Tan closes this mirrors, the close
keeps retrying at the capped delay until it lands or is dropped,
because a close that stops retrying would leave the poll open past
its deadline.

A failed publish must not leave its close behind: ``app.send``
stores the close locally before ``app.publish`` sends it, and the
tally reads stored messages — so a close that reached no member
would read as a manual close on the next pass and drop the schedule
without retrying.  The sweep therefore deletes a locally stored
close whose publish failed (or raised) before keeping the schedule,
so the next pass creates a fresh close and retries the delivery.

A close for a poll whose record is gone still goes out from the
schedule entry alone: the channel history can lose the poll (a local
delete, or a prune), but the schedule entry is the durable state
that names the poll — only a close already on record, or a signed
retraction of the poll, ends it.  The entry carries the poll's
message hash for exactly that check: when the poll record is gone
and a stored retract notice names that hash, the poll was retracted
on purpose and the schedule is dropped instead of re-sent.  Entries
scheduled before the hash was recorded carry no hash and cannot be
checked this way; they still close from the entry alone.

A pass acts on a snapshot of the schedule taken before its network
sends, so a schedule it drops is only dropped when the stored entry
is still the one the pass acted on: if the same poll was
rescheduled while the pass ran, the old pass keeps the schedule
(and counts it kept) instead of deleting the newer deadline — and
never holds the schedule lock across a network call to do it.
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple, Union

from .channel_polls import (
    channel_poll_tally,
    is_channel_poll,
    is_channel_poll_close,
    poll_identity,
)
from .poll_closes import (
    CLOSE_PASS_BUDGET_SECONDS,
    CLOSE_RETRY_BASE_DELAY_SECONDS,
    CLOSE_RETRY_MAX_DELAY_SECONDS,
    MAX_POLL_CLOSE_AFTER,
)
from .util import atomic_write_json, ensure_dir

log = logging.getLogger(__name__)

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None  # type: ignore[assignment]

try:  # Windows only; the lock uses msvcrt there, as identity.py does.
    import msvcrt
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None  # type: ignore[assignment]

CHANNEL_POLL_CLOSES_FILE_MODE = 0o600

# In-memory retry backoff, keyed by (schedule file, poll key):
# ``(attempts, next_attempt_at)`` in wall-clock seconds.  Keyed by
# file as well as key so two data directories never share backoff,
# and so a test's tmp dir cannot leak a delay into another test.
_CLOSE_BACKOFF: Dict[Tuple[str, str], Tuple[int, float]] = {}


class ChannelPollClosesError(ValueError):
    """Raised when a channel-poll-close schedule file or value is malformed."""


def _clean_channel(value: Any) -> str:
    # Lazy import: this module stays importable without the channel
    # stack (and its Reticulum import), the same reason the sweep
    # takes the app as a parameter instead of building one.
    from .channels import ChannelError, clean_channel_name

    try:
        return clean_channel_name(value)
    except ChannelError as exc:
        raise ChannelPollClosesError(f"not a channel name: {value!r}") from exc


def _clean_hex32(value: Any, what: str) -> str:
    if not isinstance(value, str):
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    lowered = value.lower()
    if len(lowered) != 32:
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    try:
        bytes.fromhex(lowered)
    except ValueError as exc:
        raise ChannelPollClosesError(f"not a {what}: {value!r}") from exc
    return lowered


def _clean_time(value: Any, what: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    stamp = float(value)
    if stamp <= 0 or not math.isfinite(stamp):
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    return stamp


def channel_poll_close_key(channel: str, author: str, sent_at: float) -> str:
    """The schedule key for one channel poll: its logical identity.

    ``repr`` round-trips the send time exactly, so the key names the
    same poll after a save/load cycle; the sweep reads the stored
    entry, never this key, so the format is only a uniqueness
    guarantee.  Channel names contain no colon, so the join is
    unambiguous.
    """
    return f"{channel}:{author}:{sent_at!r}"


def _clean_hash64(value: Any, what: str) -> str:
    if not isinstance(value, str):
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    lowered = value.lower()
    if len(lowered) != 64:
        raise ChannelPollClosesError(f"not a {what}: {value!r}")
    try:
        bytes.fromhex(lowered)
    except ValueError as exc:
        raise ChannelPollClosesError(f"not a {what}: {value!r}") from exc
    return lowered


def _clean_entry(value: Any) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise ChannelPollClosesError("a channel poll close must be an object")
    channel = _clean_channel(value.get("channel"))
    author = _clean_hex32(value.get("author"), "author hash")
    sent_at = _clean_time(value.get("sent_at"), "poll send time")
    close_at = _clean_time(value.get("close_at"), "close time")
    entry: Dict[str, Any] = {
        "channel": channel,
        "author": author,
        "sent_at": sent_at,
        "close_at": close_at,
    }
    # The poll's message hash is auxiliary, not part of the key:
    # entries scheduled before it was recorded carry none, and a
    # schedule still fires without it — it only enables the
    # retraction check when the poll record itself is gone.
    if value.get("hash") is not None:
        entry["hash"] = _clean_hash64(value.get("hash"), "poll hash")
    return entry


def _backoff_key(path: Union[str, Path], key: str) -> Tuple[str, str]:
    return (str(Path(path).expanduser()), key)


def _record_close_failure(
    path: Union[str, Path], key: str, now: float
) -> float:
    """Note a failed close attempt; return its next attempt time.

    The delay doubles from ``CLOSE_RETRY_BASE_DELAY_SECONDS`` on
    each consecutive failure, up to
    ``CLOSE_RETRY_MAX_DELAY_SECONDS``.
    """
    backoff_key = _backoff_key(path, key)
    attempts, _ = _CLOSE_BACKOFF.get(backoff_key, (0, 0.0))
    attempts += 1
    delay = min(
        CLOSE_RETRY_BASE_DELAY_SECONDS * (2 ** (attempts - 1)),
        CLOSE_RETRY_MAX_DELAY_SECONDS,
    )
    next_attempt_at = now + delay
    _CLOSE_BACKOFF[backoff_key] = (attempts, next_attempt_at)
    return next_attempt_at


def _clear_close_backoff(path: Union[str, Path], key: str) -> None:
    """Forget any retry backoff for *key* (it landed or is gone)."""
    _CLOSE_BACKOFF.pop(_backoff_key(path, key), None)


def _close_backoff_until(
    path: Union[str, Path], key: str
) -> Optional[float]:
    """When *key* may next be retried, or None when not backing off."""
    entry = _CLOSE_BACKOFF.get(_backoff_key(path, key))
    return entry[1] if entry is not None else None


def load_channel_poll_closes(
    path: Union[str, Path],
) -> Dict[str, Dict[str, Any]]:
    """Read the close schedule: ``{key: entry}`` ({} when absent)."""
    target = Path(path).expanduser()
    try:
        with target.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        raise ChannelPollClosesError(
            f"channel poll closes at {target} are unusable ({exc})"
        ) from exc
    if not isinstance(data, dict):
        raise ChannelPollClosesError(
            "channel poll closes must be a JSON object"
        )
    cleaned: Dict[str, Dict[str, Any]] = {}
    for raw_key, raw_entry in data.items():
        entry = _clean_entry(raw_entry)
        key = channel_poll_close_key(
            entry["channel"], entry["author"], entry["sent_at"]
        )
        if not isinstance(raw_key, str) or raw_key != key:
            raise ChannelPollClosesError(
                f"channel poll close key {raw_key!r} does not match its entry"
            )
        cleaned[key] = entry
    return cleaned


def save_channel_poll_closes(
    path: Union[str, Path], closes: Dict[str, Dict[str, Any]]
) -> Path:
    """Persist *closes* to *path* as JSON (mode 0600) and return the path."""
    target = Path(path).expanduser()
    return atomic_write_json(target, closes, mode=CHANNEL_POLL_CLOSES_FILE_MODE)


@contextmanager
def channel_poll_closes_lock(path: Union[str, Path]) -> Iterator[None]:
    """Serialize read-modify-write updates of the close schedule.

    Same shape as the group poll-closes lock: a flock on a
    ``.channel-poll-closes.json.lock`` sidecar.  An atomic file
    replacement alone does not protect the whole update — without the
    lock, two commands racing load the same file and the last save
    discards the other's change.  Callers must reload inside the lock.
    """
    if fcntl is None and msvcrt is None:  # pragma: no cover - neither platform
        yield
        return
    target = Path(path).expanduser()
    # The data directory may not exist yet (a first schedule on a
    # fresh node): the lock sidecar cannot be opened until it does.
    ensure_dir(target.parent)
    lock_path = target.with_name(f".{target.name}.lock")
    with open(lock_path, "a+") as lock:
        if fcntl is not None:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        else:  # pragma: no cover - exercised on Windows
            lock.seek(0, os.SEEK_END)
            if lock.tell() == 0:
                lock.write(" ")
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        try:
            yield
        finally:
            if fcntl is not None:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            else:  # pragma: no cover - exercised on Windows
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def schedule_channel_poll_close(
    path: Union[str, Path],
    channel: str,
    author: str,
    sent_at: float,
    close_at: float,
    *,
    now: Optional[float] = None,
    allow_due: bool = False,
    poll_hash: Optional[str] = None,
) -> float:
    """Schedule the close of one channel poll at *close_at*; returns it.

    One schedule per poll: scheduling the same poll again replaces
    its deadline.  A deadline that has already passed is refused — a
    close due now is a manual close, not a schedule — unless
    *allow_due* is set, which the publish path uses for a close whose
    deadline came due while the poll was going out: the sweep then
    closes it.  A fresh schedule clears any retry backoff from an
    earlier one.  *poll_hash* records the poll's message hash so the
    sweep can tell a retracted poll from a merely pruned one; it is
    optional, for schedules made before it was recorded.
    """
    raw_entry: Dict[str, Any] = {
        "channel": channel,
        "author": author,
        "sent_at": sent_at,
        "close_at": close_at,
    }
    if poll_hash is not None:
        raw_entry["hash"] = poll_hash
    entry = _clean_entry(raw_entry)
    key = channel_poll_close_key(
        entry["channel"], entry["author"], entry["sent_at"]
    )
    at = now if now is not None else time.time()
    if entry["close_at"] <= at and not allow_due:
        raise ChannelPollClosesError(
            "a channel poll close must be scheduled in the future"
        )
    with channel_poll_closes_lock(path):
        closes = load_channel_poll_closes(path)
        closes[key] = entry
        save_channel_poll_closes(path, closes)
    _clear_close_backoff(path, key)
    return entry["close_at"]


def drop_channel_poll_close(
    path: Union[str, Path], channel: str, author: str, sent_at: float
) -> bool:
    """Drop the scheduled close for one channel poll; True when one existed."""
    key = channel_poll_close_key(
        _clean_channel(channel),
        _clean_hex32(author, "author hash"),
        _clean_time(sent_at, "poll send time"),
    )
    with channel_poll_closes_lock(path):
        closes = load_channel_poll_closes(path)
        if key not in closes:
            return False
        del closes[key]
        save_channel_poll_closes(path, closes)
    _clear_close_backoff(path, key)
    return True


def drop_channel_poll_close_if_unchanged(
    path: Union[str, Path], entry: Dict[str, Any]
) -> bool:
    """Drop the scheduled close for *entry*, but only when unchanged.

    The sweep acts on a snapshot taken before its network sends: if
    the same poll was rescheduled while a pass ran, a key-only drop
    would delete the newer deadline.  Comparing the whole stored
    entry under the lock keeps an old pass from deleting a
    replacement — without holding the lock across a network call.
    True when the entry was dropped, False when it changed (or is
    gone) and was left alone.
    """
    key = channel_poll_close_key(
        entry["channel"], entry["author"], entry["sent_at"]
    )
    with channel_poll_closes_lock(path):
        closes = load_channel_poll_closes(path)
        if closes.get(key) != entry:
            return False
        del closes[key]
        save_channel_poll_closes(path, closes)
    _clear_close_backoff(path, key)
    return True


def due_channel_poll_closes(
    path: Union[str, Path], now: Optional[float] = None
) -> List[Tuple[str, Dict[str, Any]]]:
    """Scheduled closes whose deadline has come, soonest first.

    A close that failed to reach a member is skipped until its retry
    backoff has elapsed (see ``_record_close_failure``): it stays
    scheduled, it is just not due yet.
    """
    at = now if now is not None else time.time()
    closes = load_channel_poll_closes(path)
    due: List[Tuple[str, Dict[str, Any]]] = []
    for key, entry in closes.items():
        if entry["close_at"] > at:
            continue
        retry_at = _close_backoff_until(path, key)
        if retry_at is not None and retry_at > at:
            continue
        due.append((key, entry))
    due.sort(key=lambda item: item[1]["close_at"])
    return due


def _find_poll(
    app: Any, entry: Dict[str, Any]
) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """This node's stored copy of the scheduled poll, plus its history.

    The poll is the channel's stored poll record whose identity is
    the entry's (author, send time): a member's copy would carry a
    different hash, so the identity — not the hash — is the match.
    The history is returned with it so the caller can tally without
    re-reading the channel.
    """
    history = app.all_history(entry["channel"])
    target = (entry["author"], float(entry["sent_at"]))
    for record in history:
        if not is_channel_poll(record):
            continue
        if record.get("channel") != entry["channel"]:
            continue
        if poll_identity(record) != target:
            continue
        return record, history
    return None, history


def _has_close_record(
    history: List[Dict[str, Any]],
    entry: Dict[str, Any],
) -> bool:
    """True when the poll already has a close on record from its author.

    The close record is what the tally itself reads, so this is the
    same check the tally would make — only without needing the poll
    record, which is what the caller is missing.  A close from anyone
    but the poll's author is not a close.
    """
    target = (entry["author"], float(entry["sent_at"]))
    for record in history:
        if record.get("channel") != entry["channel"]:
            continue
        if not is_channel_poll_close(record):
            continue
        close = record["poll_close"]
        if (close["author"], float(close["sent_at"])) != target:
            continue
        author = record.get("author")
        if isinstance(author, str) and author.lower() == entry["author"]:
            return True
    return False


def _poll_retracted(app: Any, entry: Dict[str, Any]) -> bool:
    """True when a stored retract notice names this poll's message hash.

    Only the poll's author can retract it, so the notice must name
    both the hash and the author.  Entries without a recorded hash
    cannot be checked this way and are never retracted here — the
    caller falls back to closing from the entry alone.
    """
    poll_hash = entry.get("hash")
    if not isinstance(poll_hash, str) or not poll_hash:
        return False
    # Lazy import: this module stays importable without the channel
    # stack (and its Reticulum import).
    from .channels import MAX_FEED_RETRACTIONS

    try:
        notices = app.retractions(entry["channel"], limit=MAX_FEED_RETRACTIONS)
    except Exception:  # noqa: BLE001 - an unreadable list retries
        log.warning(
            "Could not read retract notices for %s; keeping the close queued",
            entry["channel"],
            exc_info=True,
        )
        return False
    for notice in notices or []:
        if not isinstance(notice, dict):
            continue
        if notice.get("hash") != poll_hash:
            continue
        author = notice.get("author")
        if isinstance(author, str) and author.lower() == entry["author"]:
            return True
    return False


def _drop_local_close(app: Any, message: Dict[str, Any]) -> None:
    """Drop a locally stored close whose publish did not land.

    Best-effort: ``app.send`` stores the close before ``app.publish``
    sends it, and the tally reads stored messages — so a close that
    reached no member would read as a manual close on the next pass
    and drop the schedule without retrying.  Deleting the stored
    copy makes the next pass create a fresh close and retry.  A
    delete failure is logged and the schedule is kept anyway, so the
    next pass may drop it instead of retrying — the warning names
    the poll.
    """
    digest = message.get("hash") if isinstance(message, dict) else None
    if not isinstance(digest, str) or not digest:
        return
    try:
        app.delete_message(digest)
    except Exception:  # noqa: BLE001 - best effort; sweep logs
        log.warning(
            "Could not drop an unpublished channel poll close %s",
            digest,
            exc_info=True,
        )


def _send_close(app: Any, entry: Dict[str, Any]) -> str:
    """Send the close to the channel; ``"closed"``, ``"dropped"`` or ``"kept"``.

    ``"closed"`` when the close reached at least one member, or
    there is no known peer to reach — zero known peers still counts
    as published, the same bar as an immediate ``tau channel send``,
    because a member that syncs the channel later picks the close
    up.  ``"dropped"`` when this node is no longer a member of the
    channel: the close can never go out.  ``"kept"`` when the publish
    reached no member (every peer errored) and the schedule stays
    for a later pass, with backoff.
    """
    # Lazy import: this module stays importable without the channel
    # stack (and its Reticulum import).
    from .channels import ChannelError

    try:
        message = app.send(
            entry["channel"],
            "closed the poll",
            poll_close={
                "author": entry["author"],
                "sent_at": entry["sent_at"],
            },
        )
    except ChannelError as exc:
        if "not a member" in str(exc):
            return "dropped"
        return "kept"
    try:
        result = app.publish(message)
    except Exception:
        # The close is stored locally but went nowhere: drop the
        # stored copy before the caller keeps the schedule, or the
        # tally reads it as a manual close on the next pass and the
        # schedule is dropped without another delivery attempt.
        _drop_local_close(app, message)
        raise
    if not isinstance(result, dict):
        return "closed"
    errors = result.get("errors") or []
    delivered = result.get("delivered") or 0
    if delivered > 0 or not errors:
        return "closed"
    _drop_local_close(app, message)
    return "kept"


def close_due_channel_polls(
    path: Union[str, Path],
    node: Any,
    app: Any,
    *,
    now: Optional[float] = None,
    should_stop: Optional[Any] = None,
    deadline: Optional[float] = None,
) -> Dict[str, int]:
    """Close every channel poll whose scheduled deadline has come.

    Each close is sent through the serving node's channel app — the
    same path a manual ``tau channel close-poll`` uses, so the tally
    is re-read right before sending and a manual close that landed
    first drops the schedule instead of sending a second close.  A
    poll whose channel this node has left is terminal: the schedule
    is dropped, not retried.  A poll whose stored record is gone
    still closes: a local delete or prune removes it, but the
    schedule entry is the durable state that names the poll — only a
    close already on record, or a signed retraction of the poll,
    ends it — otherwise the close still goes out from the entry
    alone.  A close that reached no member keeps its schedule — the
    next pass re-sends it — but not on the very next pass: each
    failed attempt backs off (30s, 60s, 120s, ... up to 30 minutes),
    and the close is skipped until its next attempt time.  The
    backoff is a spacing, not a give-up: the close keeps retrying at
    the capped delay until it lands or is dropped, like the Tan
    closes this mirrors.  A close cut short by the pass budget or
    stop is not a failure: it carries no backoff, so the next pass
    retries it straight away.  A schedule is only dropped while the
    stored entry still matches the one this pass acted on: a poll
    rescheduled mid-pass keeps its newer deadline for a later pass.
    A corrupt schedule file logs a warning and closes nothing, so
    one bad file cannot stall the mail loop that calls this.

    Returns ``{"closed": n, "dropped": m, "kept": k}``.
    """
    at = now if now is not None else time.time()
    try:
        due = due_channel_poll_closes(path, now=at)
    except ChannelPollClosesError as exc:
        log.warning(
            "Channel poll closes at %s are unusable (%s); skipping", path, exc
        )
        return {"closed": 0, "dropped": 0, "kept": 0}
    if deadline is None:
        deadline = time.monotonic() + CLOSE_PASS_BUDGET_SECONDS
    closed = 0
    dropped = 0
    kept = 0
    own_hash = node.destination_hexhash
    for index, (key, entry) in enumerate(due):
        if should_stop is not None and should_stop():
            kept += len(due) - index
            break
        if time.monotonic() > deadline:
            kept += len(due) - index
            break
        try:
            poll, history = _find_poll(app, entry)
        except Exception:  # noqa: BLE001 - a failed lookup retries
            log.warning(
                "Scheduled channel poll close for %s failed to resolve; "
                "keeping it queued",
                key,
                exc_info=True,
            )
            # Stamped in the pass's own clock frame (``at``), not the
            # wall clock: ``due_channel_poll_closes`` reads backoff
            # against the same ``now``, so a failure stamped in
            # another frame would never become due again under it.
            _record_close_failure(path, key, at)
            kept += 1
            continue
        if entry["author"] != (own_hash or "").lower():
            # Only the poll's creator may close it; a schedule for
            # someone else's poll can never fire from here.
            log.info(
                "Dropping scheduled channel poll close for %s: not our poll",
                key,
            )
            if drop_channel_poll_close_if_unchanged(path, entry):
                dropped += 1
            else:
                # Rescheduled while this pass ran: the newer entry
                # stays for a later pass to judge.
                kept += 1
            continue
        if poll is None:
            # The poll record is gone from this node's history — but
            # that is not the poll being gone.  A local delete or
            # prune removes it, but the schedule entry is the durable
            # state: it names the poll and proves it went out from
            # here.  Only a close already on record, or a signed
            # retraction, ends it — otherwise the close still goes
            # out from the entry alone.
            if _has_close_record(history, entry):
                log.info(
                    "Dropping scheduled channel poll close for %s: poll is "
                    "already closed",
                    key,
                )
                if drop_channel_poll_close_if_unchanged(path, entry):
                    dropped += 1
                else:
                    kept += 1
                continue
            if _poll_retracted(app, entry):
                # A signed retraction is the durable record that the
                # poll is gone on purpose — as opposed to a local
                # delete or prune, which leave no marker.
                log.info(
                    "Dropping scheduled channel poll close for %s: poll was "
                    "retracted",
                    key,
                )
                if drop_channel_poll_close_if_unchanged(path, entry):
                    dropped += 1
                else:
                    kept += 1
                continue
        elif channel_poll_tally(history, poll, own_hash=own_hash)["closed"]:
            # A manual close made before the deadline: the poll is
            # already closed — drop the schedule, do not re-send it.
            log.info(
                "Dropping scheduled channel poll close for %s: poll is "
                "already closed",
                key,
            )
            if drop_channel_poll_close_if_unchanged(path, entry):
                dropped += 1
            else:
                kept += 1
            continue
        try:
            outcome = _send_close(app, entry)
        except Exception:  # noqa: BLE001 - a failed close retries
            log.warning(
                "Scheduled channel poll close for %s failed; keeping it queued",
                key,
                exc_info=True,
            )
            _record_close_failure(path, key, at)
            kept += 1
            continue
        if outcome == "kept":
            log.warning(
                "Scheduled channel poll close for %s reached no member; "
                "keeping it queued",
                key,
            )
            _record_close_failure(path, key, at)
            kept += 1
            continue
        if not drop_channel_poll_close_if_unchanged(path, entry):
            # Rescheduled while this pass ran: the close went out
            # (or was terminal), but the newer deadline stays for a
            # later pass — which will see the poll closed and drop it.
            kept += 1
            continue
        if outcome == "closed":
            closed += 1
        else:
            dropped += 1
    return {"closed": closed, "dropped": dropped, "kept": kept}


__all__ = [
    "CLOSE_PASS_BUDGET_SECONDS",
    "MAX_POLL_CLOSE_AFTER",
    "ChannelPollClosesError",
    "close_due_channel_polls",
    "drop_channel_poll_close",
    "drop_channel_poll_close_if_unchanged",
    "due_channel_poll_closes",
    "channel_poll_close_key",
    "load_channel_poll_closes",
    "save_channel_poll_closes",
    "schedule_channel_poll_close",
]
