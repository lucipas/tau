"""Scheduled DM poll closes: close a DM poll when its deadline arrives.

The counterpart of ``tau close-poll`` for polls that should end
on their own: ``tau send --poll-options ... --close-after 3d``
schedules the close, and a serving node sends the author's close
record to the peer when the deadline arrives, freezing the tally
and showing the poll as closed — the same close a manual
``tau close-poll`` sends, through the same DM send path (an offline
peer gets it queued in the outbox).

The deadline is local scheduling state, not wire state: the close
schedule lives in the data directory (``dm-poll-closes.json``),
keyed by the poll's logical identity — the peer, the author's
destination hash, and the send time the poll's legs share — so
a close scheduled on this node fires on this node even when the
peer never heard of the deadline.  A manual close before the
deadline wins: the sweep drops a schedule whose poll is already
closed (or retracted) instead of sending a second close.  A
duplicate close is harmless in any case — the tally takes the
earliest close from the poll's author — so the sweep needs no
lock against a manual close racing it; it re-reads the tally right
before sending.

The store is a plain JSON object, validated on load the way the
other small JSON stores are: a malformed file raises rather than
silently dropping scheduled closes, and the mail-loop sweep treats a
corrupt file as nothing-due (with a warning) so one bad file cannot
stall mail.  Each entry carries the peer, author, send time, close
time, and the poll's wire message id — the id is what the retract
check reads, so a poll retracted after its record left the inbox
still drops its schedule.  The key is the peer, author, and send
time joined, and the sweep reads the entry, never the key, so a
send time survives its round trip exactly.

A close that reaches no peer is not retried on every pass at a
fixed cadence: each failure backs off — 30s, then 60s, 120s, ...
doubling up to 30 minutes — and the close is skipped by
``due_dm_poll_closes`` until its next attempt time.  The backoff
is in-memory, keyed by schedule file and poll key, so the schedule
file keeps its shape; a restart simply retries at the base delay
again.  Backoff only spaces retries: the close keeps its original
deadline, so it still fires at the time it was scheduled for, and a
close that lands or is dropped clears its backoff.

The retries are bounded: a close still reaching no peer
``DM_CLOSE_MAX_RETRY_SECONDS`` (the 30-day mail TTL, the outbox's own
delivery window) after its deadline is dropped with a logged warning,
so a peer that never answers cannot keep the sweep sending forever.
The bound is checked after each failed attempt.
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

from .group_polls import (
    dm_poll_tally,
    is_dm_poll,
    is_dm_poll_close,
    poll_identity,
)
from .poll_closes import (
    CLOSE_PASS_BUDGET_SECONDS,
    CLOSE_RETRY_BASE_DELAY_SECONDS,
    CLOSE_RETRY_MAX_DELAY_SECONDS,
    MAX_POLL_CLOSE_AFTER,
)
from .protocol import MAX_MAIL_TTL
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

DM_POLL_CLOSES_FILE_MODE = 0o600
# A close is one DM leg, and it shares the sweep's short budget: a
# leg that does not answer fast is queued in the outbox instead of
# holding the mail loop, and the outbox delivers it on retry — a
# queued close is as good as a delivered one.
DM_CLOSE_LEG_TIMEOUT_SECONDS = 5.0

# In-memory retry backoff, keyed by (schedule file, poll key):
# ``(attempts, next_attempt_at)`` in wall-clock seconds.  Keyed by
# file as well as key so two data directories never share backoff,
# and so a test's tmp dir cannot leak a delay into another test.
_CLOSE_BACKOFF: Dict[Tuple[str, str], Tuple[int, float]] = {}


class DmPollClosesError(ValueError):
    """Raised when a DM-poll-close schedule file or value is malformed."""


def _clean_hex32(value: Any, what: str) -> str:
    if not isinstance(value, str):
        raise DmPollClosesError(f"not a {what}: {value!r}")
    lowered = value.lower()
    if len(lowered) != 32:
        raise DmPollClosesError(f"not a {what}: {value!r}")
    try:
        bytes.fromhex(lowered)
    except ValueError as exc:
        raise DmPollClosesError(f"not a {what}: {value!r}") from exc
    return lowered


def _clean_time(value: Any, what: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DmPollClosesError(f"not a {what}: {value!r}")
    stamp = float(value)
    if stamp <= 0 or not math.isfinite(stamp):
        raise DmPollClosesError(f"not a {what}: {value!r}")
    return stamp


def dm_poll_close_key(peer: str, author: str, sent_at: float) -> str:
    """The schedule key for one DM poll: its logical identity.

    ``repr`` round-trips the send time exactly, so the key names the
    same poll after a save/load cycle; the sweep reads the stored
    entry, never this key, so the format is only a uniqueness
    guarantee.
    """
    return f"{peer}:{author}:{sent_at!r}"


def _clean_entry(value: Any) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise DmPollClosesError("a DM poll close must be an object")
    peer = _clean_hex32(value.get("peer"), "peer hash")
    author = _clean_hex32(value.get("author"), "author hash")
    sent_at = _clean_time(value.get("sent_at"), "poll send time")
    close_at = _clean_time(value.get("close_at"), "close time")
    message_id = _clean_hex32(value.get("id"), "message id")
    return {
        "peer": peer,
        "author": author,
        "sent_at": sent_at,
        "close_at": close_at,
        "id": message_id,
    }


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


def _record_failure_or_give_up(
    path: Union[str, Path],
    key: str,
    entry: Dict[str, Any],
    at: float,
) -> bool:
    """Back off a failed close; drop it once it is past the retry bound.

    Returns True when the schedule was dropped (the close gave up),
    False when it stays scheduled for a later attempt.
    """
    _record_close_failure(path, key, at)
    if at - entry["close_at"] < DM_CLOSE_MAX_RETRY_SECONDS:
        return False
    log.warning(
        "Giving up on scheduled DM poll close for %s: it reached no "
        "peer within %d days of its deadline",
        key,
        int(DM_CLOSE_MAX_RETRY_SECONDS // 86400),
    )
    drop_dm_poll_close(path, entry["peer"], entry["author"], entry["sent_at"])
    return True


def load_dm_poll_closes(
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
        raise DmPollClosesError(
            f"DM poll closes at {target} are unusable ({exc})"
        ) from exc
    if not isinstance(data, dict):
        raise DmPollClosesError("DM poll closes must be a JSON object")
    cleaned: Dict[str, Dict[str, Any]] = {}
    for raw_key, raw_entry in data.items():
        entry = _clean_entry(raw_entry)
        key = dm_poll_close_key(
            entry["peer"], entry["author"], entry["sent_at"]
        )
        if not isinstance(raw_key, str) or raw_key != key:
            raise DmPollClosesError(
                f"DM poll close key {raw_key!r} does not match its entry"
            )
        cleaned[key] = entry
    return cleaned


def save_dm_poll_closes(
    path: Union[str, Path], closes: Dict[str, Dict[str, Any]]
) -> Path:
    """Persist *closes* to *path* as JSON (mode 0600) and return the path."""
    target = Path(path).expanduser()
    return atomic_write_json(target, closes, mode=DM_POLL_CLOSES_FILE_MODE)


@contextmanager
def dm_poll_closes_lock(path: Union[str, Path]) -> Iterator[None]:
    """Serialize read-modify-write updates of the close schedule.

    Same shape as the Tan and group poll-closes locks: a flock on a
    ``.dm-poll-closes.json.lock`` sidecar.  An atomic file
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


def schedule_dm_poll_close(
    path: Union[str, Path],
    peer: str,
    author: str,
    sent_at: float,
    close_at: float,
    *,
    message_id: str,
    now: Optional[float] = None,
    allow_due: bool = False,
) -> float:
    """Schedule the close of one DM poll at *close_at*; returns it.

    One schedule per poll: scheduling the same poll again replaces
    its deadline.  A deadline that has already passed is refused — a
    close due now is a manual close, not a schedule — unless
    *allow_due* is set, which the send path uses for a close whose
    deadline came due while the poll was going out: the sweep then
    closes it.  A fresh schedule clears any retry backoff from an
    earlier one.
    """
    entry = _clean_entry(
        {
            "peer": peer,
            "author": author,
            "sent_at": sent_at,
            "close_at": close_at,
            "id": message_id,
        }
    )
    key = dm_poll_close_key(
        entry["peer"], entry["author"], entry["sent_at"]
    )
    at = now if now is not None else time.time()
    if entry["close_at"] <= at and not allow_due:
        raise DmPollClosesError(
            "a DM poll close must be scheduled in the future"
        )
    with dm_poll_closes_lock(path):
        closes = load_dm_poll_closes(path)
        closes[key] = entry
        save_dm_poll_closes(path, closes)
    _clear_close_backoff(path, key)
    return entry["close_at"]


def drop_dm_poll_close(
    path: Union[str, Path], peer: str, author: str, sent_at: float
) -> bool:
    """Drop the scheduled close for one DM poll; True when one existed."""
    key = dm_poll_close_key(
        _clean_hex32(peer, "peer hash"),
        _clean_hex32(author, "author hash"),
        _clean_time(sent_at, "poll send time"),
    )
    with dm_poll_closes_lock(path):
        closes = load_dm_poll_closes(path)
        if key not in closes:
            return False
        del closes[key]
        save_dm_poll_closes(path, closes)
    _clear_close_backoff(path, key)
    return True


def due_dm_poll_closes(
    path: Union[str, Path], now: Optional[float] = None
) -> List[Tuple[str, Dict[str, Any]]]:
    """Scheduled closes whose deadline has come, soonest first.

    A close that failed to reach its peer is skipped until its retry
    backoff has elapsed (see ``_record_close_failure``): it stays
    scheduled, it is just not due yet.
    """
    at = now if now is not None else time.time()
    closes = load_dm_poll_closes(path)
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
    node: Any, entry: Dict[str, Any]
) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """This node's stored copy of the scheduled poll, plus its history.

    The poll is the conversation's stored poll record whose identity
    is the entry's (author, send time): the peer's copy would carry
    a different leg id, so the identity — not the id — is the match.
    The history is returned with it so the caller can tally without
    re-reading the inbox.
    """
    history = node.inbox.list_messages(
        limit=None, peer=entry["peer"], direction=None
    )
    own_hash = node.destination_hexhash
    target = (entry["author"], float(entry["sent_at"]))
    for record in history:
        if not is_dm_poll(record):
            continue
        if poll_identity(record, own_hash) != target:
            continue
        return record, history
    return None, history


def _has_close_record(
    history: List[Dict[str, Any]],
    entry: Dict[str, Any],
    own_hash: Optional[str],
) -> bool:
    """True when the poll already has a close on record from its author.

    The close record is what the tally itself reads, so this is the
    same check the tally would make — only without needing the poll
    record, which is what the caller is missing.  A close from anyone
    but the poll's author is not a close.
    """
    for record in history:
        if record.get("destination") != entry["peer"]:
            continue
        if not is_dm_poll_close(record):
            continue
        target = record["poll_close"]
        if target["author"] != entry["author"]:
            continue
        if float(target["sent_at"]) != float(entry["sent_at"]):
            continue
        if record.get("direction") == "out":
            author = own_hash
        else:
            author = record.get("destination")
        if isinstance(author, str) and author.lower() == entry["author"]:
            return True
    return False


def _poll_retracted(node: Any, entry: Dict[str, Any]) -> bool:
    """True when this node retracted its own outgoing poll.

    The sent-retraction marker is keyed by the poll's wire message
    id, which the schedule entry carries — without it, the sweep
    would re-send a close to a peer who already got the retract
    once the poll's inbox record is gone.  A peer cannot retract
    this node's poll, so no inbound marker applies.  Nodes without
    a mailbox (test stubs) have no markers to consult.
    """
    mailbox = getattr(node, "mailbox", None)
    if mailbox is None:
        return False
    is_sent = getattr(mailbox, "is_sent_retracted", None)
    if is_sent is None:
        return False
    return bool(is_sent(entry["id"]))


def _send_close(
    node: Any, entry: Dict[str, Any], *, deadline: Optional[float] = None
) -> str:
    """Send the close to the peer; ``"closed"``, ``"dropped"`` or ``"kept"``.

    ``"closed"`` when the close was delivered or queued for the peer
    (the outbox owns a queued close from there).  ``"dropped"`` when
    the peer explicitly refused it — a refusal can never land, so
    retrying would fail the same way.  ``"kept"`` when the send
    failed transiently (the outbox could not take it) and nothing
    went out: the schedule stays for a later pass, with backoff.

    *deadline* is the sweep's pass deadline (a ``time.monotonic``
    value): the leg's timeout is capped by what is left of it, so
    one close must not hold the mail loop past the pass budget.
    """
    from .node import PeerRefusedError

    leg_timeout = DM_CLOSE_LEG_TIMEOUT_SECONDS
    if deadline is not None:
        leg_timeout = min(leg_timeout, max(deadline - time.monotonic(), 0.0))
    try:
        result = node.send_message(
            entry["peer"],
            "closed the poll",
            poll_close={"author": entry["author"], "sent_at": entry["sent_at"]},
            timeout=leg_timeout,
        )
    except PeerRefusedError:
        # The peer is online and explicitly refused the close (or
        # drops it silently from the block-list): no retry could
        # land it.
        return "dropped"
    if not isinstance(result, dict):
        return "closed"
    if result.get("queued"):
        return "closed"
    if result.get("ok", True) and result.get("delivered") is not False:
        return "closed"
    return "kept"


def close_due_dm_polls(
    path: Union[str, Path],
    node: Any,
    *,
    now: Optional[float] = None,
    should_stop: Optional[Any] = None,
    deadline: Optional[float] = None,
) -> Dict[str, int]:
    """Close every DM poll whose scheduled deadline has come.

    Each close is sent through ``node.send_message`` — the same
    path a manual ``tau close-poll`` uses, so the tally is
    re-read right before sending and a manual close that landed
    first drops the schedule instead of sending a second close.  A
    poll whose stored record is gone still closes: the sent inbox
    evicts it after 500 newer sent records and a local delete or
    prune removes it too, but the schedule entry is the durable
    state that names the poll — only a close already on record, or
    an explicit retract, ends it.  A close that reached no peer
    keeps its schedule — the next pass re-sends it — but not on the
    very next pass: each failed attempt backs off (30s, 60s, 120s,
    ... up to 30 minutes), and the close is skipped until its next
    attempt time.  The retries are bounded: a close still unsent
    ``DM_CLOSE_MAX_RETRY_SECONDS`` after its deadline is dropped
    with a warning, so it cannot send forever.  A close
    cut short by the pass budget or stop is not a failure: it
    carries no backoff, so the next pass retries it straight away.
    A corrupt schedule file logs a warning and closes nothing, so
    one bad file cannot stall the mail loop that calls this.

    Returns ``{"closed": n, "dropped": m, "kept": k}``.
    """
    # Lazy import: this module stays importable without the node
    # (and its Reticulum import), the same reason group_poll_closes
    # imports its Tan helpers lazily.
    from .node import NodeError

    at = now if now is not None else time.time()
    try:
        due = due_dm_poll_closes(path, now=at)
    except DmPollClosesError as exc:
        log.warning(
            "DM poll closes at %s are unusable (%s); skipping", path, exc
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
            poll, history = _find_poll(node, entry)
        except Exception:  # noqa: BLE001 - a failed lookup retries
            log.warning(
                "Scheduled DM poll close for %s failed to resolve; "
                "keeping it queued",
                key,
                exc_info=True,
            )
            # Stamped in the pass's own clock frame (``at``), not the
            # wall clock: ``due_dm_poll_closes`` reads backoff
            # against the same ``now``, so a failure stamped in
            # another frame would never become due again under it.
            if _record_failure_or_give_up(path, key, entry, at):
                dropped += 1
            else:
                kept += 1
            continue
        if entry["author"] != (own_hash or "").lower():
            # Only the poll's creator may close it; a schedule for
            # someone else's poll can never fire from here.
            log.info(
                "Dropping scheduled DM poll close for %s: not our poll",
                key,
            )
            drop_dm_poll_close(
                path, entry["peer"], entry["author"], entry["sent_at"]
            )
            dropped += 1
            continue
        if poll is None:
            # The poll record is gone from this node's history — but
            # that is not the poll being gone.  The sent inbox keeps
            # only the newest 500 sent records, so a busy node evicts
            # its copy long before the deadline; a local delete or
            # prune removes it too.  The schedule entry is the
            # durable state: it names the poll and proves it went out
            # from here.  Only a close already on record, or an
            # explicit retract, ends it — otherwise the close still
            # goes out from the entry alone.
            if _has_close_record(history, entry, own_hash):
                log.info(
                    "Dropping scheduled DM poll close for %s: poll is "
                    "already closed",
                    key,
                )
                drop_dm_poll_close(
                    path, entry["peer"], entry["author"], entry["sent_at"]
                )
                dropped += 1
                continue
            if _poll_retracted(node, entry):
                log.info(
                    "Dropping scheduled DM poll close for %s: poll was "
                    "retracted",
                    key,
                )
                drop_dm_poll_close(
                    path, entry["peer"], entry["author"], entry["sent_at"]
                )
                dropped += 1
                continue
            # No close, no retract: retention or a local delete took
            # the record, not the poll — fall through and send.
        elif dm_poll_tally(history, poll, own_hash=own_hash)["closed"]:
            # A manual close made before the deadline: the poll is
            # already closed — drop the schedule, do not re-send it.
            log.info(
                "Dropping scheduled DM poll close for %s: poll is "
                "already closed",
                key,
            )
            drop_dm_poll_close(
                path, entry["peer"], entry["author"], entry["sent_at"]
            )
            dropped += 1
            continue
        try:
            outcome = _send_close(node, entry, deadline=deadline)
        except NodeError as exc:
            # The send could not even queue (an unresolvable target,
            # a node that is not started): nothing a later pass could
            # close yet — but the peer may resolve later, so keep the
            # schedule instead of dropping it.
            log.warning(
                "Scheduled DM poll close for %s failed (%s); keeping it "
                "queued",
                key,
                exc,
            )
            if _record_failure_or_give_up(path, key, entry, at):
                dropped += 1
            else:
                kept += 1
            continue
        except Exception:  # noqa: BLE001 - a failed close retries
            log.warning(
                "Scheduled DM poll close for %s failed; keeping it queued",
                key,
                exc_info=True,
            )
            if _record_failure_or_give_up(path, key, entry, at):
                dropped += 1
            else:
                kept += 1
            continue
        if outcome == "kept":
            log.warning(
                "Scheduled DM poll close for %s reached no peer; "
                "keeping it queued",
                key,
            )
            if _record_failure_or_give_up(path, key, entry, at):
                dropped += 1
            else:
                kept += 1
            continue
        drop_dm_poll_close(
            path, entry["peer"], entry["author"], entry["sent_at"]
        )
        if outcome == "closed":
            closed += 1
        else:
            dropped += 1
    return {"closed": closed, "dropped": dropped, "kept": kept}


__all__ = [
    "CLOSE_PASS_BUDGET_SECONDS",
    "DM_CLOSE_LEG_TIMEOUT_SECONDS",
    "MAX_POLL_CLOSE_AFTER",
    "DmPollClosesError",
    "close_due_dm_polls",
    "drop_dm_poll_close",
    "due_dm_poll_closes",
    "dm_poll_close_key",
    "load_dm_poll_closes",
    "save_dm_poll_closes",
    "schedule_dm_poll_close",
]
CONDS",
    "DM_CLOSE_LEG_TIMEOUT_SECONDS",
    "MAX_POLL_CLOSE_AFTER",
    "DmPollClosesError",
    "close_due_dm_polls",
    "drop_dm_poll_close",
    "due_dm_poll_closes",
    "dm_poll_close_key",
    "load_dm_poll_closes",
    "save_dm_poll_closes",
    "schedule_dm_poll_close",
]
