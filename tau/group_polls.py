"""Group polls: a poll posted as a group message, voted on in-chat.

A poll is a group message whose text is the question and whose
``poll_options`` carry the choices — the same 2-8 distinct, short,
normalised options a Tan poll enforces (see
:func:`tau.tangents.tan._clean_poll_options`).  A vote is a group
message carrying ``poll_vote``: the poll's logical identity plus the
chosen option's index.  A multiple-choice poll (``poll_multiple`` on
the poll record) lets a voter pick several options: the vote then
carries the full set in ``options`` beside the first choice in
``option``, so a peer that predates multiple polls still counts one
choice.  A close carries ``poll_close`` with the same
identity.  The identity is the one reactions and retracts already
use — the group, the poll author's destination hash, and the send
time every leg of the poll shares — so a vote or close resolves
against every member's copy of the poll, whatever leg id each holds.

A DM poll is the same shape without the group: the poll is a DM
whose text is the question, a vote is a DM carrying ``poll_vote``,
a close is a DM carrying ``poll_close``, and an unvote is a DM
carrying ``poll_unvote``; the identity is the
poll author's destination hash and the send time, and the
conversation is the peer instead of the group.  The tally below is
shared — only the conversation key differs.

The tally is derived from stored messages, never stored: one
standing vote per voter (the latest by send time, then arrival
order), votes past the close are excluded, and only a close from the
poll's own author closes it.  Vote, unvote and close records are not chat —
callers hide them from listings and render the tally on the poll
itself instead.
"""

from __future__ import annotations

from typing import Any, Collection, Dict, List, Mapping, Optional, Sequence, Tuple

from .protocol import (
    ProtocolError,
    clean_group_poll_target,
    clean_group_poll_vote,
)
from .tangents.tan import PostError, _clean_poll_options

# A vote or close names its poll by the logical identity a reaction
# uses: the poll author's destination hash and the shared send time
# of the poll's legs.
PollIdentity = Tuple[str, float]


def clean_poll_options(value: Any) -> List[str]:
    """Validate a poll's options with the Tan poll rules (2-8, distinct).

    Raises :class:`tau.tangents.tan.PostError` on a bad list, so
    callers that already handle Tan errors keep one error type.
    """
    return _clean_poll_options(value)


def is_group_poll(record: Dict[str, Any]) -> bool:
    """True when *record* is a group poll with usable options."""
    if record.get("kind") != "group":
        return False
    try:
        _clean_poll_options(record.get("poll_options"))
    except PostError:
        return False
    return True


def is_dm_poll(record: Dict[str, Any]) -> bool:
    """True when *record* is a DM poll with usable options.

    A DM record is any record that is not a group record; its kind
    is the message kind (``chat``, ``location``, ...), so the poll
    field is what marks it.
    """
    if record.get("kind") == "group":
        return False
    try:
        _clean_poll_options(record.get("poll_options"))
    except PostError:
        return False
    return True


def is_dm_poll_vote(record: Dict[str, Any]) -> bool:
    """True when *record* is a vote cast on a DM poll."""
    if record.get("kind") == "group":
        return False
    try:
        clean_group_poll_vote(record.get("poll_vote"))
    except ProtocolError:
        return False
    return True


def is_dm_poll_close(record: Dict[str, Any]) -> bool:
    """True when *record* closes a DM poll."""
    if record.get("kind") == "group":
        return False
    try:
        clean_group_poll_target(record.get("poll_close"))
    except ProtocolError:
        return False
    return True


def is_dm_poll_unvote(record: Dict[str, Any]) -> bool:
    """True when *record* withdraws a vote on a DM poll."""
    if record.get("kind") == "group":
        return False
    try:
        clean_group_poll_target(record.get("poll_unvote"))
    except ProtocolError:
        return False
    return True


def is_group_poll_vote(record: Dict[str, Any]) -> bool:
    """True when *record* is a vote cast on a group poll."""
    if record.get("kind") != "group":
        return False
    try:
        clean_group_poll_vote(record.get("poll_vote"))
    except ProtocolError:
        return False
    return True


def is_group_poll_close(record: Dict[str, Any]) -> bool:
    """True when *record* closes a group poll."""
    if record.get("kind") != "group":
        return False
    try:
        clean_group_poll_target(record.get("poll_close"))
    except ProtocolError:
        return False
    return True


def is_group_poll_unvote(record: Dict[str, Any]) -> bool:
    """True when *record* withdraws a vote on a group poll."""
    if record.get("kind") != "group":
        return False
    try:
        clean_group_poll_target(record.get("poll_unvote"))
    except ProtocolError:
        return False
    return True


def poll_identity(
    record: Dict[str, Any], own_hash: Optional[str]
) -> Optional[PollIdentity]:
    """A poll record's logical identity, or ``None`` when unresolvable.

    The author is the sender's hash for a received poll and this
    node's hash for one it sent; the send time is the legs' shared
    time (``leg_sent_at`` on a sent record, ``sent_at`` otherwise).
    Without ``own_hash`` a sent poll cannot be attributed, so it has
    no identity here.  Group and DM polls share this identity: the
    conversation (group id, or the peer) is the caller's filter, not
    part of the identity.
    """
    if record.get("poll_options") is None:
        return None
    if record.get("direction") == "out":
        author = own_hash
    else:
        author = record.get("destination")
    if not isinstance(author, str) or len(author) != 32:
        return None
    try:
        bytes.fromhex(author)
    except ValueError:
        return None
    sent_at = record.get("leg_sent_at", record.get("sent_at"))
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        return None
    return (author.lower(), float(sent_at))


def record_imported_group_poll_identities(
    mailbox: Any, records: Sequence[Dict[str, Any]]
) -> int:
    """Record durable identities for imported inbound group polls.

    A history import stores group polls without them passing through
    the wire handler, so their identities were never recorded — and
    a genuine retired-group close for an imported poll would defer
    forever once inbox retention evicted the poll record itself (see
    :meth:`tau.node.TauNode._has_retired_group_poll`).  Call this
    after each successful import with the records the import kept:
    every retained, newly inserted inbound group poll gets its
    identity recorded in the mailbox, keyed the same way the wire
    path records it.  Outbound records are skipped — a poll this
    node sent is attributed to itself, never to a peer whose close
    must validate.  Best-effort: a mailbox failure never fails the
    import; the messages are already in.  Returns how many
    identities were recorded.
    """
    recorded = 0
    for record in records:
        if not isinstance(record, dict):
            continue
        if record.get("direction") == "out":
            continue
        if not is_group_poll(record):
            continue
        identity = poll_identity(record, None)
        if identity is None:
            continue
        try:
            if mailbox.record_group_poll_identity(
                identity[0], record.get("group"), identity[1]
            ):
                recorded += 1
        except (OSError, ValueError, TypeError):
            continue
    return recorded


def _logical_sent_at(record: Dict[str, Any]) -> Optional[float]:
    """The send time every leg of *record* shares.

    A sent record carries it under ``leg_sent_at`` (its own
    ``sent_at`` is the local record time); a received record's
    ``sent_at`` already is the shared time.
    """
    sent_at = record.get("leg_sent_at", record.get("sent_at"))
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        return None
    return float(sent_at)


def _record_author(
    record: Dict[str, Any], own_hash: Optional[str]
) -> Optional[str]:
    """The destination hash that sent *record*, or ``None``."""
    if record.get("direction") == "out":
        author = own_hash
    else:
        author = record.get("destination")
    if not isinstance(author, str) or len(author) != 32:
        return None
    try:
        bytes.fromhex(author)
    except ValueError:
        return None
    return author.lower()


def _standing_vote_options(
    vote: Dict[str, Any], options: Sequence[str], multiple: bool
) -> Optional[List[int]]:
    """The option indices a stored vote stands for, or ``None``.

    On a multiple-choice poll a vote stands for its ``options`` set
    when that set is usable (distinct, in range, non-empty), else it
    falls back to its single ``option`` — the shape a peer that
    predates multiple polls recorded.  On a single-choice poll only
    the single ``option`` ever counts, even when the record carries
    an ``options`` set.  ``None`` means the vote names no usable
    option at all and counts for nothing.
    """
    if multiple:
        raw = vote.get("options")
        if (
            isinstance(raw, list)
            and raw
            and all(
                isinstance(index, int)
                and not isinstance(index, bool)
                and 0 <= index < len(options)
                for index in raw
            )
        ):
            return sorted(set(raw))
    option = vote.get("option")
    if (
        isinstance(option, int)
        and not isinstance(option, bool)
        and 0 <= option < len(options)
    ):
        return [option]
    return None


def _poll_tally(
    messages: Sequence[Dict[str, Any]],
    poll: Dict[str, Any],
    *,
    own_hash: Optional[str] = None,
    is_vote: Any = None,
    is_close: Any = None,
    is_unvote: Any = None,
    conversation_field: str = "group",
    conversation_ids: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Derive a poll's tally from the conversation's stored messages.

    ``messages`` is the conversation's history (any order); ``poll``
    is the poll record.  The conversation is the field that keys the
    history — ``"group"`` for a group poll, ``"destination"`` (the
    peer) for a DM poll — and ``is_vote`` / ``is_close`` pick the
    vote and close records out of it, while ``is_unvote`` (group
    and DM polls) picks the records that withdraw a vote.  Returns the
    options, the vote count per option, the total number of voters,
    whether the poll is closed, whether it is multiple-choice, and one
    voter record per standing vote — ``{"author", "name", "option",
    "options", "voted_at"}``, newest vote first, where ``options`` is
    the full set the voter stands for and ``option`` its first choice
    — plus this node's own standing vote under ``"my_vote"`` (an
    option index, or the list of them on a multiple-choice poll, or
    ``None``).  On a multiple-choice poll the per-option counts can
    sum past ``total``: one voter stands for several options.
    ``conversation_ids`` widens the conversation to several ids —
    a group poll's rename lineage — so votes, unvotes and closes
    recorded under a successor id still count toward a poll posted
    under a predecessor id.  Without it the conversation is just
    the poll's own id.
    """
    options = _clean_poll_options(poll.get("poll_options"))
    multiple = bool(poll.get("poll_multiple"))
    identity = poll_identity(poll, own_hash)
    conversation = poll.get(conversation_field)
    if identity is None or not isinstance(conversation, str):
        return {
            "options": options,
            "counts": [0] * len(options),
            "total": 0,
            "closed": False,
            "multiple": multiple,
            "voters": [],
            "my_vote": None,
        }
    conversations = (
        {conversation}
        if conversation_ids is None
        else {str(item) for item in conversation_ids}
    )
    author, _sent_at = identity
    # The earliest close from the poll's own author freezes the
    # tally: votes sent after it do not count, like a Tan poll's
    # close cutoff.  A close from anyone else is not a close.
    cutoff: Optional[float] = None
    for record in messages:
        if record.get(conversation_field) not in conversations or not is_close(
            record
        ):
            continue
        target = record["poll_close"]
        if (target["author"], target["sent_at"]) != identity:
            continue
        if _record_author(record, own_hash) != author:
            continue
        close_at = _logical_sent_at(record)
        if close_at is None:
            continue
        if cutoff is None or close_at < cutoff:
            cutoff = close_at
    # One standing vote per voter: the latest word wins, whether it
    # is a vote or an unvote — voting again changes your vote, and
    # unvoting withdraws it, leaving no standing vote behind.  An
    # unvote stamped after the close cutoff is ignored like a late
    # vote: the tally froze at the close.
    standing: Dict[str, Dict[str, Any]] = {}
    for record in messages:
        if record.get(conversation_field) not in conversations:
            continue
        vote = None
        unvote = None
        if is_vote is not None and is_vote(record):
            vote = record["poll_vote"]
        elif is_unvote is not None and is_unvote(record):
            unvote = record["poll_unvote"]
        else:
            continue
        # A vote wraps its target with the option; an unvote (like a
        # close) is the target itself.
        target = vote["target"] if vote is not None else unvote
        if (target["author"], target["sent_at"]) != identity:
            continue
        sent_at = _logical_sent_at(record)
        if sent_at is None:
            continue
        if cutoff is not None and sent_at > cutoff:
            continue
        voter = _record_author(record, own_hash)
        if voter is None:
            continue
        key = (sent_at, int(record.get("seq") or 0))
        previous = standing.get(voter)
        if previous is not None and key <= previous["_key"]:
            continue
        if vote is not None:
            chosen = _standing_vote_options(vote, options, multiple)
            if chosen is None:
                continue
            # The vote's declared option is its first choice; the
            # sorted set only orders the counting, so keep the
            # declared one when it is part of the set.
            declared = vote.get("option")
            first = declared if declared in chosen else chosen[0]
            standing[voter] = {
                "_key": key,
                "author": voter,
                "name": str(record.get("from") or ""),
                "option": first,
                "options": chosen,
                "voted_at": sent_at,
            }
        else:
            # The voter's latest word is an unvote: no standing vote
            # — but the key stays, so an older vote cannot resurrect
            # under it, and a later vote can still replace it.
            standing[voter] = {"_key": key, "option": None}
    voters = [
        {
            "author": vote["author"],
            "name": vote["name"],
            "option": vote["option"],
            "options": list(vote["options"]),
            "voted_at": vote["voted_at"],
        }
        for vote in sorted(
            (
                vote
                for vote in standing.values()
                if vote.get("option") is not None
            ),
            key=lambda vote: (
                -vote["voted_at"],
                vote["name"].lower(),
                vote["author"],
            ),
        )
    ]
    counts = [0] * len(options)
    for vote in voters:
        for option in vote["options"]:
            counts[int(option)] += 1
    my_vote: Any = None
    if own_hash is not None:
        own = standing.get(own_hash.lower())
        if own is not None:
            my_vote = (
                list(own["options"]) if multiple else own.get("option")
            )
    return {
        "options": options,
        "counts": counts,
        "total": len(voters),
        "closed": cutoff is not None,
        "multiple": multiple,
        "voters": voters,
        "my_vote": my_vote,
    }


def group_poll_tally(
    messages: Sequence[Dict[str, Any]],
    poll: Dict[str, Any],
    *,
    own_hash: Optional[str] = None,
    conversation_ids: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Derive a group poll's tally from the group's stored messages.

    ``messages`` is the group's history (any order); ``poll`` is the
    poll record.  See :func:`_poll_tally` for the shape returned.
    ``conversation_ids`` widens the tally to a rename lineage, so
    votes recorded under a successor id count toward a poll posted
    under a predecessor id.
    """
    return _poll_tally(
        messages,
        poll,
        own_hash=own_hash,
        is_vote=is_group_poll_vote,
        is_close=is_group_poll_close,
        is_unvote=is_group_poll_unvote,
        conversation_field="group",
        conversation_ids=conversation_ids,
    )


def dm_poll_tally(
    messages: Sequence[Dict[str, Any]],
    poll: Dict[str, Any],
    *,
    own_hash: Optional[str] = None,
    conversation_ids: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Derive a DM poll's tally from the conversation's stored messages.

    ``messages`` is the DM history with the peer (any order); ``poll``
    is the poll record.  The conversation key is the peer's
    destination hash, which is ``destination`` on both sent and
    received records.  See :func:`_poll_tally` for the shape returned.
    """
    return _poll_tally(
        messages,
        poll,
        own_hash=own_hash,
        is_vote=is_dm_poll_vote,
        is_close=is_dm_poll_close,
        is_unvote=is_dm_poll_unvote,
        conversation_field="destination",
        conversation_ids=conversation_ids,
    )


def attach_group_poll_tallies(
    messages: Sequence[Dict[str, Any]],
    *,
    own_hash: Optional[str] = None,
    lineages: Optional[Mapping[str, Collection[str]]] = None,
) -> None:
    """Attach a ``poll`` tally to each group-poll record, in place.

    Vote, unvote and close records are left untouched — callers hide
    them from listings and render the tally on the poll instead.
    ``lineages`` maps a group id to its verified rename lineage; a
    poll's tally then counts votes, unvotes and closes recorded
    under any id in its lineage, so a withdrawal sent after a rename
    clears the vote in listings.  Without it each poll tallies only
    its own group's records.  The caller must pass a history that
    spans the lineages — records under a successor id are not in a
    predecessor's history otherwise.
    """
    for record in messages:
        if is_group_poll(record):
            lineage = None
            if lineages is not None:
                lineage = lineages.get(str(record.get("group") or ""))
            record["poll"] = group_poll_tally(
                messages,
                record,
                own_hash=own_hash,
                conversation_ids=lineage,
            )


def attach_dm_poll_tallies(
    messages: Sequence[Dict[str, Any]],
    *,
    own_hash: Optional[str] = None,
) -> None:
    """Attach a ``poll`` tally to each DM-poll record, in place.

    Vote, unvote and close records are left untouched — callers hide them
    from listings and render the tally on the poll instead.
    """
    for record in messages:
        if is_dm_poll(record):
            record["poll"] = dm_poll_tally(
                messages, record, own_hash=own_hash
            )
