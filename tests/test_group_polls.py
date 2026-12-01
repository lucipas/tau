from __future__ import annotations

import pytest

from tau.group_polls import (
    attach_dm_poll_tallies,
    attach_group_poll_tallies,
    clean_poll_options,
    dm_poll_tally,
    group_poll_tally,
    is_dm_poll,
    is_dm_poll_close,
    is_dm_poll_unvote,
    is_dm_poll_vote,
    is_group_poll,
    is_group_poll_close,
    is_group_poll_unvote,
    is_group_poll_vote,
    poll_identity,
)
from tau.tangents.tan import PostError

ALICE = "ab" * 16
BOB = "cd" * 16
CAROL = "ef" * 16
GROUP = "12" * 16
OWN = ALICE


def _record(
    *,
    text="which day?",
    sender=ALICE,
    direction="in",
    sent_at=1000.0,
    seq=1,
    group=GROUP,
    **extra,
):
    record = {
        "from": sender[:8],
        "destination": sender if direction == "in" else "",
        "text": text,
        "sent_at": sent_at,
        "received_at": sent_at,
        "id": f"{seq:032x}",
        "kind": "group",
        "group": group,
        "group_name": "weekend",
        "direction": direction,
        "seq": seq,
    }
    if direction == "out":
        record["leg_sent_at"] = sent_at
    record.update(extra)
    return record


def _poll(**kwargs):
    kwargs.setdefault("poll_options", ["Saturday", "Sunday"])
    return _record(**kwargs)


def _vote(poll, voter, option, sent_at, seq, options=None):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    vote = {"target": {"author": identity[0], "sent_at": identity[1]}, "option": option}
    if options is not None:
        vote["options"] = options
    return _record(
        text=f"voted: {identity}",
        sender=voter,
        direction="in" if voter != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_vote=vote,
    )


def _close(poll, closer, sent_at, seq):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    return _record(
        text="closed the poll",
        sender=closer,
        direction="in" if closer != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_close={"author": identity[0], "sent_at": identity[1]},
    )


def _unvote(poll, voter, sent_at, seq):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    return _record(
        text="withdrew vote",
        sender=voter,
        direction="in" if voter != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_unvote={"author": identity[0], "sent_at": identity[1]},
    )


def test_clean_poll_options_uses_tan_rules():
    assert clean_poll_options(["a", "b"]) == ["a", "b"]
    with pytest.raises(PostError):
        clean_poll_options(["only one"])
    with pytest.raises(PostError):
        clean_poll_options(["dup", "DUP"])


def test_record_classification():
    poll = _poll()
    assert is_group_poll(poll)
    assert not is_group_poll_vote(poll)
    assert not is_group_poll_close(poll)
    assert not is_group_poll_unvote(poll)
    vote = _vote(poll, BOB, 0, 1001.0, 2)
    assert is_group_poll_vote(vote)
    assert not is_group_poll(vote)
    close = _close(poll, ALICE, 1002.0, 3)
    assert is_group_poll_close(close)
    assert not is_group_poll(close)
    unvote = _unvote(poll, BOB, 1003.0, 4)
    assert is_group_poll_unvote(unvote)
    assert not is_group_poll_vote(unvote)
    assert not is_group_poll_close(unvote)
    assert not is_group_poll(unvote)
    assert not is_group_poll(_record(text="plain chat"))


def test_poll_identity_uses_leg_sent_at_for_sent_polls():
    poll = _poll(direction="out", sent_at=1000.0)
    poll["sent_at"] = 1005.0  # local record time, not the shared time
    assert poll_identity(poll, OWN) == (ALICE, 1000.0)
    assert poll_identity(_poll(), OWN) == (ALICE, 1000.0)
    assert poll_identity(_poll(direction="out"), None) is None


def test_tally_counts_one_standing_vote_per_voter():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2),
        _vote(poll, CAROL, 1, 1002.0, 3),
        _vote(poll, BOB, 1, 1003.0, 4),  # Bob changes his vote
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["options"] == ["Saturday", "Sunday"]
    assert tally["counts"] == [0, 2]
    assert tally["total"] == 2
    assert tally["closed"] is False
    assert tally["my_vote"] is None
    assert [v["author"] for v in tally["voters"]] == [BOB, CAROL]


def test_tally_ignores_out_of_range_options_and_other_polls():
    poll = _poll()
    other = _poll(sent_at=2000.0, seq=10)
    messages = [
        poll,
        other,
        _vote(poll, BOB, 5, 1001.0, 2),  # no such option
        _vote(other, BOB, 0, 2001.0, 11),
        _vote(poll, CAROL, 0, 1002.0, 3),
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_tally_freezes_at_author_close_only():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2),
        _close(poll, BOB, 1002.0, 3),  # not the author: no close
        _vote(poll, CAROL, 1, 1003.0, 4),
        _close(poll, ALICE, 1004.0, 5),  # the author closes
        _vote(poll, CAROL, 0, 1005.0, 6),  # after the close: excluded
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["closed"] is True
    assert tally["counts"] == [1, 1]
    assert tally["total"] == 2


def test_tally_tracks_own_vote():
    poll = _poll(sender=BOB)
    messages = [poll, _vote(poll, OWN, 1, 1001.0, 2)]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["my_vote"] == 1
    assert tally["counts"] == [0, 1]


def test_tally_multiple_poll_counts_every_selected_option():
    poll = _poll(poll_multiple=True)
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2, options=[0, 1]),
        _vote(poll, CAROL, 1, 1002.0, 3, options=[1]),
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["multiple"] is True
    assert tally["counts"] == [1, 2]
    assert tally["total"] == 2
    assert tally["my_vote"] is None
    # Newest vote first; each voter stands for their full set.
    assert [v["options"] for v in tally["voters"]] == [[1], [0, 1]]


def test_tally_multiple_poll_tracks_own_vote_as_list():
    poll = _poll(sender=BOB, poll_multiple=True)
    messages = [poll, _vote(poll, OWN, 0, 1001.0, 2, options=[0, 1])]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["my_vote"] == [0, 1]
    assert tally["counts"] == [1, 1]
    assert tally["total"] == 1


def test_tally_multiple_poll_falls_back_to_single_option():
    # A vote from a peer that predates multiple polls carries no
    # options set; it still counts its one choice.
    poll = _poll(poll_multiple=True)
    messages = [poll, _vote(poll, BOB, 1, 1001.0, 2)]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["voters"][0]["options"] == [1]


def test_tally_multiple_poll_rejects_malformed_option_set():
    # A stored vote whose options set carries an out-of-range member
    # counts only its single option, not the surviving subset: the
    # whole set is unusable, so it falls back to `option`.
    poll = _poll(poll_multiple=True)
    messages = [poll, _vote(poll, BOB, 0, 1001.0, 2, options=[0, 1, 99])]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["voters"][0]["options"] == [0]


def test_tally_single_poll_ignores_options_set():
    poll = _poll()
    messages = [poll, _vote(poll, BOB, 0, 1001.0, 2, options=[0, 1])]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["multiple"] is False
    assert tally["counts"] == [1, 0]
    assert tally["voters"][0]["options"] == [0]


def test_tally_multiple_poll_revote_replaces_set():
    poll = _poll(poll_multiple=True)
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2, options=[0]),
        _vote(poll, BOB, 1, 1002.0, 3, options=[1]),
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1


def test_tally_multiple_poll_unvote_withdraws_all():
    poll = _poll(poll_multiple=True)
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2, options=[0, 1]),
        _unvote(poll, BOB, 1002.0, 3),
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 0]
    assert tally["total"] == 0


def test_attach_tallies_leaves_votes_untouched():
    poll = _poll()
    vote = _vote(poll, BOB, 0, 1001.0, 2)
    messages = [poll, vote]
    attach_group_poll_tallies(messages, own_hash=OWN)
    assert messages[0]["poll"]["counts"] == [1, 0]
    assert "poll" not in messages[1]


def test_tally_unvote_withdraws_standing_vote():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2),
        _vote(poll, CAROL, 1, 1002.0, 3),
        _unvote(poll, BOB, 1003.0, 4),  # Bob takes his vote back
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1
    assert [v["author"] for v in tally["voters"]] == [CAROL]


def test_tally_unvote_then_vote_restores_vote():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2),
        _unvote(poll, BOB, 1002.0, 3),
        _vote(poll, BOB, 1, 1003.0, 4),  # Bob votes again
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1


def test_tally_unvote_without_vote_changes_nothing():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, CAROL, 0, 1001.0, 2),
        _unvote(poll, BOB, 1002.0, 3),  # Bob never voted
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_tally_unvote_after_close_is_ignored():
    poll = _poll()
    messages = [
        poll,
        _vote(poll, BOB, 0, 1001.0, 2),
        _close(poll, ALICE, 1002.0, 3),  # the author closes
        _unvote(poll, BOB, 1003.0, 4),  # after the close: ignored
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["closed"] is True
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_tally_unvote_targets_other_poll_ignored():
    poll = _poll()
    other = _poll(sent_at=2000.0, seq=10)
    messages = [
        poll,
        other,
        _vote(poll, BOB, 0, 1001.0, 2),
        _unvote(other, BOB, 2001.0, 11),  # names the other poll
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_tally_tracks_own_unvote():
    poll = _poll(sender=BOB)
    messages = [
        poll,
        _vote(poll, OWN, 1, 1001.0, 2),
        _unvote(poll, OWN, 1002.0, 3),
    ]
    tally = group_poll_tally(messages, poll, own_hash=OWN)
    assert tally["my_vote"] is None
    assert tally["counts"] == [0, 0]
    assert tally["total"] == 0


def test_attach_tallies_count_successor_unvote_through_lineage():
    # A vote withdrawn under the successor id clears the poll posted
    # under the predecessor — but only when the caller supplies the
    # lineage; without it the display tally keeps the stale vote.
    # A vote under an unrelated group id never counts, lineage or not.
    successor = "34" * 16
    other = "56" * 16
    poll = _poll()
    identity = poll_identity(poll, OWN)
    assert identity is not None
    vote = _vote(poll, BOB, 0, 1001.0, 2)
    unvote = _record(
        text="withdrew vote",
        sender=BOB,
        sent_at=1003.0,
        seq=4,
        group=successor,
        poll_unvote={"author": identity[0], "sent_at": identity[1]},
    )
    stray = _record(
        text="voted: Sunday",
        sender=CAROL,
        sent_at=1002.0,
        seq=3,
        group=other,
        poll_vote={
            "target": {"author": identity[0], "sent_at": identity[1]},
            "option": 1,
        },
    )
    history = [poll, vote, unvote, stray]
    attach_group_poll_tallies(history, own_hash=OWN)
    assert poll["poll"]["total"] == 1
    assert poll["poll"]["counts"] == [1, 0]
    attach_group_poll_tallies(
        history,
        own_hash=OWN,
        lineages={GROUP: [successor, GROUP]},
    )
    assert poll["poll"]["total"] == 0
    assert poll["poll"]["counts"] == [0, 0]
    assert poll["poll"]["voters"] == []


# --- DM polls: the same shape without the group ------------------------


def _dm_record(
    *,
    text="which day?",
    sender=ALICE,
    direction="out",
    sent_at=1000.0,
    seq=1,
    peer=BOB,
    **extra,
):
    """A DM record with *peer*: the conversation partner.

    ``destination`` is the peer on both sides — the sender for a
    received record, the recipient for one this node sent — so the
    tally can key the conversation on it.  A received record's
    sender is its peer, so ``sender`` must equal ``peer`` when
    ``direction`` is ``"in"``.
    """
    record = {
        "from": sender[:8],
        "destination": sender if direction == "in" else peer,
        "text": text,
        "sent_at": sent_at,
        "received_at": sent_at,
        "id": f"{seq:032x}",
        "kind": "chat",
        "direction": direction,
        "seq": seq,
    }
    if direction == "out":
        record["leg_sent_at"] = sent_at
    record.update(extra)
    return record


def _dm_poll(**kwargs):
    kwargs.setdefault("poll_options", ["Saturday", "Sunday"])
    return _dm_record(**kwargs)


def _dm_vote(poll, voter, option, sent_at, seq):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    return _dm_record(
        text=f"voted: {identity}",
        sender=voter,
        direction="in" if voter != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_vote={"target": {"author": identity[0], "sent_at": identity[1]}, "option": option},
    )


def _dm_close(poll, closer, sent_at, seq):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    return _dm_record(
        text="closed the poll",
        sender=closer,
        direction="in" if closer != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_close={"author": identity[0], "sent_at": identity[1]},
    )


def _dm_unvote(poll, voter, sent_at, seq):
    identity = poll_identity(poll, OWN)
    assert identity is not None
    return _dm_record(
        text="withdrew vote",
        sender=voter,
        direction="in" if voter != OWN else "out",
        sent_at=sent_at,
        seq=seq,
        poll_unvote={"author": identity[0], "sent_at": identity[1]},
    )


def test_dm_record_classification():
    poll = _dm_poll()
    assert is_dm_poll(poll)
    assert not is_dm_poll_vote(poll)
    assert not is_dm_poll_close(poll)
    assert not is_group_poll(poll)
    vote = _dm_vote(poll, BOB, 0, 1001.0, 2)
    assert is_dm_poll_vote(vote)
    assert not is_dm_poll(vote)
    close = _dm_close(poll, ALICE, 1002.0, 3)
    assert is_dm_poll_close(close)
    assert not is_dm_poll(close)
    unvote = _dm_unvote(poll, BOB, 1003.0, 4)
    assert is_dm_poll_unvote(unvote)
    assert not is_dm_poll_vote(unvote)
    assert not is_dm_poll_close(unvote)
    assert not is_dm_poll(unvote)
    assert not is_dm_poll(_dm_record(text="plain chat"))
    # A group poll is not a DM poll, and a DM poll is not a group poll.
    assert not is_dm_poll(_poll())
    assert not is_group_poll(_dm_poll())


def test_dm_poll_identity_uses_leg_sent_at_for_sent_polls():
    poll = _dm_poll(direction="out", sent_at=1000.0)
    poll["sent_at"] = 1005.0  # local record time, not the shared time
    assert poll_identity(poll, OWN) == (ALICE, 1000.0)
    assert poll_identity(_dm_poll(), OWN) == (ALICE, 1000.0)
    assert poll_identity(_dm_poll(direction="out"), None) is None


def test_dm_tally_counts_one_standing_vote_per_voter():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_vote(poll, BOB, 1, 1003.0, 3),  # Bob changes his vote
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["options"] == ["Saturday", "Sunday"]
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1
    assert tally["closed"] is False
    assert tally["my_vote"] is None


def test_dm_tally_ignores_other_conversations_and_polls():
    poll = _dm_poll()
    other_peer = _dm_poll(peer=CAROL, sent_at=2000.0, seq=10)
    messages = [
        poll,
        other_peer,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        # A vote in the other conversation names the same identity
        # but belongs to another peer: it must not count here.
        _dm_record(
            text="voted",
            sender=CAROL,
            sent_at=2001.0,
            seq=11,
            peer=CAROL,
            poll_vote={
                "target": {"author": ALICE, "sent_at": 1000.0},
                "option": 1,
            },
        ),
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_dm_tally_freezes_at_author_close_only():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_close(poll, BOB, 1002.0, 3),  # not the author: no close
        _dm_vote(poll, BOB, 1, 1003.0, 4),  # Bob changes his vote
        _dm_close(poll, ALICE, 1004.0, 5),  # the author closes
        _dm_vote(poll, BOB, 0, 1005.0, 6),  # after the close: excluded
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["closed"] is True
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1


def test_dm_tally_tracks_own_vote():
    poll = _dm_poll(sender=BOB, direction="in", peer=BOB)
    messages = [poll, _dm_vote(poll, OWN, 1, 1001.0, 2)]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["my_vote"] == 1
    assert tally["counts"] == [0, 1]


def test_dm_tally_unvote_withdraws_standing_vote():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_vote(poll, OWN, 1, 1002.0, 3),
        _dm_unvote(poll, BOB, 1003.0, 4),  # Bob takes his vote back
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1
    assert [v["author"] for v in tally["voters"]] == [OWN]


def test_dm_tally_unvote_then_vote_restores_vote():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_unvote(poll, BOB, 1002.0, 3),
        _dm_vote(poll, BOB, 1, 1003.0, 4),  # Bob votes again
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [0, 1]
    assert tally["total"] == 1


def test_dm_tally_unvote_without_vote_changes_nothing():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_unvote(poll, OWN, 1002.0, 3),  # we never voted
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_dm_tally_unvote_after_close_is_ignored():
    poll = _dm_poll()
    messages = [
        poll,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_close(poll, ALICE, 1002.0, 3),  # the author closes
        _dm_unvote(poll, BOB, 1003.0, 4),  # after the close: ignored
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["closed"] is True
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_dm_tally_unvote_targets_other_poll_ignored():
    poll = _dm_poll()
    other = _dm_poll(peer=CAROL, sent_at=2000.0, seq=10)
    messages = [
        poll,
        other,
        _dm_vote(poll, BOB, 0, 1001.0, 2),
        _dm_unvote(other, BOB, 2001.0, 11),  # names the other poll
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["counts"] == [1, 0]
    assert tally["total"] == 1


def test_dm_tally_tracks_own_unvote():
    poll = _dm_poll(sender=BOB, direction="in", peer=BOB)
    messages = [
        poll,
        _dm_vote(poll, OWN, 1, 1001.0, 2),
        _dm_unvote(poll, OWN, 1002.0, 3),
    ]
    tally = dm_poll_tally(messages, poll, own_hash=OWN)
    assert tally["my_vote"] is None
    assert tally["counts"] == [0, 0]
    assert tally["total"] == 0


def test_attach_dm_tallies_leaves_votes_untouched():
    poll = _dm_poll()
    vote = _dm_vote(poll, BOB, 0, 1001.0, 2)
    unvote = _dm_unvote(poll, BOB, 1002.0, 3)
    messages = [poll, vote, unvote]
    attach_dm_poll_tallies(messages, own_hash=OWN)
    assert messages[0]["poll"]["counts"] == [0, 0]
    assert "poll" not in messages[1]
    assert "poll" not in messages[2]
