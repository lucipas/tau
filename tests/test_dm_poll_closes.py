from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest

from tau.config import TauConfig
from tau.dm_poll_closes import (
    CLOSE_PASS_BUDGET_SECONDS,
    MAX_POLL_CLOSE_AFTER,
    DmPollClosesError,
    close_due_dm_polls,
    drop_dm_poll_close,
    due_dm_poll_closes,
    dm_poll_close_key,
    load_dm_poll_closes,
    schedule_dm_poll_close,
)
from tau.inbox import Inbox
from tau.node import TauNode

OWN_HASH = "ab" * 16
PEER_HASH = "cd" * 16
OTHER_HASH = "ef" * 16
POLL_ID = "a1" * 16


def _key(peer=PEER_HASH, author=OWN_HASH, sent_at=1000.0):
    return dm_poll_close_key(peer, author, sent_at)


def _poll_record(*, author=OWN_HASH, sent_at=1000.0, direction="out"):
    record = {
        "from": "bob" if direction == "out" else "alice",
        "destination": PEER_HASH,
        "text": "which day?",
        "sent_at": 1001.0,
        "received_at": 1001.0,
        "id": POLL_ID,
        "kind": "chat",
        "direction": direction,
        "poll_options": ["Saturday", "Sunday"],
    }
    if direction == "out":
        record["leg_sent_at"] = sent_at
    else:
        record["destination"] = author
        record["sent_at"] = sent_at
    return record


def _close_record(*, author=OWN_HASH, sent_at=1000.0, direction="out"):
    # A close this node sent is an "out" record to the peer; a close
    # from someone else arrives "in" from the peer.
    return {
        "from": "bob" if direction == "out" else "alice",
        "destination": PEER_HASH,
        "text": "closed the poll",
        "sent_at": 1004.0,
        "received_at": 1005.0,
        "id": "c" * 31 + "1",
        "kind": "chat",
        "direction": direction,
        "poll_close": {"author": author, "sent_at": sent_at},
    }


class _FakeNode:
    """A serving node stub: a peer, an inbox, and a canned DM send."""

    def __init__(self, tmp_path, *, send_result=None):
        self.destination_hexhash = OWN_HASH
        self.config = SimpleNamespace(
            dm_poll_closes_path=tmp_path / "dm-poll-closes.json"
        )
        self._stop_event = threading.Event()
        self.inbox = Inbox(tmp_path / "inbox.json")
        self.mailbox = SimpleNamespace(
            is_sent_retracted=lambda *args, **kwargs: False,
        )
        self.send_calls = []
        self.send_result = (
            {"ok": True, "id": "f" * 32} if send_result is None else send_result
        )
        self.send_error = None

    def send_message(self, peer, text, **kwargs):
        self.send_calls.append((peer, text, kwargs))
        if self.send_error is not None:
            raise self.send_error
        return dict(self.send_result)


def _seed_poll(node, **kwargs):
    node.inbox.append(_poll_record(**kwargs))


def _schedule(path, **kwargs):
    kwargs.setdefault("peer", PEER_HASH)
    kwargs.setdefault("author", OWN_HASH)
    kwargs.setdefault("sent_at", 1000.0)
    kwargs.setdefault("close_at", 2000.0)
    kwargs.setdefault("message_id", POLL_ID)
    kwargs.setdefault("now", 1000.0)
    return schedule_dm_poll_close(path, **kwargs)


def test_schedule_and_load_round_trip(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    close_at = _schedule(path, close_at=5000.0)
    assert close_at == 5000.0
    assert load_dm_poll_closes(path) == {
        _key(): {
            "peer": PEER_HASH,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 5000.0,
            "id": POLL_ID,
        }
    }


def test_schedule_replaces_the_deadline_for_the_same_poll(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, close_at=5000.0)
    _schedule(path, close_at=9000.0)
    assert load_dm_poll_closes(path)[_key()]["close_at"] == 9000.0


def test_schedule_refuses_a_deadline_in_the_past(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    with pytest.raises(DmPollClosesError, match="in the future"):
        _schedule(path, close_at=500.0)
    assert load_dm_poll_closes(path) == {}


def test_schedule_refuses_bad_peer_author_times_or_id(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    with pytest.raises(DmPollClosesError, match="not a peer hash"):
        _schedule(path, peer="short")
    with pytest.raises(DmPollClosesError, match="not a author hash"):
        _schedule(path, author="short")
    with pytest.raises(DmPollClosesError, match="not a close time"):
        _schedule(path, close_at=-5.0)
    with pytest.raises(DmPollClosesError, match="not a message id"):
        _schedule(path, message_id="short")
    assert load_dm_poll_closes(path) == {}


def test_due_returns_only_due_closes_soonest_first(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, sent_at=1000.0, close_at=3000.0)
    _schedule(path, sent_at=2000.0, close_at=2000.0)
    _schedule(path, sent_at=3000.0, close_at=9000.0)
    due = due_dm_poll_closes(path, now=2500.0)
    assert [entry["sent_at"] for _, entry in due] == [2000.0]
    due = due_dm_poll_closes(path, now=3500.0)
    assert [entry["sent_at"] for _, entry in due] == [2000.0, 1000.0]
    assert due_dm_poll_closes(path, now=1000.0) == []


def test_drop_removes_only_the_named_close(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, sent_at=1000.0, close_at=5000.0)
    _schedule(path, sent_at=2000.0, close_at=6000.0)
    assert drop_dm_poll_close(path, PEER_HASH, OWN_HASH, 1000.0) is True
    assert drop_dm_poll_close(path, PEER_HASH, OWN_HASH, 1000.0) is False
    assert list(load_dm_poll_closes(path)) == [_key(sent_at=2000.0)]


def test_load_missing_file_is_empty_and_corrupt_file_raises(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    assert load_dm_poll_closes(path) == {}
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(DmPollClosesError, match="unusable"):
        load_dm_poll_closes(path)
    path.write_text(json.dumps({_key(): {"peer": "short"}}), encoding="utf-8")
    with pytest.raises(DmPollClosesError, match="not a peer hash"):
        load_dm_poll_closes(path)
    path.write_text(
        json.dumps(
            {
                _key(): {
                    "peer": PEER_HASH,
                    "author": OWN_HASH,
                    "sent_at": 1000.0,
                    "close_at": 5000.0,
                    "id": POLL_ID,
                },
                "bogus-key": {
                    "peer": PEER_HASH,
                    "author": OWN_HASH,
                    "sent_at": 2000.0,
                    "close_at": 5000.0,
                    "id": POLL_ID,
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(DmPollClosesError, match="does not match its entry"):
        load_dm_poll_closes(path)


def test_close_due_dm_polls_closes_and_drops(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, sent_at=1000.0, close_at=2000.0)
    _schedule(path, sent_at=2000.0, close_at=9000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.send_calls) == 1
    peer, text, kwargs = node.send_calls[0]
    assert peer == PEER_HASH
    assert text == "closed the poll"
    assert kwargs["poll_close"] == {"author": OWN_HASH, "sent_at": 1000.0}
    assert load_dm_poll_closes(path) == {
        _key(sent_at=2000.0): {
            "peer": PEER_HASH,
            "author": OWN_HASH,
            "sent_at": 2000.0,
            "close_at": 9000.0,
            "id": POLL_ID,
        }
    }


def test_close_due_dm_polls_closes_a_poll_whose_record_is_gone(tmp_path):
    # A missing poll record is not the poll being gone: the sent
    # inbox evicts it after 500 newer sent records, and a local
    # delete or prune removes it too.  The schedule entry is the
    # durable state — it names the poll and proves it went out from
    # here — so the close still goes out from the entry alone.
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)  # no poll seeded

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.send_calls) == 1
    assert node.send_calls[0][2]["poll_close"] == {
        "author": OWN_HASH,
        "sent_at": 1000.0,
    }
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_poll_with_a_close_on_record(tmp_path):
    # The poll record is gone, but its author's close is on record:
    # the poll is already closed — drop the schedule, do not re-send.
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)  # no poll seeded
    node.inbox.append(_close_record())

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.send_calls == []
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_close_from_someone_else(tmp_path):
    # A close on record from anyone but the poll's author is not a
    # close: with no poll record and no author close, the close
    # still goes out.
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)  # no poll seeded
    node.inbox.append(
        _close_record(author=OTHER_HASH, direction="in")
    )

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.send_calls) == 1
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_retracted_poll(tmp_path):
    # The poll record is gone and this node retracted the poll: the
    # sent-retraction marker is the durable record that it is gone
    # on purpose, so the schedule is dropped instead of re-sent.
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)  # no poll seeded: the retract removed it
    node.mailbox = SimpleNamespace(
        is_sent_retracted=lambda *args, **kwargs: True,
    )

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.send_calls == []
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_poll_that_is_not_ours(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, author=OTHER_HASH)
    node = _FakeNode(tmp_path)
    _seed_poll(node, author=OTHER_HASH, direction="in")

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.send_calls == []
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_manually_closed_poll(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.inbox.append(_close_record())

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.send_calls == []
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_drops_a_refused_close(tmp_path):
    from tau.node import PeerRefusedError

    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.send_error = PeerRefusedError("peer rejected the request")

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_keeps_transient_failures(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.send_error = RuntimeError("reticulum is down")

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert load_dm_poll_closes(path) == {
        _key(): {
            "peer": PEER_HASH,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
            "id": POLL_ID,
        }
    }


def test_close_due_dm_polls_keeps_a_close_that_reached_no_peer(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(
        tmp_path,
        send_result={"ok": False, "error": "could not queue: outbox is full"},
    )
    _seed_poll(node)

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert load_dm_poll_closes(path) == {
        _key(): {
            "peer": PEER_HASH,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
            "id": POLL_ID,
        }
    }
    # The first failure backs off 30s: the close is not due again
    # until 2530, even though its deadline has passed.
    assert due_dm_poll_closes(path, now=2529.0) == []
    result = close_due_dm_polls(path, node, now=2520.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 0}
    assert len(node.send_calls) == 1
    assert due_dm_poll_closes(path, now=2530.0) != []


def test_close_due_dm_polls_counts_a_queued_close_as_closed(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(
        tmp_path,
        send_result={"ok": True, "queued": True, "id": "f" * 32},
    )
    _seed_poll(node)

    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_stops_when_asked_or_over_budget(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path, sent_at=1000.0, close_at=2000.0)
    _schedule(path, sent_at=2000.0, close_at=2000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    _seed_poll(node, sent_at=2000.0)

    result = close_due_dm_polls(path, node, now=2500.0, should_stop=lambda: True)
    assert result == {"closed": 0, "dropped": 0, "kept": 2}
    assert node.send_calls == []

    result = close_due_dm_polls(
        path, node, now=2500.0, deadline=time.monotonic() - 1.0
    )
    assert result == {"closed": 0, "dropped": 0, "kept": 2}
    assert node.send_calls == []


def test_close_retry_backoff_doubles_on_each_failure(tmp_path):
    from tau.dm_poll_closes import _close_backoff_until

    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(
        tmp_path,
        send_result={"ok": False, "error": "could not queue: outbox is full"},
    )
    _seed_poll(node)
    # 30s after the first failure, 60s after the second, 120s
    # after the third — and the deadline itself never moves.
    close_due_dm_polls(path, node, now=2500.0)
    assert _close_backoff_until(path, _key()) == 2530.0
    close_due_dm_polls(path, node, now=2530.0)
    assert _close_backoff_until(path, _key()) == 2590.0
    close_due_dm_polls(path, node, now=2590.0)
    assert _close_backoff_until(path, _key()) == 2710.0
    assert load_dm_poll_closes(path)[_key()]["close_at"] == 2000.0


def test_close_backoff_clears_once_the_close_lands(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(
        tmp_path,
        send_result={"ok": False, "error": "could not queue: outbox is full"},
    )
    _seed_poll(node)
    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert due_dm_poll_closes(path, now=2520.0) == []

    # The close lands on the retry: the schedule is dropped and the
    # backoff with it, so a fresh schedule for the same poll is due
    # on its own deadline, not the old retry time.
    node.send_result = {"ok": True, "id": "f" * 32}
    result = close_due_dm_polls(path, node, now=2530.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    _schedule(path, close_at=3000.0, now=2600.0)
    assert [entry["close_at"] for _, entry in due_dm_poll_closes(path, now=3050.0)] == [
        3000.0
    ]


def test_close_due_dm_polls_skips_a_corrupt_schedule_file(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    path.write_text("{not json", encoding="utf-8")
    node = _FakeNode(tmp_path)
    result = close_due_dm_polls(path, node, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 0}
    assert node.send_calls == []


def test_node_close_hook_skips_without_a_schedule_path(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = SimpleNamespace(config=SimpleNamespace(), _stop_event=threading.Event())
    TauNode._close_due_dm_polls(node)
    assert load_dm_poll_closes(path) == {
        _key(): {
            "peer": PEER_HASH,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
            "id": POLL_ID,
        }
    }


def test_node_close_hook_closes_through_the_node(tmp_path):
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    TauNode._close_due_dm_polls(node)
    assert len(node.send_calls) == 1
    assert node.send_calls[0][2]["poll_close"] == {
        "author": OWN_HASH,
        "sent_at": 1000.0,
    }
    assert load_dm_poll_closes(path) == {}


def test_close_due_dm_polls_closes_a_real_poll(tmp_path):
    from tau.peers import Peer, PeerRegistry

    config = TauConfig.resolve(data_dir=tmp_path, name="alice")
    node = TauNode(config, registry=PeerRegistry(config.peers_path))
    node.destination = SimpleNamespace(
        hexhash=OWN_HASH, hash=bytes.fromhex(OWN_HASH)
    )
    node.reticulum = object()  # started enough for queueing
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == PEER_HASH:
            now = time.time()
            return Peer(
                destination_hash=bytes.fromhex(target),
                name="bob",
                hops=1,
                first_seen=now,
                last_seen=now,
                public_key=b"\x00" * 64,
            )
        from tau.node import NodeError

        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    sent = node.send_message(
        PEER_HASH, "which day?", poll_options=["Saturday", "Sunday"]
    )
    assert sent["ok"] is True
    history = node.inbox.list_messages(
        limit=None, peer=PEER_HASH, direction=None
    )
    poll = next(
        record
        for record in history
        if record.get("poll_options") is not None
    )
    poll_sent_at = poll["leg_sent_at"]
    path = tmp_path / "dm-poll-closes.json"
    schedule_dm_poll_close(
        path,
        PEER_HASH,
        OWN_HASH,
        poll_sent_at,
        poll_sent_at + 3600.0,
        message_id=poll["id"],
        now=poll_sent_at,
    )

    result = close_due_dm_polls(path, node, now=poll_sent_at + 3700.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert load_dm_poll_closes(path) == {}
    # The close went to the peer as a DM carrying the poll_close
    # target.
    from tau.group_polls import dm_poll_tally
    from tau.protocol import parse_message

    close_calls = [call for call in calls if call[1] == "/tau/message"]
    assert len(close_calls) == 2  # poll + close to the peer
    parsed = parse_message(close_calls[1][2])
    assert parsed["poll_close"] == {
        "author": OWN_HASH,
        "sent_at": poll_sent_at,
    }
    history = node.inbox.list_messages(
        limit=None, peer=PEER_HASH, direction=None
    )
    poll = next(
        record
        for record in history
        if record.get("poll_options") is not None
    )
    assert dm_poll_tally(history, poll, own_hash=OWN_HASH)["closed"] is True


def test_close_retries_without_a_give_up(tmp_path):
    # Like the Tan and group closes this mirrors, the backoff is a
    # spacing, not a give-up: a close that reaches no peer keeps
    # retrying at the capped delay until it lands or is dropped,
    # because a close that stops retrying would leave the poll open
    # past its deadline.
    path = tmp_path / "dm-poll-closes.json"
    _schedule(path)
    node = _FakeNode(
        tmp_path,
        send_result={"ok": False, "error": "could not queue: outbox is full"},
    )
    _seed_poll(node)
    # Each pass is past the backoff, so every pass is a real attempt.
    assert close_due_dm_polls(path, node, now=2500.0) == {
        "closed": 0,
        "dropped": 0,
        "kept": 1,
    }
    assert close_due_dm_polls(path, node, now=6100.0) == {
        "closed": 0,
        "dropped": 0,
        "kept": 1,
    }
    assert close_due_dm_polls(path, node, now=9700.0) == {
        "closed": 0,
        "dropped": 0,
        "kept": 1,
    }
    assert _key() in load_dm_poll_closes(path)
    assert len(node.send_calls) == 3
    # Still no give-up a month past the deadline: the close keeps
    # retrying at the capped delay, like the Tan and group closes.
    assert close_due_dm_polls(path, node, now=2500.0 + 31 * 86400) == {
        "closed": 0,
        "dropped": 0,
        "kept": 1,
    }
    assert _key() in load_dm_poll_closes(path)
    assert len(node.send_calls) == 4


def test_max_close_after_is_the_seven_day_horizon():
    assert MAX_POLL_CLOSE_AFTER == 7 * 24 * 60 * 60


def test_close_pass_budget_is_shared_with_tan_and_group_closes():
    assert CLOSE_PASS_BUDGET_SECONDS == 20.0
