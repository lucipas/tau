from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest

from tau.channel_poll_closes import (
    CLOSE_PASS_BUDGET_SECONDS,
    MAX_POLL_CLOSE_AFTER,
    ChannelPollClosesError,
    close_due_channel_polls,
    drop_channel_poll_close,
    due_channel_poll_closes,
    channel_poll_close_key,
    load_channel_poll_closes,
    schedule_channel_poll_close,
)
from tau.channels import ChannelError
from tau.config import TauConfig
from tau.node import TauNode

OWN_HASH = "ab" * 16
OTHER_HASH = "cd" * 16
THIRD_HASH = "ef" * 16
CHANNEL = "general"


def _key(channel=CHANNEL, author=OWN_HASH, sent_at=1000.0):
    return channel_poll_close_key(channel, author, sent_at)


def _poll_record(*, author=OWN_HASH, sent_at=1000.0):
    return {
        "author": author,
        "created_at": sent_at,
        "channel": CHANNEL,
        "text": "which day?",
        "poll_options": ["Saturday", "Sunday"],
        "hash": "p" * 32,
        "name": "alice",
    }


def _close_record(*, author=OWN_HASH, sent_at=1000.0):
    return {
        "author": author,
        "created_at": 1004.0,
        "channel": CHANNEL,
        "text": "closed the poll",
        "poll_close": {"author": author, "sent_at": sent_at},
        "hash": "c" * 31 + "1",
        "name": "alice",
    }


class _FakeApp:
    """A channel app stub: stored history, a canned publish."""

    def __init__(self, history=None, *, publish_result=None, retractions=None):
        self._history = list(history or [])
        self._retractions = list(retractions or [])
        self.publish_result = (
            {"delivered": 1, "peers": 1, "errors": []}
            if publish_result is None
            else publish_result
        )
        self.send_calls = []
        self.send_error = None
        self.publish_calls = []
        self.publish_error = None
        self.deleted = []

    def all_history(self, channel):
        return [r for r in self._history if r.get("channel") == channel]

    def retractions(self, channel, *, limit=50):
        return [
            r for r in self._retractions if r.get("channel") == channel
        ][:limit]

    def send(self, channel, text, **kwargs):
        self.send_calls.append((channel, text, kwargs))
        if self.send_error is not None:
            raise self.send_error
        return {
            "hash": "m" * 32,
            "channel": channel,
            "text": text,
            "created_at": 2001.0,
            "author": OWN_HASH,
            **{k: v for k, v in kwargs.items() if v is not None},
        }

    def publish(self, message):
        self.publish_calls.append(message)
        if self.publish_error is not None:
            raise self.publish_error
        return dict(self.publish_result)

    def delete_message(self, message_hash):
        self.deleted.append(message_hash)
        return True


class _FakeNode:
    """A serving node stub: an identity, a schedule path, a channel app."""

    def __init__(self, tmp_path, *, app=None):
        self.destination_hexhash = OWN_HASH
        self.config = SimpleNamespace(
            channel_poll_closes_path=tmp_path / "channel-poll-closes.json"
        )
        self._stop_event = threading.Event()
        self.channel_app = app if app is not None else _FakeApp()


def _seed_poll(node, **kwargs):
    node.channel_app._history.append(_poll_record(**kwargs))


def test_schedule_and_load_round_trip(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    close_at = schedule_channel_poll_close(
        path, CHANNEL, OWN_HASH, 1000.0, 5000.0, now=1000.0
    )
    assert close_at == 5000.0
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 5000.0,
        }
    }


def test_schedule_replaces_the_deadline_for_the_same_poll(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 5000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 9000.0, now=1000.0)
    assert load_channel_poll_closes(path)[_key()]["close_at"] == 9000.0


def test_schedule_refuses_a_deadline_in_the_past(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    with pytest.raises(ChannelPollClosesError, match="in the future"):
        schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 500.0, now=1000.0)
    assert load_channel_poll_closes(path) == {}


def test_schedule_refuses_bad_channel_author_or_times(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    with pytest.raises(ChannelPollClosesError, match="not a channel name"):
        schedule_channel_poll_close(path, "", OWN_HASH, 1000.0, 5000.0, now=1000.0)
    with pytest.raises(ChannelPollClosesError, match="not a channel name"):
        schedule_channel_poll_close(
            path, "bad name!", OWN_HASH, 1000.0, 5000.0, now=1000.0
        )
    with pytest.raises(ChannelPollClosesError, match="not a author hash"):
        schedule_channel_poll_close(path, CHANNEL, "short", 1000.0, 5000.0, now=1000.0)
    with pytest.raises(ChannelPollClosesError, match="not a close time"):
        schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, -5.0, now=1000.0)
    assert load_channel_poll_closes(path) == {}


def test_due_returns_only_due_closes_soonest_first(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 3000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 2000.0, 2000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 3000.0, 9000.0, now=1000.0)
    due = due_channel_poll_closes(path, now=2500.0)
    assert [entry["sent_at"] for _, entry in due] == [2000.0]
    due = due_channel_poll_closes(path, now=3500.0)
    assert [entry["sent_at"] for _, entry in due] == [2000.0, 1000.0]
    assert due_channel_poll_closes(path, now=1000.0) == []


def test_drop_removes_only_the_named_close(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 5000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 2000.0, 6000.0, now=1000.0)
    assert drop_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0) is True
    assert drop_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0) is False
    assert list(load_channel_poll_closes(path)) == [_key(sent_at=2000.0)]


def test_load_missing_file_is_empty_and_corrupt_file_raises(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    assert load_channel_poll_closes(path) == {}
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(ChannelPollClosesError, match="unusable"):
        load_channel_poll_closes(path)
    path.write_text(json.dumps({_key(): {"channel": ""}}), encoding="utf-8")
    with pytest.raises(ChannelPollClosesError, match="not a channel name"):
        load_channel_poll_closes(path)
    path.write_text(
        json.dumps(
            {
                _key(): {
                    "channel": CHANNEL,
                    "author": OWN_HASH,
                    "sent_at": 1000.0,
                    "close_at": 5000.0,
                },
                "bogus-key": {
                    "channel": CHANNEL,
                    "author": OWN_HASH,
                    "sent_at": 2000.0,
                    "close_at": 5000.0,
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ChannelPollClosesError, match="does not match its entry"):
        load_channel_poll_closes(path)


def test_close_due_channel_polls_closes_and_drops(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 2000.0, 9000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    channel, text, kwargs = node.channel_app.send_calls[0]
    assert channel == CHANNEL
    assert text == "closed the poll"
    assert kwargs["poll_close"] == {"author": OWN_HASH, "sent_at": 1000.0}
    assert len(node.channel_app.publish_calls) == 1
    assert load_channel_poll_closes(path) == {
        _key(sent_at=2000.0): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 2000.0,
            "close_at": 9000.0,
        }
    }


def test_close_due_channel_polls_closes_a_poll_whose_record_is_gone(tmp_path):
    # A missing poll record is not the poll being gone: a local
    # delete or prune removes it, but the schedule entry is the
    # durable state — it names the poll and proves it went out from
    # here — so the close still goes out from the entry alone.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)  # no poll seeded

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    assert node.channel_app.send_calls[0][2]["poll_close"] == {
        "author": OWN_HASH,
        "sent_at": 1000.0,
    }
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_drops_a_poll_with_a_close_on_record(tmp_path):
    # The poll record is gone, but its author's close is on record:
    # the poll is already closed — drop the schedule, do not re-send.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)  # no poll seeded
    node.channel_app._history.append(_close_record())

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.channel_app.send_calls == []
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_drops_a_close_from_someone_else(tmp_path):
    # A close on record from anyone but the poll's author is not a
    # close: with no poll record and no author close, the close
    # still goes out.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)  # no poll seeded
    node.channel_app._history.append(_close_record(author=OTHER_HASH))

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_drops_a_poll_that_is_not_ours(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OTHER_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node, author=OTHER_HASH)

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.channel_app.send_calls == []
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_drops_a_manually_closed_poll(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.channel_app._history.append(_close_record())

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.channel_app.send_calls == []
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_drops_a_channel_we_left(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.channel_app.send_error = ChannelError(
        "not a member of channel 'general'; join it first"
    )

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.channel_app.publish_calls == []
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_keeps_transient_failures(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.channel_app.send_error = RuntimeError("reticulum is down")

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
        }
    }


def test_close_due_channel_polls_keeps_a_close_that_reached_no_member(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            publish_result={
                "delivered": 0,
                "peers": 1,
                "errors": [{"peer": OTHER_HASH, "error": "no path"}],
            }
        ),
    )
    _seed_poll(node)

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
        }
    }
    # The first failure backs off 30s: the close is not due again
    # until 2530, even though its deadline has passed.
    assert due_channel_poll_closes(path, now=2529.0) == []
    result = close_due_channel_polls(path, node, node.channel_app, now=2520.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    assert due_channel_poll_closes(path, now=2530.0) != []


def test_close_due_channel_polls_counts_no_known_peers_as_closed(tmp_path):
    # Zero known peers still counts as published, the same bar as an
    # immediate `tau channel send`: a member that syncs the channel
    # later picks the close up.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            publish_result={"delivered": 0, "peers": 0, "errors": []}
        ),
    )
    _seed_poll(node)

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_stops_when_asked_or_over_budget(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 2000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    _seed_poll(node, sent_at=2000.0)

    result = close_due_channel_polls(
        path, node, node.channel_app, now=2500.0, should_stop=lambda: True
    )
    assert result == {"closed": 0, "dropped": 0, "kept": 2}
    assert node.channel_app.send_calls == []

    result = close_due_channel_polls(
        path,
        node,
        node.channel_app,
        now=2500.0,
        deadline=time.monotonic() - 1.0,
    )
    assert result == {"closed": 0, "dropped": 0, "kept": 2}
    assert node.channel_app.send_calls == []


def test_close_retry_backoff_doubles_on_each_failure(tmp_path):
    from tau.channel_poll_closes import _close_backoff_until

    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            publish_result={
                "delivered": 0,
                "peers": 1,
                "errors": [{"peer": OTHER_HASH, "error": "no path"}],
            }
        ),
    )
    _seed_poll(node)
    # 30s after the first failure, 60s after the second, 120s
    # after the third — and the deadline itself never moves.
    close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert _close_backoff_until(path, _key()) == 2530.0
    close_due_channel_polls(path, node, node.channel_app, now=2530.0)
    assert _close_backoff_until(path, _key()) == 2590.0
    close_due_channel_polls(path, node, node.channel_app, now=2590.0)
    assert _close_backoff_until(path, _key()) == 2710.0
    assert load_channel_poll_closes(path)[_key()]["close_at"] == 2000.0


def test_close_backoff_clears_once_the_close_lands(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            publish_result={
                "delivered": 0,
                "peers": 1,
                "errors": [{"peer": OTHER_HASH, "error": "no path"}],
            }
        ),
    )
    _seed_poll(node)
    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert due_channel_poll_closes(path, now=2520.0) == []

    # The close lands on the retry: the schedule is dropped and the
    # backoff with it, so a fresh schedule for the same poll is due
    # on its own deadline, not the old retry time.
    node.channel_app.publish_result = {"delivered": 1, "peers": 1, "errors": []}
    result = close_due_channel_polls(path, node, node.channel_app, now=2530.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 3000.0, now=2600.0)
    assert [entry["close_at"] for _, entry in due_channel_poll_closes(path, now=3050.0)] == [
        3000.0
    ]


def test_close_due_channel_polls_skips_a_corrupt_schedule_file(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    path.write_text("{not json", encoding="utf-8")
    node = _FakeNode(tmp_path)
    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 0}
    assert node.channel_app.send_calls == []


def test_node_close_hook_skips_without_a_channel_app(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = SimpleNamespace(
        config=SimpleNamespace(
            channel_poll_closes_path=tmp_path / "channel-poll-closes.json"
        ),
        _stop_event=threading.Event(),
        channel_app=None,
    )
    TauNode._close_due_channel_polls(node)
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
        }
    }


def test_node_close_hook_skips_without_a_schedule_path(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = SimpleNamespace(
        config=SimpleNamespace(), _stop_event=threading.Event()
    )
    node.channel_app = _FakeApp()
    TauNode._close_due_channel_polls(node)
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 2000.0,
        }
    }


def test_node_close_hook_closes_through_the_node(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    TauNode._close_due_channel_polls(node)
    assert len(node.channel_app.send_calls) == 1
    assert node.channel_app.send_calls[0][2]["poll_close"] == {
        "author": OWN_HASH,
        "sent_at": 1000.0,
    }
    assert load_channel_poll_closes(path) == {}


def test_max_close_after_is_the_seven_day_horizon():
    assert MAX_POLL_CLOSE_AFTER == 7 * 24 * 60 * 60


def test_close_pass_budget_is_shared_with_tan_closes():
    assert CLOSE_PASS_BUDGET_SECONDS == 20.0


def test_schedule_round_trip_keeps_the_poll_hash(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(
        path, CHANNEL, OWN_HASH, 1000.0, 5000.0, now=1000.0, poll_hash="f" * 64
    )
    assert load_channel_poll_closes(path) == {
        _key(): {
            "channel": CHANNEL,
            "author": OWN_HASH,
            "sent_at": 1000.0,
            "close_at": 5000.0,
            "hash": "f" * 64,
        }
    }


def test_schedule_refuses_a_bad_poll_hash(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    with pytest.raises(ChannelPollClosesError, match="not a poll hash"):
        schedule_channel_poll_close(
            path, CHANNEL, OWN_HASH, 1000.0, 5000.0, now=1000.0, poll_hash="short"
        )
    assert load_channel_poll_closes(path) == {}


def test_failed_publish_deletes_the_stored_close_and_retries(tmp_path):
    # The close is stored locally before it is published, and the
    # tally reads stored messages: a close that reached no member
    # would read as a manual close on the next pass and drop the
    # schedule without another delivery attempt.  The sweep must
    # delete the unpublished close so the retry creates a fresh one.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            publish_result={
                "delivered": 0,
                "peers": 1,
                "errors": [{"peer": OTHER_HASH, "error": "no path"}],
            }
        ),
    )
    _seed_poll(node)

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert node.channel_app.deleted == ["m" * 32]
    assert load_channel_poll_closes(path) != {}

    # The retry finds the poll still open — the deleted close is not
    # on record — and sends a fresh close.
    node.channel_app.publish_result = {"delivered": 1, "peers": 1, "errors": []}
    result = close_due_channel_polls(path, node, node.channel_app, now=2530.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 2
    assert load_channel_poll_closes(path) == {}


def test_publish_error_deletes_the_stored_close_and_keeps_the_schedule(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    node.channel_app.publish_error = RuntimeError("reticulum is down")

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert node.channel_app.deleted == ["m" * 32]
    assert load_channel_poll_closes(path) != {}


def test_close_due_channel_polls_drops_a_retracted_poll(tmp_path):
    # The poll record is gone and a stored retract notice names its
    # hash: the author retracted the poll on purpose, so the schedule
    # is dropped instead of re-sent.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(
        path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0, poll_hash="f" * 64
    )
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            retractions=[
                {
                    "hash": "f" * 64,
                    "channel": CHANNEL,
                    "author": OWN_HASH,
                    "created_at": 1500.0,
                }
            ]
        ),
    )  # no poll seeded: the retract removed it

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 0, "dropped": 1, "kept": 0}
    assert node.channel_app.send_calls == []
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_ignores_a_retraction_for_another_poll(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(
        path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0, poll_hash="f" * 64
    )
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            retractions=[
                {
                    "hash": "e" * 64,
                    "channel": CHANNEL,
                    "author": OWN_HASH,
                    "created_at": 1500.0,
                }
            ]
        ),
    )  # no poll seeded

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    assert load_channel_poll_closes(path) == {}


def test_close_due_channel_polls_sends_when_the_poll_hash_was_never_recorded(
    tmp_path,
):
    # Entries scheduled before the hash was recorded cannot be
    # matched to a retract notice: the close still goes out from the
    # entry alone, as for a locally deleted or pruned poll.
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(
        tmp_path,
        app=_FakeApp(
            retractions=[
                {
                    "hash": "f" * 64,
                    "channel": CHANNEL,
                    "author": OWN_HASH,
                    "created_at": 1500.0,
                }
            ]
        ),
    )  # no poll seeded

    result = close_due_channel_polls(path, node, node.channel_app, now=2500.0)
    assert result == {"closed": 1, "dropped": 0, "kept": 0}
    assert len(node.channel_app.send_calls) == 1
    assert load_channel_poll_closes(path) == {}


def test_reschedule_mid_pass_keeps_the_newer_deadline(tmp_path):
    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    node = _FakeNode(tmp_path)
    _seed_poll(node)
    app = node.channel_app
    real_publish = app.publish

    def publish_and_reschedule(message):
        # The same poll is rescheduled while this pass runs: the old
        # pass must not delete the newer deadline.
        schedule_channel_poll_close(
            path, CHANNEL, OWN_HASH, 1000.0, 9000.0, now=2500.0
        )
        return real_publish(message)

    app.publish = publish_and_reschedule

    result = close_due_channel_polls(path, node, app, now=2500.0)
    assert result == {"closed": 0, "dropped": 0, "kept": 1}
    assert load_channel_poll_closes(path)[_key()]["close_at"] == 9000.0


def test_drop_if_unchanged_only_drops_the_matching_entry(tmp_path):
    from tau.channel_poll_closes import drop_channel_poll_close_if_unchanged

    path = tmp_path / "channel-poll-closes.json"
    schedule_channel_poll_close(path, CHANNEL, OWN_HASH, 1000.0, 2000.0, now=1000.0)
    stored = load_channel_poll_closes(path)[_key()]

    tampered = {**stored, "close_at": 9000.0}
    assert drop_channel_poll_close_if_unchanged(path, tampered) is False
    assert load_channel_poll_closes(path) == {_key(): stored}

    assert drop_channel_poll_close_if_unchanged(path, stored) is True
    assert load_channel_poll_closes(path) == {}
    assert drop_channel_poll_close_if_unchanged(path, stored) is False
