"""Tests for message reminders: the local store, the `tau remind` CLI,
and the mail-loop firing pass."""

from __future__ import annotations

import json
import time

import pytest
import RNS

from tau import cli
from tau.blocklist import BlockList, save_blocklist
from tau.channels import ChannelApp, create_message
from tau.config import TauConfig
from tau.groups import GroupStore
from tau.identity import destination_hash, load_identity, save_identity
from tau.inbox import Inbox
from tau.peers import PeerRegistry
from tau.reminders import (
    MAX_REMINDER_DELAY,
    MAX_REMINDERS,
    ReminderError,
    ReminderStore,
    fire_due_reminders,
    parse_remind_at,
)
from tau.tangents.tan import (
    TanApp,
    create_delete,
    create_post,
    create_reply,
    create_repost,
)

ALICE_HASH = "aa" * 16
BOB_HASH = "bb" * 16
GROUP_ID = "cc" * 16


def _seed_peer(tmp_path, name="alice"):
    """A data dir with one known peer; returns (data_dir, peer hash)."""
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    identity = RNS.Identity()
    peer_hash = destination_hash(identity).hex()
    registry = PeerRegistry(config.peers_path)
    registry.upsert(
        destination_hash(identity), identity.get_public_key(), name=name, now=100.0
    )
    registry.save()
    return data_dir, peer_hash


def _seed_group(tmp_path, name="crew"):
    """A data dir with one known group; returns (data_dir, group id)."""
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    store = GroupStore(config.groups_path)
    group = store.create(name, [ALICE_HASH, BOB_HASH], created_by=ALICE_HASH)
    return data_dir, str(group["id"])


def _seed_channel_history(tmp_path, *, texts=("first", "second"), own=False):
    """A data dir with stored channel messages in #general.

    Returns (data_dir, [message hashes], author hash).  The owner
    identity is saved to the data dir so the CLI can build its
    channel app; the messages are authored by a second identity (or
    the owner, with ``own=True``) and posted after joining, so they
    count toward the channel's unread badge.
    """
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = RNS.Identity()
    save_identity(owner, config.identity_path)
    author = owner if own else RNS.Identity()
    app = ChannelApp(config, owner, name="owner", gossip=False)
    app.join("general")
    hashes = []
    conn = app.connect()
    try:
        # Distinct seconds, in order: the history order is
        # (created_at, hash), and the tests rely on the first message
        # preceding the second.
        base = time.time()
        for index, text in enumerate(texts):
            message = create_message(
                conn, author, "general", text, name="bob", now=base + index
            )
            hashes.append(message["hash"])
    finally:
        conn.close()
    return data_dir, hashes, destination_hash(author).hex()


def _seed_tan_post(tmp_path, *, text="remember this post", own=False):
    """A data dir with one stored Tan post.

    Returns (data_dir, post hash, author hash).  The owner identity
    is saved to the data dir so the CLI can build its Tan app; the
    post is authored by a second identity (or the owner, with
    ``own=True``).
    """
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = RNS.Identity()
    save_identity(owner, config.identity_path)
    author = owner if own else RNS.Identity()
    app = TanApp(config, owner, name="owner", gossip=False)
    conn = app.connect()
    try:
        post = create_post(conn, author, text, name="bob")
    finally:
        conn.close()
    return data_dir, post["hash"], destination_hash(author).hex()


def _seed_tan_thread(tmp_path, *, parent_text="parent post", reply_text="a reply"):
    """A data dir with a Tan reply beneath a parent post.

    Returns (data_dir, parent hash, reply hash, parent identity,
    reply identity, parent author hash).  The owner identity is saved
    to the data dir so the CLI can build its Tan app; the parent is
    authored by a second identity (bob) and the reply by a third
    (carol).
    """
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = RNS.Identity()
    save_identity(owner, config.identity_path)
    bob = RNS.Identity()
    carol = RNS.Identity()
    app = TanApp(config, owner, name="owner", gossip=False)
    conn = app.connect()
    try:
        parent = create_post(conn, bob, parent_text, name="bob")
        reply = create_reply(conn, carol, parent["hash"], reply_text, name="carol")
    finally:
        conn.close()
    return (
        data_dir,
        parent["hash"],
        reply["hash"],
        bob,
        carol,
        destination_hash(bob).hex(),
    )


def _seed_tan_repost(tmp_path):
    """A data dir with a Tan repost of another peer's post.

    Returns (data_dir, repost hash, original hash).  The owner
    identity is saved to the data dir so the CLI can build its Tan
    app; the original is authored by a second identity (bob) and the
    repost by a third (carol).
    """
    data_dir = tmp_path / "node"
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = RNS.Identity()
    save_identity(owner, config.identity_path)
    bob = RNS.Identity()
    carol = RNS.Identity()
    app = TanApp(config, owner, name="owner", gossip=False)
    conn = app.connect()
    try:
        original = create_post(conn, bob, "original post", name="bob")
        repost = create_repost(conn, carol, original["hash"], name="carol")
    finally:
        conn.close()
    return data_dir, repost["hash"], original["hash"]


def _remind_main(data_dir, *argv):
    return cli.main(["remind", "--data-dir", str(data_dir), *argv])


def _record(**overrides):
    record = {
        "from": "alice",
        "destination": ALICE_HASH,
        "text": "meet at noon?",
        "sent_at": 10.0,
        "received_at": 20.0,
        "id": "msg-1",
    }
    record.update(overrides)
    return record


def _seed_inbox_message(tmp_path, **overrides):
    """An inbox holding one received DM; returns (config, id, peer hash).

    The message's sender is the seeded peer, so the CLI resolves the
    sender's display name instead of falling back to a short hash.
    """
    data_dir, peer_hash = _seed_peer(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append(_record(destination=peer_hash, **overrides))
    return config, overrides.get("id", "msg-1"), peer_hash


# --- Store ---


def test_store_add_lists_soonest_first_and_persists(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    first = store.add(
        message_id="msg-1",
        kind="peer",
        target=ALICE_HASH,
        text="first",
        sender="alice",
        due_at=2000.0,
        now=1000.0,
    )
    second = store.add(
        message_id="msg-2",
        kind="peer",
        target=ALICE_HASH,
        text="second",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    assert first["id"] != second["id"]
    assert [entry["id"] for entry in store.list_reminders()] == [
        second["id"],
        first["id"],
    ]
    reopened = ReminderStore(tmp_path / "reminders.json")
    assert [entry["id"] for entry in reopened.list_reminders()] == [
        second["id"],
        first["id"],
    ]


def test_store_add_validates(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    with pytest.raises(ReminderError):
        store.add(
            message_id="msg-1",
            kind="carrier-pigeon",
            target=ALICE_HASH,
            text="nope",
            sender="alice",
            due_at=2000.0,
            now=1000.0,
        )
    with pytest.raises(ReminderError):
        store.add(
            message_id="msg-1",
            kind="peer",
            target="not-a-hash",
            text="nope",
            sender="alice",
            due_at=2000.0,
            now=1000.0,
        )
    with pytest.raises(ReminderError):
        store.add(
            message_id="msg-1",
            kind="peer",
            target=ALICE_HASH,
            text="   ",
            sender="alice",
            due_at=2000.0,
            now=1000.0,
        )
    with pytest.raises(ReminderError):
        store.add(
            message_id="msg-1",
            kind="peer",
            target=ALICE_HASH,
            text="past",
            sender="alice",
            due_at=999.0,
            now=1000.0,
        )
    with pytest.raises(ReminderError):
        store.add(
            message_id="msg-1",
            kind="peer",
            target=ALICE_HASH,
            text="too far",
            sender="alice",
            due_at=1000.0 + MAX_REMINDER_DELAY + 1,
            now=1000.0,
        )
    assert len(store) == 0


def test_store_cap(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    for index in range(MAX_REMINDERS):
        store.add(
            message_id=f"msg-{index}",
            kind="peer",
            target=ALICE_HASH,
            text=f"reminder {index}",
            sender="alice",
            due_at=2000.0 + index,
            now=1000.0,
        )
    with pytest.raises(ReminderError, match="reminder limit reached"):
        store.add(
            message_id="msg-extra",
            kind="peer",
            target=ALICE_HASH,
            text="one too many",
            sender="alice",
            due_at=3000.0,
            now=1000.0,
        )


def test_store_channel_kind(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    reminder = store.add(
        message_id="ab" * 32,
        kind="channel",
        target="  general ",
        text="agenda?",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    assert reminder["kind"] == "channel"
    assert reminder["target"] == "general"
    # A channel target is validated like every other channel name.
    with pytest.raises(ReminderError, match="destination hash or a channel name"):
        store.add(
            message_id="ab" * 32,
            kind="channel",
            target="has space",
            text="agenda?",
            sender="bob",
            due_at=1500.0,
            now=1000.0,
        )
    # Reloading keeps the channel reminder.
    assert ReminderStore(tmp_path / "reminders.json").list_reminders()[0][
        "kind"
    ] == "channel"


def test_store_tan_kind(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    post_hash = "ab" * 32
    reminder = store.add(
        message_id=post_hash,
        kind="tan",
        target=post_hash,
        text="remember this post",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    assert reminder["kind"] == "tan"
    assert reminder["target"] == post_hash
    # A Tan target is a 64-hex post hash, not a 32-hex destination hash.
    with pytest.raises(ReminderError, match="destination hash or a channel name"):
        store.add(
            message_id=post_hash,
            kind="tan",
            target=ALICE_HASH,
            text="remember this post",
            sender="bob",
            due_at=1500.0,
            now=1000.0,
        )
    # Reloading keeps the Tan reminder.
    assert ReminderStore(tmp_path / "reminders.json").list_reminders()[0][
        "kind"
    ] == "tan"


def test_store_cancel_by_prefix_and_ambiguity(tmp_path):
    store = ReminderStore(tmp_path / "reminders.json")
    first = store.add(
        message_id="msg-1",
        kind="peer",
        target=ALICE_HASH,
        text="one",
        sender="alice",
        due_at=2000.0,
        now=1000.0,
    )
    second = store.add(
        message_id="msg-2",
        kind="peer",
        target=ALICE_HASH,
        text="two",
        sender="alice",
        due_at=2000.0,
        now=1000.0,
    )
    cancelled = store.cancel(first["id"][:8])
    assert cancelled["id"] == first["id"]
    assert len(store) == 1
    with pytest.raises(ReminderError, match="unknown reminder"):
        store.cancel("deadbeef")
    # Two reminders can share a long prefix only by construction; the
    # full-id path always wins over a prefix match.
    assert store.cancel(second["id"])["id"] == second["id"]
    assert len(store) == 0


def test_store_cancel_ambiguous_prefix(tmp_path):
    path = tmp_path / "reminders.json"
    path.write_text(
        json.dumps(
            {
                "reminders": [
                    {
                        "id": "ab12" + "00" * 6,
                        "message_id": "msg-1",
                        "kind": "peer",
                        "target": ALICE_HASH,
                        "text": "one",
                        "sender": "alice",
                        "due_at": 2000.0,
                        "created_at": 1000.0,
                    },
                    {
                        "id": "ab12" + "ff" * 6,
                        "message_id": "msg-2",
                        "kind": "peer",
                        "target": ALICE_HASH,
                        "text": "two",
                        "sender": "alice",
                        "due_at": 2000.0,
                        "created_at": 1000.0,
                    },
                ]
            }
        )
    )
    store = ReminderStore(path)
    with pytest.raises(ReminderError, match="2 reminders match prefix"):
        store.cancel("ab12")


def test_store_load_ignores_malformed_entries(tmp_path):
    path = tmp_path / "reminders.json"
    path.write_text(
        json.dumps(
            {
                "reminders": [
                    {
                        "id": "ab" * 8,
                        "message_id": "msg-1",
                        "kind": "peer",
                        "target": ALICE_HASH,
                        "text": "kept",
                        "sender": "alice",
                        "due_at": 2000.0,
                        "created_at": 1000.0,
                    },
                    {"id": "bad", "kind": "peer"},
                    "not-a-dict",
                ]
            }
        )
    )
    assert len(ReminderStore(path).list_reminders()) == 1


def test_parse_remind_at():
    # 2026-11-21T09:00:00Z, one day after `now`.
    due = parse_remind_at("2026-11-21T09:00:00+00:00", now=1_795_165_200.0)
    assert due == 1_795_251_600.0
    assert parse_remind_at("2026-11-21T09:00Z", now=1_795_165_200.0) == due
    with pytest.raises(ValueError, match="must be in the future"):
        parse_remind_at("2020-01-01T00:00:00Z", now=1_795_165_200.0)
    with pytest.raises(ValueError, match="must be within 30d"):
        parse_remind_at("2027-06-01T00:00:00Z", now=1_795_165_200.0)
    with pytest.raises(ValueError, match="ISO 8601"):
        parse_remind_at("next tuesday", now=1_795_165_200.0)


# --- CLI ---


def test_cli_add_list_cancel(tmp_path, capsys):
    config, message_id, _peer_hash = _seed_inbox_message(tmp_path)
    data_dir = config.data_dir
    assert _remind_main(data_dir, "add", message_id, "--in", "1h") == 0
    out = capsys.readouterr().out
    assert "reminder set for alice in 1h" in out
    assert "meet at noon?" in out
    assert _remind_main(data_dir, "list") == 0
    out = capsys.readouterr().out
    assert "alice" in out and "meet at noon?" in out and "in 1h" in out
    reminder_id = out.split("[")[1].split("]")[0]
    assert _remind_main(data_dir, "cancel", reminder_id) == 0
    assert "cancelled reminder for alice" in capsys.readouterr().out
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_cli_add_group_message(tmp_path, capsys):
    data_dir, group_id = _seed_group(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append_group_message(
        _record(
            id="grp-1",
            text="agenda?",
            destination=ALICE_HASH,
            kind="group",
            group=group_id,
        ),
        group=group_id,
        author=ALICE_HASH,
        sent_at=10.0,
        members=[ALICE_HASH, BOB_HASH],
    )
    assert _remind_main(data_dir, "add", "grp-1", "--in", "30m") == 0
    assert "reminder set for crew in 30m" in capsys.readouterr().out


def test_cli_add_channel_message(tmp_path, capsys):
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("agenda for friday?",)
    )
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0], "--in", "1h"
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "reminder set for #general in 1h" in out
    assert "agenda for friday?" in out
    assert _remind_main(data_dir, "list") == 0
    out = capsys.readouterr().out
    assert "#general" in out and "agenda for friday?" in out
    assert "from bob" in out and "in 1h" in out
    reminder_id = out.split("[")[1].split("]")[0]
    assert _remind_main(data_dir, "cancel", reminder_id) == 0
    assert "cancelled reminder for #general" in capsys.readouterr().out
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_cli_add_channel_message_by_prefix(tmp_path, capsys):
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("agenda?",)
    )
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0][:8], "--in", "30m"
        )
        == 0
    )
    assert "reminder set for #general in 30m" in capsys.readouterr().out


def test_cli_add_channel_rejects_unknown_message(tmp_path, capsys):
    data_dir, _hashes, _author = _seed_channel_history(
        tmp_path, texts=("agenda?",)
    )
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", "ff" * 32, "--in", "1h"
        )
        == cli._EXIT_ERROR
    )
    assert "unknown message" in capsys.readouterr().err


def test_cli_add_channel_refuses_unjoined_channel(tmp_path, capsys):
    # Leaving keeps the cached history, so without a membership check
    # the add would succeed and the reminder would be dropped on fire.
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("agenda?",)
    )
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = load_identity(config.identity_path)
    app = ChannelApp(config, owner, name="owner", gossip=False)
    assert app.leave("general")
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0], "--in", "1h"
        )
        == cli._EXIT_ERROR
    )
    assert "not a member of #general" in capsys.readouterr().err


def test_cli_add_channel_refuses_own_message(tmp_path, capsys):
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("my note",), own=True
    )
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0], "--in", "1h"
        )
        == cli._EXIT_ERROR
    )
    assert "cannot remind on a message you sent" in capsys.readouterr().err


def test_cli_add_channel_refuses_blocked_author(tmp_path, capsys):
    data_dir, hashes, author_hash = _seed_channel_history(
        tmp_path, texts=("agenda?",)
    )
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset({author_hash})))
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0], "--in", "1h"
        )
        == cli._EXIT_ERROR
    )
    assert "blocked peer" in capsys.readouterr().err


def test_list_hides_channel_reminder_for_blocked_sender(tmp_path, capsys):
    data_dir, hashes, author_hash = _seed_channel_history(
        tmp_path, texts=("agenda?",)
    )
    assert (
        _remind_main(
            data_dir, "add", "--channel", "general", hashes[0], "--in", "1h"
        )
        == 0
    )
    capsys.readouterr()
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset({author_hash})))
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_cli_add_tan_post(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    assert _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h") == 0
    out = capsys.readouterr().out
    assert "reminder set for Tan post" in out
    assert "remember this post" in out
    assert _remind_main(data_dir, "list") == 0
    out = capsys.readouterr().out
    assert "Tan post" in out and "remember this post" in out
    assert "from bob" in out and "in 1h" in out
    reminder_id = out.split("[")[1].split("]")[0]
    assert _remind_main(data_dir, "cancel", reminder_id) == 0
    assert "cancelled reminder for Tan post" in capsys.readouterr().out
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_cli_add_tan_post_by_prefix(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    assert (
        _remind_main(data_dir, "add", post_hash[:12], "--tan", "--in", "30m") == 0
    )
    assert "reminder set for Tan post" in capsys.readouterr().out


def test_cli_add_tan_refuses_unknown_post(tmp_path, capsys):
    data_dir, _post_hash, _author = _seed_tan_post(tmp_path)
    assert (
        _remind_main(data_dir, "add", "ff" * 32, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "unknown post" in capsys.readouterr().err


def test_cli_add_tan_refuses_own_post(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path, own=True)
    assert (
        _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "cannot remind on a message you sent" in capsys.readouterr().err


def test_cli_add_tan_refuses_blocked_author(tmp_path, capsys):
    data_dir, post_hash, author_hash = _seed_tan_post(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset({author_hash})))
    assert (
        _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "blocked peer" in capsys.readouterr().err


def test_cli_add_refuses_channel_and_tan_together(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    assert (
        _remind_main(
            data_dir,
            "add",
            "--channel",
            "general",
            post_hash,
            "--tan",
            "--in",
            "1h",
        )
        == cli._EXIT_ERROR
    )
    assert "give --channel or --tan, not both" in capsys.readouterr().err


def test_cli_add_tan_refuses_repost_with_no_text(tmp_path, capsys):
    data_dir, repost_hash, _original_hash = _seed_tan_repost(tmp_path)
    assert (
        _remind_main(data_dir, "add", repost_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "cannot remind on a Tan post with no text" in capsys.readouterr().err


def test_cli_add_tan_reply_under_visible_parent(tmp_path, capsys):
    data_dir, _parent_hash, reply_hash, _bob, _carol, _bob_hash = (
        _seed_tan_thread(tmp_path)
    )
    assert _remind_main(data_dir, "add", reply_hash, "--tan", "--in", "1h") == 0
    assert "reminder set for Tan post" in capsys.readouterr().out


def test_cli_add_tan_refuses_unlinked_post(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    conn = app.connect()
    try:
        conn.execute("UPDATE posts SET linked = 0 WHERE hash = ?", (post_hash,))
        conn.commit()
    finally:
        conn.close()
    assert (
        _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "post has not linked yet" in capsys.readouterr().err


def test_cli_add_tan_refuses_reply_under_deleted_ancestor(tmp_path, capsys):
    data_dir, parent_hash, reply_hash, bob, _carol, _bob_hash = (
        _seed_tan_thread(tmp_path)
    )
    config, app = _tan_app_for(data_dir)
    conn = app.connect()
    try:
        create_delete(conn, bob, parent_hash, name="bob")
        conn.commit()
    finally:
        conn.close()
    assert (
        _remind_main(data_dir, "add", reply_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert (
        "beneath a deleted, expired, or blocked ancestor"
        in capsys.readouterr().err
    )


def test_cli_add_tan_refuses_reply_under_blocked_ancestor(tmp_path, capsys):
    data_dir, _parent_hash, reply_hash, _bob, _carol, bob_hash = (
        _seed_tan_thread(tmp_path)
    )
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset({bob_hash})))
    assert (
        _remind_main(data_dir, "add", reply_hash, "--tan", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert (
        "beneath a deleted, expired, or blocked ancestor"
        in capsys.readouterr().err
    )


def test_list_hides_tan_reminder_for_blocked_sender(tmp_path, capsys):
    data_dir, post_hash, author_hash = _seed_tan_post(tmp_path)
    assert _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h") == 0
    capsys.readouterr()
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset({author_hash})))
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_list_hides_tan_reminder_for_unlinked_post(tmp_path, capsys):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    assert _remind_main(data_dir, "add", post_hash, "--tan", "--in", "1h") == 0
    capsys.readouterr()
    config, app = _tan_app_for(data_dir)
    conn = app.connect()
    try:
        conn.execute("UPDATE posts SET linked = 0 WHERE hash = ?", (post_hash,))
        conn.commit()
    finally:
        conn.close()
    assert _remind_main(data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out


def test_cli_add_rejects_unknown_message_and_bad_time(tmp_path, capsys):
    config, _message_id, _peer_hash = _seed_inbox_message(tmp_path)
    assert (
        _remind_main(config.data_dir, "add", "nope", "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "unknown message" in capsys.readouterr().err
    assert (
        _remind_main(config.data_dir, "add", "msg-1", "--in", "banana")
        == cli._EXIT_ERROR
    )
    assert "duration" in capsys.readouterr().err
    assert (
        _remind_main(config.data_dir, "add", "msg-1", "--at", "2020-01-01T00:00:00Z")
        == cli._EXIT_ERROR
    )
    assert "must be in the future" in capsys.readouterr().err


def test_cli_add_rejects_file_message(tmp_path, capsys):
    data_dir, _peer_hash = _seed_peer(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append(
        {
            "kind": "file",
            "id": "file-1",
            "destination": ALICE_HASH,
            "name": "photo.jpg",
            "size": 10,
            "sha256": "ab" * 32,
            "path": "/tmp/photo.jpg",
            "sent_at": 10.0,
            "received_at": 20.0,
        }
    )
    assert (
        _remind_main(data_dir, "add", "file-1", "--in", "1h") == cli._EXIT_ERROR
    )
    assert "no text" in capsys.readouterr().err


def test_cli_add_rejects_note(tmp_path, capsys):
    data_dir, peer_hash = _seed_peer(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    note = inbox.add_note(
        "buy milk", sender_name="owner", destination=peer_hash
    )
    assert (
        _remind_main(data_dir, "add", str(note["id"]), "--in", "1h")
        == cli._EXIT_ERROR
    )
    assert "private note" in capsys.readouterr().err


def test_cli_cancel_unknown(tmp_path, capsys):
    data_dir, _peer_hash = _seed_peer(tmp_path)
    assert _remind_main(data_dir, "cancel", "deadbeef") == cli._EXIT_ERROR
    assert "unknown reminder" in capsys.readouterr().err


def test_cli_json_round_trip(tmp_path, capsys):
    config, message_id, _peer_hash = _seed_inbox_message(tmp_path)
    assert (
        _remind_main(config.data_dir, "add", message_id, "--in", "2h", "--json") == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["reminder"]["text"] == "meet at noon?"
    assert payload["reminder"]["sender"] == "alice"
    assert payload["reminder"]["target_name"] == "alice"
    assert _remind_main(config.data_dir, "list", "--json") == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1


# --- Firing ---


def test_fire_due_marks_unread_and_consumes(tmp_path, caplog):
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="meet at noon?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="not yet",
        sender="alice",
        due_at=5000.0,
        now=1000.0,
    )
    inbox = Inbox(config.inbox_path)
    # The message starts read (cursor advanced past it); firing must
    # light it again.
    inbox.mark_read(peer_hash)
    assert inbox.unread_counts()["total"] == 0
    with caplog.at_level("INFO", logger="tau.reminders"):
        result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert len(result["fired"]) == 1
    assert result["fired"][0]["text"] == "meet at noon?"
    assert result["dropped"] == []
    assert inbox.unread_counts()["total"] == 1
    assert "Reminder from alice:" in caplog.text
    assert "meet at noon?" in caplog.text
    assert len(ReminderStore(config.reminders_path)) == 1


def test_fire_prints_full_text(tmp_path, caplog, capsys):
    # The log line carries a truncated preview; the full stored text
    # goes to stdout, so a multiline or long reminder is not lost.
    config, message_id, peer_hash = _seed_inbox_message(
        tmp_path, text="first line\nsecond line\n" + "x" * 200
    )
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="first line\nsecond line\n" + "x" * 200,
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    inbox = Inbox(config.inbox_path)
    with caplog.at_level("INFO", logger="tau.reminders"):
        result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert len(result["fired"]) == 1
    assert "Reminder from alice: first line" in caplog.text
    printed = capsys.readouterr().out
    assert "Reminder from alice:" in printed
    assert "first line" in printed
    assert "second line" in printed
    assert "x" * 200 in printed


def test_cli_add_refuses_sent_message(tmp_path, capsys):
    # A reminder re-pings by marking a received message unread; a
    # conversation with nothing received has nothing to light up.
    data_dir, peer_hash = _seed_peer(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append(
        _record(
            id="sent-1",
            text="did you get the file?",
            destination=peer_hash,
            direction="out",
        )
    )
    assert (
        _remind_main(data_dir, "add", "sent-1", "--in", "1h") == cli._EXIT_ERROR
    )
    assert "cannot remind on a message you sent" in capsys.readouterr().err


def test_fire_drops_unmarkable_reminder(tmp_path):
    # A reminder set before sent messages were refused (or on a
    # conversation with no received history) is dropped, not fired:
    # there is no unread entry to create.
    data_dir, peer_hash = _seed_peer(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append(
        _record(
            id="sent-1",
            text="did you get the file?",
            destination=peer_hash,
            direction="out",
        )
    )
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id="sent-1",
        kind="peer",
        target=peer_hash,
        text="did you get the file?",
        sender="you",
        due_at=1500.0,
        now=1000.0,
    )
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert inbox.unread_counts()["total"] == 0
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_drops_reminder_for_deleted_message(tmp_path):
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="meet at noon?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    inbox = Inbox(config.inbox_path)
    inbox.delete(message_id)
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_sees_delete_from_another_process(tmp_path):
    # The serving node's inbox holds a stale in-memory copy; the
    # firing pass must reload before deciding the message is there.
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="meet at noon?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    serving_inbox = Inbox(config.inbox_path)
    cli_inbox = Inbox(config.inbox_path)
    cli_inbox.delete(message_id)
    result = fire_due_reminders(config.reminders_path, serving_inbox, now=2000.0)
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_skips_cancelled_reminder(tmp_path):
    # A reminder cancelled by another process before the pass runs
    # is simply absent from the freshly loaded store — it never fires.
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    store = ReminderStore(config.reminders_path)
    reminder = store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="meet at noon?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    ReminderStore(config.reminders_path).cancel(reminder["id"])
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert result == {"fired": [], "dropped": []}


def test_fire_drops_blocked_sender_reminder(tmp_path, caplog, capsys):
    # A reminder whose sender is blocked by fire time is dropped
    # without showing its text anywhere.
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=message_id,
        kind="peer",
        target=peer_hash,
        text="meet at noon?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    save_blocklist(
        config.blocklist_path, BlockList(blocked=frozenset({peer_hash}))
    )
    inbox = Inbox(config.inbox_path)
    with caplog.at_level("INFO", logger="tau.reminders"):
        result = fire_due_reminders(
            config.reminders_path,
            inbox,
            blocklist_path=config.blocklist_path,
            now=2000.0,
        )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert "meet at noon?" not in caplog.text
    assert "meet at noon?" not in capsys.readouterr().out
    assert len(ReminderStore(config.reminders_path)) == 0


def test_list_hides_blocked_sender(tmp_path, capsys):
    config, message_id, peer_hash = _seed_inbox_message(tmp_path)
    assert _remind_main(config.data_dir, "add", message_id, "--in", "1h") == 0
    capsys.readouterr()
    save_blocklist(
        config.blocklist_path, BlockList(blocked=frozenset({peer_hash}))
    )
    assert _remind_main(config.data_dir, "list") == 0
    assert "No reminders yet" in capsys.readouterr().out
    save_blocklist(config.blocklist_path, BlockList(blocked=frozenset()))
    assert _remind_main(config.data_dir, "list") == 0
    assert "meet at noon?" in capsys.readouterr().out


def test_fire_group_reminder(tmp_path):
    data_dir, group_id = _seed_group(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    inbox = Inbox(config.inbox_path)
    inbox.append_group_message(
        _record(
            id="grp-1",
            text="agenda?",
            destination=ALICE_HASH,
            kind="group",
            group=group_id,
        ),
        group=group_id,
        author=ALICE_HASH,
        sent_at=10.0,
        members=[ALICE_HASH, BOB_HASH],
    )
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id="grp-1",
        kind="group",
        target=group_id,
        text="agenda?",
        sender="alice",
        due_at=1500.0,
        now=1000.0,
    )
    inbox.mark_read(group=group_id)
    assert inbox.unread_counts()["total"] == 0
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert len(result["fired"]) == 1
    assert inbox.unread_counts()["total"] == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def _channel_app_for(data_dir):
    """The channel app over a seeded data dir, for the firing tests."""
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = load_identity(config.identity_path)
    assert owner is not None
    return config, ChannelApp(config, owner, name="owner", gossip=False)


def _tan_app_for(data_dir):
    """The Tan app over a seeded data dir, for the firing tests."""
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    owner = load_identity(config.identity_path)
    assert owner is not None
    return config, TanApp(config, owner, name="owner", gossip=False)


def test_fire_channel_reminder(tmp_path, caplog):
    data_dir, hashes, _author = _seed_channel_history(tmp_path)
    config, app = _channel_app_for(data_dir)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=hashes[1],
        kind="channel",
        target="general",
        text="second",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    inbox = Inbox(config.inbox_path)
    # The channel starts read; firing must light it again at the
    # reminded message.
    app.mark_read("general")
    assert app.unread_counts() == {}
    with caplog.at_level("INFO", logger="tau.reminders"):
        result = fire_due_reminders(
            config.reminders_path, inbox, now=2000.0, channels=app
        )
    assert len(result["fired"]) == 1
    assert result["fired"][0]["text"] == "second"
    assert result["dropped"] == []
    assert app.unread_counts() == {"general": 1}
    assert "Reminder from bob:" in caplog.text
    assert "second" in caplog.text
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_channel_reminder_stays_due_without_channels(tmp_path):
    # The node is not serving channels, so there is no channel store
    # to verify or re-open the message with: the reminder stays due
    # for a later pass instead of being dropped.
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("only",)
    )
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=hashes[0],
        kind="channel",
        target="general",
        text="only",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert result["fired"] == []
    assert result["dropped"] == []
    assert len(ReminderStore(config.reminders_path)) == 1


def test_fire_channel_reminder_drops_when_left(tmp_path):
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("only",)
    )
    config, app = _channel_app_for(data_dir)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=hashes[0],
        kind="channel",
        target="general",
        text="only",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    # Leaving keeps the cached message but drops the badge to light.
    app.leave("general")
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, channels=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_channel_reminder_drops_blocked_sender(tmp_path):
    data_dir, hashes, author_hash = _seed_channel_history(
        tmp_path, texts=("only",)
    )
    config, app = _channel_app_for(data_dir)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=hashes[0],
        kind="channel",
        target="general",
        text="only",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    save_blocklist(
        config.blocklist_path, BlockList(blocked=frozenset({author_hash}))
    )
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path,
        inbox,
        now=2000.0,
        blocklist_path=config.blocklist_path,
        channels=app,
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_channel_reminder_drops_deleted_message(tmp_path):
    data_dir, hashes, _author = _seed_channel_history(
        tmp_path, texts=("only",)
    )
    config, app = _channel_app_for(data_dir)
    store = ReminderStore(config.reminders_path)
    store.add(
        message_id=hashes[0],
        kind="channel",
        target="general",
        text="only",
        sender="bob",
        due_at=1500.0,
        now=1000.0,
    )
    app.delete_message(hashes[0])
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, channels=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def _add_tan_reminder(config, post_hash, sender="bob"):
    ReminderStore(config.reminders_path).add(
        message_id=post_hash,
        kind="tan",
        target=post_hash,
        text="remember this post",
        sender=sender,
        due_at=1500.0,
        now=1000.0,
    )


def test_fire_tan_reminder(tmp_path, caplog):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, post_hash)
    inbox = Inbox(config.inbox_path)
    with caplog.at_level("INFO", logger="tau.reminders"):
        result = fire_due_reminders(
            config.reminders_path, inbox, now=2000.0, tan=app
        )
    assert len(result["fired"]) == 1
    assert result["fired"][0]["text"] == "remember this post"
    assert result["dropped"] == []
    assert "Reminder from bob:" in caplog.text
    assert "remember this post" in caplog.text
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_tan_reminder_stays_due_without_tan(tmp_path):
    # The node is not serving --social, so there is no Tan store to
    # verify the post with: the reminder stays due for a later pass
    # instead of being dropped.
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config = TauConfig.resolve(data_dir=data_dir, name="owner")
    _add_tan_reminder(config, post_hash)
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(config.reminders_path, inbox, now=2000.0)
    assert result["fired"] == []
    assert result["dropped"] == []
    assert len(ReminderStore(config.reminders_path)) == 1


def test_fire_tan_reminder_drops_expired_post(tmp_path):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, post_hash)
    # Expire the post after the reminder was set: the row stays, but
    # the timeline hides it, so there is nothing left to be reminded about.
    conn = app.connect()
    try:
        conn.execute(
            "UPDATE posts SET expires_at = ? WHERE hash = ?",
            (1000.0, post_hash),
        )
        conn.commit()
    finally:
        conn.close()
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, tan=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_tan_reminder_drops_deleted_post(tmp_path):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, post_hash)
    conn = app.connect()
    try:
        conn.execute("DELETE FROM posts WHERE hash = ?", (post_hash,))
        conn.commit()
    finally:
        conn.close()
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, tan=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_tan_reminder_drops_blocked_sender(tmp_path):
    data_dir, post_hash, author_hash = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, post_hash)
    save_blocklist(
        config.blocklist_path, BlockList(blocked=frozenset({author_hash}))
    )
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path,
        inbox,
        now=2000.0,
        blocklist_path=config.blocklist_path,
        tan=app,
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_tan_reminder_drops_unlinked_post(tmp_path):
    data_dir, post_hash, _author = _seed_tan_post(tmp_path)
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, post_hash)
    conn = app.connect()
    try:
        conn.execute("UPDATE posts SET linked = 0 WHERE hash = ?", (post_hash,))
        conn.commit()
    finally:
        conn.close()
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, tan=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0


def test_fire_tan_reminder_drops_reply_under_expired_ancestor(tmp_path):
    data_dir, parent_hash, reply_hash, _bob, _carol, _bob_hash = (
        _seed_tan_thread(tmp_path)
    )
    config, app = _tan_app_for(data_dir)
    _add_tan_reminder(config, reply_hash, sender="carol")
    # Expire the parent after the reminder was set: the reply stays
    # stored, but the timeline hides it beneath the expired ancestor.
    conn = app.connect()
    try:
        conn.execute(
            "UPDATE posts SET expires_at = ? WHERE hash = ?",
            (1000.0, parent_hash),
        )
        conn.commit()
    finally:
        conn.close()
    inbox = Inbox(config.inbox_path)
    result = fire_due_reminders(
        config.reminders_path, inbox, now=2000.0, tan=app
    )
    assert result["fired"] == []
    assert len(result["dropped"]) == 1
    assert len(ReminderStore(config.reminders_path)) == 0
