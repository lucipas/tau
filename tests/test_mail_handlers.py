"""Node-level store-and-forward behaviour that needs no live network."""

from __future__ import annotations

import time
from types import SimpleNamespace

import RNS
import pytest

import tau.mailbox as mailbox_module
from tau.config import TauConfig
from tau.identity import destination_hash
from tau.mailbox import MailboxError, open_message, seal_message
from tau.node import DeliveryDeferredError, NodeError, PeerRejectedError, TauNode
from tau.peers import Peer, PeerRegistry
from tau.protocol import (
    ProtocolError,
    build_mail_fetch,
    build_mail_store,
    decode,
    derive_group_id,
    encode,
    encode_group_message,
    encode_message,
    encode_reaction,
    encode_retract,
    excerpt_hash,
    parse_group_message,
    parse_mail_store,
    parse_message,
    reaction_dict,
    retract_dict,
)


def make_node(tmp_path, name="holder", on_message=None, on_delivered=None, on_reaction=None):
    config = TauConfig.resolve(data_dir=tmp_path, name=name)
    node = TauNode(
        config,
        registry=PeerRegistry(config.peers_path),
        on_message=on_message,
        on_delivered=on_delivered,
        on_reaction=on_reaction,
    )
    return node


def call_handler(handler, data, remote_identity=None):
    return decode(
        handler("/tau/test", data, b"request-id", remote_identity, time.time())
    )


def test_direct_message_dedupes_by_id(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )

    payload = encode_message("hello once", message_id="dup-1")
    first = call_handler(node._handle_message, payload)
    second = call_handler(node._handle_message, payload)

    assert first["ok"] is True and first["duplicate"] is False
    assert second["ok"] is True and second["duplicate"] is True
    assert len(received) == 1
    assert received[0]["id"] == "dup-1"
    # The first delivery is recorded in the durable inbox; the duplicate
    # (already seen) is not recorded twice.
    assert len(node.inbox) == 1
    assert node.inbox.list_messages()[0]["text"] == "hello once"
    assert node.inbox.path.exists()


def test_direct_group_delivery_skips_when_competitor_marks_seen(
    tmp_path, monkeypatch
):
    """A direct group delivery rechecks seen-ness inside the
    transaction (CodeRabbit review, flagged on the stacked PR #295).

    Two direct deliveries can both pass the pre-check, then both
    append and notify.  The relayed path already rechecks inside
    the mailbox transaction; the direct group path did not.  Here a
    competing delivery stores its copy and marks the id seen after
    the pre-check — this delivery must skip both the append and the
    notification, and report the duplicate.
    """
    from tau.inbox import Inbox
    from tau.mailbox import Mailbox

    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    real_is_seen = node.mailbox.is_seen
    calls = {"n": 0}

    def flaky_is_seen(message_id):
        calls["n"] += 1
        if calls["n"] == 1:
            # The pre-check: not seen yet.  A competing delivery
            # lands now — it stores its copy and marks the id seen
            # via its own handles, then this handler's transaction
            # reloads and must see the mark.
            other_inbox = Inbox(node.config.inbox_path)
            other_inbox.append(
                {
                    "from": "alice",
                    "destination": author_hash,
                    "text": "crew hello",
                    "sent_at": 100.0,
                    "received_at": 101.0,
                    "id": "race-1",
                    "kind": "group",
                    "group": group,
                    "group_name": "crew",
                }
            )
            Mailbox(node.config.mailbox_path).mark_seen("race-1")
            return False
        return real_is_seen(message_id)

    monkeypatch.setattr(node.mailbox, "is_seen", flaky_is_seen)
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="race-1",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert response["ok"] is True
    assert response["duplicate"] is True
    assert received == []
    assert calls["n"] == 2
    # Exactly one copy is stored: the competitor's, not a second one.
    fresh = Inbox(node.config.inbox_path)
    assert [m["id"] for m in fresh.list_messages()] == ["race-1"]


def test_direct_message_keeps_kind(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )

    payload = encode_message("are you there?", message_id="kind-1", kind="ping")
    response = call_handler(node._handle_message, payload)

    assert response["ok"] is True
    assert response["kind"] == "ping"
    assert received[0]["kind"] == "ping"
    assert node.inbox.list_messages()[0]["kind"] == "ping"


def test_direct_message_without_kind_is_chat(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )

    # A peer that predates kinds sends no kind field at all: build the
    # payload by hand instead of through encode_message, which always
    # stamps the kind now.
    from tau.protocol import encode as encode_payload

    payload = encode_payload(
        {"type": "message", "v": 1, "text": "old peer here", "sent_at": 1.0,
         "id": "kind-2"}
    )
    response = call_handler(node._handle_message, payload)

    assert response["ok"] is True
    assert response["kind"] == "chat"
    assert node.inbox.list_messages()[0]["kind"] == "chat"


def test_direct_message_with_reserved_kind_is_rejected(tmp_path):
    # "group" and "file" name inbox record types: a DM tagged with
    # either would fail inbox validation and be silently lost (the
    # sender already got success, and the seen-id blocks a retry).
    # The wire parser rejects them instead, before anything is marked
    # seen — so a retry with a real kind still lands.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )

    from tau.protocol import encode as encode_payload

    for kind in ("group", "file"):
        payload = encode_payload(
            {
                "type": "message",
                "v": 1,
                "text": "reserved kind",
                "sent_at": 1.0,
                "id": f"kind-{kind}",
                "kind": kind,
            }
        )
        response = call_handler(node._handle_message, payload)
        assert response["ok"] is False
        assert response["error"]["code"] == "invalid_message"
    assert received == []
    assert node.inbox.list_messages() == []

    # Nothing was marked seen: the same id with a valid kind delivers.
    payload = encode_message("reserved kind", message_id="kind-group", kind="ping")
    response = call_handler(node._handle_message, payload)
    assert response["ok"] is True
    assert node.inbox.list_messages()[0]["kind"] == "ping"


def test_relayed_message_keeps_kind(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()

    message = {
        "id": "relay-kind-1",
        "from": destination_hash(sender).hex(),
        "from_name": "alice",
        "text": "doorbell rang",
        "kind": "alert",
        "sent_at": 42.0,
    }
    assert node._deliver_collected(message) is True
    assert received[0]["kind"] == "alert"
    assert received[0]["relayed"] is True
    assert node.inbox.list_messages()[0]["kind"] == "alert"


def test_sealed_group_message_carries_rename_lineage(tmp_path):
    sender = RNS.Identity()
    recipient = RNS.Identity()
    creator_hash = destination_hash(sender).hex()
    members = [creator_hash, "ab" * 16, "cd" * 16]
    old_id = derive_group_id(creator_hash, "weekend", members)
    new_id = derive_group_id(creator_hash, "road trip", members)
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="seal-group-1",
        text="after the rename",
        sent_at=55.0,
        group={
            "id": new_id,
            "name": "road trip",
            "creator": creator_hash,
            "members": members,
            "renamed_from": [old_id],
        },
    )
    opened = open_message(recipient, blob)
    assert opened["group"]["renamed_from"] == [old_id]
    # A sealed envelope without lineage opens with no lineage key.
    plain = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="seal-group-2",
        text="plain",
        sent_at=56.0,
        group={
            "id": new_id,
            "name": "road trip",
            "creator": creator_hash,
            "members": members,
        },
    )
    assert "renamed_from" not in open_message(recipient, plain)["group"]
    # A malformed lineage is refused at seal time.
    with pytest.raises(MailboxError):
        seal_message(
            sender,
            sender_name="alice",
            recipient_public_key=recipient.get_public_key(),
            message_id="seal-group-3",
            text="bad",
            sent_at=57.0,
            group={
                "id": new_id,
                "name": "road trip",
                "creator": creator_hash,
                "members": members,
                "renamed_from": ["not-a-hash"],
            },
        )


def test_relayed_group_message_retires_rename_predecessor(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node_hash = "ab" * 16
    node.destination = SimpleNamespace(
        hexhash=node_hash, hash=bytes.fromhex(node_hash)
    )
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    members = [creator_hash, node_hash, "ef" * 16]
    old_id = derive_group_id(creator_hash, "weekend", members)
    old = node.groups.record(
        old_id, "weekend", members, creator=creator_hash, sender="ef" * 16
    )
    assert old is not None
    new_id = derive_group_id(creator_hash, "road trip", members)
    message = {
        "id": "relay-group-1",
        "from": creator_hash,
        "from_name": "alice",
        "text": "after the rename",
        "sent_at": 100.0,
        "group": {
            "id": new_id,
            "name": "road trip",
            "creator": creator_hash,
            "members": members,
            "renamed_from": [old_id],
        },
    }
    assert node._deliver_collected(message) is True
    assert node.groups.get(old_id) is None
    assert node.groups.get(new_id) is not None
    assert received[0]["kind"] == "group"
    assert received[0]["group"] == new_id


def test_direct_message_records_destination_hash_for_unknown_sender(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    response = call_handler(
        node._handle_message,
        encode_message("hello stranger", message_id="stranger-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    entry = node.inbox.list_messages()[0]
    # The inbox keys on Tau destination hashes, not the RNS identity hash
    # _caller_label falls back to for senders outside the registry.
    assert entry["destination"] == destination_hash(sender).hex()
    assert entry["destination"] != sender.hexhash
    assert entry["from"] == destination_hash(sender).hex()[:8]


def test_direct_message_with_bad_sent_at_is_still_recorded(tmp_path):
    import json
    import math

    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    # A peer can send sent_at: 1e400 as raw JSON even though tau's own
    # encoder refuses non-finite floats; the parser accepts it.
    raw = json.dumps(
        {
            "type": "message",
            "v": 1,
            "text": "timeless",
            "sent_at": math.inf,
            "id": "bad-ts-1",
        }
    ).encode("utf-8")
    response = call_handler(node._handle_message, raw)
    assert response["ok"] is True
    assert len(received) == 1
    # Delivered and recorded, with the unusable send time normalized
    # rather than the message dropped from the inbox.
    assert len(node.inbox) == 1
    assert node.inbox.list_messages()[0]["sent_at"] == 0.0


def test_direct_message_survives_a_restart(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    call_handler(node._handle_message, encode_message("see you later", message_id="keep-1"))

    reloaded = make_node(tmp_path)
    assert len(reloaded.inbox) == 1
    assert reloaded.inbox.list_messages()[0]["text"] == "see you later"


def test_store_then_fetch_roundtrip(tmp_path):
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient)
    holder = make_node(tmp_path)

    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="relay-1",
        text="held for you",
        sent_at=55.0,
    )
    stored = call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=recipient_hash.hex(),
            message_id="relay-1",
            blob=blob,
            expires_at=time.time() + 3600,
        ),
        remote_identity=sender,
    )
    assert stored["ok"] is True and stored["stored"] is True

    again = call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=recipient_hash.hex(),
            message_id="relay-1",
            blob=blob,
            expires_at=time.time() + 3600,
        ),
        remote_identity=sender,
    )
    assert again["stored"] is False and again["duplicate"] is True

    # Someone else asking gets nothing: mail is bound to the caller's hash.
    stranger = RNS.Identity()
    empty = call_handler(
        holder._handle_mail_fetch, build_mail_fetch(), remote_identity=stranger
    )
    assert empty["messages"] == []

    fetched = call_handler(
        holder._handle_mail_fetch, build_mail_fetch(), remote_identity=recipient
    )
    assert fetched["count"] == 1
    item = fetched["messages"][0]
    assert item["id"] == "relay-1"
    import base64

    message = open_message(recipient, base64.b64decode(item["blob"]))
    assert message["text"] == "held for you"
    assert message["from_name"] == "alice"

    # The ack drops the holder's copy.
    call_handler(
        holder._handle_mail_fetch,
        build_mail_fetch(["relay-1"]),
        remote_identity=recipient,
    )
    assert holder.mailbox.held_for(recipient_hash) == []


def test_fetch_requires_an_identified_caller(tmp_path):
    holder = make_node(tmp_path)
    response = call_handler(holder._handle_mail_fetch, build_mail_fetch())
    assert response["ok"] is False
    assert response["error"]["code"] == "unidentified"


def test_store_rejects_expired_envelope(tmp_path):
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="stale-1",
        text="too late",
        sent_at=1.0,
    )
    response = call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=destination_hash(recipient).hex(),
            message_id="stale-1",
            blob=blob,
            expires_at=time.time() - 5,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "mail_expired"


@pytest.mark.parametrize(
    "expires_at", [True, False, float("nan"), float("inf"), float("-inf"), 10**400]
)
def test_store_rejects_invalid_expiry(tmp_path, expires_at):
    holder = make_node(tmp_path)
    response = call_handler(
        holder._handle_mail_store,
        {
            "type": "mail_store",
            "to": "ab" * 16,
            "id": "invalid",
            "blob": "eA==",
            "expires_at": expires_at,
        },
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_mail"
    assert holder.mailbox.counts()["held"] == 0


_UNSET = object()


def _store(holder, sender, recipient, message_id, *, remote_identity=_UNSET):
    """Deposit one sealed envelope, from *sender* unless told otherwise."""
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id=message_id,
        text=f"held {message_id}",
        sent_at=55.0,
    )
    return call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=destination_hash(recipient).hex(),
            message_id=message_id,
            blob=blob,
            expires_at=time.time() + 3600,
        ),
        remote_identity=sender if remote_identity is _UNSET else remote_identity,
    )


def test_store_enforces_per_sender_quota(tmp_path, monkeypatch):
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_COUNT", 2)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    for message_id in ("q1", "q2", "q3"):
        response = _store(holder, sender, recipient, message_id)
        assert response["ok"] is True and response["stored"] is True
    # The third deposit shed the sender's oldest envelope.
    assert [e.id for e in holder.mailbox.held_list()] == ["q2", "q3"]


def test_store_trusted_peer_gets_higher_quota(tmp_path, monkeypatch):
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_COUNT", 1)
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_KNOWN_COUNT", 2)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    # Long-standing peer: in the registry for two days, heard directly,
    # with a delivered history.
    holder.registry.upsert(
        destination_hash(sender),
        sender.get_public_key(),
        name="alice",
        now=time.time() - 2 * 24 * 3600,
    )
    assert holder.registry.record_delivered(destination_hash(sender)) is True
    for message_id in ("t1", "t2"):
        response = _store(holder, sender, recipient, message_id)
        assert response["ok"] is True and response["stored"] is True
    assert [e.id for e in holder.mailbox.held_list()] == ["t1", "t2"]
    # A third deposit sheds the oldest instead of being refused.
    response = _store(holder, sender, recipient, "t3")
    assert response["ok"] is True and response["stored"] is True
    assert [e.id for e in holder.mailbox.held_list()] == ["t2", "t3"]


def test_store_long_standing_peer_without_delivery_uses_unknown_quota(
    tmp_path, monkeypatch
):
    # Age and a direct hearing alone are not enough: the higher tier
    # requires a delivered history (Qodo warning on PR #92).
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_COUNT", 1)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    holder.registry.upsert(
        destination_hash(sender),
        sender.get_public_key(),
        name="alice",
        now=time.time() - 2 * 24 * 3600,
    )
    assert _store(holder, sender, recipient, "n1")["stored"] is True
    assert _store(holder, sender, recipient, "n2")["stored"] is True
    assert [e.id for e in holder.mailbox.held_list()] == ["n2"]


def test_store_recent_peer_uses_unknown_quota(tmp_path, monkeypatch):
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_COUNT", 1)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    holder.registry.upsert(
        destination_hash(sender), sender.get_public_key(), name="alice"
    )
    assert _store(holder, sender, recipient, "r1")["stored"] is True
    assert _store(holder, sender, recipient, "r2")["stored"] is True
    assert [e.id for e in holder.mailbox.held_list()] == ["r2"]


def test_store_anonymous_senders_share_unknown_bucket(tmp_path, monkeypatch):
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_COUNT", 1)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    for message_id in ("a1", "a2"):
        response = _store(
            holder, sender, recipient, message_id, remote_identity=None
        )
        assert response["ok"] is True and response["stored"] is True
    assert [e.id for e in holder.mailbox.held_list()] == ["a2"]
    assert holder.mailbox.held_usage()[0]["sender"] == ""


def test_store_refuses_single_blob_over_sender_bytes_quota(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(mailbox_module, "HELD_QUOTA_UNKNOWN_BYTES", 4)
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    response = _store(holder, sender, recipient, "big-1")
    assert response["ok"] is False
    assert response["error"]["code"] == "mailbox_full"
    assert holder.mailbox.counts()["held"] == 0


def test_deliver_entry_records_delivered_history(tmp_path, monkeypatch):
    node = make_node(tmp_path)
    peer = node.registry.upsert(
        b"\xaa" * 16, RNS.Identity().get_public_key(), name="alice"
    )
    entry = node.mailbox.enqueue(to=peer.destination_hash, text="hi", now=time.time())
    monkeypatch.setattr(node, "_request", lambda *args, **kwargs: {"ok": True})
    assert node._deliver_entry(peer, entry, timeout=5.0) is True
    stored = node.registry.get(peer.destination_hash)
    assert stored.delivered_count == 1
    assert stored.last_delivered_at is not None
    assert node.mailbox.get_outbox(entry.id) is None


def test_send_message_records_delivered_history(tmp_path, monkeypatch):
    node = make_node(tmp_path)
    peer = node.registry.upsert(
        b"\xaa" * 16, RNS.Identity().get_public_key(), name="alice"
    )
    monkeypatch.setattr(
        node, "_request", lambda *args, **kwargs: {"ok": True, "echo": "hi"}
    )
    response = node.send_message(peer, "hello")
    assert response["ok"] is True
    stored = node.registry.get(peer.destination_hash)
    assert stored.delivered_count == 1
    assert stored.last_delivered_at is not None


def test_send_message_registers_unregistered_peer_for_delivery_history(
    tmp_path, monkeypatch
):
    # A Peer handed to send_message directly never entered the registry
    # (resolve_peer returns Peer objects as-is); a successful delivery
    # must still leave a record, or the peer never earns its quota tier
    # (Qodo warning on PR #92).
    node = make_node(tmp_path)
    identity = RNS.Identity()
    peer = Peer(
        destination_hash=destination_hash(identity),
        name="stranger",
        public_key=identity.get_public_key(),
        first_seen=100.0,
        last_seen=100.0,
    )
    assert node.registry.get(peer.destination_hash) is None
    monkeypatch.setattr(
        node, "_request", lambda *args, **kwargs: {"ok": True, "echo": "hi"}
    )
    response = node.send_message(peer, "hello")
    assert response["ok"] is True
    stored = node.registry.get(peer.destination_hash)
    assert stored is not None
    assert stored.delivered_count == 1
    assert stored.last_delivered_at is not None


def test_collected_message_is_delivered_once(tmp_path):
    received = []
    node = make_node(tmp_path, name="bob", on_message=received.append)
    sender = RNS.Identity()
    message = {
        "id": "collect-1",
        "from": destination_hash(sender).hex(),
        "from_name": "alice",
        "text": "via a holder",
        "sent_at": 12.0,
    }
    assert node._deliver_collected(message) is True
    assert node._deliver_collected(message) is False
    assert len(received) == 1
    assert received[0]["relayed"] is True
    assert received[0]["text"] == "via a holder"
    # Relayed delivery is recorded too, marked as relayed.
    assert len(node.inbox) == 1
    assert node.inbox.list_messages()[0]["relayed"] is True


def test_inbox_failure_does_not_break_delivery(tmp_path, monkeypatch):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    monkeypatch.setattr(node.inbox, "append", lambda record: (_ for _ in ()).throw(OSError("disk gone")))

    response = call_handler(node._handle_message, encode_message("still arrives", message_id="fail-1"))

    assert response["ok"] is True
    assert len(received) == 1


def test_flush_outbox_is_a_noop_until_started(tmp_path):
    node = make_node(tmp_path)
    node.mailbox.enqueue(to=b"\x01" * 16, text="waiting")
    assert node.flush_outbox() == {
        "delivered": 0,
        "deposited": 0,
        "received": 0,
        "receipts": 0,
        "lock_busy": False,
    }


def test_flush_outbox_prioritises_targets_and_caps_peers(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for flush_outbox
    peers = []
    for i in range(4):
        identity = RNS.Identity()
        peer = Peer(
            destination_hash=destination_hash(identity),
            name=f"peer{i}",
            public_key=identity.get_public_key(),
            first_seen=float(i),
            last_seen=float(i),
        )
        node.registry._peers[peer.destination_hash] = peer
        peers.append(peer)
    # peers[0] is the least recently seen, but it is owed mail.
    node.mailbox.enqueue(
        to=peers[0].destination_hash, text="for peer0", now=time.time()
    )

    contacted = []
    node._flush_peer = lambda peer, timeout, **kwargs: contacted.append(
        peer.name
    ) or {
        "delivered": 0,
        "deposited": 0,
    }
    node._collect_mail = lambda peer, timeout, **_kwargs: 0
    node._process_local_held = lambda: 0

    node.flush_outbox(max_peers=2)
    assert contacted == ["peer0", "peer3"]


def test_flush_outbox_respects_delivery_backoff(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for flush_outbox
    identity = RNS.Identity()
    peer = Peer(
        destination_hash=destination_hash(identity),
        name="peer0",
        public_key=identity.get_public_key(),
        first_seen=0.0,
        last_seen=0.0,
    )
    node.registry._peers[peer.destination_hash] = peer
    now = time.time()
    due = node.mailbox.enqueue(to=peer.destination_hash, text="due", now=now)
    waiting = node.mailbox.enqueue(
        to=peer.destination_hash, text="waiting", now=now
    )
    node.mailbox.record_attempt(waiting.id, error="no path", now=now)

    attempted = []

    def deliver(p, entry, timeout, **kwargs):
        # Mirror the real _deliver_entry: success removes the entry.
        attempted.append(entry.id)
        node.mailbox.remove_outbox(entry.id)
        return True

    node._deliver_entry = deliver
    node._collect_mail = lambda peer, timeout, **_kwargs: 0
    node._process_local_held = lambda: 0

    # The periodic sweep only attempts entries whose backoff has elapsed.
    summary = node.flush_outbox()
    assert attempted == [due.id]
    assert summary["delivered"] == 1

    # An announce-triggered round is fresh evidence the peer is reachable,
    # so it bypasses the backoff and retries the waiting entry too.
    attempted.clear()
    node._mail_round_for_peer(peer)
    assert attempted == [waiting.id]


def test_capped_sweep_prioritises_due_recipients(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for flush_outbox
    now = time.time()
    peers = []
    for i in range(17):
        identity = RNS.Identity()
        peer = Peer(
            destination_hash=destination_hash(identity),
            name=f"peer{i}",
            public_key=identity.get_public_key(),
            first_seen=float(i),
            last_seen=float(i),
        )
        node.registry._peers[peer.destination_hash] = peer
        peers.append(peer)
    # peers[0] is least recently seen but its mail is due; the other
    # sixteen are more recent, but their entries are backed off.
    due_entry = node.mailbox.enqueue(
        to=peers[0].destination_hash, text="due", now=now
    )
    for peer in peers[1:]:
        entry = node.mailbox.enqueue(
            to=peer.destination_hash, text="waiting", now=now
        )
        node.mailbox.record_attempt(entry.id, error="no path", now=now)

    attempted = []

    def deliver(p, entry, timeout, **kwargs):
        attempted.append(entry.id)
        node.mailbox.remove_outbox(entry.id)
        return True

    node._deliver_entry = deliver
    node._collect_mail = lambda peer, timeout, **_kwargs: 0
    node._process_local_held = lambda: 0

    summary = node.flush_outbox(max_peers=16)
    assert attempted == [due_entry.id]
    assert summary["delivered"] == 1


def test_busy_mail_round_is_queued_not_dropped(tmp_path):
    node = make_node(tmp_path)
    identity = RNS.Identity()
    peer = Peer(
        destination_hash=destination_hash(identity),
        name="busy",
        public_key=identity.get_public_key(),
        first_seen=1.0,
        last_seen=1.0,
    )
    node._mail_lock.acquire()
    try:
        node._mail_round_for_peer(peer)
    finally:
        node._mail_lock.release()
    assert peer.hexhash in node._mail_pending


def test_local_held_delivery_skips_dropped_envelope(tmp_path, monkeypatch):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    identity = RNS.Identity()
    recipient_hash = destination_hash(identity)
    node.identity = identity
    node.destination = SimpleNamespace(
        hash=recipient_hash, hexhash=recipient_hash.hex()
    )
    sender = RNS.Identity()
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=identity.get_public_key(),
        message_id="self-1",
        text="for me",
        sent_at=55.0,
    )
    node.mailbox.hold(
        to=recipient_hash,
        blob=blob,
        message_id="self-1",
        expires_at=time.time() + 3600,
    )
    assert node._process_local_held() == 1
    assert len(received) == 1
    assert received[0]["text"] == "for me"

    # A second envelope, dropped by the owner (tau outbox drop-held) after
    # the sweep listed it, must not be surfaced. Simulate the drop by
    # making is_held report the envelope already gone: the drop now
    # happens after delivery, so the still-held check is the guard.
    blob2 = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=identity.get_public_key(),
        message_id="self-2",
        text="dropped before delivery",
        sent_at=56.0,
    )
    node.mailbox.hold(
        to=recipient_hash,
        blob=blob2,
        message_id="self-2",
        expires_at=time.time() + 3600,
    )
    monkeypatch.setattr(node.mailbox, "is_held", lambda *a, **k: False)
    assert node._process_local_held() == 0
    assert len(received) == 1


def test_local_held_delivery_skips_envelope_dropped_by_another_process(
    tmp_path,
):
    # CodeRabbit round-10 (fp4P): the pre-delivery is_held check
    # reads the serving process's cached held pool, so a drop by
    # another process (tau outbox drop-held) after the sweep listed
    # the envelope was invisible to it — the message was stored and
    # published anyway.  The delivery now rechecks ownership inside
    # the mailbox transaction that guards the store, which reloads
    # from disk.  Drop via a second Mailbox instance, exactly as the
    # CLI would, and assert the serving process's stale cache still
    # lists it — the pre-check passes, and only the in-transaction
    # recheck stops the delivery.
    from tau.mailbox import Mailbox

    received = []
    node = make_node(tmp_path, on_message=received.append)
    identity = RNS.Identity()
    recipient_hash = destination_hash(identity)
    node.identity = identity
    node.destination = SimpleNamespace(
        hash=recipient_hash, hexhash=recipient_hash.hex()
    )
    sender = RNS.Identity()
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=identity.get_public_key(),
        message_id="self-1",
        text="dropped by another process",
        sent_at=55.0,
    )
    node.mailbox.hold(
        to=recipient_hash,
        blob=blob,
        message_id="self-1",
        expires_at=time.time() + 3600,
    )
    other_process = Mailbox(node.config.mailbox_path)
    assert other_process.drop_held("self-1") is True
    assert node.mailbox.is_held("self-1", to=recipient_hash) is True
    assert node._process_local_held() == 0
    assert received == []
    assert node.inbox.list_messages() == []


def test_local_held_group_delivery_skips_envelope_dropped_by_another_process(
    tmp_path,
):
    # The group branch of _deliver_collected guards its store with
    # its own mailbox transaction, so it rechecks held ownership
    # there too — a group copy dropped by another process after the
    # sweep listed it is not stored or published either.
    from tau.mailbox import Mailbox

    received = []
    node = make_node(tmp_path, on_message=received.append)
    identity = RNS.Identity()
    recipient_hash = destination_hash(identity)
    node.identity = identity
    node.destination = SimpleNamespace(
        hash=recipient_hash, hexhash=recipient_hash.hex()
    )
    own = recipient_hash.hex()
    sender = RNS.Identity()
    author_hash = destination_hash(sender).hex()
    members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id(author_hash, "crew", members)
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=identity.get_public_key(),
        message_id="self-group-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    node.mailbox.hold(
        to=recipient_hash,
        blob=blob,
        message_id="self-group-1",
        expires_at=time.time() + 3600,
    )
    other_process = Mailbox(node.config.mailbox_path)
    assert other_process.drop_held("self-group-1") is True
    assert node.mailbox.is_held("self-group-1", to=recipient_hash) is True
    assert node._process_local_held() == 0
    assert received == []
    assert node.inbox.list_messages() == []


def test_fetch_ignores_envelope_dropped_by_another_process(tmp_path):
    from tau.mailbox import Mailbox

    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient)
    holder = make_node(tmp_path)

    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="relay-2",
        text="held for you",
        sent_at=55.0,
    )
    stored = call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=recipient_hash.hex(),
            message_id="relay-2",
            blob=blob,
            expires_at=time.time() + 3600,
        ),
        remote_identity=sender,
    )
    assert stored["ok"] is True and stored["stored"] is True

    # A second process (e.g. `tau outbox drop-held`) removes the envelope
    # from disk; the daemon's cached mailbox must not keep handing it out.
    other_process = Mailbox(holder.config.mailbox_path)
    assert other_process.drop_held("relay-2") is True

    fetched = call_handler(
        holder._handle_mail_fetch, build_mail_fetch(), remote_identity=recipient
    )
    assert fetched["messages"] == []
    assert fetched["count"] == 0
def _recorded_request():
    calls = []

    def fake_request(*args, **kwargs):
        calls.append(args)
        return {"ok": True}

    return calls, fake_request


def test_deliver_entry_skips_cancelled_message(tmp_path):
    node = make_node(tmp_path)
    peer = node.registry.upsert(bytes.fromhex("ab" * 16), b"\x02" * 64, name="alice")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    entry = node.mailbox.enqueue(to=bytes.fromhex("ab" * 16), text="hi")
    # Cancelled after the sweep snapshotted the outbox: no send.
    assert node.mailbox.remove_outbox(entry.id) is True
    assert node._deliver_entry(peer, entry, timeout=5) is False
    assert calls == []

    # Still queued: sends once and removes the entry.
    entry = node.mailbox.enqueue(to=bytes.fromhex("ab" * 16), text="hi again")
    assert node._deliver_entry(peer, entry, timeout=5) is True
    assert len(calls) == 1
    assert node.mailbox.get_outbox(entry.id) is None


def test_deposit_entry_skips_cancelled_message(tmp_path):
    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient)
    holder = node.registry.upsert(bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder")
    node.registry.upsert(recipient_hash, recipient.get_public_key(), name="bob")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    entry = node.mailbox.enqueue(to=recipient_hash, text="held for bob")
    # Cancelled after the sweep snapshotted the outbox: no deposit.
    assert node.mailbox.remove_outbox(entry.id) is True
    assert node._deposit_entry(holder, entry, timeout=5) is False
    assert calls == []

    # Still queued: deposits the sealed copy once.
    entry = node.mailbox.enqueue(to=recipient_hash, text="held for bob again")
    assert node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    assert node.mailbox.get_outbox(entry.id) is not None
def test_deliver_entry_reports_delivery_via_callback(tmp_path):
    delivered = []
    node = make_node(tmp_path, on_delivered=delivered.append)
    identity = RNS.Identity()
    peer = Peer(
        destination_hash=destination_hash(identity),
        name="alice",
        public_key=identity.get_public_key(),
        first_seen=1.0,
        last_seen=1.0,
    )
    entry = node.mailbox.enqueue(to=peer.destination_hash, text="hello")
    node._request = lambda *args, **kwargs: {"ok": True}

    assert node._deliver_entry(peer, entry, timeout=5.0) is True
    assert node.mailbox.get_outbox(entry.id) is None
    assert delivered == [entry.id]


def test_deliver_entry_reports_nothing_when_delivery_fails(tmp_path):
    delivered = []
    node = make_node(tmp_path, on_delivered=delivered.append)
    identity = RNS.Identity()
    peer = Peer(
        destination_hash=destination_hash(identity),
        name="alice",
        public_key=identity.get_public_key(),
        first_seen=1.0,
        last_seen=1.0,
    )
    entry = node.mailbox.enqueue(to=peer.destination_hash, text="hello")

    def _fail(*args, **kwargs):
        raise NodeError("no path to peer")

    node._request = _fail

    assert node._deliver_entry(peer, entry, timeout=5.0) is False
    assert node.mailbox.get_outbox(entry.id) is not None
    assert delivered == []


def test_direct_message_keeps_reply_reference(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    reply_to = {"id": "a" * 32, "excerpt": excerpt_hash("original thought")}
    payload = encode_message(
        "seconded", message_id="reply-1", in_reply_to=reply_to
    )
    response = call_handler(node._handle_message, payload)

    assert response["ok"] is True
    assert received[0]["in_reply_to"] == reply_to
    assert node.inbox.list_messages()[0]["in_reply_to"] == reply_to


def test_direct_message_without_reply_has_no_reference(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    call_handler(node._handle_message, encode_message("plain", message_id="plain-1"))

    assert "in_reply_to" not in received[0]
    assert "in_reply_to" not in node.inbox.list_messages()[0]


def test_collected_reply_keeps_reply_reference(tmp_path):
    received = []
    node = make_node(tmp_path, name="bob", on_message=received.append)
    sender = RNS.Identity()
    reply_to = {"id": "a" * 32, "excerpt": excerpt_hash("original thought")}
    message = {
        "id": "collect-reply-1",
        "from": destination_hash(sender).hex(),
        "from_name": "alice",
        "text": "seconded, via a holder",
        "sent_at": 12.0,
        "in_reply_to": reply_to,
    }
    assert node._deliver_collected(message) is True
    assert received[0]["in_reply_to"] == reply_to
    assert node.inbox.list_messages()[0]["in_reply_to"] == reply_to


def signed_reaction(sender, target, token, message_id, *, sent_at=None):
    """A reaction payload signed by *sender*, as send_reaction builds it."""
    import base64

    payload = reaction_dict(target, token, message_id=message_id, sent_at=sent_at)
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload)


def test_reaction_clear_removes_the_reaction(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    call_handler(
        node._handle_reaction,
        signed_reaction(sender, "msg-1", "👍", "react-1"),
        remote_identity=sender,
    )
    assert len(node.inbox.reactions_for("msg-1")) == 1
    response = call_handler(
        node._handle_reaction,
        signed_reaction(sender, "msg-1", "", "react-2"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_dedupes_by_id(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    payload = signed_reaction(sender, "msg-1", "👍", "react-dup")
    first = call_handler(node._handle_reaction, payload, remote_identity=sender)
    second = call_handler(node._handle_reaction, payload, remote_identity=sender)
    assert first["duplicate"] is False
    assert second["duplicate"] is True
    assert len(node.inbox.reactions_for("msg-1")) == 1


def _signed_group_reaction(
    sender, target, token, message_id, *, group, author, sent_at
):
    """A group reaction payload signed by *sender*, as the fan-out builds it."""
    import base64

    payload = reaction_dict(
        target,
        token,
        message_id=message_id,
        group=group,
        target_author=author,
        target_sent_at=sent_at,
    )
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload)


def _seed_group_copy(node, *, group, author, sent_at, message_id):
    node.inbox.append(
        {
            "from": "alice",
            "destination": author,
            "text": "crew hello",
            "kind": "group",
            "group": group,
            "group_name": "crew",
            "sent_at": sent_at,
            "received_at": sent_at + 1.0,
            "id": message_id,
        }
    )


def test_group_reaction_resolves_local_copy_from_context(tmp_path):
    # Group sends carry a different wire id per leg: the reactor's
    # target names a copy this node never held.  The signed group
    # context resolves this node's own copy instead, so the reaction
    # displays under the message here too.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    reactor = RNS.Identity()
    # A copy that arrived through the handler pins its roster, so a
    # retained copy with no pinned group is a deleted group — and a
    # reaction to it fails closed (see the deleted-group tests
    # below).  Pin the group here, with the reactor as a member, so
    # this test models a live group and keeps asserting the
    # context resolution itself.  The id derives from the roster,
    # so the group is pinned first and the copy seeded under it.
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(reactor).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    stored = node.inbox.reactions_for("local-copy-1")
    assert len(stored) == 1
    assert stored[0]["reaction"] == "👍"
    assert stored[0]["id"] == "react-1"
    # Nothing is stored under the foreign wire id.
    assert node.inbox.reactions_for("other-leg-1") == []


def test_group_reaction_without_context_stays_on_unknown_target(tmp_path):
    # No group context, no local copy under the target: the reaction
    # is stored as-is (the author can still display it from their
    # sent record), never guessed onto another message.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    _seed_group_copy(
        node,
        group="cd" * 16,
        author=author,
        sent_at=100.0,
        message_id="local-copy-1",
    )
    reactor = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "other-leg-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert node.inbox.reactions_for("local-copy-1") == []
    assert len(node.inbox.reactions_for("other-leg-1")) == 1


def test_group_reaction_unresolvable_context_stays_on_target(tmp_path):
    # Group context that matches no local copy — a copy that arrived
    # through an outbox retry, re-stamped — degrades the same way:
    # stored under the wire target, displayed for the author.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    _seed_group_copy(
        node,
        group="cd" * 16,
        author=author,
        sent_at=100.0,
        message_id="local-copy-1",
    )
    reactor = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group="cd" * 16,
            author=author,
            sent_at=999.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert node.inbox.reactions_for("local-copy-1") == []
    assert len(node.inbox.reactions_for("other-leg-1")) == 1


def _pinned_group(node, *, members, creator):
    group = derive_group_id(creator, "crew", members)
    assert (
        node.groups.record(group, "crew", members, creator=creator, sender=creator)
        is not None
    )
    return group


def test_group_reaction_from_member_resolves_on_pinned_group(tmp_path):
    # The pinned roster names the reactor, so the signed context
    # still resolves the node's own copy.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(reactor).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("local-copy-1")) == 1
    assert node.inbox.reactions_for("other-leg-1") == []


def test_group_reaction_refused_for_non_member(tmp_path):
    # A valid signature proves who chose the context, not that they
    # belong to the group: an allow-listed outsider who learned the
    # group id, author and send time must not get a reaction onto a
    # message in a group they never joined.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_refused_when_group_deleted(tmp_path):
    # Qodo Critical (flagged by the user from the stacked PR #297's
    # reviews): a failed group-roster lookup used to count as
    # permission, so after a group is deleted an allow-listed
    # non-member who knows a retained message id could get a
    # reaction stored and displayed.  A missing roster for a
    # resolved group message now fails closed.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    assert node.groups.delete(group) is True
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_refused_when_namesake_masks_deleted_group(tmp_path):
    # CodeRabbit Major (node.py:2149, CWE-863): after a group is
    # deleted, an outsider can deliver a group named after the
    # deleted group's 32-character id — find() then returns the
    # outsider's group by name, and the reaction passes the roster
    # check against the wrong roster.  Authorization now uses an
    # exact-id lookup, so the namesake does not substitute.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    # The outsider's group is named after the deleted group's id,
    # and names the outsider as a member.
    namesake = node.groups.create(
        group, [reactor_hash, destination_hash(RNS.Identity()).hex()],
        created_by=reactor_hash,
    )
    assert namesake["id"] != group
    assert node.groups.delete(group) is True
    # The name fallback still resolves the deleted id to the namesake.
    assert node.groups.find(group)["id"] == namesake["id"]
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_recheck_voids_when_namesake_masks_deleted_group(
    tmp_path, monkeypatch
):
    # Same finding, second net: the post-store recheck re-reads the
    # roster, so a group deleted (and masked by a namesake) between
    # the pre-store check and the recheck must void the stored
    # reaction instead of letting the namesake's roster keep it.  A
    # missing roster fails closed here too.  The copy arrives between
    # the check and the recheck, so the reaction is stored with
    # group context first and only the recheck sees the message.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, reactor_hash],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    # Swap the roster between the pre-store resolve and the
    # post-store recheck: the copy lands, the real group is deleted,
    # and a namesake (named after the deleted id) that still lists
    # the reactor is pinned.
    calls = {"n": 0}
    real_resolve = node.inbox.resolve

    def swapping_resolve(target_id):
        calls["n"] += 1
        if calls["n"] == 2:
            node.inbox._messages.append(dict(copy))
            assert node.groups.delete(group) is True
            node.groups.create(
                group,
                [reactor_hash, destination_hash(RNS.Identity()).hex()],
                created_by=reactor_hash,
            )
        return real_resolve(target_id)

    monkeypatch.setattr(node.inbox, "resolve", swapping_resolve)
    call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor, "local-copy-1", "👍", "react-1",
            group=group, author=author, sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert calls["n"] == 2
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_naming_a_leg_id_stores_under_canonical_id(
    tmp_path,
):
    # CodeRabbit Major: a group send stores one leg id as the record
    # id and the rest in leg_ids.  A reaction naming the other leg
    # must resolve to the stored record and be stored under the
    # canonical id, or it never displays under the message listing.
    # The target here is the author's own outbound record, whose
    # destination is empty — so the signed-context lookup misses it
    # too, and only the leg-aware resolve saves the reaction.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = "ab" * 16
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    group = _pinned_group(
        node,
        members=["ab" * 16, reactor_hash],
        creator="ab" * 16,
    )
    node.inbox.append(
        {
            "from": "alice",
            "destination": "",
            "text": "crew hello",
            "kind": "group",
            "group": group,
            "group_name": "crew",
            "sent_at": 100.0,
            "received_at": 101.0,
            "id": "g-1",
            "leg_ids": ["g-1", "g-2"],
            "direction": "out",
        }
    )
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor, "g-2", "👍", "react-1",
            group=group, author=author, sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    reactions = node.inbox.reactions_for("g-1")
    assert [r["reaction"] for r in reactions] == ["👍"]
    assert node.inbox.reactions_for("g-2") == []


def test_group_reaction_final_check_refuses_when_group_deleted(
    tmp_path, monkeypatch
):
    # The same fail-closed rule in the atomic final check: a
    # no-context reaction whose target lands between the first
    # lookup and the final check, on a group that was deleted
    # before the check runs.  The copy is stubbed into the final
    # lookup because a real import cannot land inside the
    # transaction — the flock is held there, and a second Inbox
    # import would deadlock (the round-11 lesson).
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    assert node.groups.delete(group) is True
    real_resolve = node.inbox.resolve
    calls = {"n": 0}

    def flaky_resolve(ref):
        calls["n"] += 1
        if calls["n"] == 1:
            # The first lookup: the copy has not landed yet.
            return real_resolve(ref)
        # The final check, inside the transaction: the copy is here
        # now, on a group whose roster is gone.
        return {"id": "local-copy-1", "kind": "group", "group": group}

    monkeypatch.setattr(node.inbox, "resolve", flaky_resolve)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert calls["n"] == 2
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_reconciles_when_message_arrives_late(tmp_path):
    # The reaction outruns the message: stored under the reactor's
    # foreign wire id, invisible.  When the copy lands, it moves onto
    # the local id so it displays under the message.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    members = ["ab" * 16, author_hash, reactor_hash]
    group = derive_group_id("ab" * 16, "crew", members)
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author_hash,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("other-leg-1")) == 1
    assert node.inbox.reactions_for("local-copy-1") == []
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="local-copy-1",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert delivered["ok"] is True
    assert node.inbox.reactions_for("other-leg-1") == []
    shown = node.inbox.reactions_for("local-copy-1")
    assert len(shown) == 1
    assert shown[0]["reaction"] == "👍"
    assert shown[0]["id"] == "react-1"


def test_group_reaction_reconciles_when_relayed_copy_arrives_late(tmp_path):
    # The same late arrival, but the copy comes through sealed relay
    # mail: _deliver_collected must reconcile the stored reaction onto
    # the local copy id too, not just the direct /tau/group path.
    node = make_node(tmp_path)
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    members = [own, author_hash, reactor_hash]
    group = derive_group_id(author_hash, "crew", members)
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author_hash,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("other-leg-1")) == 1
    assert node.inbox.reactions_for("local-copy-1") == []
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="local-copy-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    message = open_message(recipient, blob)
    assert node._deliver_collected(message) is True
    assert node.inbox.reactions_for("other-leg-1") == []
    shown = node.inbox.reactions_for("local-copy-1")
    assert len(shown) == 1
    assert shown[0]["reaction"] == "👍"
    assert shown[0]["id"] == "react-1"


def test_queued_group_leg_retry_reuses_shared_send_time(tmp_path):
    # A queued leg was enqueued with the fan-out's shared send time;
    # the retry must carry that time on the wire, not the later
    # enqueue time — otherwise a reaction left on the live leg's copy
    # can never reconcile onto the retried copy.
    node = make_node(tmp_path)
    peer = node.registry.upsert(bytes.fromhex("ab" * 16), b"\x02" * 64, name="alice")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    group = derive_group_id("ab" * 16, "crew", ["ab" * 16, "cd" * 16])
    entry = node.mailbox.enqueue(
        to=bytes.fromhex("ab" * 16),
        text="crew hello",
        message_id="leg-1",
        group={
            "id": group,
            "name": "crew",
            "creator": "ab" * 16,
            "members": ["ab" * 16, "cd" * 16],
        },
        sent_at=100.0,
    )
    assert entry.created_at != 100.0
    assert node._deliver_entry(peer, entry, timeout=5) is True
    assert len(calls) == 1
    payload = parse_group_message(calls[0][2])
    assert payload["sent_at"] == 100.0


def test_queued_group_leg_relay_copy_carries_shared_send_time(tmp_path):
    # One leg live, one queued: the queued leg's copy arrives through
    # sealed relay mail.  The deposit must seal it with the fan-out's
    # shared send time, so an early reaction left on the live copy's
    # id reconciles onto the relayed copy instead of staying stranded.
    (tmp_path / "recipient").mkdir()
    (tmp_path / "sender").mkdir()
    recipient_node = make_node(tmp_path / "recipient")
    recipient = RNS.Identity()
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    members = [own, author_hash, reactor_hash]
    group = derive_group_id(author_hash, "crew", members)
    response = call_handler(
        recipient_node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author_hash,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(recipient_node.inbox.reactions_for("other-leg-1")) == 1
    assert recipient_node.inbox.reactions_for("local-copy-1") == []

    sender_node = make_node(tmp_path / "sender")
    sender_node.identity = author
    holder = sender_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    sender_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )
    calls, fake_request = _recorded_request()
    sender_node._request = fake_request
    entry = sender_node.mailbox.enqueue(
        to=destination_hash(recipient),
        text="crew hello",
        message_id="local-copy-1",
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
        sent_at=100.0,
    )
    assert sender_node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    stored = parse_mail_store(calls[0][2])
    message = open_message(recipient, stored["blob"])
    assert recipient_node._deliver_collected(message) is True
    assert recipient_node.inbox.reactions_for("other-leg-1") == []
    shown = recipient_node.inbox.reactions_for("local-copy-1")
    assert len(shown) == 1
    assert shown[0]["reaction"] == "👍"
    assert shown[0]["id"] == "react-1"


def test_queued_dm_edit_rides_sealed_relay(tmp_path):
    """A queued DM edit deposits as an edited leg of the original.

    The sender's sweep leaves a sealed copy with a holder; the
    offline recipient fetches it and the original's text is replaced
    in place, exactly like a direct edit — while a stale edit and an
    edit from anyone but the author are dropped.
    """
    (tmp_path / "sender").mkdir()
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    edited = []
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    recipient_node.on_edit = edited.append
    sender_node = make_node(tmp_path / "sender")
    sender_node.identity = sender
    sender_node.destination = SimpleNamespace(
        hexhash=sender_hash, hash=destination_hash(sender),
    )
    sender_node.reticulum = object()  # started enough to queue
    holder = sender_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    sender_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )

    # The original DM, as the recipient first saw it: sealed to them,
    # delivered through the relay.
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="typo here",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob)) is True
    assert recipient_node.inbox.resolve("m-1")["text"] == "typo here"

    # The sender's own sent copy, then an edit while the peer is offline.
    sender_node.inbox.append(
        {
            "from": "holder",
            "destination": "",
            "text": "typo here",
            "sent_at": 100.0,
            "received_at": 110.0,
            "id": "m-1",
            "direction": "out",
        }
    )
    sender_node.mailbox.record_sent(
        "m-1", to=destination_hash(recipient), text="typo here"
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    sender_node._request = unreachable
    response = sender_node.send_edit(recipient_hash, "m-1", "fixed here")
    assert response["queued"] is True
    entry = sender_node.mailbox.outbox_list()[0]
    assert entry.kind == "edit"

    calls, fake_request = _recorded_request()
    sender_node._request = fake_request
    assert sender_node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    stored = parse_mail_store(calls[0][2])
    # The holder-level id stays the outbox entry id...
    assert stored["id"] == entry.id
    leg = open_message(recipient, stored["blob"])
    # ...while the sealed leg names the original message.
    assert leg["id"] == "m-1"
    assert leg["text"] == "fixed here"
    assert leg["kind"] == "chat"
    assert leg["edited_at"] == entry.edit["sent_at"]

    assert recipient_node._deliver_collected(leg) is True
    record = recipient_node.inbox.resolve("m-1")
    assert record["text"] == "fixed here"
    assert record["edited_at"] == entry.edit["sent_at"]
    assert len(edited) == 1
    assert edited[0]["target"] == "m-1"
    assert edited[0]["text"] == "fixed here"

    # A stale edit — an older edit time than the one already applied —
    # is dropped, never rewinding the newer text.
    stale = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="older fix",
        sent_at=90.0,
        edited_at=entry.edit["sent_at"] - 10,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, stale)) is False
    )
    assert recipient_node.inbox.resolve("m-1")["text"] == "fixed here"

    # An edit from anyone but the message's author is dropped too.
    stranger = RNS.Identity()
    foreign = seal_message(
        stranger,
        sender_name="mallory",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="forged fix",
        sent_at=200.0,
        edited_at=entry.edit["sent_at"] + 10,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, foreign))
        is False
    )
    assert recipient_node.inbox.resolve("m-1")["text"] == "fixed here"


def test_queued_dm_reaction_rides_sealed_relay(tmp_path):
    """A queued DM reaction deposits as a reaction leg of the target.

    The reactor's sweep leaves a sealed copy with a holder; the
    offline author fetches it and the reaction lands under their sent
    message exactly like a direct reaction — while a stale reaction,
    a duplicate leg and an expired leg are dropped.
    """
    (tmp_path / "reactor").mkdir()
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()

    reacted = []
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    author_node.on_reaction = reacted.append
    reactor_node = make_node(tmp_path / "reactor")
    reactor_node.identity = reactor
    reactor_node.destination = SimpleNamespace(
        hexhash=reactor_hash, hash=destination_hash(reactor),
    )
    reactor_node.reticulum = object()  # started enough to queue
    holder = reactor_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    reactor_node.registry.upsert(
        destination_hash(author), author.get_public_key(), name="alice"
    )

    # The original DM, as the reactor first saw it: sealed to them,
    # delivered through the relay.
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=reactor.get_public_key(),
        message_id="m-1",
        text="hello",
        sent_at=100.0,
    )
    assert reactor_node._deliver_collected(open_message(reactor, blob)) is True
    assert reactor_node.inbox.resolve("m-1")["text"] == "hello"

    # The author's own sent copy, then a reaction while the peer is offline.
    author_node.inbox.append(
        {
            "from": "holder",
            "destination": "",
            "text": "hello",
            "sent_at": 100.0,
            "received_at": 110.0,
            "id": "m-1",
            "direction": "out",
        }
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    reactor_node._request = unreachable
    response = reactor_node.send_reaction(author_hash, "m-1", "👍")
    assert response["queued"] is True
    entry = reactor_node.mailbox.outbox_list()[0]
    assert entry.kind == "reaction"

    calls, fake_request = _recorded_request()
    reactor_node._request = fake_request
    assert reactor_node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    stored = parse_mail_store(calls[0][2])
    # The holder-level id stays the outbox entry id...
    assert stored["id"] == entry.id
    leg = open_message(author, stored["blob"])
    # ...while the sealed leg names the target message.
    assert leg["id"] == "m-1"
    assert leg["text"] == "👍"
    assert leg["kind"] == "reaction"
    assert leg["reaction"] == {
        "token": "👍",
        "reaction_id": entry.reaction["reaction_id"],
    }
    assert leg["sent_at"] == entry.reaction["sent_at"]

    assert author_node._deliver_collected(leg) is True
    stored_reactions = author_node.inbox.reactions_for("m-1")
    assert len(stored_reactions) == 1
    assert stored_reactions[0]["reaction"] == "👍"
    assert stored_reactions[0]["destination"] == reactor_hash
    assert stored_reactions[0]["id"] == entry.reaction["reaction_id"]
    assert len(reacted) == 1
    assert reacted[0]["target"] == "m-1"
    assert reacted[0]["reaction"] == "👍"

    # A duplicate leg — the same reaction id replayed — is dropped.
    assert author_node._deliver_collected(leg) is False
    assert len(author_node.inbox.reactions_for("m-1")) == 1
    assert len(reacted) == 1

    # A stale reaction — an older send time than the one already
    # applied — is dropped, never rewinding the newer reaction.
    stale = seal_message(
        reactor,
        sender_name="bob",
        recipient_public_key=author.get_public_key(),
        message_id="m-1",
        text="❤️",
        sent_at=entry.reaction["sent_at"] - 10,
        kind="reaction",
        reaction={
            "token": "❤️",
            "reaction_id": "older-reaction",
        },
    )
    assert (
        author_node._deliver_collected(open_message(author, stale)) is False
    )
    assert author_node.inbox.reactions_for("m-1")[0]["reaction"] == "👍"

    # An expired leg never applies.
    expired = seal_message(
        reactor,
        sender_name="bob",
        recipient_public_key=author.get_public_key(),
        message_id="m-1",
        text="😮",
        sent_at=entry.reaction["sent_at"] + 10,
        expires_at=100.0,
        kind="reaction",
        reaction={
            "token": "😮",
            "reaction_id": "newer-reaction",
        },
    )
    assert (
        author_node._deliver_collected(open_message(author, expired)) is False
    )
    assert author_node.inbox.reactions_for("m-1")[0]["reaction"] == "👍"


def test_relayed_dm_reaction_survives_seen_marker_failure(tmp_path, monkeypatch):
    """A failed seen-marker write does not abort a relayed reaction.

    The reaction is already durable in the inbox when its seen marker
    is written, so an OSError from mark_seen must be logged and the
    delivery completed (and published) — not escape the held-mail
    sweep and leave the envelope held.
    """
    (tmp_path / "reactor").mkdir()
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()

    reacted = []
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    author_node.on_reaction = reacted.append
    reactor_node = make_node(tmp_path / "reactor")
    reactor_node.identity = reactor
    reactor_node.destination = SimpleNamespace(
        hexhash=reactor_hash, hash=destination_hash(reactor),
    )
    reactor_node.reticulum = object()  # started enough to queue
    holder = reactor_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    reactor_node.registry.upsert(
        destination_hash(author), author.get_public_key(), name="alice"
    )

    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=reactor.get_public_key(),
        message_id="m-1",
        text="hello",
        sent_at=100.0,
    )
    assert reactor_node._deliver_collected(open_message(reactor, blob)) is True

    author_node.inbox.append(
        {
            "from": "holder",
            "destination": "",
            "text": "hello",
            "sent_at": 100.0,
            "received_at": 110.0,
            "id": "m-1",
            "direction": "out",
        }
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    reactor_node._request = unreachable
    response = reactor_node.send_reaction(author_hash, "m-1", "👍")
    assert response["queued"] is True
    entry = reactor_node.mailbox.outbox_list()[0]

    calls, fake_request = _recorded_request()
    reactor_node._request = fake_request
    assert reactor_node._deposit_entry(holder, entry, timeout=5) is True
    stored = parse_mail_store(calls[0][2])
    leg = open_message(author, stored["blob"])

    def failing_mark_seen(message_id, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(author_node.mailbox, "mark_seen", failing_mark_seen)
    assert author_node._deliver_collected(leg) is True
    stored_reactions = author_node.inbox.reactions_for("m-1")
    assert len(stored_reactions) == 1
    assert stored_reactions[0]["reaction"] == "👍"
    assert len(reacted) == 1
    assert reacted[0]["reaction"] == "👍"

    # The same leg again, its marker still absent: a replay of the
    # already-stored reaction resolves without rewriting the record
    # or publishing a duplicate update.
    first_received_at = stored_reactions[0]["received_at"]
    assert author_node._deliver_collected(leg) is False
    stored_reactions = author_node.inbox.reactions_for("m-1")
    assert len(stored_reactions) == 1
    assert stored_reactions[0]["received_at"] == first_received_at
    assert len(reacted) == 1


def test_queued_dm_reaction_clear_rides_sealed_relay(tmp_path):
    """A queued DM reaction clear deposits as a reaction leg too.

    The reactor reacts, then clears while the author is offline; the
    clear leg removes the stored reaction exactly like a direct
    clear — and a stale reaction after the clear never resurrects it.
    """
    (tmp_path / "reactor").mkdir()
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()

    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    reactor_node = make_node(tmp_path / "reactor")
    reactor_node.identity = reactor
    reactor_node.destination = SimpleNamespace(
        hexhash=destination_hash(reactor).hex(),
        hash=destination_hash(reactor),
    )
    reactor_node.reticulum = object()  # started enough to queue
    holder = reactor_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    reactor_node.registry.upsert(
        destination_hash(author), author.get_public_key(), name="alice"
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    reactor_node._request = unreachable
    response = reactor_node.send_reaction(author_hash, "m-1", "👍")
    assert response["queued"] is True
    entry = reactor_node.mailbox.outbox_list()[0]

    calls, fake_request = _recorded_request()
    reactor_node._request = fake_request
    assert reactor_node._deposit_entry(holder, entry, timeout=5) is True
    leg = open_message(author, parse_mail_store(calls[0][2])["blob"])
    assert author_node._deliver_collected(leg) is True
    assert len(author_node.inbox.reactions_for("m-1")) == 1

    # The clear, queued while the author is still offline.
    reactor_node._request = unreachable
    response = reactor_node.send_reaction(author_hash, "m-1", "")
    assert response["queued"] is True
    assert response["cleared"] is True
    clear_entry = [
        item
        for item in reactor_node.mailbox.outbox_list()
        if item.reaction is not None and item.reaction.get("token") == ""
    ][0]

    calls, fake_request = _recorded_request()
    reactor_node._request = fake_request
    assert reactor_node._deposit_entry(holder, clear_entry, timeout=5) is True
    clear_leg = open_message(author, parse_mail_store(calls[0][2])["blob"])
    assert clear_leg["kind"] == "reaction"
    assert clear_leg["reaction"]["token"] == ""
    assert author_node._deliver_collected(clear_leg) is True
    assert author_node.inbox.reactions_for("m-1") == []

    # Replaying the original reaction leg is a duplicate now.
    assert author_node._deliver_collected(leg) is False
    assert author_node.inbox.reactions_for("m-1") == []

    # A stale reaction — older than the clear — never resurrects it.
    stale = seal_message(
        reactor,
        sender_name="bob",
        recipient_public_key=author.get_public_key(),
        message_id="m-1",
        text="❤️",
        sent_at=clear_entry.reaction["sent_at"] - 10,
        kind="reaction",
        reaction={
            "token": "❤️",
            "reaction_id": "older-reaction",
        },
    )
    assert (
        author_node._deliver_collected(open_message(author, stale)) is False
    )
    assert author_node.inbox.reactions_for("m-1") == []


def test_queued_dm_retract_rides_sealed_relay(tmp_path):
    """A queued DM retract deposits as a retract leg of the target.

    The author's sweep leaves a sealed copy with a holder; the
    offline recipient fetches it and their copy is deleted exactly
    like a direct retract — while a duplicate leg, a retract that
    arrives before its original, and an expired leg are dropped.
    """
    (tmp_path / "author").mkdir()
    (tmp_path / "recipient").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    retracted = []
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    recipient_node.on_retract = retracted.append
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    author_node.reticulum = object()  # started enough to queue
    holder = author_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    author_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )

    # The original DM, as the recipient first saw it: sealed to them,
    # delivered through the relay.
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="hello",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob)) is True
    assert recipient_node.inbox.resolve("m-1")["text"] == "hello"

    # The author's own sent copy, then a retract while the peer is offline.
    author_node.inbox.append(
        {
            "from": "holder",
            "destination": recipient_hash,
            "text": "hello",
            "sent_at": 100.0,
            "received_at": 110.0,
            "id": "m-1",
            "direction": "out",
        }
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    author_node._request = unreachable
    response = author_node.send_retraction(recipient_hash, "m-1")
    assert response["queued"] is True
    entry = author_node.mailbox.outbox_list()[0]
    assert entry.kind == "retract"
    # The sender's own copy stays until the retract delivers.
    assert author_node.inbox.resolve("m-1")["text"] == "hello"

    calls, fake_request = _recorded_request()
    author_node._request = fake_request
    assert author_node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    stored = parse_mail_store(calls[0][2])
    # The holder-level id stays the outbox entry id...
    assert stored["id"] == entry.id
    leg = open_message(recipient, stored["blob"])
    # ...while the sealed leg names the target message.
    assert leg["id"] == "m-1"
    assert leg["text"] == "retraction"
    assert leg["kind"] == "retract"
    assert leg["retract"] == {
        "retract_id": entry.retract["retract_id"],
    }
    assert leg["sent_at"] == entry.retract["sent_at"]

    assert recipient_node._deliver_collected(leg) is True
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("m-1")
    assert len(retracted) == 1
    assert retracted[0]["id"] == "m-1"

    # A duplicate leg — the same retract id replayed — is dropped.
    assert recipient_node._deliver_collected(leg) is False
    assert len(retracted) == 1

    # A retract that arrives before its original still records its
    # marker, so the original arriving later loses to it.
    early = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-2",
        text="retraction",
        sent_at=200.0,
        kind="retract",
        retract={"retract_id": "early-retract"},
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, early)) is True
    )
    original = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-2",
        text="too late",
        sent_at=100.0,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, original))
        is False
    )
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("m-2")

    # An expired leg never applies.
    blob3 = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-3",
        text="still here",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob3)) is True
    expired = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-3",
        text="retraction",
        sent_at=200.0,
        expires_at=100.0,
        kind="retract",
        retract={"retract_id": "expired-retract"},
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, expired))
        is False
    )
    assert recipient_node.inbox.resolve("m-3")["text"] == "still here"


def test_retract_to_offline_peer_dedupes_queued_legs(tmp_path):
    """A second retract of the same message reuses the queued leg.

    Repeated Retract while the peer is offline must not store a
    duplicate leg under a new signed retract id (see finding 8):
    the second call reports the already-queued entry instead.
    """
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=destination_hash(author).hex(), hash=destination_hash(author),
    )
    author_node.reticulum = object()  # started enough to queue
    author_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    author_node._request = unreachable
    first = author_node.send_retraction(recipient_hash, "m-1")
    assert first["queued"] is True
    second = author_node.send_retraction(recipient_hash, "m-1")
    assert second["queued"] is True
    assert second["queued_id"] == first["queued_id"]
    assert second["id"] == first["id"]
    retracts = [
        entry
        for entry in author_node.mailbox.outbox_list()
        if entry.kind == "retract"
    ]
    assert len(retracts) == 1


def test_retract_storage_failure_queues_but_permanent_rejection_does_not(
    tmp_path,
):
    """storage_failed is transient; not_sender is final.

    A peer that could not persist the retract this time gets a retry
    through the outbox; a peer that says the caller is not the sender
    never will, so the retract raises instead of queueing.
    """
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=destination_hash(author).hex(), hash=destination_hash(author),
    )
    author_node.reticulum = object()  # started enough to queue
    author_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )

    def storage_failed(*args, **kwargs):
        raise PeerRejectedError(
            "peer rejected the request: could not record retraction",
            code="storage_failed",
        )

    author_node._request = storage_failed
    response = author_node.send_retraction(recipient_hash, "m-1")
    assert response["queued"] is True

    def not_sender(*args, **kwargs):
        raise PeerRejectedError(
            "peer rejected the request: not the sender", code="not_sender"
        )

    author_node._request = not_sender
    with pytest.raises(PeerRejectedError):
        author_node.send_retraction(recipient_hash, "m-2")
    retracts = [
        entry
        for entry in author_node.mailbox.outbox_list()
        if entry.kind == "retract"
    ]
    assert len(retracts) == 1
    assert retracts[0].retract["target"] == "m-1"


def test_queued_retract_retries_on_storage_failure(tmp_path):
    """A queued retract survives a storage failure, not a rejection.

    The sweep re-sends the leg after a transient storage failure
    (attempt recorded, entry kept); a permanent rejection drops it.
    """
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=destination_hash(author).hex(), hash=destination_hash(author),
    )
    author_node.reticulum = object()  # started enough to queue
    peer = author_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    author_node._request = unreachable
    first = author_node.send_retraction(recipient_hash, "m-1")
    assert first["queued"] is True
    entry = [
        item
        for item in author_node.mailbox.outbox_list()
        if item.kind == "retract"
    ][0]

    def storage_failed(*args, **kwargs):
        raise PeerRejectedError(
            "peer rejected the request: could not record retraction",
            code="storage_failed",
        )

    author_node._request = storage_failed
    assert author_node._deliver_queued_retract(peer, entry, timeout=5) is False
    remaining = [
        item
        for item in author_node.mailbox.outbox_list()
        if item.kind == "retract"
    ]
    assert len(remaining) == 1
    assert remaining[0].attempts == 1

    def not_sender(*args, **kwargs):
        raise PeerRejectedError(
            "peer rejected the request: not the sender", code="not_sender"
        )

    author_node._request = not_sender
    assert (
        author_node._deliver_queued_retract(peer, remaining[0], timeout=5)
        is False
    )
    assert [
        item
        for item in author_node.mailbox.outbox_list()
        if item.kind == "retract"
    ] == []


def test_relayed_dm_retract_treats_prefix_target_as_unknown(
    tmp_path, monkeypatch
):
    """A relayed retract naming a unique prefix deletes nothing.

    inbox.resolve matches unique prefixes, but delete_authorized
    needs an exact id: without the exact-id check the leg records a
    confirmed marker and reports success while the received message
    stays in place.  The prefix leg must land as an unknown-target
    marker (unconfirmed), so a flood of unknown markers can evict
    it and a later full-id leg still deletes the copy.
    """
    monkeypatch.setattr(mailbox_module, "MAX_RETRACTED", 2)
    (tmp_path / "recipient").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    recipient = RNS.Identity()
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )

    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="msg-abcdef",
        text="hello",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob)) is True
    assert recipient_node.inbox.resolve("msg-abcdef")["text"] == "hello"

    prefix_leg = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="msg-abc",
        text="retraction",
        sent_at=200.0,
        kind="retract",
        retract={"retract_id": "prefix-retract"},
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, prefix_leg))
        is True
    )
    # The copy is still there: the leg named a prefix, not the id.
    assert recipient_node.inbox.resolve("msg-abcdef")["text"] == "hello"
    # ...and its marker is unconfirmed, so a flood evicts it.
    other_hash = destination_hash(RNS.Identity()).hex()
    for target in ("junk-1", "junk-2", "junk-3"):
        recipient_node.mailbox.record_retraction(other_hash, target)
    assert recipient_node.mailbox.is_retracted(author_hash, "msg-abc") is False
    # A later leg naming the full id still deletes the copy.
    full_leg = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="msg-abcdef",
        text="retraction",
        sent_at=300.0,
        kind="retract",
        retract={"retract_id": "full-retract"},
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, full_leg))
        is True
    )
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("msg-abcdef")


def test_queued_group_retract_rides_sealed_relay(tmp_path):
    """A queued group retract deposits as a retract leg of the target.

    The author's sweep leaves a sealed copy with a holder; the
    offline recipient fetches it and their leg copy is deleted
    exactly like a direct retract — resolved by the signed group
    context, since wire ids differ per member — while a duplicate
    leg, a retract that arrives before its original, and an expired
    leg are dropped.
    """
    (tmp_path / "author").mkdir()
    (tmp_path / "recipient").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    retracted = []
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    recipient_node.on_retract = retracted.append
    author_node = make_node(tmp_path / "author")
    author_node.identity = author
    author_node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    author_node.reticulum = object()  # started enough to queue
    holder = author_node.registry.upsert(
        bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder"
    )
    author_node.registry.upsert(
        destination_hash(recipient), recipient.get_public_key(), name="bob"
    )
    group = author_node.groups.create(
        "crew",
        [author_hash, recipient_hash],
        created_by=author_hash,
    )
    group_context = {
        "id": group["id"],
        "name": group["name"],
        "creator": group["creator"],
        "members": list(group["members"]),
    }

    # The original group message, as the recipient first saw it:
    # sealed to them, delivered through the relay.
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="leg-bob",
        text="hello",
        sent_at=100.0,
        group=group_context,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob)) is True
    record = recipient_node.inbox.resolve("leg-bob")
    assert record["kind"] == "group"
    assert record["text"] == "hello"

    # The author's own sent copy, then a retract while the peer is offline.
    author_node.inbox.append(
        {
            "from": "alice",
            "destination": "",
            "text": "hello",
            "sent_at": 100.0,
            "received_at": 110.0,
            "id": "leg-author",
            "direction": "out",
            "kind": "group",
            "group": group["id"],
            "group_name": "crew",
            "leg_ids": ["leg-author"],
            "leg_sent_at": 100.0,
        }
    )

    def unreachable(*args, **kwargs):
        raise NodeError("no route to peer")

    author_node._request = unreachable
    response = author_node.send_group_retraction(
        "crew", "leg-author", target_sent_at=100.0
    )
    assert response["ok"] is False
    by_to = {r["to"]: r for r in response["results"]}
    assert by_to[recipient_hash].get("queued") is True
    entry = author_node.mailbox.outbox_list()[0]
    assert entry.kind == "retract"
    assert entry.group_id == group["id"]
    # The sender's own copy stays until the retract delivers.
    assert author_node.inbox.resolve("leg-author")["text"] == "hello"

    calls, fake_request = _recorded_request()
    author_node._request = fake_request
    assert author_node._deposit_entry(holder, entry, timeout=5) is True
    assert len(calls) == 1
    stored = parse_mail_store(calls[0][2])
    # The holder-level id stays the outbox entry id...
    assert stored["id"] == entry.id
    leg = open_message(recipient, stored["blob"])
    # ...while the sealed leg names the target message and its group
    # context, so the recipient resolves its own leg copy.
    assert leg["id"] == "leg-author"
    assert leg["text"] == "retraction"
    assert leg["kind"] == "retract"
    assert leg["retract"] == {
        "retract_id": entry.retract["retract_id"],
        "target_author": author_hash,
        "target_sent_at": 100.0,
    }
    assert leg["sent_at"] == entry.retract["sent_at"]
    assert leg["group"]["id"] == group["id"]

    assert recipient_node._deliver_collected(leg) is True
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("leg-bob")
    assert len(retracted) == 1
    assert retracted[0]["id"] == "leg-bob"

    # A duplicate leg — the same retract id replayed — is dropped.
    assert recipient_node._deliver_collected(leg) is False
    assert len(retracted) == 1

    # A retract that arrives before its original still records its
    # marker, so the original arriving later loses to it.
    early = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="leg-early",
        text="retraction",
        sent_at=200.0,
        kind="retract",
        group=group_context,
        retract={
            "retract_id": "early-group-retract",
            "target_author": author_hash,
            "target_sent_at": 200.0,
        },
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, early)) is True
    )
    original = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="leg-early",
        text="too late",
        sent_at=200.0,
        group=group_context,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, original))
        is False
    )
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("leg-early")

    # An expired leg never applies.
    blob3 = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="leg-bob-3",
        text="still here",
        sent_at=300.0,
        group=group_context,
    )
    assert recipient_node._deliver_collected(open_message(recipient, blob3)) is True
    expired = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="leg-author-3",
        text="retraction",
        sent_at=400.0,
        expires_at=100.0,
        kind="retract",
        group=group_context,
        retract={
            "retract_id": "expired-group-retract",
            "target_author": author_hash,
            "target_sent_at": 300.0,
        },
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, expired))
        is False
    )
    assert recipient_node.inbox.resolve("leg-bob-3")["text"] == "still here"


def test_relayed_group_retract_refuses_non_author(tmp_path):
    """A relayed group retract from anyone but the author or the
    group's creator is refused and records nothing: a member who is
    neither, and a stranger outside the roster, must not delete
    another member's copy — or suppress it with a marker.
    """
    (tmp_path / "author").mkdir()
    (tmp_path / "recipient").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()
    carol = RNS.Identity()
    carol_hash = destination_hash(carol).hex()
    stranger = RNS.Identity()

    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    members = [author_hash, recipient_hash, carol_hash]
    group_id = _pinned_group(
        recipient_node, members=members, creator=author_hash
    )
    _seed_group_copy(
        recipient_node,
        group=group_id,
        author=author_hash,
        sent_at=100.0,
        message_id="leg-bob",
    )

    for sender, sender_name in ((carol, "carol"), (stranger, "stranger")):
        leg = seal_message(
            sender,
            sender_name=sender_name,
            recipient_public_key=recipient.get_public_key(),
            message_id="leg-author",
            text="retraction",
            sent_at=200.0,
            kind="retract",
            group={
                "id": group_id,
                "name": "crew",
                "creator": author_hash,
                "members": members,
            },
            retract={
                "retract_id": f"{sender_name}-retract",
                "target_author": author_hash,
                "target_sent_at": 100.0,
            },
        )
        assert (
            recipient_node._deliver_collected(
                open_message(recipient, leg)
            )
            is False
        )
    # The copy stays, and no marker suppresses a copy arriving later.
    assert recipient_node.inbox.resolve("leg-bob")["text"] == "crew hello"


def test_relayed_group_retract_moderator_cancels_legs_on_retry(tmp_path):
    """A failed cancellation defers the relayed moderator retract.

    The creator's sealed retract reaches the author while a leg of
    that post is still queued for an offline member.  If removing
    the leg fails, the delivery raises DeliveryDeferredError and the
    retract is not marked seen — so the held copy is retried instead
    of dropped — and the retry, whose sent record is already gone,
    still cancels the queued leg and records the sent-group marker.
    """
    (tmp_path / "author").mkdir()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    members = [author_hash, creator_hash, third_hash]

    node = make_node(tmp_path / "author")
    node.identity = author
    node.destination = SimpleNamespace(
        hexhash=author_hash, hash=destination_hash(author),
    )
    group_id = _pinned_group(node, members=members, creator=creator_hash)
    group_context = {
        "id": group_id,
        "name": "crew",
        "creator": creator_hash,
        "members": list(members),
    }
    # The author's own sent copy of the moderated post, and a
    # still-queued leg of it for the third member.
    node.inbox.append(
        {
            "from": "author",
            "destination": "",
            "text": "crew hello",
            "sent_at": 12.0,
            "received_at": 22.0,
            "id": "m-10",
            "direction": "out",
            "kind": "group",
            "group": group_id,
            "group_name": "crew",
            "leg_ids": ["m-10", "m-11"],
            "leg_sent_at": 100.0,
        }
    )
    node.mailbox.enqueue(
        to=bytes.fromhex(third_hash),
        text="crew hello",
        message_id="m-11",
        group=group_context,
        sent_at=100.0,
    )
    assert node.mailbox.get_outbox("m-11") is not None

    leg = seal_message(
        creator,
        sender_name="creator",
        recipient_public_key=author.get_public_key(),
        message_id="creator-leg-1",
        text="retraction",
        sent_at=200.0,
        kind="retract",
        group=group_context,
        retract={
            "retract_id": "moderator-retract-1",
            "target_author": author_hash,
            "target_sent_at": 100.0,
        },
    )
    message = open_message(author, leg)
    seen_key = f"retract:{creator_hash}:moderator-retract-1"

    # Fail the cancellation: the delivery defers, the retract is not
    # marked seen, and the queued leg stays for the retry.
    real_remove = node.mailbox.remove_outbox

    def failing_remove(message_id, **kwargs):
        raise OSError("disk full")

    node.mailbox.remove_outbox = failing_remove
    try:
        with pytest.raises(DeliveryDeferredError):
            node._deliver_collected(message)
    finally:
        node.mailbox.remove_outbox = real_remove
    assert node.mailbox.get_outbox("m-11") is not None
    assert node.mailbox.is_seen(seen_key) is False
    assert node.mailbox.is_sent_group_retracted(group_id, 100.0) is False
    # The sent copy was already deleted before the cancellation
    # failed — the retry must handle the already-deleted record.
    with pytest.raises(ValueError):
        node.inbox.resolve("m-10")

    # The retry cancels the queued leg and records the marker.
    assert node._deliver_collected(message) is True
    assert node.mailbox.get_outbox("m-11") is None
    assert node.mailbox.is_sent_group_retracted(group_id, 100.0) is True
    assert node.mailbox.is_seen(seen_key) is True


def test_relayed_dm_edit_leg_lands_before_original(tmp_path):
    """An edited leg that beats its original still lands correctly.

    The leg stores as the message itself (with the edit time as its
    edited_at); the original arriving later drops as its duplicate,
    so the reader never sees the pre-edit text.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )

    leg = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="fixed here",
        sent_at=110.0,
        edited_at=110.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, leg)) is True
    record = recipient_node.inbox.resolve("m-1")
    assert record["text"] == "fixed here"
    assert record["edited_at"] == 110.0

    original = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="typo here",
        sent_at=100.0,
        expires_at=2000000000.0,
        in_reply_to={"id": "parent-1"},
        location={"lat": 1.5, "lon": 2.5},
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, original))
        is False
    )
    record = recipient_node.inbox.resolve("m-1")
    assert record["text"] == "fixed here"
    assert record["edited_at"] == 110.0
    # The late original is a duplicate, but its metadata is
    # authoritative: the stored leg kept the edit's send time and none
    # of the original's expiry, reply link, or location until now.
    # (The expiry must be in the future: an already-expired original
    # removes the stored leg instead — see the next test.)
    assert record["sent_at"] == 100.0
    assert record["expires_at"] == 2000000000.0
    assert record["in_reply_to"] == {"id": "parent-1", "excerpt": None}
    assert record["location"] == {"lat": 1.5, "lon": 2.5}


def test_relayed_dm_edit_leg_removed_when_original_expired(
    tmp_path, monkeypatch
):
    """A leg whose original arrives expired goes away with it.

    Stamping a past expiry onto the stored leg would leave an expired
    message listed until a later purge, so the late original removes
    the leg transactionally instead.  A failed persist defers the
    delivery, so the envelope is retried rather than acknowledged
    with the leg still listed.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )

    leg = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="fixed here",
        sent_at=110.0,
        edited_at=110.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, leg)) is True
    assert recipient_node.inbox.resolve("m-1")["text"] == "fixed here"

    expired = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="typo here",
        sent_at=100.0,
        expires_at=time.time() - 60,
    )

    def _failing_save(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(recipient_node.inbox, "_save", _failing_save)
    with pytest.raises(DeliveryDeferredError):
        recipient_node._deliver_collected(open_message(recipient, expired))
    assert recipient_node.inbox.resolve("m-1")["text"] == "fixed here"

    monkeypatch.undo()
    assert (
        recipient_node._deliver_collected(open_message(recipient, expired))
        is False
    )
    with pytest.raises(ValueError):
        recipient_node.inbox.resolve("m-1")


def test_relayed_dm_expired_duplicate_keeps_plain_original(tmp_path):
    """An expired duplicate must not delete an ordinary stored DM.

    A sender can re-seal any id they already used with a past expiry;
    the expired branch removes only a record that actually carries an
    edit, so a plain stored original survives the re-delivery.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )

    original = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="hello",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, original)) is True
    assert recipient_node.inbox.resolve("m-1")["text"] == "hello"

    expired_copy = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="hello",
        sent_at=100.0,
        expires_at=time.time() - 60,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, expired_copy))
        is False
    )
    assert recipient_node.inbox.resolve("m-1")["text"] == "hello"


def test_relayed_dm_expired_short_id_keeps_other_message(tmp_path):
    """A sender-chosen prefix id must not delete a different DM.

    Wire ids are sender-chosen, so an expired duplicate whose id is a
    unique prefix of a stored DM's id must match nothing: the removal
    is exact-id only.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )

    stored_id = "ab" * 16
    stored = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id=stored_id,
        text="keep me",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, stored)) is True
    assert recipient_node.inbox.resolve(stored_id)["text"] == "keep me"

    prefix_copy = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="ab" * 8,
        text="forged",
        sent_at=100.0,
        expires_at=time.time() - 60,
    )
    assert (
        recipient_node._deliver_collected(open_message(recipient, prefix_copy))
        is False
    )
    assert recipient_node.inbox.resolve(stored_id)["text"] == "keep me"


def test_relayed_dm_edit_applies_after_seen_eviction(tmp_path):
    """An edit leg still applies when the seen marker is gone.

    The seen set is capped and evicts old ids, so a stored DM can
    outlive its marker.  Without the stored-record check the leg
    would fall through to the store path and land as a second copy
    of the message instead of editing the one already there.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    edited = []
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    recipient_node.on_edit = edited.append

    original = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="typo here",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, original)) is True
    assert recipient_node.mailbox.is_seen("m-1") is True
    # Simulate the seen set evicting the id while the inbox keeps it.
    del recipient_node.mailbox._seen["m-1"]
    assert recipient_node.mailbox.is_seen("m-1") is False

    leg = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="fixed here",
        sent_at=110.0,
        edited_at=110.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, leg)) is True
    stored = [
        entry
        for entry in recipient_node.inbox.list_messages(
            limit=None, direction=None
        )
        if entry.get("id") == "m-1"
    ]
    assert len(stored) == 1
    assert stored[0]["text"] == "fixed here"
    assert stored[0]["edited_at"] == 110.0
    assert len(edited) == 1
    assert edited[0]["target"] == "m-1"


def test_relayed_dm_edit_defers_when_inbox_save_fails(
    tmp_path, monkeypatch
):
    """A relayed edit whose persist fails is retried, not resolved.

    When the inbox write fails the leg must not count as delivered:
    resolving it would let the holder drop the only copy of an edit
    the recipient never got.  A later sweep retries it instead.
    """
    (tmp_path / "recipient").mkdir()
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()

    edited = []
    recipient_node = make_node(tmp_path / "recipient")
    recipient_node.identity = recipient
    recipient_node.destination = SimpleNamespace(
        hexhash=recipient_hash, hash=destination_hash(recipient),
    )
    recipient_node.on_edit = edited.append

    original = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="typo here",
        sent_at=100.0,
    )
    assert recipient_node._deliver_collected(open_message(recipient, original)) is True

    leg = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="m-1",
        text="fixed here",
        sent_at=110.0,
        edited_at=110.0,
    )

    def _failing_save(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(recipient_node.inbox, "_save", _failing_save)
    with pytest.raises(DeliveryDeferredError):
        recipient_node._deliver_collected(open_message(recipient, leg))
    record = recipient_node.inbox.resolve("m-1")
    assert record["text"] == "typo here"
    assert record.get("edited_at") is None
    assert edited == []

    # Once the persist works again the same leg applies normally.
    monkeypatch.undo()
    assert recipient_node._deliver_collected(open_message(recipient, leg)) is True
    record = recipient_node.inbox.resolve("m-1")
    assert record["text"] == "fixed here"
    assert record["edited_at"] == 110.0
    assert len(edited) == 1


def test_group_reaction_not_reconciled_for_non_member(tmp_path):
    # The same late arrival, but the reactor is not on the roster the
    # message pins: the reaction stays stranded under the foreign id
    # and never surfaces under the message.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id("ab" * 16, "crew", members)
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author_hash,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="local-copy-1",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert delivered["ok"] is True
    assert node.inbox.reactions_for("local-copy-1") == []
    assert len(node.inbox.reactions_for("other-leg-1")) == 1


def test_group_reaction_to_known_id_checked_for_non_member(tmp_path):
    # CodeRabbit Major (node.py:1874): the roster check ran only when
    # the target id did not resolve — an allow-listed non-member
    # naming a known local group-message id directly, with no group
    # context, slipped past it.  The resolved message's roster is
    # checked too now.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_reloads_before_resolving_imported_copy(tmp_path):
    # CodeRabbit Major (node.py:1835): resolve() reads the cached
    # inbox, so a group-message copy imported by another process is
    # invisible to it — a reaction naming that id would skip both
    # roster checks.  The handler reloads first, mirroring
    # _handle_retract.
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    # Another process imports the copy; this node's cache is stale.
    other = Inbox(node.inbox.path)
    other.append(
        {
            "from": "alice",
            "destination": author,
            "text": "crew hello",
            "kind": "group",
            "group": group,
            "group_name": "crew",
            "sent_at": 100.0,
            "received_at": 101.0,
            "id": "local-copy-1",
        }
    )
    with pytest.raises(ValueError):
        node.inbox.resolve("local-copy-1")
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_to_known_id_accepted_for_member(tmp_path):
    # The same direct reaction, from a reactor the roster names, is
    # stored under the message as before.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(reactor).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("local-copy-1")) == 1


def test_group_reaction_rechecks_after_storing_unresolved(tmp_path, monkeypatch):
    # CodeRabbit Major (node.py:1648): the reaction's lookup can race
    # the message's arrival — the copy lands after find_group_message
    # misses it but before the reaction is stored, and the message
    # handler's reconcile already ran.  The handler rechecks once
    # after storing, so the reaction still lands on the copy.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(reactor).hex()],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    real_find = node.inbox.find_group_message
    calls = {"n": 0}

    def _miss_once(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return real_find(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "find_group_message", _miss_once)
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert calls["n"] == 2
    assert node.inbox.reactions_for("other-leg-1") == []
    stored = node.inbox.reactions_for("local-copy-1")
    assert len(stored) == 1
    assert stored[0]["reaction"] == "👍"


def test_group_reaction_voided_when_message_imported_mid_handler(
    tmp_path, monkeypatch
):
    # CodeRabbit follow-up (node.py:1850): a copy can be imported
    # after the reaction is stored but before the post-store recheck
    # runs — the handler rechecks after storing and voids a
    # non-member's reaction on the imported copy.  (The final check
    # and the persist now hold one transaction, so the copy can no
    # longer land between them — the import is forced between the
    # store and the recheck instead, via the recheck's reload.)
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    real_reload = node.inbox.reload
    calls = {"n": 0}

    def flaky_reload(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            other = Inbox(node.inbox.path)
            other.append(copy)
        return real_reload(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "reload", flaky_reload)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1", sent_at=200.0),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert node.inbox.reactions_for("local-copy-1") == []
    # A replay of the voided reaction cannot resurrect it: the
    # tombstone is strictly newer than the original, so merging the
    # original back is a no-op.  (Replaying through the handler
    # would dedupe on the reaction id instead, so replay at the
    # inbox level, with the monkeypatch removed.)
    monkeypatch.undo()
    node.inbox.record_reaction(
        {
            "target": "local-copy-1",
            "reaction": "👍",
            "from": "unknown",
            "destination": destination_hash(reactor).hex(),
            "sent_at": 200.0,
            "received_at": 201.0,
            "id": "react-1",
        }
    )
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_final_check_refuses_when_copy_lands_before_store(
    tmp_path, monkeypatch
):
    # CodeRabbit round-9 follow-up (node.py:2032): a no-context
    # reaction can miss the target in the first lookup, then be
    # stored and published before the post-store recheck runs — and
    # if that recheck fails, the non-member's reaction stays
    # visible.  The handler now re-checks authorization immediately
    # before storing: a copy imported after the first lookup is
    # caught here, and the reaction is refused before anything is
    # stored or published.  The import is forced between the two
    # lookups by a resolve that misses once, then delegates.
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    Inbox(node.inbox.path).append(
        {
            "from": "alice",
            "destination": author,
            "text": "crew hello",
            "kind": "group",
            "group": group,
            "group_name": "crew",
            "sent_at": 100.0,
            "received_at": 101.0,
            "id": "local-copy-1",
        }
    )
    assert node.inbox.list_messages() == []
    real_resolve = node.inbox.resolve
    calls = {"n": 0}

    def flaky_resolve(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return real_resolve(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "resolve", flaky_resolve)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert calls["n"] == 2
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_final_check_storage_failure_stores_nothing(
    tmp_path, monkeypatch
):
    # The atomic final check + store reloads at the transaction
    # entry; if that read fails, the reaction is refused with
    # storage_failed and nothing is stored — it is never stored
    # against a stale view of the inbox.
    from tau.inbox import InboxError

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    reactor = RNS.Identity()
    real_load = node.inbox._load
    calls = {"n": 0}

    def flaky_load(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise InboxError("boom")
        return real_load(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "_load", flaky_load)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "unknown-target", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "storage_failed"
    assert calls["n"] == 2
    assert node.inbox.reactions_for("unknown-target") == []


def test_group_reaction_recheck_reload_failure_is_storage_failed(
    tmp_path, monkeypatch
):
    # The post-store recheck is the backstop for a copy that lands
    # between the final pre-store check and the persist.  If its
    # reload fails, the handler answers storage_failed instead of
    # acknowledging a reaction it could not verify — the sender
    # retries, and the retry's refusal voids the orphan.  The
    # reaction IS stored (the store already ran); only the
    # acknowledgement is withheld.
    from tau.inbox import Inbox, InboxError

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    real_reload = node.inbox.reload
    calls = {"n": 0}

    def flaky_reload(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            # The copy lands between the store and the recheck; the
            # recheck's reload then fails, so it cannot verify it.
            # (The import happens here, not inside the store: the
            # final check and the persist hold one transaction, so
            # no other process can commit between them.)
            other = Inbox(node.inbox.path)
            other.append(copy)
            raise InboxError("boom")
        return real_reload(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "reload", flaky_reload)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1", sent_at=200.0),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "storage_failed"
    assert len(node.inbox.reactions_for("local-copy-1")) == 1


def test_group_reaction_recheck_tombstone_failure_is_storage_failed(
    tmp_path, monkeypatch
):
    # Same ordering as the reload-failure test, but the failure is
    # the tombstone write itself: the recheck finds the non-member
    # and cannot void the reaction, so the handler answers
    # storage_failed instead of acknowledging it.
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    real_record = node.inbox.record_reaction
    real_reload = node.inbox.reload
    calls = {"n": 0}

    def _fail_tombstone(record):
        if record.get("reaction") == "":
            raise OSError("disk full")
        return real_record(record)

    def flaky_reload(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            # The copy lands between the store and the recheck (see
            # the reload-failure test: the import cannot happen
            # inside the store, which holds the transaction).
            other = Inbox(node.inbox.path)
            other.append(copy)
        return real_reload(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "record_reaction", _fail_tombstone)
    monkeypatch.setattr(node.inbox, "reload", flaky_reload)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1", sent_at=200.0),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "storage_failed"
    assert len(node.inbox.reactions_for("local-copy-1")) == 1


def test_group_reaction_retry_voids_orphan_after_failed_recheck(
    tmp_path, monkeypatch
):
    # The fail-closed recheck leaves the orphan stored (the store
    # already ran) but unacknowledged, so the sender retries with
    # the same id.  The retry resolves the copy, is refused for
    # membership, and the refusal voids the orphan — the reaction
    # does not stay displayed.
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    real_record = node.inbox.record_reaction
    real_reload = node.inbox.reload
    calls = {"n": 0}

    def _fail_tombstone(record):
        if record.get("reaction") == "":
            raise OSError("disk full")
        return real_record(record)

    def flaky_reload(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            # The copy lands between the store and the recheck (see
            # the reload-failure test).
            other = Inbox(node.inbox.path)
            other.append(copy)
        return real_reload(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "record_reaction", _fail_tombstone)
    monkeypatch.setattr(node.inbox, "reload", flaky_reload)
    payload = signed_reaction(
        reactor, "local-copy-1", "👍", "react-1", sent_at=200.0
    )
    first = call_handler(node._handle_reaction, payload, remote_identity=reactor)
    assert first["ok"] is False
    assert first["error"]["code"] == "storage_failed"
    assert len(node.inbox.reactions_for("local-copy-1")) == 1
    monkeypatch.undo()
    second = call_handler(node._handle_reaction, payload, remote_identity=reactor)
    assert second["ok"] is False
    assert second["error"]["code"] == "not_a_member"
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_not_published_when_recheck_fails(
    tmp_path, monkeypatch
):
    # CodeRabbit round-11: publication must wait for authorization.
    # A reaction whose post-store recheck fails is stored (the store
    # already ran) but never fanned out to the live console — the
    # sender retries instead of the console showing a reaction that
    # was never verified.  The copy lands between the store and the
    # recheck (via the recheck's reload, as in the reload-failure
    # test); the recheck's reload then fails.  The stored reaction
    # test); the recheck's reload then fails.  The stored reaction
    # stays in the inbox (round-12 note: it is never displayed —
    # the console and `tau messages` filter stored reactions against
    # the pinned roster, see test_group_message_hides_non_member_
    # reaction and test_messages_hides_non_member_group_reaction),
    # and the retry's refusal voids it.
    from tau.inbox import Inbox, InboxError

    published = []
    node = make_node(tmp_path, on_reaction=published.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, destination_hash(RNS.Identity()).hex()],
        creator="ab" * 16,
    )
    copy = {
        "from": "alice",
        "destination": author,
        "text": "crew hello",
        "kind": "group",
        "group": group,
        "group_name": "crew",
        "sent_at": 100.0,
        "received_at": 101.0,
        "id": "local-copy-1",
    }
    real_reload = node.inbox.reload
    calls = {"n": 0}

    def flaky_reload(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            other = Inbox(node.inbox.path)
            other.append(copy)
            raise InboxError("boom")
        return real_reload(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "reload", flaky_reload)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1", sent_at=200.0),
        remote_identity=reactor,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "storage_failed"
    assert published == []
    assert len(node.inbox.reactions_for("local-copy-1")) == 1


def test_group_reaction_published_after_authorization(tmp_path):
    # Control for the deferred publish: a member's reaction is
    # fanned out live once authorization has completed.
    published = []
    node = make_node(tmp_path, on_reaction=published.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = destination_hash(RNS.Identity()).hex()
    reactor = RNS.Identity()
    member = destination_hash(reactor).hex()
    group = _pinned_group(
        node,
        members=["ab" * 16, author, member],
        creator="ab" * 16,
    )
    _seed_group_copy(
        node, group=group, author=author, sent_at=100.0, message_id="local-copy-1"
    )
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(published) == 1
    assert published[0]["reaction"] == "👍"
    assert published[0]["target"] == "local-copy-1"


def test_group_reaction_final_check_and_store_hold_one_transaction(
    tmp_path, monkeypatch
):
    # CodeRabbit round-11: the final check and the persist hold one
    # inbox transaction, so no other process can import the target
    # between them.  Prove it by having each lookup attempt a
    # non-blocking flock on the inbox lock file: the initial lookup
    # and the recheck run outside any transaction (probe succeeds),
    # but the final check runs inside the transaction that also
    # stores the reaction (probe fails — this process already holds
    # the flock).  In the old code the final check ran outside any
    # transaction too, so every probe succeeded.
    try:
        import fcntl
    except ImportError:  # pragma: no cover - POSIX-only lock
        pytest.skip("fcntl is unavailable")

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    reactor = RNS.Identity()
    real_resolve = node.inbox.resolve
    probes = []

    def _resolve_and_probe(*args, **kwargs):
        lock_path = node.inbox.path.with_name(node.inbox.path.name + ".lock")
        with open(lock_path, "a") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                probes.append(True)
            else:
                probes.append(False)
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        return real_resolve(*args, **kwargs)

    monkeypatch.setattr(node.inbox, "resolve", _resolve_and_probe)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "unknown-target", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert probes == [False, True, False]


def test_group_reaction_purged_when_message_arrives_after_it(tmp_path):
    # CodeRabbit follow-up (node.py:1850): a reaction stored before
    # its target arrives — no context, so no roster check could run
    # — would surface under the exact id when the copy lands.  The
    # message handler voids non-members' reactions on arrival.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id("ab" * 16, "crew", members)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("local-copy-1")) == 1
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="local-copy-1",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert delivered["ok"] is True
    assert node.inbox.reactions_for("local-copy-1") == []


def test_group_reaction_kept_when_member_reacts_before_arrival(tmp_path):
    # The same early reaction, from a reactor the roster names, is
    # kept when the message arrives.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    members = ["ab" * 16, author_hash, reactor_hash]
    group = derive_group_id("ab" * 16, "crew", members)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="local-copy-1",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert delivered["ok"] is True
    shown = node.inbox.reactions_for("local-copy-1")
    assert len(shown) == 1
    assert shown[0]["reaction"] == "👍"


def test_group_reaction_reconciles_when_relayed_copy_arrives(tmp_path):
    # Issue #293: a group message arriving via sealed relay mail
    # reconciles stored context reactions onto the relayed copy,
    # exactly as a direct group message does.
    node = make_node(tmp_path)
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    reactor_hash = destination_hash(reactor).hex()
    members = [own, author_hash, reactor_hash]
    group = derive_group_id(author_hash, "crew", members)
    response = call_handler(
        node._handle_reaction,
        _signed_group_reaction(
            reactor,
            "other-leg-1",
            "👍",
            "react-1",
            group=group,
            author=author_hash,
            sent_at=100.0,
        ),
        remote_identity=reactor,
    )
    assert response["ok"] is True
    assert len(node.inbox.reactions_for("other-leg-1")) == 1
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="local-copy-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    message = open_message(recipient, blob)
    assert node._deliver_collected(message) is True
    assert node.inbox.reactions_for("other-leg-1") == []
    shown = node.inbox.reactions_for("local-copy-1")
    assert len(shown) == 1
    assert shown[0]["reaction"] == "👍"
    assert shown[0]["id"] == "react-1"


def test_group_reaction_purge_also_clears_console_cache(tmp_path):
    # CodeRabbit Major (node.py:1664): the inbox purge voids a
    # non-member's early reaction, but the console bridge caches
    # reactions separately and seeds appended messages from that
    # cache — so the voided reaction still displayed on the live
    # group message.  The purge fans its tombstones out through
    # on_reaction, so the bridge cache is corrected before the
    # message is appended.
    from tau.webapi import WebBridge

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        # Capture the live entry record_inbound publishes, not the
        # snapshot serve: messages() reconciles against the inbox on
        # read and would hide a stale seed, but the live push already
        # showed it.
        published: list = []

        def _capture(record):
            message = bridge.record_inbound(record)
            if message is not None:
                published.append(message)

        node.on_message = _capture
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id("ab" * 16, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True
        # The bridge cached the early reaction...
        assert len(bridge._reaction_state) == 1
        delivered = call_handler(
            node._handle_group_message,
            encode_group_message(
                "crew hello",
                message_id="local-copy-1",
                group_id=group,
                group_name="crew",
                creator="ab" * 16,
                members=members,
                sent_at=100.0,
            ),
            remote_identity=author,
        )
        assert delivered["ok"] is True
        # ...but the live published entry carries no reaction.
        assert len(published) == 1
        assert published[0]["reactions"] == []
        assert node.inbox.reactions_for("local-copy-1") == []
    finally:
        bridge.stop()


def test_group_reaction_purge_clears_console_cache_for_relayed_copy(tmp_path):
    # The same bridge-cache correction on the relayed arrival path:
    # the purge runs before on_message, so the tombstone reaches
    # the bridge before the entry is appended.
    from tau.webapi import WebBridge

    node = make_node(tmp_path)
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        # Capture the live entry, as in the direct-path test: the
        # snapshot serve reconciles against the inbox on read.
        published: list = []

        def _capture(record):
            message = bridge.record_inbound(record)
            if message is not None:
                published.append(message)

        node.on_message = _capture
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id(author_hash, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True
        assert len(bridge._reaction_state) == 1
        blob = seal_message(
            author,
            sender_name="alice",
            recipient_public_key=recipient.get_public_key(),
            message_id="local-copy-1",
            text="crew hello",
            sent_at=100.0,
            group={
                "id": group,
                "name": "crew",
                "creator": author_hash,
                "members": members,
            },
        )
        message = open_message(recipient, blob)
        assert node._deliver_collected(message) is True
        assert len(published) == 1
        assert published[0]["reactions"] == []
        assert node.inbox.reactions_for("local-copy-1") == []
    finally:
        bridge.stop()


def test_group_message_refused_when_purge_fails(tmp_path, monkeypatch):
    # CodeRabbit follow-up (node.py:1664): if the purge fails, the
    # voided reaction is still stored and still cached, so recording
    # the message would leave the reaction readable through
    # reactions_for.  The arrival fails closed: the delivery is
    # refused and nothing is recorded or marked seen — the sender
    # retries once the store is healthy.  The purge runs inside
    # Inbox.append_group_message now, so the failure is injected at
    # its locked helper.
    from tau.webapi import WebBridge

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        published: list = []

        def _capture(record):
            message = bridge.record_inbound(record)
            if message is not None:
                published.append(message)

        node.on_message = _capture
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id("ab" * 16, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True

        def _fail(*args, **kwargs):
            raise OSError("disk full")

        monkeypatch.setattr(
            node.inbox, "_purge_non_member_reactions_locked", _fail
        )
        delivered = call_handler(
            node._handle_group_message,
            encode_group_message(
                "crew hello",
                message_id="local-copy-1",
                group_id=group,
                group_name="crew",
                creator="ab" * 16,
                members=members,
                sent_at=100.0,
            ),
            remote_identity=author,
        )
        assert delivered["ok"] is False
        assert delivered["error"]["code"] == "storage_failed"
        assert published == []
        assert node.inbox.list_messages() == []
        assert not node.mailbox.is_seen("local-copy-1")
        # The reaction is still stored — but with no message holding
        # its target, it is readable nowhere.
        assert len(node.inbox.reactions_for("local-copy-1")) == 1
    finally:
        bridge.stop()


def test_relayed_message_refused_when_purge_fails(tmp_path, monkeypatch):
    # The same fail-closed refusal on the relayed path, now as a
    # distinct retryable outcome: _deliver_collected raises
    # DeliveryDeferredError instead of returning False, so the
    # callers keep the held copy and leave the envelope
    # unacknowledged.  Nothing is recorded or marked seen, so a
    # later sweep retries it.
    node = make_node(tmp_path)
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    reactor = RNS.Identity()
    members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id(author_hash, "crew", members)
    response = call_handler(
        node._handle_reaction,
        signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
        remote_identity=reactor,
    )
    assert response["ok"] is True

    def _fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(
        node.inbox, "_purge_non_member_reactions_locked", _fail
    )
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="local-copy-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    message = open_message(recipient, blob)
    with pytest.raises(DeliveryDeferredError):
        node._deliver_collected(message)
    assert node.inbox.list_messages() == []
    assert not node.mailbox.is_seen("local-copy-1")


def test_group_message_recorded_but_not_published_when_fan_out_fails(
    tmp_path, monkeypatch
):
    # CodeRabbit follow-up (node.py:1664): if the console cache
    # update fails, the bridge still holds the stale reaction and
    # would seed it into the live entry.  The message still records
    # — the inbox purge succeeded, so the reaction is voided there —
    # but the live event is withheld.  The console history is still
    # but the live event is withheld.  The console history is still
    # written, through the record-only callback: messages() reads
    # only that history, so skipping it would leave the copy
    # invisible in the console even though it is in the inbox.
    # (CodeRabbit round-14 review, thread iB3I.)
    from tau.webapi import WebBridge

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        published: list = []

        def _capture(record):
            message = bridge.record_inbound(record)
            if message is not None:
                published.append(message)

        def _capture_record_only(record):
            bridge.record_inbound(record, publish=False)

        node.on_message = _capture
        node.on_message_record_only = _capture_record_only
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = ["ab" * 16, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id("ab" * 16, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True
        assert len(bridge._reaction_state) == 1

        def _raise(record):
            raise RuntimeError("console callback failed")

        monkeypatch.setattr(node, "on_reaction", _raise)
        delivered = call_handler(
            node._handle_group_message,
            encode_group_message(
                "crew hello",
                message_id="local-copy-1",
                group_id=group,
                group_name="crew",
                creator="ab" * 16,
                members=members,
                sent_at=100.0,
            ),
            remote_identity=author,
        )
        assert delivered["ok"] is True
        assert published == []
        assert len(node.inbox.list_messages()) == 1
        assert node.inbox.reactions_for("local-copy-1") == []
        # The live event was withheld, but the console history holds
        # the copy — with the stale reaction filtered out of the
        # stored entry — and no live message event was published.
        history = bridge.messages()
        assert len(history) == 1
        assert history[0]["wire_id"] == "local-copy-1"
        assert history[0]["reactions"] == []
        assert [
            event
            for event in bridge.bus.replay()
            if event.get("type") == "message"
            and event.get("message", {}).get("wire_id") == "local-copy-1"
        ] == []
    finally:
        bridge.stop()


def test_relayed_group_message_recorded_when_fan_out_fails(
    tmp_path, monkeypatch
):
    """The relayed path writes the console history too when a
    voided-reaction fan-out fails (CodeRabbit round-14 review,
    thread iB3I).

    Same ordering as the direct path, delivered through the fetch
    path instead: a non-member reaction is cached before its target
    arrives, the purge voids it, the tombstone fan-out fails, and
    the live event is withheld — but the copy is recorded and the
    console history holds it, and the delivery still resolves (the
    envelope is acked, not deferred).
    """
    import base64

    from tau.webapi import WebBridge

    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.identity = RNS.Identity()
    own = destination_hash(node.identity).hex()
    node.destination = SimpleNamespace(
        hexhash=own, hash=destination_hash(node.identity)
    )
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        def _capture_record_only(record):
            bridge.record_inbound(record, publish=False)

        node.on_message_record_only = _capture_record_only
        holder = RNS.Identity()
        holder_hash = destination_hash(holder)
        peer = Peer(
            destination_hash(holder_hash),
            name="holder",
            public_key=holder.get_public_key(),
            first_seen=1.0,
            last_seen=1.0,
            caps=("message", "ping", "peers", "mail", "read"),
        )
        node.registry._peers[holder_hash] = peer
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id(author_hash, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "fetch-group-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True
        assert len(bridge._reaction_state) == 1

        def _raise(record):
            raise RuntimeError("console callback failed")

        monkeypatch.setattr(node, "on_reaction", _raise)
        blob = seal_message(
            author,
            sender_name="alice",
            recipient_public_key=node.identity.get_public_key(),
            message_id="fetch-group-1",
            text="crew hello",
            sent_at=100.0,
            group={
                "id": group,
                "name": "crew",
                "creator": author_hash,
                "members": members,
            },
        )
        node._request = lambda peer, path, payload, timeout, deadline=None: {
            "ok": True,
            "messages": [
                {
                    "id": "fetch-group-1",
                    "blob": base64.b64encode(blob).decode("ascii"),
                    "expires_at": time.time() + 3600,
                }
            ],
            "count": 1,
        }
        assert node._collect_mail(peer, timeout=5.0) == 1
        assert received == []
        assert len(node.inbox.list_messages()) == 1
        assert node.inbox.reactions_for("fetch-group-1") == []
        assert node.mailbox.take_pending_acks(peer.hexhash) == [
            "fetch-group-1"
        ]
        history = bridge.messages()
        assert len(history) == 1
        assert history[0]["wire_id"] == "fetch-group-1"
        assert history[0]["reactions"] == []
        assert [
            event
            for event in bridge.bus.replay()
            if event.get("type") == "message"
            and event.get("message", {}).get("wire_id") == "fetch-group-1"
        ] == []
    finally:
        bridge.stop()


def test_relayed_reconcile_failure_does_not_skip_purge(tmp_path, monkeypatch):
    # CodeRabbit follow-up: on the relayed path the reconcile and the
    # purge shared one try block, so a reconcile failure skipped the
    # purge and the message published with the reaction.  The reconcile
    # now runs inside Inbox.append_group_message and its failure is
    # tolerated there, so the purge still runs and the live entry
    # publishes clean.
    from tau.webapi import WebBridge

    node = make_node(tmp_path)
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    bridge = WebBridge(node, host="127.0.0.1", port=0)
    bridge.start()
    try:
        published: list = []

        def _capture(record):
            message = bridge.record_inbound(record)
            if message is not None:
                published.append(message)

        node.on_message = _capture
        author = RNS.Identity()
        author_hash = destination_hash(author).hex()
        reactor = RNS.Identity()
        members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
        group = derive_group_id(author_hash, "crew", members)
        response = call_handler(
            node._handle_reaction,
            signed_reaction(reactor, "local-copy-1", "👍", "react-1"),
            remote_identity=reactor,
        )
        assert response["ok"] is True

        def _fail(*args, **kwargs):
            raise OSError("disk full")

        monkeypatch.setattr(
            node.inbox, "_reconcile_group_reactions_locked", _fail
        )
        blob = seal_message(
            author,
            sender_name="alice",
            recipient_public_key=recipient.get_public_key(),
            message_id="local-copy-1",
            text="crew hello",
            sent_at=100.0,
            group={
                "id": group,
                "name": "crew",
                "creator": author_hash,
                "members": members,
            },
        )
        message = open_message(recipient, blob)
        assert node._deliver_collected(message) is True
        assert node.inbox.reactions_for("local-copy-1") == []
        assert len(published) == 1
        assert published[0]["reactions"] == []
    finally:
        bridge.stop()


def test_local_held_group_delivery_keeps_copy_when_purge_fails(
    tmp_path, monkeypatch
):
    # CodeRabbit (node.py:3372): the local-held sweep used to drop
    # the copy before delivery, so a deferred delivery lost the only
    # copy of a message nobody recorded.  The copy stays held until
    # the delivery resolves, and a later sweep retries it.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    identity = RNS.Identity()
    recipient_hash = destination_hash(identity)
    node.identity = identity
    node.destination = SimpleNamespace(
        hash=recipient_hash, hexhash=recipient_hash.hex()
    )
    own = recipient_hash.hex()
    sender = RNS.Identity()
    author_hash = destination_hash(sender).hex()
    members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id(author_hash, "crew", members)
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=identity.get_public_key(),
        message_id="self-group-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    node.mailbox.hold(
        to=recipient_hash,
        blob=blob,
        message_id="self-group-1",
        expires_at=time.time() + 3600,
    )

    def _fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(
        node.inbox, "_purge_non_member_reactions_locked", _fail
    )
    assert node._process_local_held() == 0
    assert received == []
    assert not node.mailbox.is_seen("self-group-1")
    held = node.mailbox.held_for(recipient_hash)
    assert [envelope.id for envelope in held] == ["self-group-1"]
    # Once the store is healthy, the next sweep delivers the kept copy.
    monkeypatch.undo()
    assert node._process_local_held() == 1
    assert len(received) == 1
    assert received[0]["text"] == "crew hello"
    assert node.mailbox.held_for(recipient_hash) == []


def test_collected_group_delivery_leaves_envelope_unacked_when_purge_fails(
    tmp_path, monkeypatch
):
    # CodeRabbit (node.py:3372): the fetch path used to ack an
    # envelope before delivery, so a deferred delivery let the
    # holder drop the only copy of a message nobody recorded.  The
    # envelope is acked only once the delivery resolves; a deferred
    # one stays unacknowledged and the next fetch retries it.
    import base64

    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.identity = RNS.Identity()
    own = destination_hash(node.identity).hex()
    node.destination = SimpleNamespace(
        hexhash=own, hash=destination_hash(node.identity)
    )
    holder = RNS.Identity()
    holder_hash = destination_hash(holder)
    peer = Peer(
        destination_hash=holder_hash,
        name="holder",
        public_key=holder.get_public_key(),
        first_seen=1.0,
        last_seen=1.0,
        caps=("message", "ping", "peers", "mail", "read"),
    )
    node.registry._peers[holder_hash] = peer
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    members = [own, author_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id(author_hash, "crew", members)
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="fetch-group-1",
        text="crew hello",
        sent_at=100.0,
        group={
            "id": group,
            "name": "crew",
            "creator": author_hash,
            "members": members,
        },
    )
    node._request = lambda peer, path, payload, timeout, deadline=None: {
        "ok": True,
        "messages": [
            {
                "id": "fetch-group-1",
                "blob": base64.b64encode(blob).decode("ascii"),
                "expires_at": time.time() + 3600,
            }
        ],
        "count": 1,
    }

    def _fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(
        node.inbox, "_purge_non_member_reactions_locked", _fail
    )
    assert node._collect_mail(peer, timeout=5.0) == 0
    assert received == []
    assert node.mailbox.take_pending_acks(peer.hexhash) == []
    # The envelope was never acked, so the next fetch serves it
    # again; once the store is healthy it delivers and is acked.
    monkeypatch.undo()
    assert node._collect_mail(peer, timeout=5.0) == 1
    assert len(received) == 1
    assert received[0]["text"] == "crew hello"
    assert node.mailbox.take_pending_acks(peer.hexhash) == ["fetch-group-1"]


def test_reaction_denied_by_allow_list(tmp_path):
    from tau.allowlist import AllowList, save_allowlist

    config = TauConfig.resolve(data_dir=tmp_path, name="holder")
    save_allowlist(
        config.allowlist_path, AllowList(enabled=True, allow=frozenset())
    )
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        signed_reaction(sender, "msg-1", "👍", "react-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_allowed"
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_is_recorded_and_fanned_out(tmp_path):
    received = []
    node = make_node(tmp_path, on_reaction=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()

    payload = signed_reaction(sender, "msg-1", "👍", "react-1")
    response = call_handler(node._handle_reaction, payload, remote_identity=sender)

    assert response["ok"] is True
    assert response["reaction"] == "👍"
    assert response["target"] == "msg-1"
    assert response["duplicate"] is False
    assert len(received) == 1
    assert received[0]["target"] == "msg-1"
    assert received[0]["reaction"] == "👍"
    assert received[0]["destination"] == destination_hash(sender).hex()
    reactions = node.inbox.reactions_for("msg-1")
    assert len(reactions) == 1
    assert reactions[0]["reaction"] == "👍"


def test_reaction_rejects_a_signature_from_another_identity(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    signer = RNS.Identity()
    presenter = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        signed_reaction(signer, "msg-1", "👍", "react-1"),
        remote_identity=presenter,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_reaction"
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_rejects_a_tampered_payload(tmp_path):
    import base64

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    payload = reaction_dict("msg-1", "👍", message_id="react-1")
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    payload["reaction"] = "❤️"  # tampered after signing
    response = call_handler(
        node._handle_reaction, encode(payload), remote_identity=sender
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_reaction"
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_rejects_invalid_payload(tmp_path):
    node = make_node(tmp_path)
    response = call_handler(node._handle_reaction, b"not json")
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_reaction"


def test_reaction_requires_a_signature(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        encode_reaction("msg-1", "👍", message_id="react-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_reaction"
    assert "signature" in response["error"]["message"]
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_requires_an_identified_sender(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    response = call_handler(
        node._handle_reaction,
        signed_reaction(sender, "msg-1", "👍", "react-1"),
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "unidentified"
    assert node.inbox.reactions_for("msg-1") == []


def test_reaction_storage_failure_is_reported_and_retryable(tmp_path, monkeypatch):
    """A reaction the receiver cannot store is an error, not an ack —
    and because its id was never marked seen, the same reaction can be
    retried with the same id."""
    node = make_node(tmp_path)
    sender = RNS.Identity()
    payload = signed_reaction(sender, "msg-1", "👍", "react-1")

    monkeypatch.setattr(node.inbox, "_save", lambda: False)
    response = call_handler(node._handle_reaction, payload, remote_identity=sender)

    assert response["ok"] is False
    assert response["error"]["code"] == "storage_failed"
    assert "could not store" in response["error"]["message"]
    assert node.inbox.reactions_for("msg-1") == []
    assert not node.mailbox.is_seen(
        f"reaction:{destination_hash(sender).hex()}:react-1"
    )

    # The write heals; the same id retries cleanly.
    monkeypatch.setattr(node.inbox, "_save", lambda: True)
    retry = call_handler(node._handle_reaction, payload, remote_identity=sender)
    assert retry["ok"] is True
    assert retry["duplicate"] is False
    assert len(node.inbox.reactions_for("msg-1")) == 1


def test_record_reaction_strict_raises_on_storage_failure(tmp_path, monkeypatch):
    """The sender's own best-effort record swallows a failed write,
    but the strict (receive-handler) record raises so the handler can
    report it."""
    node = make_node(tmp_path)
    monkeypatch.setattr(node.inbox, "_save", lambda: False)
    record = {
        "target": "msg-1",
        "reaction": "👍",
        "from": "alice",
        "destination": "ab" * 16,
        "sent_at": 1.0,
        "received_at": 2.0,
        "id": "react-1",
    }
    node._record_reaction(record)  # non-strict: logged, not raised
    with pytest.raises(OSError):
        node._record_reaction(record, strict=True)
    # The failed merge was rolled back: nothing phantom is served.
    assert node.inbox.reactions_for("msg-1") == []


def test_send_reaction_validates_before_resolving(tmp_path):
    node = make_node(tmp_path)
    with pytest.raises(ProtocolError):
        node.send_reaction("alice", "msg-1", "x" * 33)


def signed_retract(
    sender,
    target,
    message_id,
    *,
    sent_at=None,
    group=None,
    target_author=None,
    target_sent_at=None,
):
    """A retract payload signed by *sender*, as send_retraction builds it."""
    import base64

    payload = retract_dict(
        target,
        message_id=message_id,
        sent_at=sent_at,
        group=group,
        target_author=target_author,
        target_sent_at=target_sent_at,
    )
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload)


def _store_received_message(node, sender, message_id):
    """Store one DM from *sender* in the node's inbox, as _handle_message does."""
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    payload = encode_message("take this back", message_id=message_id)
    response = call_handler(
        node._handle_message, payload, remote_identity=sender
    )
    assert response["ok"] is True
    assert len(node.inbox.list_messages()) == 1


def test_retract_deletes_the_senders_own_message(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["target"] == "msg-1"
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []


def test_retract_is_idempotent_for_an_unknown_id(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is False


def test_retract_requires_an_exact_target_id(tmp_path):
    # resolve also matches unique prefixes: a retract for "msg-1"
    # must not delete "msg-123" from the same sender.
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-123")

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is False
    assert len(node.inbox.list_messages()) == 1


def test_retract_rejects_a_non_sender(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    other = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    response = call_handler(
        node._handle_retract,
        signed_retract(other, "msg-1", "retract-1"),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert len(node.inbox.list_messages()) == 1


def test_retract_requires_an_identified_sender(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "unidentified"


def test_retract_rejects_an_unsigned_payload(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    payload = encode_retract("msg-1", message_id="retract-1")
    response = call_handler(
        node._handle_retract, payload, remote_identity=sender
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_retraction"
    assert len(node.inbox.list_messages()) == 1


def test_retract_rejects_a_bad_signature(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    other = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    # Signed by someone else, presented as the sender: the link
    # identity cannot verify it.
    payload = signed_retract(other, "msg-1", "retract-1")
    response = call_handler(
        node._handle_retract, payload, remote_identity=sender
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_retraction"
    assert len(node.inbox.list_messages()) == 1


def test_retract_denied_by_allow_list(tmp_path):
    from tau.allowlist import AllowList

    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")
    # Enable an empty allow-list after the message arrived: the sender
    # is no longer allowed, so the retract is refused.  The list loads
    # lazily, so swap the cached value directly.
    node._allowlist = AllowList(enabled=True, allow=frozenset())
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_allowed"
    assert len(node.inbox.list_messages()) == 1


def test_retract_deletes_the_senders_own_group_message(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["target"] == "msg-1"
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []
    # The id marker guards a relayed copy arriving later.
    assert node.mailbox.is_retracted(sender_hash, "msg-1") is True


def test_retract_deletes_group_message_after_rename(tmp_path):
    # Regression test (CodeRabbit Major on PR #327): the recipient
    # processed a rename, so the original group left the active store
    # — but its roster is retained, and the sender's retract must
    # still authorize against that roster instead of answering
    # not_a_member.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )
    renamed_id = derive_group_id("ab" * 16, "road trip", members)
    assert (
        node.groups.record(
            renamed_id,
            "road trip",
            members,
            creator="ab" * 16,
            sender="ab" * 16,
            renamed_from=[group],
        )
        is not None
    )
    assert node.groups.get(group) is None
    assert node.groups.get_retired(group) is not None

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []


def test_retract_still_refuses_non_member_after_rename(tmp_path):
    # The retained roster authorizes the members it names — and no
    # one else.  With no stored copy, the group-context path checks
    # membership before recording a marker: an outsider still gets
    # not_a_member after a rename, and no marker is recorded for them.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    outsider = RNS.Identity()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    renamed_id = derive_group_id("ab" * 16, "road trip", members)
    assert (
        node.groups.record(
            renamed_id,
            "road trip",
            members,
            creator="ab" * 16,
            sender="ab" * 16,
            renamed_from=[group],
        )
        is not None
    )
    assert node.groups.get_retired(group) is not None

    response = call_handler(
        node._handle_retract,
        signed_retract(
            outsider,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=outsider,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert (
        node.mailbox.is_group_retracted(
            destination_hash(outsider).hex(), group, 100.0
        )
        is False
    )


def test_retract_resolves_group_copy_by_context(tmp_path):
    # Group sends carry a different wire id per leg: the retract names
    # the author's leg id, not this node's copy.  The signed group
    # context resolves this node's own copy instead.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node,
        group=group,
        author=sender_hash,
        sent_at=100.0,
        message_id="local-leg-9",
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []
    # The group marker guards a copy arriving later under any leg id.
    assert node.mailbox.is_group_retracted(sender_hash, group, 100.0) is True


def test_retract_response_reports_group_retract_after_deleting_copy(tmp_path):
    # Regression test (CodeRabbit Major on PR #322): the successful
    # deletion response must carry group_retract, or the sender's
    # fan-out reports the member as unsupported and keeps its own
    # copy until a second attempt.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert response["group_retract"] is True


def test_retract_records_group_marker_for_unknown_group_copy(tmp_path):
    # No copy held yet: the retract still records the group-context
    # marker, and a copy arriving later loses to it instead of
    # showing a message that was already retracted.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)

    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is False
    assert node.mailbox.is_group_retracted(sender_hash, group, 100.0) is True

    late = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="late-leg-5",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert late["ok"] is True
    assert late["duplicate"] is True
    assert node.inbox.list_messages() == []


def test_retract_records_group_marker_without_a_pinned_roster(tmp_path):
    # Regression test: a member who has not received any group
    # traffic yet has no pinned roster — their retract must still
    # record the marker, or the copy arriving later would show a
    # message that was already retracted.  (A Qodo autofix refused
    # this case; the roster check must only refuse when a roster
    # exists and excludes the caller.)
    from tau.protocol import derive_group_id

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = derive_group_id("ab" * 16, "crew", members)

    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is False
    assert node.mailbox.is_group_retracted(sender_hash, group, 100.0) is True

    late = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="late-leg-5",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert late["ok"] is True
    assert late["duplicate"] is True
    assert node.inbox.list_messages() == []


def test_unknown_group_retracts_do_not_evict_confirmed_marker(
    tmp_path, monkeypatch
):
    # Regression test (CodeRabbit Major on PR #322): retracts for
    # groups the node has no roster for land in the unknown pool, so
    # flooding them cannot evict a confirmed marker — a late copy of
    # the confirmed retract's message still loses to it.
    monkeypatch.setattr(mailbox_module, "MAX_GROUP_RETRACTED", 2)
    from tau.protocol import derive_group_id

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = ["ab" * 16, sender_hash, destination_hash(RNS.Identity()).hex()]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )

    # Confirmed marker: retract the stored copy.
    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True

    # Flood with unknown-group retracts from another sender.
    other = RNS.Identity()
    other_hash = destination_hash(other).hex()
    for index, name in enumerate(("g-one", "g-two")):
        other_group = derive_group_id("ab" * 16, name, members)
        flood = call_handler(
            node._handle_retract,
            signed_retract(
                other,
                f"leg-{index}",
                f"retract-{index}",
                group=other_group,
                target_author=other_hash,
                target_sent_at=200.0 + index,
            ),
            remote_identity=other,
        )
        assert flood["ok"] is True
        assert flood["deleted"] is False

    # The confirmed marker survived the flood: a late copy still
    # loses to it.
    assert node.mailbox.is_group_retracted(sender_hash, group, 100.0) is True
    late = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="late-leg-5",
            group_id=group,
            group_name="crew",
            creator="ab" * 16,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert late["ok"] is True
    assert late["duplicate"] is True
    assert node.inbox.list_messages() == []


def test_retract_refuses_group_marker_from_non_member(tmp_path):
    # The roster is pinned and does not name the caller: no marker
    # is recorded, so an allow-listed outsider cannot flood the
    # bounded group-marker store.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = [
        "ab" * 16,
        destination_hash(RNS.Identity()).hex(),
        destination_hash(RNS.Identity()).hex(),
    ]
    group = _pinned_group(node, members=members, creator="ab" * 16)

    response = call_handler(
        node._handle_retract,
        signed_retract(
            sender,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=sender_hash,
            target_sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.mailbox.is_group_retracted(sender_hash, group, 100.0) is False


def test_retract_refuses_group_message_from_non_author(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    other = RNS.Identity()
    members = [
        "ab" * 16,
        sender_hash,
        destination_hash(other).hex(),
    ]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(other, "msg-1", "retract-1"),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert len(node.inbox.list_messages()) == 1


def test_retract_moderator_deletes_member_group_message(tmp_path):
    # Group moderation (#517): the group's creator may retract a
    # member's message.  The creator is verified against the pinned
    # roster, and the marker is recorded under the message's author,
    # so a copy arriving later still loses to it.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    members = ["ab" * 16, author_hash, creator_hash]
    group = _pinned_group(node, members=members, creator=creator_hash)
    _seed_group_copy(
        node, group=group, author=author_hash, sent_at=100.0, message_id="local-leg-9"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(
            creator,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=author_hash,
            target_sent_at=100.0,
        ),
        remote_identity=creator,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert response["group_retract"] is True
    assert node.inbox.list_messages() == []
    assert node.mailbox.is_group_retracted(author_hash, group, 100.0) is True


def test_retract_refuses_non_creator_moderator_group_message(tmp_path):
    # A member who is neither the author nor the creator cannot
    # retract another member's message, even with the group context
    # naming the author: the copy stays and no marker is recorded.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    other = RNS.Identity()
    other_hash = destination_hash(other).hex()
    members = ["ab" * 16, author_hash, creator_hash, other_hash]
    group = _pinned_group(node, members=members, creator=creator_hash)
    _seed_group_copy(
        node, group=group, author=author_hash, sent_at=100.0, message_id="local-leg-9"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(
            other,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=author_hash,
            target_sent_at=100.0,
        ),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert len(node.inbox.list_messages()) == 1
    assert node.mailbox.is_group_retracted(author_hash, group, 100.0) is False


def test_retract_moderator_records_marker_for_missing_copy(tmp_path):
    # No copy held yet: the creator's retract still records the
    # marker under the author, and a copy arriving later loses to it.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    members = ["ab" * 16, author_hash, creator_hash]
    group = _pinned_group(node, members=members, creator=creator_hash)

    response = call_handler(
        node._handle_retract,
        signed_retract(
            creator,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=author_hash,
            target_sent_at=100.0,
        ),
        remote_identity=creator,
    )
    assert response["ok"] is True
    assert response["deleted"] is False
    assert node.mailbox.is_group_retracted(author_hash, group, 100.0) is True

    late = call_handler(
        node._handle_group_message,
        encode_group_message(
            "crew hello",
            message_id="late-leg-5",
            group_id=group,
            group_name="crew",
            creator=creator_hash,
            members=members,
            sent_at=100.0,
        ),
        remote_identity=author,
    )
    assert late["ok"] is True
    assert late["duplicate"] is True
    assert node.inbox.list_messages() == []


def test_retract_moderator_deletes_author_sent_copy(tmp_path):
    # The creator's fan-out reaches the author too: their sent record
    # is deleted, its queued legs are cancelled, and the marker is
    # recorded under the author.
    node = make_node(tmp_path)
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    node.destination = SimpleNamespace(hexhash=author_hash, hash=b"\x00" * 16)
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    members = [author_hash, creator_hash, third_hash]
    group = _pinned_group(node, members=members, creator=creator_hash)
    node.inbox.append(
        {
            "from": "author",
            "destination": "",
            "text": "crew hello",
            "sent_at": 12.0,
            "received_at": 22.0,
            "id": "m-10",
            "direction": "out",
            "kind": "group",
            "group": group,
            "group_name": "crew",
            "leg_ids": ["m-10", "m-11"],
            "leg_sent_at": 100.0,
        }
    )
    node.mailbox.enqueue(
        to=bytes.fromhex(third_hash),
        text="crew hello",
        message_id="m-11",
        group={
            "id": group,
            "name": "crew",
            "creator": creator_hash,
            "members": list(members),
        },
        sent_at=100.0,
    )
    assert node.mailbox.get_outbox("m-11") is not None

    response = call_handler(
        node._handle_retract,
        signed_retract(
            creator,
            "creator-leg-1",
            "retract-1",
            group=group,
            target_author=author_hash,
            target_sent_at=100.0,
        ),
        remote_identity=creator,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert node.inbox.list_messages(direction="out") == []
    assert node.mailbox.get_outbox("m-11") is None
    assert node.mailbox.is_sent_group_retracted(group, 100.0) is True
    assert node.mailbox.is_group_retracted(author_hash, group, 100.0) is True


def test_retract_moderator_without_roster_fails_closed(tmp_path):
    # A creator claim the receiver cannot verify — no pinned roster
    # for the group — fails closed instead of recording a marker
    # that could never suppress the message.
    from tau.protocol import derive_group_id

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    creator = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    members = ["ab" * 16, author_hash, creator_hash]
    group = derive_group_id(creator_hash, "crew", members)

    response = call_handler(
        node._handle_retract,
        signed_retract(
            creator,
            "author-leg-1",
            "retract-1",
            group=group,
            target_author=author_hash,
            target_sent_at=100.0,
        ),
        remote_identity=creator,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert node.mailbox.is_group_retracted(author_hash, group, 100.0) is False


def test_retract_refuses_group_message_from_non_member(tmp_path):
    # The author left the group after the message arrived: the roster
    # no longer names them, so the retract fails closed — exactly as
    # a group reaction from a non-member does.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    members = [
        "ab" * 16,
        destination_hash(RNS.Identity()).hex(),
        destination_hash(RNS.Identity()).hex(),
    ]
    group = _pinned_group(node, members=members, creator="ab" * 16)
    _seed_group_copy(
        node, group=group, author=sender_hash, sent_at=100.0, message_id="msg-1"
    )

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert len(node.inbox.list_messages()) == 1


def test_retract_rejects_an_outgoing_record(tmp_path):
    # Regression test for the CodeRabbit Major: a recipient knows the
    # wire id of a message they received, and the sender's own sent
    # copy carries the recipient's hash in ``destination`` — so without
    # the direction check the recipient could delete the sender's
    # sent-message history.
    node = make_node(tmp_path)
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient).hex()
    node.inbox.append(
        {
            "from": "holder",
            "destination": recipient_hash,
            "text": "sent hello",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    response = call_handler(
        node._handle_retract,
        signed_retract(recipient, "msg-1", "retract-1"),
        remote_identity=recipient,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert len(node.inbox.list_messages(direction="out")) == 1


def test_concurrent_retracts_cannot_delete_a_different_record(tmp_path):
    # Regression test for the CodeRabbit Major TOCTOU: two concurrent
    # retracts of one short id must not let the loser reselect another
    # record by prefix — the node's own outgoing copy shares the id
    # prefix and must survive.
    import threading

    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "abc")
    node.inbox.append(
        {
            "from": "holder",
            "destination": "cd" * 16,
            "text": "my sent copy",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "abcdef" + "1" * 26,
            "direction": "out",
        }
    )

    barrier = threading.Barrier(2)
    responses = []

    def _retract(suffix):
        barrier.wait(timeout=10)
        responses.append(
            call_handler(
                node._handle_retract,
                signed_retract(sender, "abc", f"retract-{suffix}"),
                remote_identity=sender,
            )
        )

    threads = [
        threading.Thread(target=_retract, args=(1,)),
        threading.Thread(target=_retract, args=(2,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    assert [response["ok"] for response in responses] == [True, True]
    assert sorted(response["deleted"] for response in responses) == [False, True]
    # The short id is gone; the longer outgoing record sharing its
    # prefix is untouched.
    assert [entry["id"] for entry in node.inbox.list_messages(direction=None)] == [
        "abcdef" + "1" * 26
    ]


def test_retract_notifies_the_console_callback(tmp_path):
    # A serving console keeps its own copy of the message; the node
    # tells it the wire id so it can drop that copy too.
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")
    notified = []
    node.on_retract = notified.append

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert [record["id"] for record in notified] == ["msg-1"]


def test_retract_callback_failure_does_not_fail_the_retract(tmp_path):
    # The inbox delete already landed; a failing console callback
    # must not turn the retraction into an error.
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    def _boom(record):
        raise RuntimeError("console is down")

    node.on_retract = _boom
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []


def test_concurrent_deliveries_store_only_one_copy(tmp_path):
    # Regression test for the CodeRabbit Minor: two deliveries of the
    # same id that both pass the pre-check must still store once —
    # the in-transaction re-check sees the first delivery's mark.
    import threading

    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender = RNS.Identity()
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    payload = encode_message("take this back", message_id="dup-1")

    barrier = threading.Barrier(2)

    def _deliver():
        barrier.wait(timeout=10)
        call_handler(node._handle_message, payload, remote_identity=sender)

    threads = [threading.Thread(target=_deliver) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    assert len(node.inbox.list_messages()) == 1
    assert len(received) == 1


def test_retract_refuses_file_records(tmp_path):
    # A received file lives on disk; deleting only the inbox record
    # would orphan it, so file records are not retractable.
    node = make_node(tmp_path)
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    node.inbox.append(
        {
            "from": "alice",
            "destination": sender_hash,
            "name": "photo.jpg",
            "size": 123,
            "sha256": "ab" * 32,
            "path": "/tmp/tau-files/photo.jpg",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "kind": "file",
        }
    )
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_supported"
    assert len(node.inbox.list_messages()) == 1


def test_retract_finds_a_message_imported_by_another_process(tmp_path):
    # A one-shot CLI import can persist a message after this node's
    # in-memory inbox was read; the handler reloads first, so the
    # retract still finds and deletes it.
    from tau.inbox import Inbox

    node = make_node(tmp_path)
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    config = TauConfig.resolve(data_dir=tmp_path, name="holder")
    other = Inbox(config.inbox_path)
    other.append(
        {
            "from": "alice",
            "destination": sender_hash,
            "text": "imported hello",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
        }
    )
    assert node.inbox.list_messages() == []
    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []


def test_send_retraction_validates_before_resolving(tmp_path):
    node = make_node(tmp_path)
    with pytest.raises(NodeError):
        node.send_retraction("alice", "")
    with pytest.raises(NodeError):
        node.send_retraction("alice", "x" * 65)
    with pytest.raises(NodeError):
        node.send_reaction("alice", "", "👍")


def signed_edit(
    sender,
    target,
    text,
    message_id,
    *,
    sent_at=None,
    group=None,
    target_author=None,
    target_sent_at=None,
):
    """An edit payload signed by *sender*, as send_edit builds it."""
    import base64

    from tau.protocol import edit_dict

    payload = edit_dict(
        target,
        text,
        message_id=message_id,
        sent_at=sent_at,
        group=group,
        target_author=target_author,
        target_sent_at=target_sent_at,
    )
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload)


def _seed_inbound(node, sender, *, message_id="msg-1", text="typo here"):
    node.inbox.append(
        {
            "from": "alice",
            "destination": destination_hash(sender).hex(),
            "text": text,
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": message_id,
        }
    )


def test_edit_applies_the_senders_own_edit(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed here", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    assert response["target"] == "msg-1"
    entry = node.inbox.list_messages()[0]
    assert entry["text"] == "fixed here"
    assert entry["edited_at"] == 30.0


def test_edit_notifies_the_console_callback(tmp_path):
    # A serving console keeps its own copy of the message: the node
    # tells it the new text so the console shows the edit too.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    seen = []
    node.on_edit = seen.append
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed here", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["edited"] is True
    assert len(seen) == 1
    assert seen[0]["target"] == "msg-1"
    assert seen[0]["text"] == "fixed here"
    assert seen[0]["edited_at"] == 30.0
    assert seen[0]["destination"] == destination_hash(sender).hex()


def test_edit_unknown_id_answers_ok_without_editing(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "missing", "fixed", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["edited"] is False
    assert len(node.inbox) == 0


def test_edit_reports_not_applied_when_the_record_vanished(
    tmp_path, monkeypatch
):
    # A concurrent delete or retract can remove the record between the
    # lookup and the edit: the handler must report not applied instead
    # of acknowledging an edit that landed nowhere.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    monkeypatch.setattr(node.inbox, "apply_edit", lambda *args, **kwargs: None)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["edited"] is False


def test_edit_rejects_a_non_sender(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    other = RNS.Identity()
    _seed_inbound(node, sender)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(other, "msg-1", "forged", "edit-1", sent_at=30.0),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_edit_rejects_an_outbound_record(tmp_path):
    # The record is this node's own sent message: its `destination` is
    # the recipient, so a destination-only check would wrongly admit the
    # recipient as its editor.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    recipient = RNS.Identity()
    node.inbox.append(
        {
            "from": "holder",
            "destination": destination_hash(recipient).hex(),
            "text": "my message",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(recipient, "msg-1", "forged", "edit-1", sent_at=30.0),
        remote_identity=recipient,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert node.inbox.list_messages(direction="out")[0]["text"] == "my message"


def test_edit_ignores_a_stale_edit(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    first = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "newer text", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert first["edited"] is True
    stale = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "older text", "edit-2", sent_at=25.0),
        remote_identity=sender,
    )
    assert stale["ok"] is True
    assert stale["edited"] is False
    assert node.inbox.list_messages()[0]["text"] == "newer text"
    assert node.inbox.list_messages()[0]["edited_at"] == 30.0


def test_edit_rejects_a_signature_from_another_identity(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    signer = RNS.Identity()
    presenter = RNS.Identity()
    _seed_inbound(node, signer)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(signer, "msg-1", "fixed", "edit-1", sent_at=30.0),
        remote_identity=presenter,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_edit"
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_edit_rejects_a_tampered_payload(tmp_path):
    import base64

    from tau.protocol import edit_dict

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    payload = edit_dict("msg-1", "fixed", message_id="edit-1")
    signature = sender.sign(encode(payload))
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    payload["text"] = "tampered"  # tampered after signing
    response = call_handler(
        node._handle_dm_edit, encode(payload), remote_identity=sender
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_edit"
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_edit_rejects_invalid_payload(tmp_path):
    node = make_node(tmp_path)
    response = call_handler(node._handle_dm_edit, b"not json")
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_edit"


def test_edit_requires_a_signature(tmp_path):
    from tau.protocol import encode_edit

    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    response = call_handler(
        node._handle_dm_edit,
        encode_edit("msg-1", "fixed", message_id="edit-1"),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "invalid_edit"
    assert "signature" in response["error"]["message"]
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_edit_requires_an_identified_sender(tmp_path):
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed", "edit-1", sent_at=30.0),
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "unidentified"
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_edit_refuses_a_group_message(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    node.inbox.append(
        {
            "from": "alice",
            "destination": destination_hash(sender).hex(),
            "text": "group hello",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "kind": "group",
            "group": "c" * 32,
            "group_name": "weekend",
        }
    )
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "group_message"
    assert node.inbox.list_messages()[0]["text"] == "group hello"


def _seed_group_leg(
    node, sender, *, leg_id="leg-9", text="group typo", members=None,
    created_by=None,
):
    # The group record pins the roster the edit handler checks the
    # editor against, like a group retract: the sender must be a
    # current member.  `members` / `created_by` override the roster,
    # so an edit from a sender the roster does not name can be tested.
    own_hash = "ab" * 16  # node.destination hexhash in these tests
    if members is None:
        members = [destination_hash(sender).hex(), own_hash]
    if created_by is None:
        created_by = destination_hash(sender).hex()
    group = node.groups.create(
        "weekend",
        members,
        created_by=created_by,
    )
    node.inbox.append(
        {
            "from": "alice",
            "destination": destination_hash(sender).hex(),
            "text": text,
            "sent_at": 100.0,
            "received_at": 20.0,
            "id": leg_id,
            "kind": "group",
            "group": group["id"],
            "group_name": "weekend",
        }
    )
    return group


def _signed_group_edit(
    sender, target, text, message_id, *, sent_at=30.0, author=None, group=None
):
    return signed_edit(
        sender,
        target,
        text,
        message_id,
        sent_at=sent_at,
        group=group or "c" * 32,
        target_author=destination_hash(author or sender).hex(),
        target_sent_at=100.0,
    )


def test_edit_applies_a_group_edit_via_group_context(tmp_path):
    # Legs carry different wire ids per member, so the edit names the
    # sender's record id — which this member does not hold — and the
    # signed group context resolves this member's own leg instead.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    group = _seed_group_leg(node, sender)
    seen = []
    node.on_edit = seen.append
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    assert response["group_edit"] is True
    assert response["target"] == "leg-9"
    entry = node.inbox.list_messages()[0]
    assert entry["text"] == "group fixed"
    assert entry["edited_at"] == 30.0
    # The console callback names this member's own leg id, so the
    # console rewrites the bubble it actually shows.
    assert len(seen) == 1
    assert seen[0]["target"] == "leg-9"
    assert seen[0]["text"] == "group fixed"


def test_edit_group_unknown_copy_answers_ok_without_editing(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(sender, "leg-1", "group fixed", "edit-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["edited"] is False
    assert response["group_edit"] is True


def _group_edit_before_copy_setup(tmp_path):
    # A group with no copy of the message in the inbox yet: the live
    # edit below answers edited False against an absent copy.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    group = node.groups.create(
        "weekend",
        [sender_hash, "ab" * 16],
        created_by=sender_hash,
    )
    return node, sender, sender_hash, group


def _deliver_old_group_leg(node, sender, sender_hash, group):
    return call_handler(
        node._handle_group_message,
        encode_group_message(
            "group typo",
            message_id="leg-9",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, "ab" * 16],
            sent_at=100.0,
        ),
        remote_identity=sender,
    )


def test_group_edit_before_copy_lands_already_edited(tmp_path):
    # The race in #342: the live edit answers edited False against a
    # copy this node has not seen yet, and the old leg arrives after
    # it — a sweep flush that already held it, or a sealed copy a
    # relay hands over — instead of before it.  The copy must land
    # already edited, and the re-queued edited leg that follows is a
    # harmless duplicate.
    node, sender, sender_hash, group = _group_edit_before_copy_setup(tmp_path)
    edit = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert edit["ok"] is True
    assert edit["edited"] is False
    assert edit["group_edit"] is True
    # The old leg arrives carrying the original text, no edit state.
    delivered = _deliver_old_group_leg(node, sender, sender_hash, group)
    assert delivered["ok"] is True
    assert delivered["duplicate"] is False
    record = node.inbox.list_messages()[0]
    assert record["text"] == "group fixed"
    assert record["edited_at"] == 30.0
    # The re-queued edited leg that follows is a duplicate now.
    replayed = call_handler(
        node._handle_group_message,
        encode_group_message(
            "group fixed",
            message_id="leg-9",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, "ab" * 16],
            sent_at=100.0,
            edited_at=30.0,
        ),
        remote_identity=sender,
    )
    assert replayed["duplicate"] is True
    assert node.inbox.list_messages()[0]["text"] == "group fixed"


def test_group_edit_before_idless_copy_lands_already_edited(tmp_path):
    # Qodo warning on PR #344: the protocol accepts group messages
    # without an id, and those took a separate path that skipped the
    # pending-edit lookup — an idless old copy would store its
    # original text outright.
    node, sender, sender_hash, group = _group_edit_before_copy_setup(tmp_path)
    edit = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert edit["edited"] is False
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "group typo",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, "ab" * 16],
            sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert delivered["ok"] is True
    assert delivered["duplicate"] is False
    record = node.inbox.list_messages()[0]
    assert record["text"] == "group fixed"
    assert record["edited_at"] == 30.0


def test_pending_group_edit_keeps_the_newest_edit(tmp_path):
    # Two edits arrive before the copy: the older one must not win
    # over the newer one, whichever order they arrive in.
    node, sender, sender_hash, group = _group_edit_before_copy_setup(tmp_path)
    newer = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "newer fix", "edit-1", sent_at=40.0,
            group=group["id"],
        ),
        remote_identity=sender,
    )
    assert newer["edited"] is False
    older = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "older fix", "edit-2", sent_at=30.0,
            group=group["id"],
        ),
        remote_identity=sender,
    )
    assert older["edited"] is False
    delivered = _deliver_old_group_leg(node, sender, sender_hash, group)
    assert delivered["duplicate"] is False
    record = node.inbox.list_messages()[0]
    assert record["text"] == "newer fix"
    assert record["edited_at"] == 40.0


def test_pending_group_edit_does_not_rewind_a_newer_copy(tmp_path):
    # The copy itself can carry a newer edit than the pending marker
    # — a re-queued leg from an edit this node never saw live — and
    # the marker must not rewind it.
    node, sender, sender_hash, group = _group_edit_before_copy_setup(tmp_path)
    edit = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "first fix", "edit-1", sent_at=30.0,
            group=group["id"],
        ),
        remote_identity=sender,
    )
    assert edit["edited"] is False
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "newer fix",
            message_id="leg-9",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, "ab" * 16],
            sent_at=100.0,
            edited_at=200.0,
        ),
        remote_identity=sender,
    )
    assert delivered["duplicate"] is False
    record = node.inbox.list_messages()[0]
    assert record["text"] == "newer fix"
    assert record["edited_at"] == 200.0


def test_pending_group_edit_applies_to_a_relayed_copy(tmp_path):
    # The same race, but the late old leg arrives through
    # store-and-forward: a sealed copy a holder hands over must land
    # already edited too.
    node, sender, sender_hash, group = _group_edit_before_copy_setup(tmp_path)
    edit = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert edit["edited"] is False
    message = {
        "id": "leg-9",
        "from": sender_hash,
        "from_name": "alice",
        "text": "group typo",
        "sent_at": 100.0,
        "group": {
            "id": group["id"],
            "name": "weekend",
            "creator": sender_hash,
            "members": [sender_hash, "ab" * 16],
        },
    }
    assert node._deliver_collected(message) is True
    record = node.inbox.list_messages()[0]
    assert record["text"] == "group fixed"
    assert record["edited_at"] == 30.0
    assert record["relayed"] is True


def test_pending_group_edit_rejects_a_non_author(tmp_path):
    # An edit signed by someone other than the message's author must
    # not plant a marker for it — and the copy still lands with its
    # own text.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    other = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    other_hash = destination_hash(other).hex()
    group = node.groups.create(
        "weekend",
        [sender_hash, other_hash, "ab" * 16],
        created_by=sender_hash,
    )
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            other, "leg-1", "group fixed", "edit-1", author=sender,
            group=group["id"],
        ),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert (
        node.mailbox.pending_group_edit(other_hash, group["id"], 100.0)
        is None
    )
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "group typo",
            message_id="leg-9",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, other_hash, "ab" * 16],
            sent_at=100.0,
        ),
        remote_identity=sender,
    )
    assert delivered["duplicate"] is False
    assert node.inbox.list_messages()[0]["text"] == "group typo"


def test_pending_group_edit_rejects_a_removed_member(tmp_path):
    # Like a group retract, an edit must come from a current member: a
    # sender the pinned roster does not name may not plant a marker
    # for a copy that has not arrived yet.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    other = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    other_hash = destination_hash(other).hex()
    group = node.groups.create(
        "weekend",
        [other_hash, "ab" * 16],
        created_by=other_hash,
    )
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert (
        node.mailbox.pending_group_edit(sender_hash, group["id"], 100.0)
        is None
    )


def test_edit_group_ignores_a_stale_edit(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    group = _seed_group_leg(node, sender)
    first = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "newer text", "edit-1", sent_at=40.0, group=group["id"]
        ),
        remote_identity=sender,
    )
    assert first["edited"] is True
    second = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "older text", "edit-2", sent_at=30.0, group=group["id"]
        ),
        remote_identity=sender,
    )
    assert second["ok"] is True
    assert second["edited"] is False
    assert second["group_edit"] is True
    assert node.inbox.list_messages()[0]["text"] == "newer text"


def test_group_message_with_edited_at_rejects_older_replayed_edit(tmp_path):
    # A re-queued edited leg arrives as an ordinary group message
    # carrying the edit's send time: the record stores it, so a
    # replayed older edit cannot rewind the text it already carries.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    group = node.groups.create(
        "weekend",
        [sender_hash, "ab" * 16],
        created_by=sender_hash,
    )
    delivered = call_handler(
        node._handle_group_message,
        encode_group_message(
            "fixed here",
            message_id="leg-9",
            group_id=group["id"],
            group_name="weekend",
            creator=sender_hash,
            members=[sender_hash, "ab" * 16],
            sent_at=100.0,
            edited_at=150.0,
        ),
        remote_identity=sender,
    )
    assert delivered["ok"] is True
    assert delivered["duplicate"] is False
    record = node.inbox.list_messages()[0]
    assert record["text"] == "fixed here"
    assert record["edited_at"] == 150.0
    # The older edit (sent_at 140) replays after the newer one (150):
    # it must not rewind the record.
    replayed = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-9", "older text", "edit-2", sent_at=140.0,
            group=group["id"],
        ),
        remote_identity=sender,
    )
    assert replayed["ok"] is True
    assert replayed["edited"] is False
    assert node.inbox.list_messages()[0]["text"] == "fixed here"


def test_edit_group_rejects_a_non_sender(tmp_path):
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    other = RNS.Identity()
    group = _seed_group_leg(node, sender)
    # The edit is signed by `other` but names the real sender as the
    # group author, so the context resolves the leg — and the author
    # check must still refuse it.
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            other, "leg-1", "group fixed", "edit-1", author=sender, group=group["id"]
        ),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert node.inbox.list_messages()[0]["text"] == "group typo"


def test_edit_group_rejects_a_removed_member(tmp_path):
    # Like a group retract, an edit must come from a current member: a
    # sender the pinned roster does not name — removed, or never a
    # member — may not rewrite a retained copy.
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    other = RNS.Identity()
    group = _seed_group_leg(
        node,
        sender,
        members=[destination_hash(other).hex(), "ab" * 16],
        created_by=destination_hash(other).hex(),
    )
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            sender, "leg-1", "group fixed", "edit-1", group=group["id"]
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.list_messages()[0]["text"] == "group typo"


def test_edit_denied_by_allow_list(tmp_path):
    from tau.allowlist import AllowList, save_allowlist

    config = TauConfig.resolve(data_dir=tmp_path, name="holder")
    save_allowlist(
        config.allowlist_path, AllowList(enabled=True, allow=frozenset())
    )
    node = make_node(tmp_path)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    _seed_inbound(node, sender)
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(sender, "msg-1", "fixed", "edit-1", sent_at=30.0),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_allowed"
    assert node.inbox.list_messages()[0]["text"] == "typo here"


def test_send_edit_validates_before_resolving(tmp_path):
    node = make_node(tmp_path)
    with pytest.raises(ProtocolError):
        node.send_edit("alice", "msg-1", "   ")
    with pytest.raises(ProtocolError):
        node.send_edit("alice", "msg-1", "x" * 2001)
    with pytest.raises(NodeError):
        node.send_edit("alice", "", "fixed")


def test_send_edit_sends_a_signed_payload_and_updates_the_local_copy(
    tmp_path, monkeypatch
):
    from tau.protocol import parse_edit

    node = make_node(tmp_path)
    sender_identity = RNS.Identity()
    node.identity = sender_identity
    node.destination = SimpleNamespace(
        hexhash=destination_hash(sender_identity).hex(),
        hash=destination_hash(sender_identity),
    )
    peer_identity = RNS.Identity()
    peer = node.registry.upsert(
        destination_hash(peer_identity),
        peer_identity.get_public_key(),
        name="alice",
        now=1.0,
    )
    node.inbox.append(
        {
            "from": "holder",
            "destination": peer.hexhash,
            "text": "typo here",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    sent = {}

    def fake_request(peer_arg, path, payload, timeout, **kwargs):
        sent["peer"] = peer_arg
        sent["path"] = path
        sent["payload"] = payload
        return {"ok": True, "edited": True, "target": "msg-1"}

    monkeypatch.setattr(node, "_request", fake_request)
    response = node.send_edit("alice", "msg-1", "fixed here")

    assert response["ok"] is True
    assert response["edited"] is True
    assert response["id"]
    assert sent["path"] == "/tau/dm/edit"
    assert sent["peer"].hexhash == peer.hexhash
    parsed = parse_edit(sent["payload"])
    assert parsed["target"] == "msg-1"
    assert parsed["text"] == "fixed here"
    assert parsed["id"] == response["id"]
    assert parsed["sig"]
    entry = node.inbox.list_messages(direction="out")[0]
    assert entry["text"] == "fixed here"
    assert entry["edited_at"]


def test_send_edit_leaves_the_local_copy_when_the_receiver_did_not_apply(
    tmp_path, monkeypatch
):
    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    peer_identity = RNS.Identity()
    peer = node.registry.upsert(
        destination_hash(peer_identity),
        peer_identity.get_public_key(),
        name="alice",
        now=1.0,
    )
    node.inbox.append(
        {
            "from": "holder",
            "destination": peer.hexhash,
            "text": "typo here",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    monkeypatch.setattr(
        node,
        "_request",
        lambda *args, **kwargs: {"ok": True, "edited": False, "target": "msg-1"},
    )
    response = node.send_edit("alice", "msg-1", "fixed here")

    assert response["edited"] is False
    assert node.inbox.list_messages(direction="out")[0]["text"] == "typo here"
    assert "edited_at" not in node.inbox.list_messages(direction="out")[0]


def test_send_edit_updates_the_sent_record(tmp_path, monkeypatch):
    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    peer_identity = RNS.Identity()
    peer = node.registry.upsert(
        destination_hash(peer_identity),
        peer_identity.get_public_key(),
        name="alice",
        now=1.0,
    )
    node.inbox.append(
        {
            "from": "holder",
            "destination": peer.hexhash,
            "text": "typo here",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    node.mailbox.record_sent(
        "msg-1", to=destination_hash(peer_identity), text="typo here"
    )
    monkeypatch.setattr(
        node,
        "_request",
        lambda *args, **kwargs: {"ok": True, "edited": True, "target": "msg-1"},
    )
    response = node.send_edit("alice", "msg-1", "fixed here")

    assert response["edited"] is True
    # ``tau messages --sent`` reads the mailbox, not the inbox: the sent
    # record must carry the new text too.
    sent = node.mailbox.sent_record("msg-1")
    assert sent is not None
    assert sent["text"] == "fixed here"
    assert sent["edited_at"]


def test_send_edit_leaves_the_sent_record_when_the_receiver_did_not_apply(
    tmp_path, monkeypatch
):
    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    peer_identity = RNS.Identity()
    peer = node.registry.upsert(
        destination_hash(peer_identity),
        peer_identity.get_public_key(),
        name="alice",
        now=1.0,
    )
    node.inbox.append(
        {
            "from": "holder",
            "destination": peer.hexhash,
            "text": "typo here",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
        }
    )
    node.mailbox.record_sent(
        "msg-1", to=destination_hash(peer_identity), text="typo here"
    )
    monkeypatch.setattr(
        node,
        "_request",
        lambda *args, **kwargs: {"ok": True, "edited": False, "target": "msg-1"},
    )
    response = node.send_edit("alice", "msg-1", "fixed here")

    assert response["edited"] is False
    sent = node.mailbox.sent_record("msg-1")
    assert sent is not None
    assert sent["text"] == "typo here"
    assert "edited_at" not in sent


def test_send_edit_keeps_a_newer_local_edit(tmp_path, monkeypatch):
    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    peer_identity = RNS.Identity()
    peer = node.registry.upsert(
        destination_hash(peer_identity),
        peer_identity.get_public_key(),
        name="alice",
        now=1.0,
    )
    # The local copy already holds a newer edit than the one this send
    # is delivering: its write must not rewind it, even though the
    # receiver applied this (older) edit.
    node.inbox.append(
        {
            "from": "holder",
            "destination": peer.hexhash,
            "text": "newest text",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "msg-1",
            "direction": "out",
            "edited_at": 9999999999.0,
        }
    )
    monkeypatch.setattr(
        node,
        "_request",
        lambda *args, **kwargs: {"ok": True, "edited": True, "target": "msg-1"},
    )
    response = node.send_edit("alice", "msg-1", "older edit")

    assert response["edited"] is True
    entry = node.inbox.list_messages(direction="out")[0]
    assert entry["text"] == "newest text"
    assert entry["edited_at"] == 9999999999.0


def test_retract_records_a_marker_for_an_unknown_id(tmp_path):
    # A retract that arrives before the message still wins: the marker
    # is recorded for the authenticated unknown target, so a copy
    # arriving later is dropped, never stored.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["deleted"] is False
    assert node.mailbox.is_retracted(sender_hash, "msg-1") is True

    delivery = call_handler(
        node._handle_message,
        encode_message("too late", message_id="msg-1"),
        remote_identity=sender,
    )
    assert delivery["ok"] is True
    assert delivery["retracted"] is True
    assert received == []
    assert node.inbox.list_messages() == []


def test_retracted_direct_message_is_dropped_after_seen_eviction(tmp_path):
    # The marker outlives the bounded seen cache: a copy that arrives
    # after the id was evicted still loses to the retract.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")
    assert len(received) == 1

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["deleted"] is True
    assert node.inbox.list_messages() == []

    # Simulate the seen cache evicting the id.
    del node.mailbox._seen["msg-1"]
    redelivery = call_handler(
        node._handle_message,
        encode_message("take this back", message_id="msg-1"),
        remote_identity=sender,
    )
    assert redelivery["ok"] is True
    assert redelivery["retracted"] is True
    assert len(received) == 1
    assert node.inbox.list_messages() == []


def test_relayed_copy_after_retract_is_dropped(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    sender = RNS.Identity()
    sender_hash = destination_hash(sender).hex()
    message = {
        "id": "relay-retract-1",
        "from": sender_hash,
        "from_name": "alice",
        "text": "doorbell rang",
        "kind": "chat",
        "sent_at": 42.0,
    }
    assert node._deliver_collected(message) is True
    assert len(received) == 1

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "relay-retract-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["deleted"] is True

    # The seen cache evicts the id; the relayed copy still loses.
    del node.mailbox._seen["relay-retract-1"]
    assert node._deliver_collected(message) is False
    assert len(received) == 1
    assert node.inbox.list_messages() == []


def test_refused_retract_records_no_marker(tmp_path):
    # A retract the handler refuses must not suppress the message:
    # only a retract that is honoured leaves a marker behind.
    node = make_node(tmp_path)
    sender = RNS.Identity()
    other = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    response = call_handler(
        node._handle_retract,
        signed_retract(other, "msg-1", "retract-1"),
        remote_identity=other,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_sender"
    assert node.mailbox.is_retracted(destination_hash(sender).hex(), "msg-1") is False
    assert node.mailbox.counts()["retracted"] == 0


def test_retract_marks_a_deleted_message_confirmed(tmp_path, monkeypatch):
    # A marker for a message the node actually deleted is confirmed:
    # a flood of unknown-ID markers from another sender cannot evict
    # it at the cap.
    monkeypatch.setattr(mailbox_module, "MAX_RETRACTED", 2)
    node = make_node(tmp_path)
    sender = RNS.Identity()
    _store_received_message(node, sender, "msg-1")

    response = call_handler(
        node._handle_retract,
        signed_retract(sender, "msg-1", "retract-1"),
        remote_identity=sender,
    )
    assert response["deleted"] is True

    other_hash = destination_hash(RNS.Identity()).hex()
    for target in ("junk-1", "junk-2", "junk-3"):
        node.mailbox.record_retraction(other_hash, target)
    assert node.mailbox.counts()["retracted"] == 2
    assert node.mailbox.is_retracted(destination_hash(sender).hex(), "msg-1") is True


def test_collected_message_drops_expired_arrival(tmp_path):
    import time as _time

    received = []
    node = make_node(tmp_path, name="bob", on_message=received.append)
    sender = RNS.Identity()
    message = {
        "id": "collect-past",
        "from": destination_hash(sender).hex(),
        "from_name": "alice",
        "text": "too late",
        "sent_at": 12.0,
        "expires_at": _time.time() - 10,
    }
    assert node._deliver_collected(message) is False
    assert received == []
    assert len(node.inbox) == 0
    # Not marked seen: another holder's copy may still be attempted,
    # and it will be dropped again the same way.
    assert node.mailbox.is_seen("collect-past") is False


def test_collected_message_records_expiry(tmp_path):
    received = []
    node = make_node(tmp_path, name="bob", on_message=received.append)
    sender = RNS.Identity()
    message = {
        "id": "collect-exp",
        "from": destination_hash(sender).hex(),
        "from_name": "alice",
        "text": "via a holder, briefly",
        "sent_at": 12.0,
        "expires_at": 1893456000.0,
    }
    assert node._deliver_collected(message) is True
    assert received[0]["expires_at"] == 1893456000.0
    assert node.inbox.list_messages()[0]["expires_at"] == 1893456000.0


def test_deliver_entry_carries_queued_expiry(tmp_path):
    import time as _time

    node = make_node(tmp_path)
    peer = node.registry.upsert(bytes.fromhex("ab" * 16), b"\x02" * 64, name="alice")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    deadline = _time.time() + 3600
    entry = node.mailbox.enqueue(
        to=bytes.fromhex("ab" * 16),
        text="vanish soon",
        message_id="queued-exp",
        expires_at=deadline,
    )
    assert node._deliver_entry(peer, entry, timeout=5) is True
    assert len(calls) == 1
    payload = parse_message(calls[0][2])
    assert payload["expires_at"] == deadline


def test_deliver_entry_skips_expired_message(tmp_path):
    import time as _time

    node = make_node(tmp_path)
    peer = node.registry.upsert(bytes.fromhex("ab" * 16), b"\x02" * 64, name="alice")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    entry = node.mailbox.enqueue(
        to=bytes.fromhex("ab" * 16),
        text="too late",
        message_id="queued-past",
        expires_at=_time.time() - 10,
    )
    # Past its deadline since the sweep listed it: no send is attempted.
    assert node._deliver_entry(peer, entry, timeout=5) is False
    assert calls == []
    # The entry itself is left for the next prune to remove.
    assert node.mailbox.get_outbox(entry.id) is not None


def test_deposit_entry_skips_expired_message(tmp_path):
    import time as _time

    node = make_node(tmp_path)
    node.identity = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient)
    holder = node.registry.upsert(bytes.fromhex("cd" * 16), b"\x03" * 64, name="holder")
    node.registry.upsert(recipient_hash, recipient.get_public_key(), name="bob")
    calls, fake_request = _recorded_request()
    node._request = fake_request

    entry = node.mailbox.enqueue(
        to=recipient_hash,
        text="too late",
        message_id="deposit-past",
        expires_at=_time.time() - 10,
    )
    assert node._deposit_entry(holder, entry, timeout=5) is False
    assert calls == []


def test_direct_message_drops_expired_arrival(tmp_path):
    import time as _time

    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    payload = encode_message(
        "too late", message_id="exp-past", expires_at=_time.time() - 10
    )
    response = call_handler(node._handle_message, payload)
    assert response["ok"] is True
    assert response["expired"] is True
    # Dropped unrecorded (and not marked seen): never shown, and a
    # re-delivery is not treated as a duplicate.
    assert received == []
    assert len(node.inbox) == 0
    assert node.mailbox.is_seen("exp-past") is False


def test_direct_message_records_expiry(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    payload = encode_message(
        "vanish soon", message_id="exp-1", expires_at=1893456000.0
    )
    response = call_handler(node._handle_message, payload)
    assert response["ok"] is True
    assert received[0]["expires_at"] == 1893456000.0
    assert node.inbox.list_messages()[0]["expires_at"] == 1893456000.0


def test_direct_message_without_expiry_has_none(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash="ab" * 16, hash=b"\xab" * 16
    )
    response = call_handler(
        node._handle_message, encode_message("stays", message_id="plain-1")
    )
    assert response["ok"] is True
    assert received[0]["expires_at"] is None
    assert node.inbox.list_messages()[0]["expires_at"] is None



# -- scheduled group poll closes for retired groups -------------------------


def _retired_poll_setup(tmp_path, *, vote=False):
    """A holder node holding a poll whose group is then retired.

    Returns ``(node, author, author_hash, third, group_id, members)``:
    the author posts a poll under the original roster, then rotates the
    roster (dropping the third member), which the holder processes —
    retiring the poll's group id on the holder.  With ``vote`` the
    author also votes on the poll before the rotation, so a later
    withdrawal has a standing vote to remove.
    """
    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    poll = call_handler(
        node._handle_group_message,
        encode_group_message(
            "which day?",
            message_id="retired-poll-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=1000.0,
            poll_options=["Saturday", "Sunday"],
        ),
        remote_identity=author,
    )
    assert poll["ok"] is True
    if vote:
        cast = call_handler(
            node._handle_group_message,
            encode_group_message(
                "voted: Saturday",
                message_id="retired-vote-1",
                group_id=group_id,
                group_name="weekend",
                creator=author_hash,
                members=members,
                # Before the successor's send time: a newer pin of the
                # old id would read as a creator restore and keep the
                # predecessor live instead of retiring it.
                sent_at=1050.0,
                poll_vote={
                    "target": {"author": author_hash, "sent_at": 1000.0},
                    "option": 0,
                },
            ),
            remote_identity=author,
        )
        assert cast["ok"] is True
    new_members = [author_hash, holder_hash]
    successor_id = derive_group_id(author_hash, "weekend", new_members)
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=new_members,
            sent_at=1100.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    return node, author, author_hash, third, group_id, members


def test_retired_group_poll_close_lands_after_a_successor(tmp_path):
    """A scheduled close for a poll in a retired group still lands.

    The author's sweep sends the close under the retired id and the
    original roster; the recipient validates the sender and the roster
    against the retained retired record, stores the close, and the
    poll renders closed — without restoring the retired group.
    """
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    # The retired group stays retired: the close did not restore it.
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_retired_group_poll_close_strips_a_smuggled_post(tmp_path):
    """A close under a retired id lands as a close only: a removed
    member cannot smuggle a post past the refusal by attaching a
    valid close target to arbitrary text, a pin, a card, a quote,
    or an edit — the stored record carries the close and the
    canonical close text, nothing else, and the poll still closes."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "still here — and the poll is mine",
            message_id="retired-close-smuggled-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
            location={"lat": 1.5, "lon": 2.5},
            beacon={"id": "b", "expires_at": 2000000000.0, "seq": 1},
            contact={"name": "mallory", "destination_hash": "cd" * 16},
            in_reply_to={"id": "retired-poll-1"},
            edited_at=1500.0,
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    # The retired group stays retired: the close did not restore it.
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert "location" not in close_record
    assert "contact" not in close_record
    assert "beacon" not in close_record
    assert "in_reply_to" not in close_record
    assert "edited_at" not in close_record
    assert "poll_vote" not in close_record
    assert "poll_options" not in close_record
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_retired_group_poll_close_strips_a_smuggled_post_when_relayed(tmp_path):
    """Same strip on the relayed path: a close that reaches the
    holder inside a sealed envelope is stored as a close only —
    the smuggled text, pin, card and quote never land, and the
    poll still closes."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    node.identity = RNS.Identity()
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="retired-close-relayed-1",
        text="still here — and the poll is mine",
        sent_at=2000.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": author_hash,
            "members": members,
        },
        poll_close={"author": author_hash, "sent_at": 1000.0},
        location={"lat": 1.5, "lon": 2.5},
        contact={"name": "mallory", "destination_hash": "cd" * 16},
        in_reply_to={"id": "retired-poll-1"},
        edited_at=1500.0,
    )
    assert node._deliver_collected(open_message(node.identity, blob)) is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert "location" not in close_record
    assert "contact" not in close_record
    assert "in_reply_to" not in close_record
    assert "edited_at" not in close_record
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_retired_group_poll_close_edit_keeps_canonical_text(tmp_path):
    """A later edit cannot rewrite a retired-group close: the poll
    author, removed by a roster change but still on the retained
    roster, passes the edit membership check — so the edit lands,
    but the stored text stays the canonical close text while the
    edit's send time still advances the ordering state."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    seen = []
    node.on_edit = seen.append
    response = call_handler(
        node._handle_dm_edit,
        signed_edit(
            author,
            "retired-close-1",
            "still here — edited",
            "retired-close-edit-1",
            sent_at=3000.0,
            group=group_id,
            target_author=author_hash,
            target_sent_at=2000.0,
        ),
        remote_identity=author,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert close_record["edited_at"] == 3000.0
    assert len(seen) == 1
    assert seen[0]["text"] == "closed the poll"


def test_retired_group_poll_close_pending_edit_keeps_canonical_text(tmp_path):
    """An edit planted before the close arrives cannot smuggle a
    post in through the pending-edit path either: the close lands
    already canonical, not with the pending text."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    edit = call_handler(
        node._handle_dm_edit,
        signed_edit(
            author,
            "retired-close-1",
            "still here — edited early",
            "retired-close-edit-1",
            sent_at=3000.0,
            group=group_id,
            target_author=author_hash,
            target_sent_at=2000.0,
        ),
        remote_identity=author,
    )
    assert edit["ok"] is True
    assert edit["edited"] is False
    assert edit["group_edit"] is True
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert close_record["edited_at"] == 3000.0


def test_retired_group_poll_close_pending_edit_keeps_canonical_text_when_relayed(
    tmp_path,
):
    """Same pending-edit rule on the relayed path: a close that
    reaches the holder inside a sealed envelope lands canonical,
    not with the pending edit's text."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    edit = call_handler(
        node._handle_dm_edit,
        signed_edit(
            author,
            "retired-close-relayed-1",
            "still here — edited early",
            "retired-close-edit-1",
            sent_at=3000.0,
            group=group_id,
            target_author=author_hash,
            target_sent_at=2000.0,
        ),
        remote_identity=author,
    )
    assert edit["ok"] is True
    assert edit["edited"] is False
    node.identity = RNS.Identity()
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="retired-close-relayed-1",
        text="closed the poll",
        sent_at=2000.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": author_hash,
            "members": members,
        },
        poll_close={"author": author_hash, "sent_at": 1000.0},
    )
    assert node._deliver_collected(open_message(node.identity, blob)) is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert close_record["edited_at"] == 3000.0


# -- queued group poll unvotes for retired groups --------------------------


def test_retired_group_poll_unvote_lands_after_a_successor(tmp_path):
    """A queued unvote for a poll in a retired group still lands.

    The author's sweep sends the withdrawal under the retired id and
    the original roster; the recipient validates the sender and the
    roster against the retained retired record, stores the unvote,
    and the author's standing vote is withdrawn — without restoring
    the retired group.
    """
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )
    unvote = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2500.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert unvote["ok"] is True
    # The retired group stays retired: the unvote did not restore it.
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    unvote_record = next(
        record for record in history if record.get("poll_unvote") is not None
    )
    assert unvote_record["text"] == "withdrew vote"
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_strips_a_smuggled_post(tmp_path):
    """An unvote under a retired id lands as an unvote only: a
    removed member cannot smuggle a post past the refusal by
    attaching a valid unvote target to arbitrary text, a pin, a card,
    a quote, or an edit — the stored record carries the unvote and
    the canonical unvote text, nothing else, and the vote is still
    withdrawn."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    unvote = call_handler(
        node._handle_group_message,
        encode_group_message(
            "still here — and the poll is mine",
            message_id="retired-unvote-smuggled-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2500.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
            location={"lat": 1.5, "lon": 2.5},
            beacon={"id": "b", "expires_at": 2000000000.0, "seq": 1},
            contact={"name": "mallory", "destination_hash": "cd" * 16},
            in_reply_to={"id": "retired-poll-1"},
            edited_at=1500.0,
        ),
        remote_identity=author,
    )
    assert unvote["ok"] is True
    # The retired group stays retired: the unvote did not restore it.
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    unvote_record = next(
        record for record in history if record.get("poll_unvote") is not None
    )
    assert unvote_record["text"] == "withdrew vote"
    assert "location" not in unvote_record
    assert "contact" not in unvote_record
    assert "beacon" not in unvote_record
    assert "in_reply_to" not in unvote_record
    assert "edited_at" not in unvote_record
    assert "poll_vote" not in unvote_record
    assert "poll_options" not in unvote_record
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_strips_a_smuggled_post_when_relayed(
    tmp_path,
):
    """Same strip on the relayed path: an unvote that reaches the
    holder inside a sealed envelope is stored as an unvote only —
    the smuggled text, pin, card and quote never land, and the vote
    is still withdrawn."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    node.identity = RNS.Identity()
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="retired-unvote-relayed-1",
        text="still here — and the poll is mine",
        sent_at=2500.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": author_hash,
            "members": members,
        },
        poll_unvote={"author": author_hash, "sent_at": 1000.0},
        location={"lat": 1.5, "lon": 2.5},
        contact={"name": "mallory", "destination_hash": "cd" * 16},
        in_reply_to={"id": "retired-poll-1"},
        edited_at=1500.0,
    )
    assert node._deliver_collected(open_message(node.identity, blob)) is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    unvote_record = next(
        record for record in history if record.get("poll_unvote") is not None
    )
    assert unvote_record["text"] == "withdrew vote"
    assert "location" not in unvote_record
    assert "contact" not in unvote_record
    assert "in_reply_to" not in unvote_record
    assert "edited_at" not in unvote_record
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_defers_when_its_poll_has_not_arrived(
    tmp_path,
):
    """An unvote naming a poll this node has never seen is deferred,
    not stored: the poll may still be in flight, so the sender gets a
    transient refusal and retries once it arrives — and a fabricated
    unvote never consumes a slot in the capped history."""
    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    # An ordinary post pins the group; the successor then retires it —
    # but the poll itself never arrives.
    post = call_handler(
        node._handle_group_message,
        encode_group_message(
            "hello",
            message_id="retired-unvote-deferred-post-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=900.0,
        ),
        remote_identity=author,
    )
    assert post["ok"] is True
    new_members = [author_hash, holder_hash]
    successor_id = derive_group_id(author_hash, "weekend", new_members)
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-unvote-deferred-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=new_members,
            sent_at=1100.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get_retired(group_id) is not None
    unvote = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-deferred-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2500.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert unvote["ok"] is False
    assert unvote["error"]["code"] == "storage_failed"
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]


def test_retired_group_poll_unvote_repeat_is_acknowledged_without_storing(
    tmp_path,
):
    """A repeat copy of the same withdrawal — a fresh wire id for a
    withdrawal this node already stored — is acknowledged without
    appending another record, so it cannot evict unrelated inbox
    history.  Another member's withdrawal for the same poll is a
    different withdrawal and still lands."""
    node, author, author_hash, third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2500.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert first["ok"] is True
    assert first["duplicate"] is False
    again = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-2",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2600.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert again["ok"] is True
    assert again["duplicate"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 1
    # A different member withdrawing from the same poll is not a
    # repeat: the marker is keyed by sender as well as target.
    other = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-3",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2700.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=third,
    )
    assert other["ok"] is True
    assert other["duplicate"] is False
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 2


def test_retired_group_poll_unvote_repeat_is_acknowledged_after_eviction(
    tmp_path,
):
    """The repeat acknowledgement survives inbox eviction: once the
    stored withdrawal itself is gone, the durable marker still
    answers the copy instead of storing it again."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2500.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert first["ok"] is True
    # Retention evicts the stored withdrawal; the marker lives on.
    node.inbox.delete("retired-unvote-1")
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]
    again = call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id="retired-unvote-2",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2600.0,
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert again["ok"] is True
    assert again["duplicate"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]


def test_retired_group_poll_unvote_repeat_is_acknowledged_when_relayed(
    tmp_path,
):
    """Same acknowledgement on the relayed path: a repeat copy inside
    a sealed envelope is acked without storing a second record."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    node.identity = RNS.Identity()

    def _sealed_unvote(message_id):
        return seal_message(
            author,
            sender_name="alice",
            recipient_public_key=node.identity.get_public_key(),
            message_id=message_id,
            text="withdrew vote",
            sent_at=2500.0,
            group={
                "id": group_id,
                "name": "weekend",
                "creator": author_hash,
                "members": members,
            },
            poll_unvote={"author": author_hash, "sent_at": 1000.0},
        )

    assert node._deliver_collected(
        open_message(node.identity, _sealed_unvote("retired-unvote-relayed-1"))
    ) is True
    assert node._deliver_collected(
        open_message(node.identity, _sealed_unvote("retired-unvote-relayed-2"))
    ) is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 1


def _retired_poll_unvote_live(
    node, author, author_hash, group_id, members, *, message_id,
    sent_at=2500.0, op=None,
):
    """Send the retired-group poll unvote on the live path.

    ``op`` is the withdrawal attempt's operation id when the sender
    minted one; a replay of the same attempt carries the same id
    under a fresh wire id.
    """
    unvote = {"author": author_hash, "sent_at": 1000.0}
    if op is not None:
        unvote["op"] = op
    return call_handler(
        node._handle_group_message,
        encode_group_message(
            "withdrew vote",
            message_id=message_id,
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=sent_at,
            poll_unvote=unvote,
        ),
        remote_identity=author,
    )


def test_retired_group_poll_unvote_first_store_failure_is_retryable(
    tmp_path, monkeypatch
):
    """A withdrawal whose first store fails is retryable: the marker
    is recorded only after the append succeeds, so the failed copy
    leaves no marker behind and the retry — the same leg — lands
    instead of being acknowledged as a duplicate of a copy that
    never stored."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    target = {"author": author_hash, "sent_at": 1000.0}
    real_append = node.inbox.append_group_message
    calls = {"n": 0}

    def flaky_append(record, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("disk full (test)")
        return real_append(record, **kwargs)

    monkeypatch.setattr(node.inbox, "append_group_message", flaky_append)
    first = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1",
    )
    assert first["ok"] is False
    assert first["error"]["code"] == "storage_failed"
    assert not node.mailbox.has_retired_group_poll_unvote(
        author_hash, group_id, target
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]
    retry = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1",
    )
    assert retry["ok"] is True
    assert retry["duplicate"] is False
    assert calls["n"] == 2
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 1
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_second_withdrawal_after_revote_lands(
    tmp_path,
):
    """A withdrawal after an intervening vote is a new withdrawal,
    not a repeat: the author votes, withdraws, and votes again — the
    second vote is stored while the group is still live — so the
    second withdrawal, queued before the rename, still lands and
    clears the standing vote instead of being answered as a
    duplicate of the first."""
    from tau.group_polls import group_poll_tally

    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    poll = call_handler(
        node._handle_group_message,
        encode_group_message(
            "which day?",
            message_id="retired-poll-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=1000.0,
            poll_options=["Saturday", "Sunday"],
        ),
        remote_identity=author,
    )
    assert poll["ok"] is True
    for message_id, sent_at, option in (
        ("retired-vote-1", 1050.0, 0),
        ("retired-vote-2", 2600.0, 1),
    ):
        cast = call_handler(
            node._handle_group_message,
            encode_group_message(
                "voted",
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=author_hash,
                members=members,
                sent_at=sent_at,
                poll_vote={
                    "target": {"author": author_hash, "sent_at": 1000.0},
                    "option": option,
                },
            ),
            remote_identity=author,
        )
        assert cast["ok"] is True
    # The successor retires the group only after both votes: a vote
    # sent after the successor's send time would read as a creator
    # restore and keep the predecessor live.
    new_members = [author_hash, holder_hash]
    successor_id = derive_group_id(author_hash, "weekend", new_members)
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=new_members,
            sent_at=3000.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    first = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1", sent_at=2500.0,
    )
    assert first["ok"] is True
    assert first["duplicate"] is False
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    # The first withdrawal predates the second vote, so that vote
    # still stands.
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )
    second = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-2", sent_at=2700.0,
    )
    assert second["ok"] is True
    assert second["duplicate"] is False
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 2
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_equal_time_revote_does_not_block_withdrawal(
    tmp_path,
):
    """An equal-time revote does not block the next withdrawal (Qodo
    Warning 1 on #873): the author votes, withdraws under the retired
    id, and votes again at the same send time — the second withdrawal
    must land instead of being acknowledged as a duplicate of the
    first, because the marker for the first withdrawal predates the
    revote in (send time, sequence) order."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    first = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1", sent_at=1050.0,
    )
    assert first["ok"] is True
    assert first["duplicate"] is False
    # A revote at the same send time, standing later in history: a
    # vote under a retired id is refused by every delivery path, so
    # it is appended the way the store would hold it — the state the
    # marker check must respect is a later-sequence equal-time vote
    # in history, whatever delivered it.
    node.inbox.append_group_message(
        {
            "from": author_hash,
            "destination": author_hash,
            "text": "voted: Sunday",
            "sent_at": 1050.0,
            "leg_sent_at": 1050.0,
            "received_at": 1060.0,
            "id": "retired-vote-2",
            "kind": "group",
            "group": group_id,
            "group_name": "weekend",
            "poll_vote": {
                "target": {"author": author_hash, "sent_at": 1000.0},
                "option": 1,
            },
        },
        group=group_id,
        author=author_hash,
        sent_at=1050.0,
        members=set(members),
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    # The revote stands: the first withdrawal no longer clears it.
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )
    second = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-2", sent_at=1050.0,
    )
    assert second["ok"] is True
    assert second["duplicate"] is False
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 2
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_replay_after_equal_time_revote_is_a_duplicate(
    tmp_path,
):
    """Issue #879: a replayed withdrawal erased a revote.  The author
    votes, withdraws under the retired id, and votes again at the same
    send time — then a copy of the earlier withdrawal arrives with a
    fresh wire id.  The copy carries the same operation id, so it is
    acknowledged as a duplicate of the stored attempt instead of
    appending after the revote and clearing it in the tally.  A
    genuinely new withdrawal, with a fresh operation id, still lands
    and clears the revote."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    op = "aa" * 16
    first = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1", sent_at=1050.0, op=op,
    )
    assert first["ok"] is True
    assert first["duplicate"] is False
    # An equal-time revote, standing later in history: a vote under a
    # retired id is refused by every delivery path, so it is appended
    # the way the store would hold it — the state the marker check
    # must respect is a later-sequence equal-time vote in history,
    # whatever delivered it.
    node.inbox.append_group_message(
        {
            "from": author_hash,
            "destination": author_hash,
            "text": "voted: Sunday",
            "sent_at": 1050.0,
            "leg_sent_at": 1050.0,
            "received_at": 1060.0,
            "id": "retired-vote-2",
            "kind": "group",
            "group": group_id,
            "group_name": "weekend",
            "poll_vote": {
                "target": {"author": author_hash, "sent_at": 1000.0},
                "option": 1,
            },
        },
        group=group_id,
        author=author_hash,
        sent_at=1050.0,
        members=set(members),
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    # The revote stands: the first withdrawal no longer clears it.
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )
    # The replay: the same attempt, a fresh wire id, a later leg time.
    replay = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-replay", sent_at=2600.0, op=op,
    )
    assert replay["ok"] is True
    assert replay["duplicate"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 1
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    # The revote still stands: the replay never cleared it.
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )
    # A genuinely new withdrawal mints a fresh operation id: it lands
    # and clears the revote.
    second = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-2", sent_at=2700.0, op="bb" * 16,
    )
    assert second["ok"] is True
    assert second["duplicate"] is False
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 2
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 0
    )


def test_retired_group_poll_unvote_replay_is_a_duplicate_after_eviction(
    tmp_path,
):
    """The operation-id acknowledgement survives inbox eviction: once
    the stored withdrawal itself is gone, the durable marker still
    answers a replayed copy by operation id instead of storing it
    again — even after an equal-time revote outranks the marker in
    (send time, sequence) order."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    op = "aa" * 16
    first = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-1", sent_at=1050.0, op=op,
    )
    assert first["ok"] is True
    # The equal-time revote stands in history, with a later sequence
    # than the stored withdrawal — so the legacy (send time, sequence)
    # comparison no longer covers the marker.
    node.inbox.append_group_message(
        {
            "from": author_hash,
            "destination": author_hash,
            "text": "voted: Sunday",
            "sent_at": 1050.0,
            "leg_sent_at": 1050.0,
            "received_at": 1060.0,
            "id": "retired-vote-2",
            "kind": "group",
            "group": group_id,
            "group_name": "weekend",
            "poll_vote": {
                "target": {"author": author_hash, "sent_at": 1000.0},
                "option": 1,
            },
        },
        group=group_id,
        author=author_hash,
        sent_at=1050.0,
        members=set(members),
    )
    # Retention evicts the stored withdrawal; the marker lives on.
    node.inbox.delete("retired-unvote-1")
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]
    replay = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="retired-unvote-replay", sent_at=2600.0, op=op,
    )
    assert replay["ok"] is True
    assert replay["duplicate"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not [
        record for record in history if record.get("poll_unvote") is not None
    ]
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )


def test_retired_group_poll_unvote_replay_is_a_duplicate_when_relayed(
    tmp_path,
):
    """Same acknowledgement on the relayed path: a replayed copy of
    a withdrawal inside a sealed envelope is acked by operation id
    without storing a second record, so the revote it would erase
    still stands."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    node.identity = RNS.Identity()
    op = "aa" * 16

    def _sealed_unvote(message_id, sent_at):
        return seal_message(
            author,
            sender_name="alice",
            recipient_public_key=node.identity.get_public_key(),
            message_id=message_id,
            text="withdrew vote",
            sent_at=sent_at,
            group={
                "id": group_id,
                "name": "weekend",
                "creator": author_hash,
                "members": members,
            },
            poll_unvote={
                "author": author_hash,
                "sent_at": 1000.0,
                "op": op,
            },
        )

    assert node._deliver_collected(
        open_message(node.identity, _sealed_unvote("retired-unvote-relayed-1", 1050.0))
    ) is True
    node.inbox.append_group_message(
        {
            "from": author_hash,
            "destination": author_hash,
            "text": "voted: Sunday",
            "sent_at": 1050.0,
            "leg_sent_at": 1050.0,
            "received_at": 1060.0,
            "id": "retired-vote-2",
            "kind": "group",
            "group": group_id,
            "group_name": "weekend",
            "poll_vote": {
                "target": {"author": author_hash, "sent_at": 1000.0},
                "option": 1,
            },
        },
        group=group_id,
        author=author_hash,
        sent_at=1050.0,
        members=set(members),
    )
    assert node._deliver_collected(
        open_message(node.identity, _sealed_unvote("retired-unvote-relayed-2", 2600.0))
    ) is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(
        [r for r in history if r.get("poll_unvote") is not None]
    ) == 1
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["total"]
        == 1
    )


def test_retired_group_poll_unvote_competitor_copy_is_a_duplicate(
    tmp_path, monkeypatch
):
    """A direct group delivery rechecks the withdrawal inside the
    transaction: two copies can both pass the pre-check, but the one
    whose transaction runs second must see the competitor's marker
    and skip the append instead of storing a second copy."""
    from tau.inbox import Inbox
    from tau.mailbox import Mailbox

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path, vote=True)
    )
    target = {"author": author_hash, "sent_at": 1000.0}
    real_has = node.mailbox.has_retired_group_poll_unvote
    calls = {"n": 0}

    def flaky_has(
        sender,
        group,
        target,
        *,
        latest_vote_sent_at=None,
        latest_vote_seq=None,
        now=None,
    ):
        calls["n"] += 1
        if calls["n"] == 1:
            # The pre-check: no marker yet.  A competing delivery
            # lands now — it stores its copy and records the marker
            # via its own handles, then this handler's transaction
            # reloads and must see the mark.
            other_inbox = Inbox(node.config.inbox_path)
            other_inbox.append(
                {
                    "from": "alice",
                    "destination": author_hash,
                    "text": "withdrew vote",
                    "sent_at": 2500.0,
                    "received_at": 2501.0,
                    "id": "race-unvote-1",
                    "kind": "group",
                    "group": group_id,
                    "group_name": "weekend",
                    "poll_unvote": dict(target),
                }
            )
            Mailbox(
                node.config.mailbox_path
            ).record_retired_group_poll_unvote(
                author_hash, group_id, target, 2500.0
            )
            return False
        return real_has(
            sender,
            group,
            target,
            latest_vote_sent_at=latest_vote_sent_at,
            latest_vote_seq=latest_vote_seq,
            now=now,
        )

    monkeypatch.setattr(
        node.mailbox, "has_retired_group_poll_unvote", flaky_has
    )
    response = _retired_poll_unvote_live(
        node, author, author_hash, group_id, members,
        message_id="race-unvote-2", sent_at=2500.0,
    )
    assert response["ok"] is True
    assert response["duplicate"] is True
    assert calls["n"] == 2
    # Exactly one copy is stored: the competitor's, not a second one.
    fresh = Inbox(node.config.inbox_path)
    unvotes = [
        m
        for m in fresh.list_messages(
            limit=None, group=group_id, direction=None
        )
        if m.get("poll_unvote") is not None
    ]
    assert [m["id"] for m in unvotes] == ["race-unvote-1"]


def test_canonical_edit_text_fails_closed_when_retired_lookup_fails(tmp_path):
    """A failed retired-group lookup must not read as "not retired":
    when get_retired() raises, the canonical text is kept instead
    of letting the edit's arbitrary text through."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    retired = node.groups.get_retired(group_id)
    assert retired is not None
    # Sanity: the lookup succeeding still canonicalizes.
    assert (
        node._canonical_edit_text(retired, author_hash, close_record)
        == "closed the poll"
    )

    def _failing_lookup(group_id):
        raise RuntimeError("retired store unavailable")

    node.groups.get_retired = _failing_lookup
    assert (
        node._canonical_edit_text(retired, author_hash, close_record)
        == "closed the poll"
    )


def test_retired_group_ordinary_message_still_refused(tmp_path):
    """The narrow receipt path is for closes only: an ordinary post
    under a retired id is still refused, and nothing is stored."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    before = node.inbox.list_messages()
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "still here?",
            message_id="retired-post-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
        ),
        remote_identity=author,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.list_messages() == before
    assert node.groups.get(group_id) is None


def test_retired_group_poll_close_from_non_author_refused(tmp_path):
    """A close under a retired id must come from the poll's author:
    another member of the retired roster cannot close it."""
    node, author, author_hash, third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    before = node.inbox.list_messages()
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-2",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=third,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert node.inbox.list_messages() == before
    # Control: the author's own close for the same poll lands.
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-3",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True


def test_retired_group_poll_close_without_a_poll_is_deferred(tmp_path):
    """A close naming no poll on record is deferred, not stored: a
    removed member cannot flood the capped history with fabricated
    closes, and the sender is told to retry (storage_failed is the
    transient code) instead of the close being silently dropped."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    before = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    # Three distinct fabricated targets: none names the real poll
    # (sent_at 1000.0), so none may land as a history record.
    for index, target_sent_at in enumerate((2000.0, 3000.0, 4000.0)):
        response = call_handler(
            node._handle_group_message,
            encode_group_message(
                "closed the poll",
                message_id=f"retired-close-fake-{index}",
                group_id=group_id,
                group_name="weekend",
                creator=author_hash,
                members=members,
                sent_at=5000.0 + index,
                poll_close={"author": author_hash, "sent_at": target_sent_at},
            ),
            remote_identity=author,
        )
        assert response["ok"] is False
        assert response["error"]["code"] == "storage_failed"
    after = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert after == before
    # The real poll is still open: no fabricated close closed it.
    poll_record = next(
        record for record in after if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(after, poll_record, own_hash="ab" * 16)["closed"]
        is False
    )
    assert node.groups.get_retired(group_id) is not None


def test_retired_group_poll_close_without_a_poll_is_deferred_when_relayed(
    tmp_path,
):
    """Same deferral on the relayed path — but by raising, not by
    returning False: a False return would ack the envelope and let
    the holder drop the only copy of a close its poll may still
    validate."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    before = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    node.identity = RNS.Identity()
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="retired-close-fake-relayed-1",
        text="closed the poll",
        sent_at=2000.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": author_hash,
            "members": members,
        },
        poll_close={"author": author_hash, "sent_at": 9999.0},
    )
    with pytest.raises(DeliveryDeferredError):
        node._deliver_collected(open_message(node.identity, blob))
    assert (
        node.inbox.list_messages(limit=None, group=group_id, direction=None)
        == before
    )


def test_retired_group_poll_close_lands_once_its_poll_arrives(tmp_path):
    """Deferral is not a discard: a close that outran its poll lands
    once the poll is on record.  The poll arrives here through a
    history import — a poll leg under the retired id is refused on
    the wire, so the import is the arrival path — and the re-sent
    close (the sender's retry) then closes the poll."""
    from tau.group_polls import group_poll_tally

    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    # Pin the group with an ordinary message, then retire it with
    # the successor — the poll itself never arrives, so the group is
    # retired and the poll is unknown to this node.
    pinned = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend plans",
            message_id="retired-pin-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=900.0,
        ),
        remote_identity=author,
    )
    assert pinned["ok"] is True
    new_members = [author_hash, holder_hash]
    successor_id = derive_group_id(author_hash, "weekend", new_members)
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=new_members,
            sent_at=1100.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get_retired(group_id) is not None
    # The close outruns its poll: deferred, nothing stored.
    deferred = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert deferred["ok"] is False
    assert deferred["error"]["code"] == "storage_failed"
    assert (
        node.inbox.list_messages(limit=None, group=group_id, direction=None)
        == [
            record
            for record in node.inbox.list_messages(
                limit=None, group=group_id, direction=None
            )
            if record.get("id") == "retired-pin-1"
        ]
    )
    # The poll arrives through a history import.
    result = node.inbox.import_messages(
        {
            "format": "tau-messages-export",
            "version": 1,
            "messages": [
                {
                    "from": "alice",
                    "destination": author_hash,
                    "text": "which day?",
                    "sent_at": 1000.0,
                    "received_at": 1500.0,
                    "id": "retired-poll-1",
                    "kind": "group",
                    "group": group_id,
                    "group_name": "weekend",
                    "poll_options": ["Saturday", "Sunday"],
                }
            ],
        }
    )
    assert result["imported"] == 1
    # The sender's retry of the same close now lands, and the poll
    # renders closed.
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_retired_group_poll_close_lands_after_its_poll_is_evicted(tmp_path):
    """Qodo Warning on PR #854: a genuine close must not defer forever
    when its poll was received but later evicted from the capped
    inbox.  The poll's identity is recorded when it lands, so the
    close still validates — and lands — after the record itself is
    gone."""
    node, author, author_hash, _third, group_id, members = (
        _retired_poll_setup(tmp_path)
    )
    # The poll's identity was recorded when it landed.
    assert node.mailbox.has_group_poll_identity(
        author_hash, group_id, 1000.0
    )
    # Flood the inbox past its retention cap so the poll record is
    # evicted: 500 filler records in one import, all newer than it.
    fillers = [
        {
            "from": "filler",
            "destination": "ab" * 16,
            "text": f"filler {index}",
            "sent_at": 2000.0 + index,
            "received_at": 2000.0 + index,
            "id": f"filler-{index}",
            "kind": "chat",
        }
        for index in range(500)
    ]
    result = node.inbox.import_messages(
        {"format": "tau-messages-export", "version": 1, "messages": fillers}
    )
    assert result["imported"] == 500
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    # The close still lands: the durable identity, not the evicted
    # record, validates it.
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert node.groups.get_retired(group_id) is not None


def test_retired_group_poll_close_lands_after_imported_poll_is_evicted(tmp_path):
    """Qodo Critical on PR #854: an imported poll's genuine close must
    not defer forever when the poll is evicted from the capped inbox.
    The import never passed the wire handler, so the import records
    the poll's durable identity — and the close still lands after
    the record itself is gone."""
    from tau.group_polls import record_imported_group_poll_identities

    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    # The poll arrives by import, not on the wire: the wire handler
    # never sees it, so only the import records its identity.
    inserted = []
    result = node.inbox.import_messages(
        {
            "format": "tau-messages-export",
            "version": 1,
            "messages": [
                {
                    "from": author_hash,
                    "destination": author_hash,
                    "text": "which day?",
                    "sent_at": 1000.0,
                    "received_at": 1000.0,
                    "id": "retired-poll-1",
                    "kind": "group",
                    "group": group_id,
                    "group_name": "weekend",
                    "poll_options": ["Saturday", "Sunday"],
                }
            ],
        },
        inserted=inserted,
    )
    assert result["imported"] == 1
    assert record_imported_group_poll_identities(node.mailbox, inserted) == 1
    assert node.mailbox.has_group_poll_identity(author_hash, group_id, 1000.0)
    # The import alone does not create the group in the store — a
    # plain wire message under it does, the way live membership
    # would.  It is not a poll, so it records no identity: the
    # poll's identity still comes only from the import.
    hello = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend planning",
            message_id="retired-hello-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=900.0,
        ),
        remote_identity=author,
    )
    assert hello["ok"] is True
    assert node.groups.get(group_id) is not None
    # Retire the group the same way _retired_poll_setup does: a
    # successor message drops the third member.
    successor_id = derive_group_id(
        author_hash, "weekend", [author_hash, holder_hash]
    )
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=[author_hash, holder_hash],
            sent_at=1100.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    # Flood the inbox past its retention cap so the poll record is
    # evicted: 500 filler records in one import, all newer than it.
    fillers = [
        {
            "from": "filler",
            "destination": "ab" * 16,
            "text": f"filler {index}",
            "sent_at": 2000.0 + index,
            "received_at": 2000.0 + index,
            "id": f"filler-{index}",
            "kind": "chat",
        }
        for index in range(500)
    ]
    result = node.inbox.import_messages(
        {"format": "tau-messages-export", "version": 1, "messages": fillers}
    )
    assert result["imported"] == 500
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    # The close still lands: the durable identity, not the evicted
    # record, validates it.
    close = call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id="retired-close-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert node.groups.get_retired(group_id) is not None

# -- late polls for retired groups (issue #855) -----------------------------


def _retired_group_without_poll_setup(tmp_path):
    """A holder node whose group is retired before its poll arrives.

    Returns ``(node, author, author_hash, group_id, members)``: an
    ordinary message pins the group, then a successor drops the third
    member and retires the id — the poll itself never arrives, so the
    group is retired and the poll is unknown to this node.  Unlike
    :func:`_retired_poll_setup`, the poll is not delivered first.
    """
    holder_hash = "ab" * 16
    author = RNS.Identity()
    author_hash = destination_hash(author).hex()
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.destination = SimpleNamespace(
        hexhash=holder_hash, hash=bytes.fromhex(holder_hash)
    )
    members = [author_hash, holder_hash, third_hash]
    group_id = derive_group_id(author_hash, "weekend", members)
    pinned = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend plans",
            message_id="retired-pin-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=900.0,
        ),
        remote_identity=author,
    )
    assert pinned["ok"] is True
    new_members = [author_hash, holder_hash]
    successor_id = derive_group_id(author_hash, "weekend", new_members)
    successor = call_handler(
        node._handle_group_message,
        encode_group_message(
            "weekend continues",
            message_id="retired-successor-1",
            group_id=successor_id,
            group_name="weekend",
            creator=author_hash,
            members=new_members,
            sent_at=1100.0,
            renamed_from=[group_id],
        ),
        remote_identity=author,
    )
    assert successor["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.get_retired(group_id) is not None
    return node, author, author_hash, group_id, members


def _deliver_relayed_poll(
    node,
    sender,
    group_id,
    members,
    *,
    creator_hash,
    message_id="retired-poll-1",
    sent_at=1000.0,
    stored_at=None,
    holder_hash=None,
    text="which day?",
    poll_options=("Saturday", "Sunday"),
):
    """Deliver one sealed poll leg as a holder fetched it.

    ``stored_at`` is when the serving holder stored the envelope, on
    the holder's clock; ``holder_hash`` is the peer that served it.
    The default holder is the third roster member: the deposit time
    is only a proof from a holder on the retired roster, so an
    arbitrary relay (or the author) cannot vouch for it — pass an
    explicit ``holder_hash`` to test those refusals.
    ``poll_options=None`` seals an ordinary message instead of a poll.
    """
    if holder_hash is None:
        holder_hash = members[2]
    node.identity = RNS.Identity()
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id=message_id,
        text=text,
        sent_at=sent_at,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": creator_hash,
            "members": members,
        },
        poll_options=list(poll_options) if poll_options is not None else None,
    )
    return node._deliver_collected(
        open_message(node.identity, blob),
        held_stored_at=stored_at,
        held_by=holder_hash,
    )


def _retired_poll_close_live(
    node, author, author_hash, group_id, members, *, message_id="retired-close-1"
):
    """Send the retired-group poll close on the live path."""
    return call_handler(
        node._handle_group_message,
        encode_group_message(
            "closed the poll",
            message_id=message_id,
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=2000.0,
            poll_close={"author": author_hash, "sent_at": 1000.0},
        ),
        remote_identity=author,
    )


def test_late_poll_lands_when_relayed_with_in_flight_proof(tmp_path):
    """#855: a poll a relay stored before the retirement lands on the
    wire — no history import.  The holder's deposit time, not the
    poll's backdated sent_at, is the in-flight proof: the poll claims
    sent_at 1000.0 on the author's clock, but the holder stored it
    before this node retired the group, so it was posted while the
    group was live.  The close then lands on its retry."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
        )
        is True
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert poll_record["text"] == "which day?"
    # The landing recorded the poll's durable identity, so its close
    # survives inbox eviction too.
    assert node.mailbox.has_group_poll_identity(author_hash, group_id, 1000.0)
    close = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )
    assert node.groups.get_retired(group_id) is not None


def test_retired_group_poll_close_lands_after_relayed_poll_arrives(tmp_path):
    """#855, close-first order on the relayed path: a close fetched
    ahead of its poll defers (the holder keeps it), the poll lands on
    a later fetch, and the close fetched again then lands — no history
    import anywhere."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    # The close outruns its poll: deferred, nothing stored.
    node.identity = RNS.Identity()
    close_identity = node.identity
    blob = seal_message(
        author,
        sender_name="alice",
        recipient_public_key=node.identity.get_public_key(),
        message_id="retired-close-1",
        text="closed the poll",
        sent_at=2000.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": author_hash,
            "members": members,
        },
        poll_close={"author": author_hash, "sent_at": 1000.0},
    )
    with pytest.raises(DeliveryDeferredError):
        node._deliver_collected(open_message(close_identity, blob))
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_close") is not None for record in history
    )
    # The poll lands on a later fetch, with its in-flight proof.
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
        )
        is True
    )
    # The close fetched again now lands, and the poll renders closed.
    assert (
        node._deliver_collected(open_message(close_identity, blob)) is True
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_retired_group_poll_close_lands_after_relayed_poll_arrives_live_close(
    tmp_path,
):
    """#855, close-first order with a live close: the close is told to
    retry (storage_failed), the poll lands on a fetch, and the live
    close retry then lands — no history import anywhere."""
    from tau.group_polls import group_poll_tally

    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    deferred = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert deferred["ok"] is False
    assert deferred["error"]["code"] == "storage_failed"
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
        )
        is True
    )
    close = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll_record = next(
        record for record in history if record.get("poll_options") is not None
    )
    assert (
        group_poll_tally(history, poll_record, own_hash="ab" * 16)["closed"]
        is True
    )


def test_late_poll_refused_without_relay_proof(tmp_path):
    """#855: a relayed poll with no deposit time is still refused — a
    value the sender never supplies is no proof, so an old holder (or
    a leg with the proof stripped) cannot smuggle a poll in.  The
    fetch acks and drops it, and the close keeps deferring."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=None,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    deferred = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert deferred["ok"] is False
    assert deferred["error"]["code"] == "storage_failed"


def test_late_poll_refused_when_holder_is_the_author(tmp_path):
    """#855: the deposit time is only a proof from a relay other than
    the poll's author — an author serving its own envelope could forge
    the deposit time, so a poll fetched from the author stays refused
    even with a pre-retirement stamp."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
            holder_hash=author_hash,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_poll_refused_when_holder_is_not_a_member(tmp_path):
    """#856 Qodo Critical 1: the deposit time travels outside the
    sealed blob, and mail is collected from every peer in the
    registry — so a removed member serving its own post-retirement
    poll through a second identity it controls could report a
    pre-retirement stamp and smuggle the poll in.  A holder that is
    not on the retained roster cannot vouch for the deposit time,
    even with a pre-retirement stamp: roster membership is
    creator-admitted, so a Sybil cannot join it."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
            holder_hash="cd" * 16,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_poll_refused_inside_clock_skew_band(tmp_path):
    """#856 Qodo Warning 1 (new on 097f020): the comparison is strict.
    A roster-member holder whose clock runs ahead can store a
    genuinely pre-retirement poll yet report a stamp just past the
    retirement — but an honest roster holder can equally store a NEW
    poll after the retirement with clocks in sync, and the two cases
    are indistinguishable from the stamps alone.  A tolerance band
    would admit the post-retirement one, so a deposit time at or
    after the retirement stamp is refused outright (fail closed, as
    the #851 closure requires): no poll is stored, a repeated fetch
    resolves terminally with no duplicate, and the close stays
    deferred behind the poll that never lands."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at + 100.0,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    # A repeated fetch of the same envelope resolves terminally too:
    # refused, acked, no poll stored.
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at + 100.0,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    close = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert close["ok"] is False
    assert close["error"]["code"] == "storage_failed"


def test_late_poll_refused_when_own_clock_reads_past_retirement(tmp_path):
    """#856 Qodo Warning 2: both stamps are on this node's clock for
    its own held copies, so a deposit that reads past the retirement
    is certainly a later deposit, and the strict rule refuses it
    instead of deferring."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at + 100.0,
            holder_hash="ab" * 16,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_poll_refused_when_stored_after_retirement(tmp_path):
    """#855: a backdated sent_at is not the gate.  The poll claims
    sent_at 1000.0 — before the retirement — but the holder stored it
    well after this node retired the group, so it was posted under a
    dead id and stays refused under the strict rule."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            sent_at=1000.0,
            stored_at=retired_at + 1000.0,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_poll_still_refused_on_the_live_path(tmp_path):
    """#855: the live path carries no relay proof, so a live poll leg
    under a retired id is still refused (not_a_member, terminal for
    that leg).  The poll is not lost: it lands through a holder copy
    the author's sweep deposited while the group was live."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    poll = call_handler(
        node._handle_group_message,
        encode_group_message(
            "which day?",
            message_id="retired-poll-1",
            group_id=group_id,
            group_name="weekend",
            creator=author_hash,
            members=members,
            sent_at=1000.0,
            poll_options=["Saturday", "Sunday"],
        ),
        remote_identity=author,
    )
    assert poll["ok"] is False
    assert poll["error"]["code"] == "not_a_member"
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_ordinary_message_still_refused_when_relayed(tmp_path):
    """#855: the relay proof opens the poll path only.  A plain post
    under the retired id, with a valid pre-retirement deposit time,
    is still refused — the smuggled-post hole #851 closed stays
    closed."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
            poll_options=None,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert len(history) == 1
    assert history[0]["id"] == "retired-pin-1"


def test_late_poll_from_non_member_refused_when_relayed(tmp_path):
    """#855: the proof does not replace the roster check.  A poll with
    a valid pre-retirement deposit time, sent by a peer who is not on
    the retired roster, stays refused."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    outsider = RNS.Identity()
    assert (
        _deliver_relayed_poll(
            node,
            outsider,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
        )
        is False
    )
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )


def test_late_relayed_poll_close_lands_after_poll_is_evicted(tmp_path):
    """#855 + #854 Warning 1 on the relayed path: a late poll that lands
    through a holder records its durable identity, so its close still
    lands after inbox retention evicts the poll record itself."""
    node, author, author_hash, group_id, members = (
        _retired_group_without_poll_setup(tmp_path)
    )
    retired_at = node.groups.get_retired(group_id)["retired_at"]
    assert retired_at is not None
    assert (
        _deliver_relayed_poll(
            node,
            author,
            group_id,
            members,
            creator_hash=author_hash,
            stored_at=retired_at - 100.0,
        )
        is True
    )
    assert node.mailbox.has_group_poll_identity(author_hash, group_id, 1000.0)
    fillers = [
        {
            "from": "filler",
            "destination": "ab" * 16,
            "text": f"filler {index}",
            "sent_at": 2000.0 + index,
            "received_at": 2000.0 + index,
            "id": f"filler-{index}",
            "kind": "chat",
        }
        for index in range(500)
    ]
    result = node.inbox.import_messages(
        {"format": "tau-messages-export", "version": 1, "messages": fillers}
    )
    assert result["imported"] == 500
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    assert not any(
        record.get("poll_options") is not None for record in history
    )
    close = _retired_poll_close_live(
        node, author, author_hash, group_id, members
    )
    assert close["ok"] is True
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    close_record = next(
        record for record in history if record.get("poll_close") is not None
    )
    assert close_record["text"] == "closed the poll"
    assert node.groups.get_retired(group_id) is not None


def test_mail_fetch_serves_stored_at(tmp_path):
    """The fetch response carries when the holder stored each envelope:
    the recipient needs the deposit time to prove a relayed poll was
    in flight before its group was retired (see
    TauNode._accept_retired_group_poll)."""
    holder = make_node(tmp_path)
    sender = RNS.Identity()
    recipient = RNS.Identity()
    recipient_hash = destination_hash(recipient)
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="relay-stored-at-1",
        text="held for you",
        sent_at=55.0,
    )
    stored = call_handler(
        holder._handle_mail_store,
        build_mail_store(
            to=recipient_hash.hex(),
            message_id="relay-stored-at-1",
            blob=blob,
            expires_at=time.time() + 3600,
        ),
        remote_identity=sender,
    )
    assert stored["ok"] is True and stored["stored"] is True
    fetched = call_handler(
        holder._handle_mail_fetch, build_mail_fetch(), remote_identity=recipient
    )
    assert fetched["count"] == 1
    item = fetched["messages"][0]
    assert item["id"] == "relay-stored-at-1"
    assert isinstance(item["stored_at"], float)
    assert item["stored_at"] <= time.time()
    envelope = holder.mailbox.held_for(recipient_hash)[0]
    assert item["stored_at"] == envelope.stored_at
