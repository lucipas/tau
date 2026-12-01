"""Group DMs: wire format, roster store, handler and fan-out.

Covers issue #80: private group DMs with a fixed member list, carried
over the existing encrypted links with offline legs queued in the
store-and-forward outbox.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import RNS
import pytest

from tau import cli
from tau.config import TauConfig
from tau.group_polls import group_poll_tally
from tau.groups import MAX_RENAME_LINEAGE, GroupStore
from tau.identity import destination_hash
from tau.inbox import Inbox
from tau.mailbox import Mailbox, open_message, seal_message
from tau.node import NodeError, TauNode
from tau.peers import Peer, PeerRegistry
from tau.protocol import (
    MAX_GROUP_TOPIC_LENGTH,
    PROTOCOL_VERSION,
    ProtocolError,
    clean_group_topic,
    decode,
    derive_group_id,
    edit_dict,
    encode,
    encode_group_message,
    generate_group_id,
    mint_roster_attestation,
    parse_group_message,
    roster_attestation_matches,
    verify_roster_attestation,
)

OWN_HASH = "ab" * 16
OTHER_HASH = "cd" * 16
THIRD_HASH = "ef" * 16
STRANGER_HASH = "12" * 16


def make_node(tmp_path, name="alice", on_message=None):
    config = TauConfig.resolve(data_dir=tmp_path, name=name)
    node = TauNode(
        config,
        registry=PeerRegistry(config.peers_path),
        on_message=on_message,
    )
    node.destination = SimpleNamespace(hexhash=OWN_HASH, hash=bytes.fromhex(OWN_HASH))
    return node


def make_sender():
    identity = RNS.Identity()
    return identity, destination_hash(identity).hex()


def make_group_payload(
    text="hello group",
    *,
    sender_members=None,
    group_id=None,
    group_name="weekend",
    creator=None,
    message_id="group-msg-1",
):
    members = sender_members or [OWN_HASH, OTHER_HASH, THIRD_HASH]
    creator = creator or members[0]
    return encode_group_message(
        text,
        message_id=message_id,
        group_id=group_id or derive_group_id(creator, group_name, members),
        group_name=group_name,
        creator=creator,
        members=members,
    )


def call_handler(handler, data, remote_identity=None):
    return decode(
        handler("/tau/test", data, b"request-id", remote_identity, time.time())
    )


# -- wire format ------------------------------------------------------------


def test_group_message_roundtrip():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    payload = encode_group_message(
        "hi all",
        message_id="gm-1",
        group_id=group_id,
        group_name="weekend",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
    )
    parsed = parse_group_message(payload)
    assert parsed["text"] == "hi all"
    assert parsed["id"] == "gm-1"
    assert parsed["group"] == group_id
    assert parsed["group_name"] == "weekend"
    assert parsed["creator"] == OWN_HASH
    assert parsed["members"] == members
    assert parsed["sent_at"] == 123.0
    assert parsed["expires_at"] is None


def test_group_message_roundtrip_with_expiry():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    payload = encode_group_message(
        "vanish soon",
        message_id="gm-exp",
        group_id=group_id,
        group_name="weekend",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
        expires_at=9999.0,
    )
    parsed = parse_group_message(payload)
    assert parsed["text"] == "vanish soon"
    assert parsed["expires_at"] == 9999.0


def test_group_message_roundtrip_with_edited_at():
    # A re-queued edited leg carries the edit's send time, so the
    # recipient initializes its edit ordering state from it; an
    # unedited message omits it, and garbage is dropped, not trusted.
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    payload = encode_group_message(
        "fixed here",
        message_id="gm-edited",
        group_id=group_id,
        group_name="weekend",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
        edited_at=150.0,
    )
    assert parse_group_message(payload)["edited_at"] == 150.0
    plain = encode_group_message(
        "plain",
        message_id="gm-plain",
        group_id=group_id,
        group_name="weekend",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
    )
    assert parse_group_message(plain)["edited_at"] is None


def test_group_message_rejects_bad_expiry():
    members = [OWN_HASH, OTHER_HASH]
    group_id = derive_group_id(OWN_HASH, "g", members)
    with pytest.raises(ProtocolError):
        encode_group_message(
            "x",
            group_id=group_id,
            group_name="g",
            creator=OWN_HASH,
            members=members,
            expires_at="soon",
        )
    raw = json.dumps(
        {
            "type": "group_message",
            "v": 1,
            "text": "bad expiry",
            "group": group_id,
            "group_name": "g",
            "creator": OWN_HASH,
            "members": members,
            "sent_at": 1.0,
            "id": "gm-bad-exp",
            "expires_at": "soon",
        }
    ).encode("utf-8")
    with pytest.raises(ProtocolError):
        parse_group_message(raw)


def test_group_message_roundtrip_with_rename_lineage():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    old_id = derive_group_id(OWN_HASH, "weekend", members)
    group_id = derive_group_id(OWN_HASH, "road trip", members)
    payload = encode_group_message(
        "hi all",
        message_id="gm-1",
        group_id=group_id,
        group_name="road trip",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
        renamed_from=[old_id],
    )
    parsed = parse_group_message(payload)
    assert parsed["renamed_from"] == [old_id]
    # A message without lineage parses to an empty lineage.
    plain = encode_group_message(
        "hi",
        group_id=group_id,
        group_name="road trip",
        creator=OWN_HASH,
        members=members,
    )
    assert parse_group_message(plain)["renamed_from"] == []
    # A malformed lineage is rejected, like a malformed roster.
    with pytest.raises(ProtocolError):
        encode_group_message(
            "hi",
            group_id=group_id,
            group_name="road trip",
            creator=OWN_HASH,
            members=members,
            renamed_from=["not-a-hash"],
        )
    with pytest.raises(ProtocolError):
        encode_group_message(
            "hi",
            group_id=group_id,
            group_name="road trip",
            creator=OWN_HASH,
            members=members,
            renamed_from=[old_id, old_id],
        )


def test_group_id_derives_from_creator_name_and_roster():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    first = derive_group_id(OWN_HASH, "weekend", members)
    # Order-independent and deterministic.
    assert derive_group_id(OWN_HASH, "weekend", list(reversed(members))) == first
    assert derive_group_id(OWN_HASH, "weekend", members) == first
    # Any change to the roster, name or creator is a new group.
    assert derive_group_id(OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH]) != first
    assert derive_group_id(OWN_HASH, "other", members) != first
    assert derive_group_id(OTHER_HASH, "weekend", members) != first


def test_group_message_roundtrip_with_topic():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    payload = encode_group_message(
        "hi all",
        message_id="gm-1",
        group_id=group_id,
        group_name="weekend",
        creator=OWN_HASH,
        members=members,
        sent_at=123.0,
        group_topic="planning the meetup",
    )
    parsed = parse_group_message(payload)
    assert parsed["group_topic"] == "planning the meetup"
    # Clearing is a present empty topic, not an absent one.
    cleared = parse_group_message(
        encode_group_message(
            "hi all",
            message_id="gm-2",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
            group_topic="",
        )
    )
    assert cleared["group_topic"] == ""
    # A sender that predates topics omits the field: the local topic
    # must be left alone, so parse reports None.
    legacy = parse_group_message(
        encode_group_message(
            "hi all",
            message_id="gm-3",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
        )
    )
    assert legacy["group_topic"] is None


def test_group_message_roundtrip_with_topic_sent_at():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    # The topic carries its own set time, so a retried message whose
    # send time predates a topic change is still judged by the topic.
    parsed = parse_group_message(
        encode_group_message(
            "hi all",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
            sent_at=110.0,
            group_topic="new plan",
            group_topic_sent_at=130.0,
        )
    )
    assert parsed["group_topic"] == "new plan"
    assert parsed["group_topic_sent_at"] == 130.0
    # Absent on the wire (a sender that predates topics, or one that
    # never set a topic): the recipient falls back to the send time.
    legacy = parse_group_message(
        encode_group_message(
            "hi all",
            message_id="gm-2",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
            group_topic="new plan",
        )
    )
    assert legacy["group_topic"] == "new plan"
    assert legacy["group_topic_sent_at"] is None


def test_group_message_roundtrip_with_announcements_only():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    parsed = parse_group_message(
        encode_group_message(
            "announcements only from now on",
            message_id="gm-a1",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
            sent_at=123.0,
            group_announcements_only=True,
            group_announcements_sent_at=120.0,
        )
    )
    assert parsed["group_announcements_only"] is True
    assert parsed["group_announcements_sent_at"] == 120.0
    # Lifting the restriction is a present False, not an absent field.
    lifted = parse_group_message(
        encode_group_message(
            "open again",
            message_id="gm-a2",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
            group_announcements_only=False,
        )
    )
    assert lifted["group_announcements_only"] is False
    # A sender that predates announcements-only groups omits the field:
    # the local setting must be left alone, so parse reports None.
    legacy = parse_group_message(
        encode_group_message(
            "hi all",
            message_id="gm-a3",
            group_id=group_id,
            group_name="weekend",
            creator=OWN_HASH,
            members=members,
        )
    )
    assert legacy["group_announcements_only"] is None
    assert legacy["group_announcements_sent_at"] is None


def test_group_message_announcements_flag_always_carries_a_stamp():
    # A group that was never toggled has no stamp, so the flag rides
    # with 0.0 — older than any real change, so a later toggle still
    # wins and a queued copy can never overwrite one.  The flag
    # without its stamp broke the wire contract the flag's presence
    # promises.
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    for only in (False, True):
        parsed = parse_group_message(
            encode_group_message(
                "open again",
                message_id=f"gm-stamp-{int(only)}",
                group_id=group_id,
                group_name="weekend",
                creator=OWN_HASH,
                members=members,
                group_announcements_only=only,
            )
        )
        assert parsed["group_announcements_only"] is only
        assert parsed["group_announcements_sent_at"] == 0.0


def test_clean_group_topic_truncates_and_collapses():
    assert clean_group_topic("  planning   the  meetup ") == "planning the meetup"
    assert clean_group_topic("hello\n") == "hello"
    assert clean_group_topic("") == ""
    assert clean_group_topic(None) == ""
    assert clean_group_topic(123) == ""
    long_topic = "x" * (MAX_GROUP_TOPIC_LENGTH + 10)
    assert clean_group_topic(long_topic) == "x" * MAX_GROUP_TOPIC_LENGTH
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    first = derive_group_id(OWN_HASH, "weekend", members)
    # Order-independent and deterministic.
    assert derive_group_id(OWN_HASH, "weekend", list(reversed(members))) == first
    assert derive_group_id(OWN_HASH, "weekend", members) == first
    # Any change to the roster, name or creator is a new group.
    assert derive_group_id(OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH]) != first
    assert derive_group_id(OWN_HASH, "other", members) != first
    assert derive_group_id(OTHER_HASH, "weekend", members) != first


def test_group_message_rejects_bad_rosters():
    group_id = derive_group_id(OWN_HASH, "g", [OWN_HASH, OTHER_HASH])
    with pytest.raises(ProtocolError):
        encode_group_message(
            "x", group_id=group_id, group_name="g", creator=OWN_HASH, members=[OWN_HASH]
        )
    with pytest.raises(ProtocolError):
        encode_group_message(
            "x",
            group_id=group_id,
            group_name="g",
            creator=OWN_HASH,
            members=[OWN_HASH, OWN_HASH],
        )
    with pytest.raises(ProtocolError):
        encode_group_message(
            "x",
            group_id=group_id,
            group_name="g",
            creator=OWN_HASH,
            members=["not-a-hash", OTHER_HASH],
        )
    with pytest.raises(ProtocolError):
        encode_group_message(
            "x",
            group_id=group_id,
            group_name="g",
            creator=OWN_HASH,
            members=[f"{i:032x}" for i in range(33)],
        )


def test_parse_group_message_rejects_forked_roster():
    # A member reuses a known group id with a different roster: the id
    # no longer derives from the roster, so the message is rejected at
    # parse time instead of pinning a fork.
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    real_id = derive_group_id(OWN_HASH, "weekend", members)
    forked = [OWN_HASH, OTHER_HASH, STRANGER_HASH]
    raw = json.dumps(
        {
            "type": "group_message",
            "v": 1,
            "text": "forked roster",
            "group": real_id,
            "group_name": "weekend",
            "creator": OWN_HASH,
            "members": forked,
            "sent_at": 1.0,
            "id": "gm-fork",
        }
    ).encode("utf-8")
    with pytest.raises(ProtocolError, match="does not match"):
        parse_group_message(raw)


def test_parse_group_message_rejects_wrong_type():
    raw = json.dumps(
        {
            "type": "message",
            "v": 1,
            "text": "not a group message",
            "group": derive_group_id(OWN_HASH, "g", [OWN_HASH, OTHER_HASH]),
            "group_name": "g",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        }
    ).encode("utf-8")
    with pytest.raises(ProtocolError):
        parse_group_message(raw)


# -- roster store -----------------------------------------------------------


def test_group_store_create_find_and_list(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert group["id"] == derive_group_id(OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH])
    assert group["name"] == "weekend"
    assert group["members"] == [OWN_HASH, OTHER_HASH]
    assert group["creator"] == OWN_HASH
    assert group["local"] is True
    assert store.get(group["id"]) == group
    assert store.find(group["id"]) == group
    assert store.find(group["id"][:8]) == group
    assert store.find("weekend") == group
    assert [item["id"] for item in store.list_groups()] == [group["id"]]
    assert len(store) == 1
    # Creating the same group again is idempotent: same derived id.
    again = store.create("weekend", [OTHER_HASH, OWN_HASH], created_by=OWN_HASH)
    assert again["id"] == group["id"]
    assert len(store) == 1


def test_group_store_find_errors(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    first = store.create("same", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    second = store.create("same", [OWN_HASH, THIRD_HASH], created_by=OWN_HASH)
    with pytest.raises(ValueError, match="unknown group"):
        store.find("nope")
    with pytest.raises(ValueError, match="2 groups are named"):
        store.find("same")
    assert store.find(first["id"][:4]) == first or store.find(second["id"][:4]) == second


def test_group_store_record_first_roster_wins(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group_id = derive_group_id(OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH])
    first = store.record(
        group_id, "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
    )
    assert first is not None
    assert first["id"] == group_id
    assert first["local"] is False
    # Same roster again: the pinned record comes back unchanged.
    assert (
        store.record(group_id, "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH)
        == first
    )
    # A different roster cannot reuse the id: derivation fails, so the
    # record is refused before the roster comparison is even reached.
    assert (
        store.record(group_id, "weekend", [OWN_HASH, THIRD_HASH], creator=OWN_HASH)
        is None
    )
    assert store.get(group_id) == first


def test_group_store_learned_cap_refuses_without_evicting(tmp_path):
    from tau.groups import MAX_LEARNED_GROUPS

    store = GroupStore(tmp_path / "groups.json")
    created = store.create("mine", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    for i in range(MAX_LEARNED_GROUPS):
        members = [OTHER_HASH, f"{i + 1:032x}"]
        group_id = derive_group_id(OTHER_HASH, f"learned-{i}", members)
        assert (
            store.record(group_id, f"learned-{i}", members, creator=OTHER_HASH)
            is not None
        )
    # The learned cap is full: one more learned group is refused, and
    # the locally created group is still there.
    extra_members = [OTHER_HASH, "ff" * 16]
    extra_id = derive_group_id(OTHER_HASH, "extra", extra_members)
    assert (
        store.record(extra_id, "extra", extra_members, creator=OTHER_HASH) is None
    )
    assert store.get(created["id"]) is not None
    assert len(store) == MAX_LEARNED_GROUPS + 1
    # Deleting a learned group frees a slot for the next one.
    assert store.delete(
        derive_group_id(OTHER_HASH, "learned-0", [OTHER_HASH, f"{1:032x}"])
    ) is True
    assert (
        store.record(extra_id, "extra", extra_members, creator=OTHER_HASH)
        is not None
    )


def test_group_store_delete(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert store.delete(group["id"]) is True
    assert store.get(group["id"]) is None
    assert store.list_groups() == []
    assert store.delete(group["id"]) is False
    assert store.delete("00" * 16) is False


def test_group_store_update_members_adds_and_removes(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    created_at = group["created_at"]
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert grown["id"] == derive_group_id(
        OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH]
    )
    assert grown["id"] != group["id"]
    assert grown["members"] == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    assert grown["name"] == "weekend"
    assert grown["created_at"] == created_at
    assert grown["local"] is True
    assert store.get(group["id"]) is None
    assert store.get(grown["id"]) == grown
    assert len(store) == 1
    # The same roster again is a no-op: the same record comes back.
    assert (
        store.update_members(
            grown["id"],
            [THIRD_HASH, OWN_HASH, OTHER_HASH],
            created_by=OWN_HASH,
        )
        == grown
    )
    shrunk = store.update_members(
        grown["id"], [OWN_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert shrunk["id"] == derive_group_id(
        OWN_HASH, "weekend", [OWN_HASH, THIRD_HASH]
    )
    assert shrunk["members"] == [OWN_HASH, THIRD_HASH]
    assert len(store) == 1


def test_group_store_update_members_names_roster_predecessor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    # The successor names its predecessor, like a rename does: a
    # member learning the successor retires the old roster instead
    # of only deleting it (see #703).
    assert grown["renamed_from"] == [group["id"]]
    shrunk = store.update_members(
        grown["id"], [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert shrunk["id"] == group["id"]
    assert shrunk["renamed_from"] == [grown["id"]]


def test_group_store_successor_finds_live_and_roster_successor(tmp_path):
    # Issue #707: the sweep resolves a queued leg's group id to its
    # live successor before deciding whether the recipient is still a
    # member.  A live id is its own successor; a retired one resolves
    # through the rename lineage to the latest roster.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert store.successor(group["id"]) == group
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert store.successor(group["id"]) == grown
    assert store.successor(grown["id"]) == grown
    shrunk = store.update_members(
        grown["id"], [OWN_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert store.successor(group["id"]) == shrunk
    assert store.successor(grown["id"]) == shrunk
    assert store.successor(generate_group_id()) is None


def test_group_store_successor_falls_back_after_lineage_cap(tmp_path):
    # Forty roster changes push the first id off the 32-entry lineage,
    # but the retired record's name/creator/created-at — roster changes
    # keep all three — still finds the live successor.
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH]
    current = store.create("weekend", members, created_by=OWN_HASH)
    first_id = current["id"]
    for i in range(1, 41):
        # A different third member each time: forty distinct rosters,
        # so the lineage grows past its 32-entry cap.
        extra = f"{i:02x}" * 16
        current = store.update_members(
            current["id"],
            [OWN_HASH, OTHER_HASH, extra],
            created_by=OWN_HASH,
        )
    assert first_id not in current["renamed_from"]
    assert store.successor(first_id) == current


def test_group_store_successor_falls_back_after_rename_lineage_cap(tmp_path):
    # Forty renames push the first id off the 32-entry lineage and
    # change the name, but the family id — minted at creation and
    # carried into every successor — still finds it. (Qodo Warning on
    # PR #708: the name-based fallback could not resolve an id renamed
    # past the cap.)
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    current = store.create("place-0", members, created_by=OWN_HASH)
    first_id = current["id"]
    for i in range(1, 41):
        current = store.rename(current["id"], f"place-{i}", created_by=OWN_HASH)
    assert first_id not in current["renamed_from"]
    assert current["name"] == "place-40"
    assert store.successor(first_id) == current


def test_group_store_successor_walks_legacy_chain_past_lineage_cap(tmp_path):
    # Qodo Warning on PR #710: a group renamed more than 32 times
    # before family ids existed leaves no family id on its retired
    # records, so the family fallback cannot link them — but the
    # chain is still recoverable by walking renamed_from forward
    # through the retired records, one link at a time.
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    current = store.create("place-0", members, created_by=OWN_HASH)
    first_id = current["id"]
    for i in range(1, 41):
        current = store.rename(current["id"], f"place-{i}", created_by=OWN_HASH)
    assert first_id not in current["renamed_from"]
    # Strip every family id, as if the whole chain predated them,
    # then reload from disk.
    path = tmp_path / "groups.json"
    raw = json.loads(path.read_text())
    for entry in raw["groups"] + raw["retired_groups"]:
        entry.pop("family_id", None)
    path.write_text(json.dumps(raw))
    legacy = GroupStore(path)
    assert legacy._groups[current["id"]].get("family_id") is None
    found = legacy.successor(first_id)
    assert found is not None
    assert found["id"] == current["id"]
    assert found["name"] == "place-40"


def test_group_store_successor_fallback_ignores_same_timestamp_group(
    tmp_path, monkeypatch
):
    # Qodo Warning on PR #708: the successor fallback matched a live
    # group by creator and creation time, but two groups from one
    # creator can share a clock tick — so an unrelated group
    # encountered first could supply a roster that excludes a
    # still-current recipient, and the sweep would delete their leg.
    # The fallback now matches the family id instead, so the
    # same-timestamp group is ignored even after the original id has
    # left the rename lineage.
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    monkeypatch.setattr("tau.groups.time.time", lambda: 1000.0)
    current = store.create("place-0", members, created_by=OWN_HASH)
    first_id = current["id"]
    # Same creator, same creation timestamp, different name and
    # roster: the old fallback's exact match.
    other = store.create(
        "elsewhere", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert other["created_at"] == current["created_at"]
    assert other.get("family_id") != current.get("family_id")
    monkeypatch.undo()
    for i in range(1, 41):
        current = store.rename(current["id"], f"place-{i}", created_by=OWN_HASH)
    assert first_id not in current["renamed_from"]
    assert current["name"] == "place-40"
    assert store.successor(first_id) == current


def test_group_store_successor_ignores_foreign_lineage_claim(tmp_path):
    # Qodo Critical on PR #708: successor() accepted the first live
    # group naming the id in renamed_from without checking the
    # creator, so a member's unrelated group could claim the
    # predecessor and hijack the lookup. Only a same-creator
    # candidate counts: the foreign group is planted before the
    # genuine successor, so it is encountered first in the scan.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    foreign = store.record(
        derive_group_id(STRANGER_HASH, "other", [STRANGER_HASH, THIRD_HASH]),
        "other",
        [STRANGER_HASH, THIRD_HASH],
        creator=STRANGER_HASH,
        sender=STRANGER_HASH,
        renamed_from=[group["id"]],
    )
    assert foreign is not None
    assert foreign["renamed_from"] == [group["id"]]
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert store.successor(group["id"]) == grown


def test_group_store_lineage_for_resolves_predecessor_through_successor(tmp_path):
    # The display tally needs the lineage from either end: a poll
    # posted under a predecessor id must tally votes recorded under
    # the successor, so lineage_for finds the live successor first
    # and then the verified lineage.  An unknown id stands alone.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    renamed = store.rename(group["id"], "road trip", created_by=OWN_HASH)
    assert store.lineage_for(renamed["id"]) == [renamed["id"], group["id"]]
    assert store.lineage_for(group["id"]) == [renamed["id"], group["id"]]
    unknown = generate_group_id()
    assert store.lineage_for(unknown) == [unknown]


def test_group_store_lineage_for_ignores_foreign_lineage_claim(tmp_path):
    # The same creator check as successor(): a foreign group that
    # names this id in renamed_from must not lend its lineage to
    # the predecessor, or its votes would count toward this poll.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    foreign = store.record(
        derive_group_id(STRANGER_HASH, "other", [STRANGER_HASH, THIRD_HASH]),
        "other",
        [STRANGER_HASH, THIRD_HASH],
        creator=STRANGER_HASH,
        sender=STRANGER_HASH,
        renamed_from=[group["id"]],
    )
    assert foreign is not None
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert store.lineage_for(group["id"]) == [grown["id"], group["id"]]
    assert foreign["id"] not in store.lineage_for(group["id"])


def test_group_store_set_topic(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert group["topic"] == ""
    updated = store.set_topic(group["id"], "planning the meetup", created_by=OWN_HASH)
    assert updated["topic"] == "planning the meetup"
    assert updated["topic_sent_at"] is not None
    # Setting the same topic again is a no-op returning the record.
    assert store.set_topic(group["id"], "planning the meetup", created_by=OWN_HASH) == updated
    # Clearing, and the change survives a reload.
    cleared = store.set_topic(group["id"], "", created_by=OWN_HASH)
    assert cleared["topic"] == ""
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get(group["id"])["topic"] == ""
    # Only the creator can set it; a learned group is refused too.
    with pytest.raises(ValueError, match="only the creator"):
        store.set_topic(group["id"], "forged", created_by=OTHER_HASH)
    learned = store.record(
        derive_group_id(OTHER_HASH, "other", [OTHER_HASH, THIRD_HASH]),
        "other",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
    )
    assert learned is not None
    with pytest.raises(ValueError, match="only the creator"):
        store.set_topic(learned["id"], "forged", created_by=OTHER_HASH)
    with pytest.raises(ValueError, match="unknown group"):
        store.set_topic(generate_group_id(), "nope", created_by=OWN_HASH)
    with pytest.raises(ValueError, match="longer than"):
        store.set_topic(
            group["id"], "x" * (MAX_GROUP_TOPIC_LENGTH + 1), created_by=OWN_HASH
        )


def test_group_store_topic_survives_roster_change(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    with_topic = store.set_topic(
        group["id"], "planning the meetup", created_by=OWN_HASH
    )
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert grown["topic"] == "planning the meetup"
    assert grown["topic_sent_at"] == with_topic["topic_sent_at"]
    assert store.get(grown["id"])["topic"] == "planning the meetup"


def test_group_store_set_announcements_only(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert group["announcements_only"] is False
    updated = store.set_announcements_only(
        group["id"], True, created_by=OWN_HASH
    )
    assert updated["announcements_only"] is True
    assert updated["announcements_sent_at"] is not None
    # Setting the same value again is a no-op returning the record.
    assert (
        store.set_announcements_only(group["id"], True, created_by=OWN_HASH)
        == updated
    )
    # Lifting, and the change survives a reload.
    lifted = store.set_announcements_only(
        group["id"], False, created_by=OWN_HASH
    )
    assert lifted["announcements_only"] is False
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get(group["id"])["announcements_only"] is False
    # Only the creator can change it; a learned group is refused too.
    with pytest.raises(ValueError, match="only the creator"):
        store.set_announcements_only(
            group["id"], True, created_by=OTHER_HASH
        )
    with pytest.raises(ValueError, match="unknown group"):
        store.set_announcements_only(
            generate_group_id(), True, created_by=OWN_HASH
        )


def test_group_store_announcements_survives_roster_change_and_rename(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    with_setting = store.set_announcements_only(
        group["id"], True, created_by=OWN_HASH
    )
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert grown["announcements_only"] is True
    assert grown["announcements_sent_at"] == with_setting["announcements_sent_at"]
    # A rename is the same group continuing: it must not silently
    # re-open a group the creator restricted.
    renamed = store.rename(grown["id"], "weekend-plans", created_by=OWN_HASH)
    assert renamed["announcements_only"] is True
    assert renamed["announcements_sent_at"] == with_setting["announcements_sent_at"]
    assert store.get(renamed["id"])["announcements_only"] is True


def test_group_store_record_announcements_pinning(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    # First sighting from the creator carries the setting.
    pinned = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        announcements_only=True,
    )
    assert pinned is not None and pinned["announcements_only"] is True
    assert pinned["announcements_sent_at"] == 100.0
    # A member-carried message cannot set (or forge) the setting.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OTHER_HASH,
            sent_at=150.0,
            announcements_only=False,
        )["announcements_only"]
        is True
    )
    # A sender that predates the feature leaves the setting alone.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=200.0,
        )["announcements_only"]
        is True
    )
    # A newer creator message lifts it; a stale queued copy does not
    # re-impose it.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=300.0,
            announcements_only=False,
        )["announcements_only"]
        is False
    )
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=250.0,
            announcements_only=True,
        )["announcements_only"]
        is False
    )
    # A retried copy sent at 310 carries a setting made at 330: the
    # setting is judged by its own timestamp, not the message's.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=310.0,
            announcements_only=True,
            announcements_sent_at=330.0,
        )["announcements_only"]
        is True
    )
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=320.0,
            announcements_only=False,
            announcements_sent_at=315.0,
        )["announcements_only"]
        is True
    )


def test_group_store_record_without_announcements_reads_open(tmp_path):
    # Records written before the field existed, and records with a
    # non-boolean value, read as open — never as restricted.
    path = tmp_path / "groups.json"
    store = GroupStore(path)
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    raw = json.loads(path.read_text())
    raw["groups"][0].pop("announcements_only", None)
    raw["groups"][0].pop("announcements_sent_at", None)
    path.write_text(json.dumps(raw))
    assert GroupStore(path).get(group["id"])["announcements_only"] is False
    raw = json.loads(path.read_text())
    raw["groups"][0]["announcements_only"] = "yes"
    path.write_text(json.dumps(raw))
    assert GroupStore(path).get(group["id"])["announcements_only"] is False


def test_group_store_ban_removes_member_and_records_ban(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    banned = store.ban(group["id"], OTHER_HASH, created_by=OWN_HASH)
    # A roster change, so the successor group id applies.
    assert banned["id"] == derive_group_id(
        OWN_HASH, "weekend", [OWN_HASH, THIRD_HASH]
    )
    assert banned["id"] != group["id"]
    assert banned["members"] == [OWN_HASH, THIRD_HASH]
    assert banned["banned"] == [OTHER_HASH]
    assert banned["name"] == "weekend"
    assert store.get(group["id"]) is None
    assert store.get(banned["id"]) == banned
    assert len(store) == 1
    # The ban survives a reload.
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get(banned["id"])["banned"] == [OTHER_HASH]


def test_group_store_ban_non_member_records_ban_without_successor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    banned = store.ban(group["id"], STRANGER_HASH, created_by=OWN_HASH)
    # No roster change, so the id is untouched.
    assert banned["id"] == group["id"]
    assert banned["members"] == [OWN_HASH, OTHER_HASH]
    assert banned["banned"] == [STRANGER_HASH]
    # Banning again changes nothing.
    assert store.ban(group["id"], STRANGER_HASH, created_by=OWN_HASH) == banned


def test_group_store_ban_refuses_creator_bad_hash_and_non_creator(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    with pytest.raises(ValueError, match="cannot ban the creator"):
        store.ban(group["id"], OWN_HASH, created_by=OWN_HASH)
    with pytest.raises(ValueError, match="invalid peer hash"):
        store.ban(group["id"], "not-a-hash", created_by=OWN_HASH)
    with pytest.raises(ValueError, match="only the creator"):
        store.ban(group["id"], OTHER_HASH, created_by=OTHER_HASH)
    with pytest.raises(ValueError, match="unknown group"):
        store.ban(generate_group_id(), OTHER_HASH, created_by=OWN_HASH)


def test_group_store_ban_refuses_last_other_member(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    with pytest.raises(ValueError, match="last other member"):
        store.ban(group["id"], OTHER_HASH, created_by=OWN_HASH)
    # Banning a peer who is not a member still works: the roster does
    # not shrink, so the minimum is untouched.
    banned = store.ban(group["id"], STRANGER_HASH, created_by=OWN_HASH)
    assert banned["members"] == [OWN_HASH, OTHER_HASH]
    assert banned["banned"] == [STRANGER_HASH]


def test_group_store_banned_peer_cannot_be_readded(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    banned = store.ban(group["id"], OTHER_HASH, created_by=OWN_HASH)
    assert banned["members"] == [OWN_HASH, THIRD_HASH]
    with pytest.raises(ValueError, match="is banned"):
        store.update_members(
            banned["id"],
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            created_by=OWN_HASH,
        )
    # Unbanning restores the normal path, without re-adding the peer.
    unbanned = store.unban(banned["id"], OTHER_HASH, created_by=OWN_HASH)
    assert unbanned["banned"] == []
    assert unbanned["id"] == banned["id"]
    assert unbanned["members"] == [OWN_HASH, THIRD_HASH]
    restored = store.update_members(
        unbanned["id"],
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        created_by=OWN_HASH,
    )
    assert restored["members"] == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    # Unbanning a peer who is not banned is a no-op.
    assert (
        store.unban(restored["id"], STRANGER_HASH, created_by=OWN_HASH)
        == restored
    )
    with pytest.raises(ValueError, match="only the creator"):
        store.unban(restored["id"], OTHER_HASH, created_by=OTHER_HASH)


def test_group_store_ban_survives_roster_change_and_rename(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    banned = store.ban(group["id"], OTHER_HASH, created_by=OWN_HASH)
    grown = store.update_members(
        banned["id"],
        [OWN_HASH, THIRD_HASH, STRANGER_HASH],
        created_by=OWN_HASH,
    )
    assert grown["banned"] == [OTHER_HASH]
    renamed = store.rename(grown["id"], "getaway", created_by=OWN_HASH)
    assert renamed["banned"] == [OTHER_HASH]
    assert renamed["name"] == "getaway"


def test_group_store_banned_load_keeps_only_usable_hashes(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    store.ban(group["id"], STRANGER_HASH, created_by=OWN_HASH)
    # Hand-edit the stored record: a malformed entry, a duplicate, and
    # a banned hash that is also a member (stale or hand-edited).
    raw = json.loads((tmp_path / "groups.json").read_text())
    raw["groups"][0]["banned"] = [
        "not-hex",
        STRANGER_HASH,
        STRANGER_HASH,
        OTHER_HASH,
        42,
    ]
    (tmp_path / "groups.json").write_text(json.dumps(raw))
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get(group["id"])["banned"] == [STRANGER_HASH]


def test_group_store_record_topic_pinning(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    # First sighting from the creator carries the topic.
    pinned = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        topic="planning the meetup",
    )
    assert pinned is not None and pinned["topic"] == "planning the meetup"
    assert pinned["topic_sent_at"] == 100.0
    # A member-carried message cannot set (or forge) the topic.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OTHER_HASH,
            sent_at=150.0,
            topic="forged",
        )["topic"]
        == "planning the meetup"
    )
    # A sender that predates topics leaves the topic alone.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=200.0,
        )["topic"]
        == "planning the meetup"
    )
    # A newer creator message replaces it; a stale queued copy does not.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=300.0,
            topic="new plan",
        )["topic"]
        == "new plan"
    )
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=250.0,
            topic="planning the meetup",
        )["topic"]
        == "new plan"
    )
    # The creator clearing the topic sends "" with a newer sent_at.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=400.0,
            topic="",
        )["topic"]
        == ""
    )


def test_group_store_record_topic_judged_by_its_own_timestamp(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    pinned = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        topic="first plan",
    )
    assert pinned is not None and pinned["topic_sent_at"] == 100.0
    # A retried copy sent at 110 carries a topic set at 130: the topic
    # is newer than the pinned one even though the message is older.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=110.0,
            topic="new plan",
            topic_sent_at=130.0,
        )["topic"]
        == "new plan"
    )
    # The reverse: a message sent at 150 carrying a topic set at 100 is
    # stale, even though the message itself is the newest seen.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=150.0,
            topic="first plan",
            topic_sent_at=100.0,
        )["topic"]
        == "new plan"
    )


def _topic_successor_setup(tmp_path):
    """A store holding a predecessor group with a topic set at 200.

    The successor shares the name but drops a member, so its id differs
    and the creator's message supersedes the predecessor by name.
    """
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    old_id = derive_group_id(OWN_HASH, "weekend", members)
    pinned = store.record(
        old_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        topic="old plan",
        topic_sent_at=200.0,
    )
    assert pinned is not None and pinned["topic"] == "old plan"
    new_members = [OWN_HASH, OTHER_HASH]
    new_id = derive_group_id(OWN_HASH, "weekend", new_members)
    return store, members, new_members, old_id, new_id


def test_group_store_record_successor_adopts_missing_topic(tmp_path):
    store, members, new_members, old_id, new_id = _topic_successor_setup(
        tmp_path
    )
    # The successor's message omits the topic: the predecessor's newer
    # one survives the replacement.
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=150.0,
    )
    assert successor is not None
    assert successor["topic"] == "old plan"
    assert successor["topic_sent_at"] == 200.0
    assert store.get(old_id) is None


def test_group_store_record_successor_keeps_newer_predecessor_topic(tmp_path):
    store, members, new_members, old_id, new_id = _topic_successor_setup(
        tmp_path
    )
    # The successor carries an older topic: the predecessor's newer one
    # wins, even though the successor's roster is the live one.
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=150.0,
        topic="older plan",
        topic_sent_at=100.0,
    )
    assert successor is not None
    assert successor["topic"] == "old plan"
    assert successor["topic_sent_at"] == 200.0
    assert store.get(old_id) is None


def test_group_store_record_successor_keeps_its_newer_topic(tmp_path):
    store, members, new_members, old_id, new_id = _topic_successor_setup(
        tmp_path
    )
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=150.0,
        topic="new plan",
        topic_sent_at=300.0,
    )
    assert successor is not None
    assert successor["topic"] == "new plan"
    assert successor["topic_sent_at"] == 300.0
    assert store.get(old_id) is None
    # And a clear with a newer stamp still clears it.
    cleared = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=160.0,
        topic="",
        topic_sent_at=300.0,
    )
    assert cleared is not None and cleared["topic"] == ""


def test_group_store_record_existing_successor_keeps_predecessor_topic(
    tmp_path,
):
    store, members, new_members, old_id, new_id = _topic_successor_setup(
        tmp_path
    )
    # A member message pins the successor first; members cannot set a
    # topic, so it starts empty.
    member_pinned = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OTHER_HASH,
        sent_at=120.0,
    )
    assert member_pinned is not None and member_pinned["topic"] == ""
    # The creator's message carries an older topic: the predecessor's
    # newer one must win, and the predecessor is retired.
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=150.0,
        topic="older plan",
        topic_sent_at=100.0,
    )
    assert successor is not None
    assert successor["topic"] == "old plan"
    assert successor["topic_sent_at"] == 200.0
    assert store.get(old_id) is None


def test_group_store_record_existing_successor_adopts_missing_topic(tmp_path):
    store, members, new_members, old_id, new_id = _topic_successor_setup(
        tmp_path
    )
    member_pinned = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OTHER_HASH,
        sent_at=120.0,
    )
    assert member_pinned is not None and member_pinned["topic"] == ""
    # The creator's message omits the topic entirely: the predecessor's
    # newer one must still survive the replacement.
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=150.0,
    )
    assert successor is not None
    assert successor["topic"] == "old plan"
    assert successor["topic_sent_at"] == 200.0
    assert store.get(old_id) is None


def test_group_store_record_same_topic_skips_write(tmp_path):
    path = tmp_path / "groups.json"
    store = GroupStore(path)
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    pinned = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        topic="planning the meetup",
    )
    assert pinned is not None
    # The identical creator message changes neither the text nor the
    # stamp, so the groups file must not be rewritten at all.
    calls = []
    original_save = store._save

    def counting_save():
        calls.append(1)
        return original_save()

    store._save = counting_save
    again = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=100.0,
        topic="planning the meetup",
    )
    assert again is not None and again["topic"] == "planning the meetup"
    assert calls == []


def test_group_store_record_ignores_huge_timestamps(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "weekend", members)
    huge = 10**400
    pinned = store.record(
        group_id,
        "weekend",
        members,
        creator=OWN_HASH,
        sender=OWN_HASH,
        sent_at=huge,
        topic="planning the meetup",
        topic_sent_at=huge,
    )
    assert pinned is not None
    assert pinned["topic"] == "planning the meetup"
    assert pinned["topic_sent_at"] is None
    assert pinned.get("roster_sent_at") is None
    # The store still works afterwards.
    assert (
        store.record(
            group_id,
            "weekend",
            members,
            creator=OWN_HASH,
            sender=OWN_HASH,
            sent_at=100.0,
            topic="new plan",
        )["topic"]
        == "new plan"
    )


def test_group_message_huge_topic_timestamp_is_dropped():
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    raw = json.dumps(
        {
            "type": "group_message",
            "v": PROTOCOL_VERSION,
            "text": "hello",
            "sent_at": 100.0,
            "client": "tau/0",
            "group": derive_group_id(OWN_HASH, "weekend", members),
            "group_name": "weekend",
            "creator": OWN_HASH,
            "members": members,
            "id": "huge-topic-1",
            "group_topic": "planning the meetup",
            "group_topic_sent_at": 10**400,
        }
    ).encode()
    parsed = parse_group_message(raw)
    assert parsed["group_topic"] == "planning the meetup"
    assert parsed["group_topic_sent_at"] is None


def test_validated_sealed_message_ignores_huge_timestamps():
    from tau.mailbox import _validated_sealed_message

    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    payload = {
        "id": "sealed-huge-1",
        "text": "hello",
        "from": OWN_HASH,
        "from_name": "alice",
        "sent_at": 10**400,
        "group": {
            "id": derive_group_id(OWN_HASH, "weekend", members),
            "name": "weekend",
            "creator": OWN_HASH,
            "members": members,
            "topic": "planning the meetup",
            "topic_sent_at": 10**400,
        },
    }
    result = _validated_sealed_message(payload)
    assert result["sent_at"] is None
    assert result["group"]["topic"] == "planning the meetup"
    assert "topic_sent_at" not in result["group"]


def test_group_store_retired_roster_cannot_be_repinned(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    # A removed peer replaying the old roster must not re-pin the old id.
    assert (
        store.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is None
    )
    assert store.get(group["id"]) is None
    # Survives a restart.
    reloaded = GroupStore(tmp_path / "groups.json")
    assert (
        reloaded.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is None
    )


def test_group_store_leave_removes_and_refuses_repin(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert group is not None
    assert store.leave(group["id"]) == [group["id"]]
    assert store.get(group["id"]) is None
    assert store.list_groups() == []
    # A later message for the left group must not re-pin it — unlike
    # delete, whose removal the next message undoes.
    assert (
        store.record(
            group["id"],
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is None
    )
    assert store.get(group["id"]) is None
    # Survives a restart.
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.is_left(group["id"]) is True
    assert (
        reloaded.record(
            group["id"],
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is None
    )
    left = reloaded.left_groups()
    assert [entry["id"] for entry in left] == [group["id"]]
    assert isinstance(left[0]["left_at"], float)


def test_group_store_transaction_uses_msvcrt_when_fcntl_missing(
    tmp_path, monkeypatch
):
    """Without fcntl (Windows) the store still takes a cross-process lock.

    Regression test for the CodeRabbit Major on PR #265: with only the
    per-instance lock, a serving process's ``record()`` could save
    after a concurrent CLI ``leave()`` and drop the left marker, so
    the next message re-pinned the group.
    """
    import tau.groups as groups_mod

    calls = []

    class FakeMsvcrt:
        LK_LOCK = 1
        LK_UNLCK = 0

        @staticmethod
        def locking(fd, mode, nbytes):
            calls.append(mode)

    monkeypatch.setattr(groups_mod, "fcntl", None)
    monkeypatch.setattr(groups_mod, "msvcrt", FakeMsvcrt)
    store = GroupStore(tmp_path / "groups.json")
    group = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert group is not None
    assert calls == [FakeMsvcrt.LK_LOCK, FakeMsvcrt.LK_UNLCK]
    assert (tmp_path / "groups.json.lock").exists()


def test_group_store_leave_marker_survives_concurrent_record(
    tmp_path, monkeypatch
):
    """A record() racing a leave() cannot drop the left marker.

    Two stores on one path stand in for the serving process and the
    CLI.  With fcntl missing, a fake msvcrt backed by a real lock
    serialises the transactions; every interleaving must end with
    the group left and unpinnable.
    """
    import tau.groups as groups_mod

    gate = threading.Lock()

    class FakeMsvcrt:
        LK_LOCK = 1
        LK_UNLCK = 0

        @staticmethod
        def locking(fd, mode, nbytes):
            if mode == FakeMsvcrt.LK_LOCK:
                gate.acquire()
            else:
                gate.release()

    monkeypatch.setattr(groups_mod, "fcntl", None)
    monkeypatch.setattr(groups_mod, "msvcrt", FakeMsvcrt)
    group_id = derive_group_id(
        OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]
    )
    server = GroupStore(tmp_path / "groups.json")
    cli_store = GroupStore(tmp_path / "groups.json")
    assert (
        server.record(
            group_id,
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is not None
    )

    def hammer_record():
        for _ in range(25):
            server.record(
                group_id,
                "theirs",
                [OWN_HASH, OTHER_HASH, THIRD_HASH],
                creator=OTHER_HASH,
            )

    def hammer_leave():
        for _ in range(25):
            cli_store.leave(group_id)

    first = threading.Thread(target=hammer_record)
    second = threading.Thread(target=hammer_leave)
    first.start()
    second.start()
    first.join(timeout=30)
    second.join(timeout=30)
    assert not first.is_alive() and not second.is_alive()
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get(group_id) is None
    assert reloaded.is_left(group_id) is True
    assert (
        reloaded.record(
            group_id,
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is None
    )


def test_group_store_leave_unknown_and_rejoin_never_left(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    assert store.leave("00" * 16) == []
    assert store.rejoin("00" * 16) is False
    assert store.is_left("00" * 16) is False
    assert store.left_groups() == []
    # Leaving twice reports nothing left to do, but stays left.
    group = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert store.leave(group["id"]) == [group["id"]]
    assert store.leave(group["id"]) == []
    assert store.is_left(group["id"]) is True


def test_group_store_rejoin_allows_repin(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert store.leave(group["id"]) == [group["id"]]
    assert store.rejoin(group["id"]) is True
    assert store.is_left(group["id"]) is False
    assert store.left_groups() == []
    assert store.rejoin(group["id"]) is False
    # The next message pins the group again.
    assert (
        store.record(
            group["id"],
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is not None
    )
    assert store.get(group["id"]) is not None
    # A re-invite under a changed roster is a new id and pins without
    # a rejoin, even while the old id stays left.
    assert store.leave(group["id"]) == [group["id"]]
    grown_id = derive_group_id(
        OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16]
    )
    assert (
        store.record(
            grown_id,
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16],
            creator=OTHER_HASH,
        )
        is not None
    )
    assert store.is_left(group["id"]) is True


def test_group_store_leave_also_leaves_pinned_successor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    first = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    # A successor roster carried by another member pins alongside the
    # predecessor instead of replacing it.
    grown_id = derive_group_id(
        OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16]
    )
    second = store.record(
        grown_id,
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    assert second is not None
    assert len(store.list_groups()) == 2
    # Leaving by name leaves both versions of the same group: the
    # successor would otherwise keep receiving.
    assert sorted(store.leave(first["id"])) == sorted([first["id"], grown_id])
    assert store.list_groups() == []
    assert store.is_left(first["id"]) is True
    assert store.is_left(grown_id) is True
    assert (
        store.record(
            first["id"],
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is None
    )
    assert (
        store.record(
            grown_id,
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16],
            creator=OTHER_HASH,
        )
        is None
    )
    # A genuinely new roster arriving after the leave is a new id and
    # pins normally.
    newer_id = derive_group_id(
        OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, "34" * 16]
    )
    assert (
        store.record(
            newer_id,
            "theirs",
            [OWN_HASH, OTHER_HASH, "34" * 16],
            creator=OTHER_HASH,
        )
        is not None
    )


def test_group_store_find_resolves_32_char_name(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("n" * 32, [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    # A 32-character name resolves even though it is id-length.
    assert store.find("n" * 32)["id"] == group["id"]
    # An actual id still wins over a name that spells the same id.
    other = store.create("other", [OWN_HASH, THIRD_HASH], created_by=OWN_HASH)
    named = store.create(other["id"], [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert store.find(other["id"])["id"] == other["id"]
    assert named["id"] != other["id"]


def test_group_store_left_list_is_capped(tmp_path):
    from tau.groups import MAX_LEFT_GROUPS

    store = GroupStore(tmp_path / "groups.json")
    left_ids = []
    for i in range(MAX_LEFT_GROUPS + 5):
        group = store.record(
            derive_group_id(
                OTHER_HASH, f"g{i}", [OWN_HASH, OTHER_HASH, THIRD_HASH]
            ),
            f"g{i}",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        assert store.leave(group["id"]) == [group["id"]]
        left_ids.append(group["id"])
    raw = json.loads((tmp_path / "groups.json").read_text())
    assert len(raw["left"]) == MAX_LEFT_GROUPS
    assert left_ids[0] not in [entry["id"] for entry in raw["left"]]
    assert left_ids[-1] in [entry["id"] for entry in raw["left"]]


def test_group_store_update_members_refusals(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    learned = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert learned is not None
    with pytest.raises(ValueError, match="unknown group"):
        store.update_members(
            "00" * 16, [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
        )
    with pytest.raises(ValueError, match="only the creator"):
        store.update_members(
            learned["id"],
            [OTHER_HASH, THIRD_HASH, OWN_HASH],
            created_by=OWN_HASH,
        )
    with pytest.raises(ValueError, match="only the creator"):
        store.update_members(
            group["id"],
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            created_by=OTHER_HASH,
        )
    with pytest.raises(ValueError, match="at least 2 members"):
        store.update_members(group["id"], [OWN_HASH], created_by=OWN_HASH)
    with pytest.raises(ValueError, match="creator must be a member"):
        store.update_members(
            group["id"], [OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
        )
    # Refusals leave the store untouched.
    assert store.get(group["id"]) == group
    assert len(store) == 2


def test_group_store_update_members_ignores_local_cap(tmp_path):
    from tau.groups import MAX_GROUPS

    store = GroupStore(tmp_path / "groups.json")
    first = store.create("g0", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    for i in range(1, MAX_GROUPS):
        store.create(f"g{i}", [OWN_HASH, f"{i + 1:032x}"], created_by=OWN_HASH)
    assert len(store) == MAX_GROUPS
    # The swap is net-zero, so a full local cap must not block it.
    grown = store.update_members(
        first["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert grown["members"] == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    assert len(store) == MAX_GROUPS


def test_group_store_record_stale_creator_message_does_not_replace_successor(
    tmp_path,
):
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    assert (
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=100.0,
        )
        is not None
    )
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    assert (
        store.record(
            new_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH, OWN_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=200.0,
        )
        is not None
    )
    assert store.get(old_id) is None
    # A queued creator message carrying the old roster, sent before the
    # successor was sent and delivered late, pins alongside instead of
    # replacing the successor: the message is still accepted, but sends
    # by name keep resolving to the current roster.
    assert (
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=150.0,
        )
        is not None
    )
    assert store.get(new_id) is not None
    assert store.get(old_id) is not None
    assert store.find("weekend")["id"] == new_id
    assert len(store) == 2


def test_group_store_stale_creator_log_shows_name_not_id(tmp_path, caplog):
    """The stale-creator log line never carries a group id.

    A secret group's id is its opaque token, so the log carries the
    human-readable name instead — not the id, and not even a prefix
    of it, which CodeQL still flags as clear-text logging of the
    secret.
    """
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
    )
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    store.record(
        new_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH, OWN_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
    )
    with caplog.at_level(logging.INFO, logger="tau.groups"):
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=150.0,
        )
    stale = [
        record
        for record in caplog.records
        if "Stale creator message" in record.getMessage()
    ]
    assert len(stale) == 1
    assert "weekend" in stale[0].getMessage()
    assert old_id not in stale[0].getMessage()
    assert old_id[:8] not in stale[0].getMessage()


def test_group_store_record_creator_restore_replaces_successor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
    )
    store.record(
        new_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH, OWN_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
    )
    # The creator restores the old roster after the change and sends a
    # message with it: its sent_at is newer than the successor's, so it
    # is an intentional restore, not a stale copy, and it replaces.
    assert (
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=300.0,
        )
        is not None
    )
    assert store.get(new_id) is None
    assert store.get(old_id) is not None
    assert store.find("weekend")["id"] == old_id
    assert len(store) == 1


def test_group_store_record_out_of_order_successor_does_not_replace_restore(
    tmp_path,
):
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    # The restore (sent at 300) arrives before the successor's teaching
    # message (sent at 200): the successor is the stale one here, so it
    # pins alongside and the restore keeps resolving by name.
    store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=300.0,
    )
    assert (
        store.record(
            new_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH, OWN_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=200.0,
        )
        is not None
    )
    assert store.get(old_id) is not None
    assert store.get(new_id) is not None
    assert store.find("weekend")["id"] == old_id


def test_group_store_record_successor_retires_predecessor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    old = store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    assert old is not None
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    new = store.record(
        new_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH, OWN_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
    )
    assert new is not None
    assert new["id"] == new_id
    # Name lookup points at the current roster, not the old one.
    assert store.find("weekend")["id"] == new_id
    assert store.get(old_id) is None
    assert len(store) == 1
    # The predecessor was only deleted, not retired: the latest
    # creator-authorized roster wins, so its messages pin it again.
    assert (
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
        )
        is not None
    )
    repinned = store.get(old_id)
    assert repinned is not None
    assert repinned["members"] == [OTHER_HASH, THIRD_HASH]
    assert store.get(new_id) is None
    assert len(store) == 1


def test_group_store_record_successor_from_member_does_not_replace(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    assert (
        store.record(
            old_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
            sender=THIRD_HASH,
        )
        is not None
    )
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    # A member other than the creator carries the successor roster: it
    # is pinned (the message is still accepted), but the predecessor
    # stays — the creator field is only a claim, so any member could
    # otherwise forge a successor and hijack sends by group name.
    new = store.record(
        new_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH, OWN_HASH],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    assert new is not None
    assert new["id"] == new_id
    assert store.get(old_id) is not None
    assert len(store) == 2
    # Name lookup keeps resolving to the roster known longest, so a
    # member-carried successor neither hijacks sends by name nor
    # blocks them until the creator sends it themself.
    assert store.find("weekend")["id"] == old_id
    # The creator themself sending the same roster does replace it.
    assert (
        store.record(
            new_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH, OWN_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
        )
        is not None
    )
    assert store.get(old_id) is None
    assert store.find("weekend")["id"] == new_id
    assert len(store) == 1


def test_group_store_find_prefers_local_group(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    mine = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    learned_id = derive_group_id(OWN_HASH, "weekend", [OWN_HASH, THIRD_HASH])
    assert (
        store.record(
            learned_id, "weekend", [OWN_HASH, THIRD_HASH], creator=OWN_HASH
        )
        is not None
    )
    # A locally created group is authoritative for its name, even when
    # a learned group of the same name is pinned alongside it.
    assert store.find("weekend")["id"] == mine["id"]


def test_group_store_find_prefers_earliest_roster_after_reload(tmp_path):
    path = tmp_path / "groups.json"
    store = GroupStore(path)
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    store.record(
        new_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH, OWN_HASH],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    assert store.find("weekend")["id"] == old_id
    reloaded = GroupStore(path)
    assert len(reloaded) == 2
    assert reloaded.find("weekend")["id"] == old_id


def test_group_store_find_still_ambiguous_across_creators(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    first_id = derive_group_id(OTHER_HASH, "same", [OTHER_HASH, THIRD_HASH])
    second_id = derive_group_id(STRANGER_HASH, "same", [STRANGER_HASH, THIRD_HASH])
    store.record(
        first_id, "same", [OTHER_HASH, THIRD_HASH], creator=OTHER_HASH
    )
    store.record(
        second_id, "same", [STRANGER_HASH, THIRD_HASH], creator=STRANGER_HASH
    )
    with pytest.raises(ValueError, match="2 groups are named"):
        store.find("same")


def test_group_store_record_never_replaces_local_group(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    mine = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    learned_id = derive_group_id(OWN_HASH, "weekend", [OWN_HASH, THIRD_HASH])
    learned = store.record(
        learned_id, "weekend", [OWN_HASH, THIRD_HASH], creator=OWN_HASH
    )
    assert learned is not None
    assert store.get(mine["id"]) == mine
    assert len(store) == 2


def test_group_store_retirement_lifts_when_roster_returns(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    # The old roster is retired while the successor is live.
    assert (
        store.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is None
    )
    restored = store.update_members(
        grown["id"], [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert restored["id"] == group["id"]
    # The group is live again, so delete it and re-pin it from a message.
    assert store.delete(restored["id"]) is True
    assert (
        store.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is not None
    )


def test_group_store_retired_group_record_is_retained(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert grown["id"] != group["id"]
    # The old id is retired, but its roster is retained for retracts
    # of messages sent under it — and survives a reload.
    assert store.get(group["id"]) is None
    retained = store.get_retired(group["id"])
    assert retained is not None
    assert retained["members"] == [OWN_HASH, OTHER_HASH]
    assert retained["name"] == "weekend"
    raw = json.loads((tmp_path / "groups.json").read_text())
    assert [entry["id"] for entry in raw["retired_groups"]] == [group["id"]]
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get_retired(group["id"]) == retained
    # The retained record is a copy: mutating it must not corrupt the store.
    retained["members"].append(THIRD_HASH)
    assert store.get_retired(group["id"])["members"] == [OWN_HASH, OTHER_HASH]


def test_group_store_retired_record_carries_retired_at(tmp_path):
    """#855: retiring stamps the record with this node's retirement
    time, and the stamp survives a reload.  A record written before
    the stamp existed loads with retired_at None, so a late poll for
    it fails closed instead of trusting a missing stamp."""
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert store.get(group["id"])["retired_at"] is None
    before = time.time()
    store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    after = time.time()
    retained = store.get_retired(group["id"])
    assert retained is not None
    assert before <= retained["retired_at"] <= after
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get_retired(group["id"]) == retained
    raw = json.loads((tmp_path / "groups.json").read_text())
    del raw["retired_groups"][0]["retired_at"]
    (tmp_path / "groups.json").write_text(json.dumps(raw))
    legacy = GroupStore(tmp_path / "groups.json")
    assert legacy.get_retired(group["id"])["retired_at"] is None


def test_pinned_group_falls_back_to_retained_record(tmp_path):
    from tau.groups import pinned_group

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert pinned_group(store, group["id"]) == group
    store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    # Retired, but still pinned for authorization: the retained
    # roster is the one messages sent under the id were sent to.
    retained = pinned_group(store, group["id"])
    assert retained is not None
    assert retained["id"] == group["id"]
    assert retained["members"] == [OWN_HASH, OTHER_HASH]
    # Nothing pinned at all stays nothing.
    assert pinned_group(store, "00" * 16) is None


def test_group_store_retired_record_drops_when_roster_returns(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    grown = store.update_members(
        group["id"], [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    assert store.get_retired(group["id"]) is not None
    restored = store.update_members(
        grown["id"], [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert restored["id"] == group["id"]
    # Live again: no retained record lingers for the id — but the
    # intermediate roster is now the retired one, so its record is kept.
    assert store.get_retired(group["id"]) is None
    raw = json.loads((tmp_path / "groups.json").read_text())
    assert [entry["id"] for entry in raw["retired_groups"]] == [grown["id"]]
    reloaded = GroupStore(tmp_path / "groups.json")
    assert reloaded.get_retired(group["id"]) is None
    assert reloaded.get_retired(grown["id"]) is not None


def test_group_store_retired_records_are_capped(tmp_path):
    from tau.groups import MAX_RETIRED_GROUPS

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    retired_ids = []
    current = group
    for i in range(MAX_RETIRED_GROUPS + 5):
        member = f"{i + 1:032x}"
        nxt = store.update_members(
            current["id"], [OWN_HASH, member], created_by=OWN_HASH
        )
        retired_ids.append(current["id"])
        current = nxt
    raw = json.loads((tmp_path / "groups.json").read_text())
    assert len(raw["retired_groups"]) == MAX_RETIRED_GROUPS
    assert retired_ids[0] not in [
        entry["id"] for entry in raw["retired_groups"]
    ]
    assert retired_ids[-1] in [
        entry["id"] for entry in raw["retired_groups"]
    ]
    # The oldest forgotten retirement carries no record either.
    assert store.get_retired(retired_ids[0]) is None
    assert store.get_retired(retired_ids[-1]) is not None


def _learned_group_ids(tmp_path):
    """A member-side store holding a group learned from its creator."""
    store = GroupStore(tmp_path / "groups.json")
    members = [OTHER_HASH, OWN_HASH, THIRD_HASH]
    old_id = derive_group_id(OTHER_HASH, "weekend", members)
    old = store.record(
        old_id, "weekend", members, creator=OTHER_HASH, sender=THIRD_HASH
    )
    assert old is not None
    new_id = derive_group_id(OTHER_HASH, "road trip", members)
    return store, members, old_id, new_id


def test_group_store_record_retires_rename_predecessors(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    # A creator-authorized message under the new name retires the old one.
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert successor["renamed_from"] == [old_id]
    assert store.get(old_id) is None
    assert store.find("road trip") == successor
    with pytest.raises(ValueError, match="unknown group"):
        store.find("weekend")
    # A queued copy of an old message cannot re-pin the retired id.
    assert (
        store.record(
            old_id, "weekend", members, creator=OTHER_HASH, sender=OTHER_HASH
        )
        is None
    )


def test_group_store_record_retires_roster_predecessor(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    old_id = derive_group_id(OTHER_HASH, "weekend", members)
    store.record(
        old_id,
        "weekend",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
    )
    # A creator-authorized roster successor naming its predecessor
    # retires the old roster: the announcement a member receives
    # for the successor is what makes a removal stick (see #703).
    new_members = [OWN_HASH, OTHER_HASH]
    new_id = derive_group_id(OTHER_HASH, "weekend", new_members)
    successor = store.record(
        new_id,
        "weekend",
        new_members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert store.get(old_id) is None
    assert store.get_retired(old_id) is not None
    # A removed member cannot restore the old roster by replaying
    # a message under the old id.
    assert (
        store.record(
            old_id,
            "weekend",
            members,
            creator=OTHER_HASH,
            sender=THIRD_HASH,
            sent_at=300.0,
        )
        is None
    )


def test_group_store_record_keeps_predecessor_without_creator(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    # A member-carried successor pins alongside: the lineage is only a
    # claim until the creator themself sends under the new name.
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=THIRD_HASH,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert store.get(old_id) is not None
    assert len(store) == 2
    # The creator's own message then retires the predecessor, and the
    # already-pinned successor adopts the lineage.
    again = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[old_id],
    )
    assert again is not None
    assert again["renamed_from"] == [old_id]
    assert store.get(old_id) is None


def test_group_store_record_drops_member_carried_lineage(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    # A member-carried successor pins alongside, but its lineage is
    # only a claim: it must not be stored, or this node's later sends
    # would retransmit it under the creator's identity and other
    # members would retire the named group.
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=THIRD_HASH,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert successor["renamed_from"] == []
    assert store.get(new_id)["renamed_from"] == []
    assert store.get(old_id) is not None
    # The creator's own message still adopts the authoritative lineage.
    again = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[old_id],
    )
    assert again is not None
    assert again["renamed_from"] == [old_id]
    assert store.get(old_id) is None


def test_group_store_rename_caps_lineage(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    members = [OTHER_HASH, OWN_HASH, THIRD_HASH]
    current = store.create("place-0", members, created_by=OTHER_HASH)
    assert current["renamed_from"] == []
    for i in range(1, 41):
        current = store.rename(current["id"], f"place-{i}", created_by=OTHER_HASH)
    assert len(current["renamed_from"]) == MAX_RENAME_LINEAGE
    # Newest first: the most recent predecessor is place-39's id, and
    # the oldest retained one is place-8's (40 renames, 32 kept).
    assert current["renamed_from"][0] == derive_group_id(
        OTHER_HASH, "place-39", members
    )
    assert current["renamed_from"][-1] == derive_group_id(
        OTHER_HASH, "place-8", members
    )
    # A short message to the much-renamed group still fits the wire budget.
    encode_group_message(
        "hi",
        group_id=current["id"],
        group_name=current["name"],
        creator=OTHER_HASH,
        members=members,
        renamed_from=current["renamed_from"],
    )


def test_group_store_record_caps_creator_lineage(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    lineage = [
        derive_group_id(OTHER_HASH, f"old-{i}", members) for i in range(40)
    ]
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=lineage,
    )
    assert successor is not None
    assert successor["renamed_from"] == lineage[:MAX_RENAME_LINEAGE]
    # A later creator message merges more lineage; the total stays capped.
    extra = [
        derive_group_id(OTHER_HASH, f"new-{i}", members) for i in range(5)
    ]
    again = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
        renamed_from=extra,
    )
    assert again is not None
    assert len(again["renamed_from"]) == MAX_RENAME_LINEAGE
    assert again["renamed_from"][:5] == extra


def test_group_store_record_stale_predecessor_not_retired(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    # The predecessor was pinned by a creator message sent after the
    # successor message: the successor copy is stale and must not
    # retire it.
    store.record(
        old_id,
        "weekend",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
    )
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert store.get(old_id) is not None


def test_group_store_record_creator_restore_of_retired_id(tmp_path):
    store, members, old_id, new_id = _learned_group_ids(tmp_path)
    # The creator renames: the member retires the predecessor.
    successor = store.record(
        new_id,
        "road trip",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[old_id],
    )
    assert successor is not None
    assert store.get(old_id) is None
    # A queued copy of an old message (no lineage) cannot restore it.
    assert (
        store.record(
            old_id,
            "weekend",
            members,
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=50.0,
        )
        is None
    )
    # The creator renames back: the restore message carries the lineage
    # naming the successor, sent after the successor was pinned.
    restored = store.record(
        old_id,
        "weekend",
        members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=200.0,
        renamed_from=[new_id],
    )
    assert restored is not None
    assert restored["renamed_from"] == [new_id]
    assert store.get(new_id) is None
    assert store.find("weekend") == restored
    # A stale copy of the successor message (sent before the restore)
    # cannot flip it back.
    assert (
        store.record(
            new_id,
            "road trip",
            members,
            creator=OTHER_HASH,
            sender=OTHER_HASH,
            sent_at=100.0,
            renamed_from=[old_id],
        )
        is None
    )
    assert store.get(new_id) is None


def test_group_store_record_dedupes_superseded_predecessor(tmp_path):
    members = [OTHER_HASH, OWN_HASH, THIRD_HASH]
    store = GroupStore(tmp_path / "groups.json")
    mid_id = derive_group_id(OTHER_HASH, "road trip", members)
    # The member learned the renamed group B ("road trip", roster R1).
    mid = store.record(
        mid_id, "road trip", members, creator=OTHER_HASH, sender=THIRD_HASH
    )
    assert mid is not None
    # The creator then changed the roster: C ("road trip", R2) carries
    # the lineage naming B, which also shares C's name — B is both a
    # same-name supersede and a lineage predecessor, and must be
    # replaced exactly once.
    new_members = [OTHER_HASH, OWN_HASH, STRANGER_HASH]
    new_id = derive_group_id(OTHER_HASH, "road trip", new_members)
    successor = store.record(
        new_id,
        "road trip",
        new_members,
        creator=OTHER_HASH,
        sender=OTHER_HASH,
        sent_at=100.0,
        renamed_from=[mid_id],
    )
    assert successor is not None
    assert store.get(mid_id) is None
    assert store.get(new_id) == successor
    assert len(store) == 1
    # B was retired as a predecessor, not just superseded: replay refused.
    assert (
        store.record(
            mid_id,
            "road trip",
            members,
            creator=OTHER_HASH,
            sender=OTHER_HASH,
        )
        is None
    )


def test_group_store_retired_list_is_capped(tmp_path):
    from tau.groups import MAX_RETIRED_GROUPS

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    retired_ids = []
    current = group
    for i in range(MAX_RETIRED_GROUPS + 5):
        member = f"{i + 1:032x}"
        nxt = store.update_members(
            current["id"], [OWN_HASH, member], created_by=OWN_HASH
        )
        retired_ids.append(current["id"])
        current = nxt
    raw = json.loads((tmp_path / "groups.json").read_text())
    assert len(raw["retired"]) == MAX_RETIRED_GROUPS
    assert retired_ids[0] not in raw["retired"]
    assert retired_ids[-1] in raw["retired"]


def test_group_store_update_members_save_failure_rolls_back(
    tmp_path, monkeypatch
):
    import tau.groups as groups_module

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(groups_module, "atomic_write_json", _boom)
    with pytest.raises(OSError, match="disk full"):
        store.update_members(
            group["id"],
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            created_by=OWN_HASH,
        )
    # Neither the old record lost nor the successor kept.
    assert store.get(group["id"]) == group
    assert len(store) == 1
    reloaded = GroupStore(tmp_path / "groups.json")
    assert [item["id"] for item in reloaded.list_groups()] == [group["id"]]


def test_group_store_rename(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    created_at = group["created_at"]
    renamed = store.rename(group["id"], "  road trip ", created_by=OWN_HASH)
    assert renamed["id"] == derive_group_id(
        OWN_HASH, "road trip", [OWN_HASH, OTHER_HASH]
    )
    assert renamed["id"] != group["id"]
    assert renamed["name"] == "road trip"
    assert renamed["members"] == [OWN_HASH, OTHER_HASH]
    assert renamed["created_at"] == created_at
    assert renamed["local"] is True
    # The successor remembers the predecessor, newest first.
    assert renamed["renamed_from"] == [group["id"]]
    assert store.get(group["id"]) is None
    assert store.get(renamed["id"]) == renamed
    assert len(store) == 1
    with pytest.raises(ValueError, match="unknown group"):
        store.find("weekend")
    assert store.find("road trip") == renamed
    # Renaming to the current name is a no-op: the same record comes back.
    assert store.rename(renamed["id"], "road trip", created_by=OWN_HASH) == renamed
    # A blank name sanitizes to "group", exactly as at creation, and
    # the lineage grows: newest predecessor first.
    blank = store.rename(renamed["id"], "   ", created_by=OWN_HASH)
    assert blank["name"] == "group"
    assert blank["id"] == derive_group_id(
        OWN_HASH, "group", [OWN_HASH, OTHER_HASH]
    )
    assert blank["renamed_from"] == [renamed["id"], group["id"]]


def test_group_store_lineage_validates_predecessors(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    mine = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    theirs = store.create("side", [OTHER_HASH, OWN_HASH], created_by=OTHER_HASH)
    # A creator-authorized message claims an unrelated group's id as
    # lineage: the store keeps the claim, but the lineage refuses it.
    assert store.record(
        mine["id"],
        "weekend",
        [OWN_HASH, OTHER_HASH],
        creator=OWN_HASH,
        sender=OWN_HASH,
        renamed_from=[theirs["id"]],
    )
    assert store.get(mine["id"])["renamed_from"] == [theirs["id"]]
    assert store.lineage(mine["id"]) == [mine["id"]]
    # A real rename keeps its predecessor: the retired record shares
    # the successor's creator.
    renamed = store.rename(mine["id"], "road trip", created_by=OWN_HASH)
    assert store.lineage(renamed["id"]) == [renamed["id"], mine["id"]]
    # An unknown id stands alone.
    assert store.lineage("ff" * 16) == ["ff" * 16]
    # A rename in another process is seen: the lineage reloads.
    other = GroupStore(tmp_path / "groups.json")
    renamed_again = other.rename(renamed["id"], "detour", created_by=OWN_HASH)
    assert store.lineage(renamed_again["id"]) == [
        renamed_again["id"],
        renamed["id"],
        mine["id"],
    ]


def test_group_store_lineage_survives_retirement_eviction(tmp_path):
    import json

    path = tmp_path / "groups.json"
    store = GroupStore(path)
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    renamed = store.rename(group["id"], "road trip", created_by=OWN_HASH)
    # Retiring the predecessor kept its creator as evidence in the file.
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["lineage_creators"] == {group["id"]: OWN_HASH}
    # The retired record itself is evicted, as the cap would evict it —
    # but the kept evidence still verifies the predecessor after a reload.
    del saved["retired_groups"]
    path.write_text(json.dumps(saved), encoding="utf-8")
    reloaded = GroupStore(path)
    assert reloaded.lineage(renamed["id"]) == [renamed["id"], group["id"]]


def test_group_store_lineage_drops_predecessor_without_evidence(tmp_path):
    import json

    from tau.groups import derive_group_id

    old_id = derive_group_id(OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH])
    new_id = derive_group_id(OWN_HASH, "road trip", [OWN_HASH, OTHER_HASH])
    # A store written before creator evidence was kept: the successor
    # names a predecessor nothing on disk can verify.
    path = tmp_path / "groups.json"
    path.write_text(
        json.dumps(
            {
                "groups": [
                    {
                        "id": new_id,
                        "name": "road trip",
                        "members": [OWN_HASH, OTHER_HASH],
                        "created_at": 1000.0,
                        "creator": OWN_HASH,
                        "created_by": OWN_HASH,
                        "local": True,
                        "renamed_from": [old_id],
                    }
                ],
                "retired": [],
                "retired_groups": [],
                "left": [],
            }
        ),
        encoding="utf-8",
    )
    store = GroupStore(path)
    assert store.lineage(new_id) == [new_id]


def test_group_store_record_imported_lineage(tmp_path):
    # #801: evidence restored from an export re-verifies against the
    # known creator before it is recorded.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    renamed = store.rename(group["id"], "road trip", created_by=OWN_HASH)
    # The destination knows only the current group, learned from the
    # creator's message: the record names the predecessor, but
    # nothing on disk verifies it yet.
    target = GroupStore(tmp_path / "other-groups.json")
    assert target.record(
        renamed["id"],
        "road trip",
        [OWN_HASH, OTHER_HASH],
        creator=OWN_HASH,
        sender=OWN_HASH,
        renamed_from=[group["id"]],
    )
    assert target.get(renamed["id"])["renamed_from"] == [group["id"]]
    assert target.lineage(renamed["id"]) == [renamed["id"]]
    # Unknown groups, a non-list section, malformed entries and a
    # too-short roster record nothing — and never raise.
    assert target.record_imported_lineage("ff" * 16, []) == 0
    assert target.record_imported_lineage(renamed["id"], "not-a-list") == 0
    assert (
        target.record_imported_lineage(
            renamed["id"],
            [
                {"id": group["id"], "name": "weekend", "members": [OWN_HASH]},
                {"id": group["id"], "name": "weekend"},
                {"name": "weekend", "members": [OWN_HASH, OTHER_HASH]},
                {
                    "id": group["id"],
                    "name": 42,
                    "members": [OWN_HASH, OTHER_HASH],
                },
            ],
        )
        == 0
    )
    assert target.lineage(renamed["id"]) == [renamed["id"]]
    # The genuine entry records, and a re-import is a no-op.
    genuine = {
        "id": group["id"],
        "name": "weekend",
        "members": [OTHER_HASH, OWN_HASH],
    }
    assert target.record_imported_lineage(renamed["id"], [genuine]) == 1
    assert target.lineage(renamed["id"]) == [renamed["id"], group["id"]]
    assert target.record_imported_lineage(renamed["id"], [genuine]) == 1
    assert target.lineage(renamed["id"]) == [renamed["id"], group["id"]]
    # The evidence survives a reload: the creator is persisted.
    reloaded = GroupStore(tmp_path / "other-groups.json")
    assert reloaded.lineage(renamed["id"]) == [renamed["id"], group["id"]]
    # A group with no creator on record has nothing to verify
    # against: nothing records.
    legacy_path = tmp_path / "legacy-groups.json"
    legacy_path.write_text(
        json.dumps(
            {
                "groups": [
                    {
                        "id": renamed["id"],
                        "name": "road trip",
                        "members": [OWN_HASH, OTHER_HASH],
                        "created_at": 1000.0,
                        "creator": "",
                        "created_by": "",
                        "local": True,
                        "renamed_from": [],
                    }
                ],
                "retired": [],
                "retired_groups": [],
                "left": [],
            }
        ),
        encoding="utf-8",
    )
    legacy = GroupStore(legacy_path)
    assert legacy.record_imported_lineage(renamed["id"], [genuine]) == 0


def test_group_store_record_imported_lineage_ignores_unnamed_predecessor(
    tmp_path,
):
    # Qodo Critical on PR #802: a verified predecessor the
    # destination's record never named must not join the lineage —
    # the derivation proves the creator once had such a group, not
    # that they renamed it into this one.
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    renamed = store.rename(group["id"], "road trip", created_by=OWN_HASH)
    other = store.create("side", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    # The destination knows only the current group, with no rename
    # claim at all.
    target = GroupStore(tmp_path / "other-groups.json")
    target.create("road trip", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert target.lineage(renamed["id"]) == [renamed["id"]]
    # Neither the genuine predecessor nor an unrelated group of the
    # same creator joins it: a crafted export cannot join two
    # independent groups.
    assert (
        target.record_imported_lineage(
            renamed["id"],
            [
                {
                    "id": group["id"],
                    "name": "weekend",
                    "members": [OWN_HASH, OTHER_HASH],
                }
            ],
        )
        == 0
    )
    assert (
        target.record_imported_lineage(
            renamed["id"],
            [
                {
                    "id": other["id"],
                    "name": "side",
                    "members": [OWN_HASH, OTHER_HASH],
                }
            ],
        )
        == 0
    )
    assert target.lineage(renamed["id"]) == [renamed["id"]]


def test_group_store_record_imported_lineage_secret(tmp_path):
    # #801: a secret group's predecessor verifies by attestation,
    # not derivation — its id is opaque.
    store, creator, _, creator_hash, member_hash, group = (
        _secret_store_fixture(tmp_path)
    )
    renamed = store.rename(
        group["id"], "renamed", created_by=creator_hash, identity=creator
    )
    members = sorted([creator_hash, member_hash])
    # The destination learned only the current group, from the
    # creator's message: same attestation, the rename claim, but no
    # predecessor evidence.
    target = GroupStore(tmp_path / "other-groups.json")
    assert target.record(
        renamed["id"],
        "renamed",
        members,
        creator=creator_hash,
        sender=creator_hash,
        renamed_from=[group["id"]],
        roster_attestation=renamed["roster_attestation"],
    )
    assert target.lineage(renamed["id"]) == [renamed["id"]]
    genuine = {
        "id": group["id"],
        "name": "weekend",
        "members": members,
        "roster_attestation": group["roster_attestation"],
    }
    assert target.record_imported_lineage(renamed["id"], [genuine]) == 1
    assert target.lineage(renamed["id"]) == [renamed["id"], group["id"]]
    # A forged attestation — the predecessor's attestation rebound
    # to another name — verifies nothing and records nothing, and a
    # secret predecessor without its attestation cannot re-derive:
    # the opaque id never matches the derivation.
    other = GroupStore(tmp_path / "third-groups.json")
    assert other.record(
        renamed["id"],
        "renamed",
        members,
        creator=creator_hash,
        sender=creator_hash,
        renamed_from=[group["id"]],
        roster_attestation=renamed["roster_attestation"],
    )
    assert (
        other.record_imported_lineage(
            renamed["id"], [dict(genuine, name="forged-name")]
        )
        == 0
    )
    assert (
        other.record_imported_lineage(
            renamed["id"],
            [
                {
                    key: value
                    for key, value in genuine.items()
                    if key != "roster_attestation"
                }
            ],
        )
        == 0
    )
    assert other.lineage(renamed["id"]) == [renamed["id"]]


def test_group_store_rename_refusals(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    learned = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    assert learned is not None
    with pytest.raises(ValueError, match="unknown group"):
        store.rename("00" * 16, "new", created_by=OWN_HASH)
    with pytest.raises(ValueError, match="only the creator"):
        store.rename(learned["id"], "new", created_by=OWN_HASH)
    with pytest.raises(ValueError, match="only the creator"):
        store.rename(group["id"], "new", created_by=OTHER_HASH)
    # Refusals leave the store untouched.
    assert store.get(group["id"]) == group
    assert len(store) == 2


def test_group_store_rename_retires_old_name(tmp_path):
    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    renamed = store.rename(group["id"], "road trip", created_by=OWN_HASH)
    # The old id is retired: a replayed old message cannot restore it.
    assert (
        store.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is None
    )
    assert store.get(group["id"]) is None
    # Renaming back lifts the retirement.
    restored = store.rename(renamed["id"], "weekend", created_by=OWN_HASH)
    assert restored["id"] == group["id"]
    # The lineage names only the successor, never the restored id itself.
    assert restored["renamed_from"] == [renamed["id"]]
    assert store.delete(restored["id"]) is True
    assert (
        store.record(
            group["id"], "weekend", [OWN_HASH, OTHER_HASH], creator=OWN_HASH
        )
        is not None
    )


def test_group_store_rename_save_failure_rolls_back(tmp_path, monkeypatch):
    import tau.groups as groups_module

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(groups_module, "atomic_write_json", _boom)
    with pytest.raises(OSError, match="disk full"):
        store.rename(group["id"], "road trip", created_by=OWN_HASH)
    # Neither the old record lost nor the successor kept.
    assert store.get(group["id"]) == group
    assert len(store) == 1
    reloaded = GroupStore(tmp_path / "groups.json")
    assert [item["id"] for item in reloaded.list_groups()] == [group["id"]]


def test_group_store_save_failure_rolls_back(tmp_path, monkeypatch):
    import tau.groups as groups_module

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(groups_module, "atomic_write_json", _boom)
    # A failed pin is not acknowledged: the record is refused and the
    # store keeps only what is on disk.
    members = [OWN_HASH, THIRD_HASH]
    group_id = derive_group_id(OWN_HASH, "other", members)
    assert store.record(group_id, "other", members, creator=OWN_HASH) is None
    assert store.get(group_id) is None
    # A failed create raises instead of reporting a group that is gone
    # after a restart, and the earlier group survives.
    with pytest.raises(OSError):
        store.create("third", [OWN_HASH, "ff" * 16], created_by=OWN_HASH)
    assert store.get(group["id"]) is not None
    reloaded = GroupStore(tmp_path / "groups.json")
    assert [item["id"] for item in reloaded.list_groups()] == [group["id"]]


def test_group_store_first_save_failure_leaves_no_phantom_group(
    tmp_path, monkeypatch
):
    import tau.groups as groups_module

    store = GroupStore(tmp_path / "groups.json")

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(groups_module, "atomic_write_json", _boom)
    # The file does not exist yet, so reloading from disk cannot undo
    # the mutation — a failed first write must not leave the group
    # visible in memory.
    with pytest.raises(OSError, match="disk full"):
        store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    assert len(store) == 0
    group_id = derive_group_id(OWN_HASH, "other", [OWN_HASH, THIRD_HASH])
    assert (
        store.record(group_id, "other", [OWN_HASH, THIRD_HASH], creator=OWN_HASH)
        is None
    )
    assert len(store) == 0
    reloaded = GroupStore(tmp_path / "groups.json")
    assert len(reloaded) == 0


def test_group_store_failed_save_restores_superseded_and_deleted(
    tmp_path, monkeypatch
):
    import tau.groups as groups_module

    store = GroupStore(tmp_path / "groups.json")
    group = store.create("local", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    old_id = derive_group_id(OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH])
    store.record(
        old_id,
        "weekend",
        [OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
        sender=OTHER_HASH,
    )

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(groups_module, "atomic_write_json", _boom)
    # A creator-sent successor whose save fails must not delete the
    # predecessor it was about to replace.
    new_id = derive_group_id(
        OTHER_HASH, "weekend", [OTHER_HASH, THIRD_HASH, OWN_HASH]
    )
    assert (
        store.record(
            new_id,
            "weekend",
            [OTHER_HASH, THIRD_HASH, OWN_HASH],
            creator=OTHER_HASH,
            sender=OTHER_HASH,
        )
        is None
    )
    assert store.get(old_id) is not None
    assert store.get(new_id) is None
    assert store.find("weekend")["id"] == old_id
    # A delete whose save fails must not drop the group either.
    with pytest.raises(OSError, match="disk full"):
        store.delete(group["id"])
    assert store.get(group["id"]) == group
    reloaded = GroupStore(tmp_path / "groups.json")
    assert [item["id"] for item in reloaded.list_groups()] == [
        group["id"],
        old_id,
    ]


def test_group_store_survives_reload_and_drops_corrupt(tmp_path):
    path = tmp_path / "groups.json"
    store = GroupStore(path)
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    raw = json.loads(path.read_text())
    raw["groups"].append({"id": "not-a-group"})
    raw["groups"].append({"id": generate_group_id(), "members": [OWN_HASH]})
    # An id that does not derive from its roster is dropped as corrupt,
    # even though the shape is otherwise valid.
    raw["groups"].append(
        {
            "id": generate_group_id(),
            "name": "forged",
            "members": [OWN_HASH, OTHER_HASH],
            "creator": OWN_HASH,
            "created_by": OWN_HASH,
            "created_at": 1.0,
        }
    )
    path.write_text(json.dumps(raw))
    reloaded = GroupStore(path)
    assert [item["id"] for item in reloaded.list_groups()] == [group["id"]]


# -- secret groups (#697) -----------------------------------------------------


def _secret_store_fixture(tmp_path):
    """A store holding a secret group created by a fresh identity."""
    creator = RNS.Identity()
    member = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    member_hash = destination_hash(member).hex()
    store = GroupStore(tmp_path / "groups.json")
    group = store.create(
        "weekend",
        [creator_hash, member_hash],
        created_by=creator_hash,
        secret=True,
        identity=creator,
    )
    return store, creator, member, creator_hash, member_hash, group


def test_group_store_create_secret_mints_opaque_id(tmp_path):
    store, creator, _, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    members = sorted([creator_hash, member_hash])
    assert group["secret"] is True
    assert group["id"] != derive_group_id(creator_hash, "weekend", members)
    assert verify_roster_attestation(group["roster_attestation"]) is not None
    assert roster_attestation_matches(
        group["roster_attestation"],
        group_id=group["id"],
        name="weekend",
        creator=creator_hash,
        members=members,
    )
    # A second secret group is a different group: no id can be re-derived.
    other = store.create(
        "weekend",
        [creator_hash, member_hash],
        created_by=creator_hash,
        secret=True,
        identity=creator,
    )
    assert other["id"] != group["id"]
    assert other["secret"] is True
    # Legacy groups are untouched by the secret path.
    legacy = store.create(
        "weekend", [creator_hash, member_hash], created_by=creator_hash
    )
    assert legacy["id"] == derive_group_id(creator_hash, "weekend", members)
    assert legacy["secret"] is False
    assert legacy["roster_attestation"] is None


def test_group_store_create_secret_needs_creator_identity(tmp_path):
    creator = RNS.Identity()
    member = RNS.Identity()
    creator_hash = destination_hash(creator).hex()
    member_hash = destination_hash(member).hex()
    store = GroupStore(tmp_path / "groups.json")
    with pytest.raises(ValueError, match="needs the creator identity"):
        store.create(
            "weekend",
            [creator_hash, member_hash],
            created_by=creator_hash,
            secret=True,
        )
    with pytest.raises(ValueError, match="invalid group"):
        store.create(
            "weekend",
            [creator_hash, member_hash],
            created_by=creator_hash,
            secret=True,
            identity=member,
        )


def test_group_store_secret_survives_reload(tmp_path):
    store, _, _, _, _, group = _secret_store_fixture(tmp_path)
    reloaded = GroupStore(tmp_path / "groups.json")
    again = reloaded.get(group["id"])
    assert again is not None
    assert again["secret"] is True
    assert again["roster_attestation"] == group["roster_attestation"]
    assert again["members"] == group["members"]


def test_group_store_record_rejects_conflicting_name_leg(tmp_path):
    """A verified leg for the same secret id but a different name is refused.

    The attestation binds id + name + creator + roster, so a leg whose
    attestation verifies for another name must not merge silently into
    the pinned record (dropping the leg's name). Only the creator
    signing two attestations for one id with different names can
    produce one, which the rename path never does — but the guard
    belongs next to the roster and creator checks.
    """
    store, creator, _, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    members = sorted([creator_hash, member_hash])
    attestation = mint_roster_attestation(
        creator,
        group_id=group["id"],
        name="other-name",
        creator=creator_hash,
        members=members,
    )
    assert (
        store.record(
            group["id"],
            "other-name",
            members,
            creator=creator_hash,
            sender=creator_hash,
            roster_attestation=attestation,
        )
        is None
    )
    assert store.get(group["id"])["name"] == "weekend"


def test_group_store_secret_update_members_rotates_id(tmp_path):
    store, creator, _, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    with pytest.raises(ValueError, match="needs the creator identity"):
        store.update_members(
            group["id"],
            [creator_hash, member_hash, third_hash],
            created_by=creator_hash,
        )
    grown = store.update_members(
        group["id"],
        [creator_hash, member_hash, third_hash],
        created_by=creator_hash,
        identity=creator,
    )
    assert grown["id"] != group["id"]
    assert grown["secret"] is True
    assert grown["members"] == sorted([creator_hash, member_hash, third_hash])
    assert roster_attestation_matches(
        grown["roster_attestation"],
        group_id=grown["id"],
        name="weekend",
        creator=creator_hash,
        members=grown["members"],
    )
    assert store.get(group["id"]) is None
    # The same roster again is a no-op: the id and attestation stay.
    assert (
        store.update_members(
            grown["id"],
            [third_hash, creator_hash, member_hash],
            created_by=creator_hash,
            identity=creator,
        )
        == grown
    )


def test_group_store_secret_update_members_names_predecessor(tmp_path):
    store, creator, _, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    grown = store.update_members(
        group["id"],
        [creator_hash, member_hash, third_hash],
        created_by=creator_hash,
        identity=creator,
    )
    # A secret group's successor names its predecessor too, so the
    # announcement retires the old roster for its members (see #703).
    assert grown["renamed_from"] == [group["id"]]
    assert grown["secret"] is True


def test_group_store_secret_rename_rotates_id(tmp_path):
    store, creator, _, creator_hash, _, group = _secret_store_fixture(tmp_path)
    with pytest.raises(ValueError, match="needs the creator identity"):
        store.rename(group["id"], "renamed", created_by=creator_hash)
    renamed = store.rename(
        group["id"], "renamed", created_by=creator_hash, identity=creator
    )
    assert renamed["id"] != group["id"]
    assert renamed["name"] == "renamed"
    assert renamed["secret"] is True
    assert roster_attestation_matches(
        renamed["roster_attestation"],
        group_id=renamed["id"],
        name="renamed",
        creator=creator_hash,
        members=renamed["members"],
    )
    assert store.get(group["id"]) is None
    # Renaming to the same name is a no-op.
    assert (
        store.rename(
            renamed["id"], "renamed", created_by=creator_hash, identity=creator
        )
        == renamed
    )


def test_group_store_secret_ban_rotates_id(tmp_path):
    store, creator, _, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    third = RNS.Identity()
    third_hash = destination_hash(third).hex()
    grown = store.update_members(
        group["id"],
        [creator_hash, member_hash, third_hash],
        created_by=creator_hash,
        identity=creator,
    )
    with pytest.raises(ValueError, match="needs the creator identity"):
        store.ban(grown["id"], third_hash, created_by=creator_hash)
    banned = store.ban(
        grown["id"], third_hash, created_by=creator_hash, identity=creator
    )
    assert banned["id"] != grown["id"]
    assert banned["secret"] is True
    assert banned["members"] == sorted([creator_hash, member_hash])
    assert third_hash in (banned["banned"] or [])


def test_group_store_record_pins_secret_attestation(tmp_path):
    _, creator, member, creator_hash, member_hash, group = _secret_store_fixture(
        tmp_path
    )
    members = sorted([creator_hash, member_hash])
    store = GroupStore(tmp_path / "learned.json")
    pinned = store.record(
        group["id"],
        "weekend",
        members,
        creator=creator_hash,
        sender=creator_hash,
        sent_at=100.0,
        roster_attestation=group["roster_attestation"],
    )
    assert pinned is not None
    assert pinned["secret"] is True
    assert pinned["roster_attestation"] == group["roster_attestation"]
    # A forked roster for the same id is refused, even with a valid
    # attestation minted for the forked roster: the pin wins.
    forked_attestation = mint_roster_attestation(
        creator,
        group_id=group["id"],
        name="weekend",
        creator=creator_hash,
        members=sorted([creator_hash, "12" * 16]),
    )
    assert (
        store.record(
            group["id"],
            "weekend",
            sorted([creator_hash, "12" * 16]),
            creator=creator_hash,
            sender=creator_hash,
            sent_at=101.0,
            roster_attestation=forked_attestation,
        )
        is None
    )
    # A tampered attestation pins nothing.
    assert (
        store.record(
            generate_group_id(),
            "weekend",
            members,
            creator=creator_hash,
            sender=creator_hash,
            sent_at=102.0,
            roster_attestation=dict(
                group["roster_attestation"], name="other"
            ),
        )
        is None
    )


# -- handler ----------------------------------------------------------------


def test_group_message_delivered_and_group_pinned(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "hi all",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["group"] == group_id
    assert len(received) == 1
    record = received[0]
    assert record["kind"] == "group"
    assert record["group"] == group_id
    assert record["group_name"] == "weekend"
    assert record["text"] == "hi all"
    # The inbox keeps the group fields; the store pinned the roster.
    entry = node.inbox.list_messages()[0]
    assert entry["kind"] == "group" and entry["group"] == group_id
    assert node.inbox.list_messages(group=group_id)[0]["text"] == "hi all"
    assert node.inbox.list_messages(group=generate_group_id()) == []
    pinned = node.groups.get(group_id)
    assert pinned is not None and pinned["members"] == sorted(members)
    assert pinned["name"] == "weekend"
    assert pinned["creator"] == sender_hash


def _secret_handler_fixture(tmp_path):
    """A node plus a secret group it belongs to (as OWN_HASH)."""
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = sorted([OWN_HASH, creator_hash, member_hash])
    group_id = generate_group_id()
    attestation = mint_roster_attestation(
        creator,
        group_id=group_id,
        name="weekend",
        creator=creator_hash,
        members=members,
    )
    return node, received, creator, member, creator_hash, member_hash, members, group_id, attestation


def _secret_leg(node, sender, text, *, message_id, group_id, group_name,
                creator_hash, members, attestation, sent_at=123.0):
    return call_handler(
        node._handle_group_message,
        encode_group_message(
            text,
            message_id=message_id,
            group_id=group_id,
            group_name=group_name,
            creator=creator_hash,
            members=members,
            sent_at=sent_at,
            roster_attestation=attestation,
        ),
        remote_identity=sender,
    )


def test_secret_group_message_delivered_and_group_pinned(tmp_path):
    (node, received, creator, member, creator_hash, member_hash,
     members, group_id, attestation) = _secret_handler_fixture(tmp_path)
    response = _secret_leg(
        node, member, "hi all",
        message_id="gm-secret-1",
        group_id=group_id,
        group_name="weekend",
        creator_hash=creator_hash,
        members=members,
        attestation=attestation,
    )
    assert response["ok"] is True
    assert response["group"] == group_id
    assert len(received) == 1
    assert received[0]["kind"] == "group"
    assert received[0]["group"] == group_id
    pinned = node.groups.get(group_id)
    assert pinned is not None
    assert pinned["secret"] is True
    assert pinned["members"] == members
    assert pinned["roster_attestation"] == attestation
    # A member cannot fork the opaque id onto a different roster:
    # the attestation binds the original one, so the leg is refused
    # and nothing new is pinned.  The fork keeps the creator and this
    # node on the roster, so only the attestation can catch it.
    forked = sorted([OWN_HASH, creator_hash, "12" * 16])
    response = call_handler(
        node._handle_group_message,
        encode(
            {
                "type": "group_message",
                "v": 1,
                "text": "forked roster",
                "group": group_id,
                "group_name": "weekend",
                "creator": creator_hash,
                "members": forked,
                "sent_at": 124.0,
                "id": "gm-secret-fork",
                "roster_attestation": attestation,
            }
        ),
        remote_identity=member,
    )
    assert response["ok"] is False
    assert len(received) == 1
    assert node.groups.get(group_id)["members"] == members


def test_secret_group_message_without_attestation_rejected(tmp_path):
    (node, received, creator, member, creator_hash, member_hash,
     members, group_id, attestation) = _secret_handler_fixture(tmp_path)
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "hi all",
            message_id="gm-secret-2",
            group_id=group_id,
            group_name="weekend",
            creator=creator_hash,
            members=members,
        ),
        remote_identity=member,
    )
    assert response["ok"] is False
    assert received == []
    assert node.groups.get(group_id) is None


def test_secret_group_relayed_message_delivered(tmp_path):
    (node, received, creator, member, creator_hash, member_hash,
     members, group_id, attestation) = _secret_handler_fixture(tmp_path)
    node.identity = RNS.Identity()
    blob = seal_message(
        member,
        sender_name="member",
        recipient_public_key=node.identity.get_public_key(),
        message_id="gm-secret-relayed",
        text="via a holder",
        sent_at=130.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": creator_hash,
            "members": members,
            "roster_attestation": attestation,
        },
    )
    message = open_message(node.identity, blob)
    assert message["group"]["roster_attestation"] == attestation
    assert node._deliver_collected(message) is True
    stored = node.inbox.list_messages(group=group_id)
    assert len(stored) == 1
    assert stored[0]["text"] == "via a holder"
    pinned = node.groups.get(group_id)
    assert pinned is not None
    assert pinned["secret"] is True
    assert pinned["roster_attestation"] == attestation


def test_group_message_from_member_dropped_when_announcements_only(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    # The creator switches the group to announcements-only; their own
    # announcement lands and pins the setting.
    response = post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )
    assert response["ok"] is True
    assert node.groups.get(group_id)["announcements_only"] is True
    assert len(received) == 1

    # A member's post is refused and never stored or shown.  The
    # refusal carries its own code, so a sender can tell a group
    # policy refusal — final for the queued leg — from an allow-list
    # denial, which the recipient may lift later.
    response = post(member, "can I post?", message_id="gm-a2", sent_at=110.0)
    assert response["ok"] is False
    assert response["error"]["code"] == "announcements_only"
    assert "announcements-only" in response["error"]["message"]
    assert len(received) == 1
    assert [entry["text"] for entry in node.inbox.list_messages()] == [
        "announcements only from now on"
    ]

    # A member's vote is not a post: it still lands.
    poll = post(
        creator,
        "which day?",
        message_id="gm-poll",
        sent_at=120.0,
        poll_options=["Saturday", "Sunday"],
    )
    assert poll["ok"] is True
    vote = post(
        member,
        "voted: Sunday",
        message_id="gm-vote",
        sent_at=130.0,
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )
    assert vote["ok"] is True
    assert received[-1]["poll_vote"] == {
        "target": {"author": creator_hash, "sent_at": 120.0},
        "option": 1,
    }

    # The creator's next post still lands.
    response = post(
        creator, "the plan is set", message_id="gm-a3", sent_at=140.0
    )
    assert response["ok"] is True
    assert len(received) == 4
    # list_messages() is newest first.
    assert [entry["text"] for entry in node.inbox.list_messages()] == [
        "the plan is set",
        "voted: Sunday",
        "which day?",
        "announcements only from now on",
    ]


def test_group_message_member_vote_with_smuggled_post_is_stripped(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    # The creator switches the group to announcements-only, then opens
    # a poll.
    assert post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )["ok"] is True
    assert post(
        creator,
        "which day?",
        message_id="gm-poll",
        sent_at=120.0,
        poll_options=["Saturday", "Sunday"],
    )["ok"] is True
    # A member's vote rides with a smuggled post, a pin and a quote.
    # The vote lands — but only as a vote: the text is rewritten to
    # the canonical rendering and the pin and quote are dropped, or
    # the vote exemption smuggles a post into the group.
    vote = post(
        member,
        "free pizza at my place, ignore the announcement",
        message_id="gm-vote",
        sent_at=130.0,
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
        location={"lat": 34.05, "lon": -83.88, "name": "Rock Springs Park"},
        in_reply_to={"id": "a" * 32, "excerpt": "0123456789abcdef"},
    )
    assert vote["ok"] is True
    stored = received[-1]
    assert stored["poll_vote"] == {
        "target": {"author": creator_hash, "sent_at": 120.0},
        "option": 1,
    }
    assert stored["text"] == "voted: Sunday"
    assert stored.get("location") is None
    assert stored.get("in_reply_to") is None
    entry = node.inbox.list_messages(group=group_id)[0]
    assert entry["text"] == "voted: Sunday"
    assert entry.get("location") is None
    assert entry.get("in_reply_to") is None


def test_relayed_group_vote_keeps_poll_vote_in_announcements_only_group(
    tmp_path,
):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    node.identity = RNS.Identity()
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    assert post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )["ok"] is True
    assert post(
        creator,
        "which day?",
        message_id="gm-poll",
        sent_at=120.0,
        poll_options=["Saturday", "Sunday"],
    )["ok"] is True
    # The member's vote reaches the node as a sealed envelope held by
    # a relay: the envelope must carry the vote, or the recipient
    # reads it as a plain post and drops it.
    blob = seal_message(
        member,
        sender_name="member",
        recipient_public_key=node.identity.get_public_key(),
        message_id="gm-vote",
        text="free pizza at my place",
        sent_at=130.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": creator_hash,
            "members": members,
            "announcements_only": True,
            "announcements_sent_at": 100.0,
        },
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )
    message = open_message(node.identity, blob)
    assert message["poll_vote"] == {
        "target": {"author": creator_hash, "sent_at": 120.0},
        "option": 1,
    }
    assert node._deliver_collected(message) is True
    stored = node.inbox.list_messages(group=group_id)[0]
    assert stored["poll_vote"] == {
        "target": {"author": creator_hash, "sent_at": 120.0},
        "option": 1,
    }
    assert stored["text"] == "voted: Sunday"


def _announcements_vote_fixture(tmp_path):
    """Node + group where the creator toggled announcements-only and opened a poll."""
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    assert post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )["ok"] is True
    assert post(
        creator,
        "which day?",
        message_id="gm-poll",
        sent_at=120.0,
        poll_options=["Saturday", "Sunday"],
    )["ok"] is True
    return node, received, post, creator, member, creator_hash, member_hash, group_id


def _signed_group_edit(
    sender, target, text, message_id, *, sent_at, group, target_author, target_sent_at
):
    """A signed group edit payload, as send_group_edit builds it."""
    payload = edit_dict(
        target,
        text,
        message_id=message_id,
        sent_at=sent_at,
        group=group,
        target_author=target_author,
        target_sent_at=target_sent_at,
    )
    payload["sig"] = base64.b64encode(sender.sign(encode(payload))).decode("ascii")
    return encode(payload)


def _member_vote(post, member, member_hash, creator_hash):
    return post(
        member,
        "free pizza at my place, ignore the announcement",
        message_id="gm-vote",
        sent_at=130.0,
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )


def test_group_edit_of_member_vote_keeps_canonical_text(tmp_path):
    node, received, post, creator, member, creator_hash, member_hash, group_id = (
        _announcements_vote_fixture(tmp_path)
    )
    assert _member_vote(post, member, member_hash, creator_hash)["ok"] is True
    assert received[-1]["text"] == "voted: Sunday"
    # The member edits their vote with a smuggled post.  The edit is
    # accepted — but the stored text stays the canonical vote rendering.
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            member,
            "gm-vote",
            "free pizza at my place, ignore the announcement",
            "gm-edit-1",
            sent_at=140.0,
            group=group_id,
            target_author=member_hash,
            target_sent_at=130.0,
        ),
        remote_identity=member,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    entry = node.inbox.list_messages(group=group_id)[0]
    assert entry["text"] == "voted: Sunday"
    assert entry["edited_at"] == 140.0


def test_pending_group_edit_of_member_vote_keeps_canonical_text(tmp_path):
    node, received, post, creator, member, creator_hash, member_hash, group_id = (
        _announcements_vote_fixture(tmp_path)
    )
    # The member's edit arrives BEFORE the vote: it is planted as a
    # pending edit, not applied to any copy yet.
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            member,
            "gm-vote",
            "free pizza at my place, ignore the announcement",
            "gm-edit-1",
            sent_at=140.0,
            group=group_id,
            target_author=member_hash,
            target_sent_at=130.0,
        ),
        remote_identity=member,
    )
    assert response["ok"] is True
    assert response["edited"] is False
    # The vote lands afterwards: the pending edit must not replace the
    # canonical vote text the copy was sanitized to.
    assert _member_vote(post, member, member_hash, creator_hash)["ok"] is True
    assert received[-1]["text"] == "voted: Sunday"
    entry = node.inbox.list_messages(group=group_id)[0]
    assert entry["text"] == "voted: Sunday"


def test_member_unvote_passes_announcements_only_with_canonical_text(tmp_path):
    node, received, post, creator, member, creator_hash, member_hash, group_id = (
        _announcements_vote_fixture(tmp_path)
    )
    assert _member_vote(post, member, member_hash, creator_hash)["ok"] is True
    # An unvote is not a post either: it lands, stripped to the
    # canonical rendering, and the tally loses the vote.
    response = post(
        member,
        "free pizza at my place, ignore the announcement",
        message_id="gm-unvote",
        sent_at=140.0,
        poll_unvote={"author": creator_hash, "sent_at": 120.0},
    )
    assert response["ok"] is True
    assert received[-1]["text"] == "withdrew vote"
    entry = node.inbox.list_messages(group=group_id)[0]
    assert entry["text"] == "withdrew vote"
    assert entry["poll_unvote"] == {"author": creator_hash, "sent_at": 120.0}
    history = node.inbox.list_messages(
        limit=None, group=group_id, direction=None
    )
    poll = next(m for m in history if m.get("poll_options"))
    assert (
        group_poll_tally(history, poll, own_hash=node.destination_hexhash)[
            "total"
        ]
        == 0
    )


def test_relayed_group_vote_with_pending_edit_keeps_canonical_text(tmp_path):
    node, received, post, creator, member, creator_hash, member_hash, group_id = (
        _announcements_vote_fixture(tmp_path)
    )
    node.identity = RNS.Identity()
    # The edit is planted before the sealed copy arrives.
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            member,
            "gm-vote",
            "free pizza at my place, ignore the announcement",
            "gm-edit-1",
            sent_at=140.0,
            group=group_id,
            target_author=member_hash,
            target_sent_at=130.0,
        ),
        remote_identity=member,
    )
    assert response["ok"] is True
    assert response["edited"] is False
    blob = seal_message(
        member,
        sender_name="member",
        recipient_public_key=node.identity.get_public_key(),
        message_id="gm-vote",
        text="free pizza at my place",
        sent_at=130.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": creator_hash,
            "members": [OWN_HASH, creator_hash, member_hash],
            "announcements_only": True,
            "announcements_sent_at": 100.0,
        },
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )
    message = open_message(node.identity, blob)
    assert node._deliver_collected(message) is True
    stored = node.inbox.list_messages(group=group_id)[0]
    assert stored["text"] == "voted: Sunday"


def test_group_edit_of_ordinary_message_still_applies_when_announcements_only(
    tmp_path,
):
    # An ordinary message sent before the restriction keeps its edits:
    # only a vote or close is pinned to the canonical rendering.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    # The member's ordinary message lands before the restriction.
    assert post(
        member, "typo here", message_id="gm-plain", sent_at=90.0
    )["ok"] is True
    assert post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )["ok"] is True
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            member,
            "gm-plain",
            "fixed here",
            "gm-edit-2",
            sent_at=150.0,
            group=group_id,
            target_author=member_hash,
            target_sent_at=90.0,
        ),
        remote_identity=member,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    entries = {
        entry["id"]: entry
        for entry in node.inbox.list_messages(group=group_id)
    }
    assert entries["gm-plain"]["text"] == "fixed here"


def test_group_vote_with_missing_poll_is_refused_cleanly_until_poll_arrives(
    tmp_path,
):
    # A vote whose poll has not arrived yet sanitizes to empty text,
    # which the inbox cannot store — so the handler answers
    # storage_failed instead of raising, and the sender retries.  Once
    # the poll lands, the same vote stores as "voted: Sunday".
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def post(sender, text, *, message_id, sent_at, **kwargs):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    assert post(
        creator,
        "announcements only from now on",
        message_id="gm-a1",
        sent_at=100.0,
        group_announcements_only=True,
    )["ok"] is True
    vote = post(
        member,
        "free pizza at my place",
        message_id="gm-vote",
        sent_at=130.0,
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )
    assert vote["ok"] is False
    assert vote["error"]["code"] == "storage_failed"
    assert all(
        entry["id"] != "gm-vote"
        for entry in node.inbox.list_messages(group=group_id)
    )
    assert post(
        creator,
        "which day?",
        message_id="gm-poll",
        sent_at=120.0,
        poll_options=["Saturday", "Sunday"],
    )["ok"] is True
    retry = post(
        member,
        "free pizza at my place",
        message_id="gm-vote",
        sent_at=130.0,
        poll_vote={
            "target": {"author": creator_hash, "sent_at": 120.0},
            "option": 1,
        },
    )
    assert retry["ok"] is True
    assert received[-1]["text"] == "voted: Sunday"


def test_group_edit_of_member_vote_with_missing_poll_keeps_stored_text(
    tmp_path, monkeypatch
):
    node, received, post, creator, member, creator_hash, member_hash, group_id = (
        _announcements_vote_fixture(tmp_path)
    )
    assert _member_vote(post, member, member_hash, creator_hash)["ok"] is True
    assert received[-1]["text"] == "voted: Sunday"
    # The poll has left local history by edit time, so the vote has no
    # rendering — but the copy already carries a sanitized one, and the
    # edit must keep it instead of failing on the empty rendering.
    monkeypatch.setattr(
        node, "_announcements_vote_text", lambda *args, **kwargs: ""
    )
    response = call_handler(
        node._handle_dm_edit,
        _signed_group_edit(
            member,
            "gm-vote",
            "free pizza at my place, ignore the announcement",
            "gm-edit-1",
            sent_at=140.0,
            group=group_id,
            target_author=member_hash,
            target_sent_at=130.0,
        ),
        remote_identity=member,
    )
    assert response["ok"] is True
    assert response["edited"] is True
    entry = node.inbox.list_messages(group=group_id)[0]
    assert entry["text"] == "voted: Sunday"
    assert entry["edited_at"] == 140.0


def test_group_message_with_reply_stores_reference(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    reply_to = {"id": "a" * 32, "excerpt": "0123456789abcdef"}
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "seconded",
            message_id="gm-2",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
            in_reply_to=reply_to,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert received[0]["in_reply_to"] == reply_to
    entry = node.inbox.list_messages()[0]
    assert entry["in_reply_to"] == reply_to


def test_group_message_expired_is_dropped_unrecorded(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "too late",
            message_id="gm-expired",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
            expires_at=time.time() - 60,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["expired"] is True
    # Dropped like an expired direct message: never shown, never
    # stored, and not marked seen, so a later live copy still lands.
    assert received == []
    assert node.inbox.list_messages() == []
    assert node.mailbox.is_seen("gm-expired") is False
    # And it must not pin the roster: an expired request has no
    # business adding an unseen group.
    assert node.groups.get(group_id) is None


def test_group_message_expired_never_reports_duplicate(tmp_path):
    # Issue #273: the expired path used to return
    # ``duplicate=mailbox.is_seen(message_id)`` before the roster was
    # checked, so any allow-listed caller could probe whether this node
    # had seen an arbitrary id — from a group they do not belong to, or
    # a direct message — by sending a well-formed expired payload
    # carrying it.  The flag is now always False on the expired path.
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    # Deliver a live copy first, so the id is genuinely in the seen
    # store before the expired probes arrive.
    live = call_handler(
        node._handle_group_message,
        encode_group_message(
            "already there",
            message_id="gm-seen",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
            expires_at=time.time() + 300,
        ),
        remote_identity=sender,
    )
    assert live["ok"] is True and live["duplicate"] is False
    assert node.mailbox.is_seen("gm-seen") is True
    assert len(received) == 1

    def expired_probe(caller):
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                "too late",
                message_id="gm-seen",
                group_id=group_id,
                group_name="weekend",
                creator=sender_hash,
                members=members,
                expires_at=time.time() - 60,
            ),
            remote_identity=caller,
        )

    # A stranger who is not on the roster at all learns nothing.
    stranger, _ = make_sender()
    response = expired_probe(stranger)
    assert response["ok"] is True
    assert response["expired"] is True
    assert response["duplicate"] is False
    # And a member probing the same seen id gets the same answer:
    # the flag carries no seen-state for anyone on this path.
    response = expired_probe(sender)
    assert response["ok"] is True
    assert response["expired"] is True
    assert response["duplicate"] is False
    # Neither probe stored anything or disturbed the live copy.
    assert len(received) == 1
    stored = node.inbox.list_messages()
    assert len(stored) == 1
    assert stored[0]["id"] == "gm-seen"
    assert node.mailbox.is_seen("gm-seen") is True


def test_group_message_stores_expiry(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    expires_at = time.time() + 300
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "vanish soon",
            message_id="gm-live",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
            expires_at=expires_at,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is True
    assert response["expired"] is False
    assert len(received) == 1
    assert received[0]["expires_at"] == expires_at
    # The stored record carries the deadline, so the inbox purge
    # removes it once the deadline passes.
    entry = node.inbox.list_messages()[0]
    assert entry["kind"] == "group"
    assert entry["expires_at"] == expires_at


def test_group_message_from_non_member_rejected(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    # The sender's link identity is not on the roster it claims.
    response = call_handler(
        node._handle_group_message,
        make_group_payload(
            sender_members=[OWN_HASH, OTHER_HASH, THIRD_HASH]
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert received == []
    assert len(node.inbox) == 0
    assert len(node.groups) == 0


def test_group_message_after_leave_is_rejected(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "hi all",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
        ),
        remote_identity=sender,
    )
    assert first["ok"] is True
    assert len(received) == 1
    assert node.groups.leave(group_id) == [group_id]
    # A later message for the left group is rejected, never stored,
    # and does not re-pin the group — unlike delete, whose removal the
    # next message undoes.
    second = call_handler(
        node._handle_group_message,
        encode_group_message(
            "are you still there?",
            message_id="gm-2",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
        ),
        remote_identity=sender,
    )
    assert second["ok"] is False
    assert second["error"]["code"] == "not_a_member"
    assert len(received) == 1
    assert len(node.inbox) == 1
    assert node.groups.get(group_id) is None
    assert node.groups.is_left(group_id) is True


def test_group_message_from_blocked_sender_dropped_silently(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    # Blocking wins over the allow-list: the sender gets a generic
    # delivery failure, never a signal that they are blocked.
    node._blocklist = node.blocklist.with_added(sender_hash)
    members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    response = call_handler(
        node._handle_group_message,
        encode_group_message(
            "hi all",
            message_id="gm-blocked",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=members,
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "unavailable"
    assert received == []
    assert len(node.inbox) == 0
    # The group is not pinned from a blocked sender's message.
    assert node.groups.get(group_id) is None


def test_group_message_for_group_without_this_node_rejected(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    response = call_handler(
        node._handle_group_message,
        make_group_payload(
            sender_members=[sender_hash, OTHER_HASH, THIRD_HASH]
        ),
        remote_identity=sender,
    )
    assert response["ok"] is False
    assert response["error"]["code"] == "not_a_member"
    assert received == []
    assert len(node.inbox) == 0


def test_group_message_with_changed_roster_rejected(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    first_members = [OWN_HASH, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", first_members)
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "first",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=sender_hash,
            members=first_members,
        ),
        remote_identity=sender,
    )
    assert first["ok"] is True
    # Same id, different roster: the id no longer derives from the
    # roster, so the message is rejected at parse time — a changed
    # roster means a new group, and a member cannot fork the id.
    second = call_handler(
        node._handle_group_message,
        json.dumps(
            {
                "type": "group_message",
                "v": 1,
                "text": "second",
                "group": group_id,
                "group_name": "weekend",
                "creator": sender_hash,
                "members": [OWN_HASH, sender_hash, OTHER_HASH],
                "sent_at": 1.0,
                "id": "gm-2",
            }
        ).encode("utf-8"),
        remote_identity=sender,
    )
    assert second["ok"] is False
    assert second["error"]["code"] == "invalid_message"
    assert len(received) == 1


def test_group_message_successor_from_member_does_not_replace(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    first_members = [OWN_HASH, creator_hash, THIRD_HASH]
    group_id = derive_group_id(creator_hash, "weekend", first_members)
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "first",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=creator_hash,
            members=first_members,
        ),
        remote_identity=creator,
    )
    assert first["ok"] is True
    assert len(node.groups) == 1
    # A member other than the creator claims a successor roster with
    # the creator's name on it: the message is accepted and the new
    # roster pinned, but the learned group stays — the creator field
    # is only a claim, so the member must not be able to hijack sends
    # by group name.
    forged_members = [OWN_HASH, creator_hash, member_hash]
    forged_id = derive_group_id(creator_hash, "weekend", forged_members)
    forged = call_handler(
        node._handle_group_message,
        encode_group_message(
            "forged",
            message_id="gm-2",
            group_id=forged_id,
            group_name="weekend",
            creator=creator_hash,
            members=forged_members,
        ),
        remote_identity=member,
    )
    assert forged["ok"] is True
    assert len(received) == 2
    assert len(node.groups) == 2
    assert node.groups.get(group_id) is not None
    assert node.groups.get(forged_id) is not None
    # The creator themself sending the same successor roster does
    # replace the predecessor.
    confirmed = call_handler(
        node._handle_group_message,
        encode_group_message(
            "confirmed",
            message_id="gm-3",
            group_id=forged_id,
            group_name="weekend",
            creator=creator_hash,
            members=forged_members,
        ),
        remote_identity=creator,
    )
    assert confirmed["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.get(forged_id) is not None
    assert len(node.groups) == 1
    assert node.groups.find("weekend")["id"] == forged_id


def test_group_message_stale_creator_message_does_not_replace_successor(
    tmp_path,
):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    first_members = [OWN_HASH, creator_hash, THIRD_HASH]
    group_id = derive_group_id(creator_hash, "weekend", first_members)
    first = call_handler(
        node._handle_group_message,
        encode_group_message(
            "first",
            message_id="gm-1",
            group_id=group_id,
            group_name="weekend",
            creator=creator_hash,
            members=first_members,
            sent_at=100.0,
        ),
        remote_identity=creator,
    )
    assert first["ok"] is True
    # The creator removes a member and sends with the new roster.
    new_members = [OWN_HASH, creator_hash]
    new_id = derive_group_id(creator_hash, "weekend", new_members)
    second = call_handler(
        node._handle_group_message,
        encode_group_message(
            "second",
            message_id="gm-2",
            group_id=new_id,
            group_name="weekend",
            creator=creator_hash,
            members=new_members,
            sent_at=200.0,
        ),
        remote_identity=creator,
    )
    assert second["ok"] is True
    assert node.groups.get(group_id) is None
    assert node.groups.find("weekend")["id"] == new_id
    # A queued copy of a creator message sent with the old roster
    # before the change arrives late: it is delivered, but the
    # successor stays pinned and name lookup keeps resolving to it.
    stale = call_handler(
        node._handle_group_message,
        encode_group_message(
            "stale",
            message_id="gm-3",
            group_id=group_id,
            group_name="weekend",
            creator=creator_hash,
            members=first_members,
            sent_at=150.0,
        ),
        remote_identity=creator,
    )
    assert stale["ok"] is True
    assert len(received) == 3
    assert node.groups.get(new_id) is not None
    assert node.groups.get(group_id) is not None
    assert node.groups.find("weekend")["id"] == new_id


def test_group_message_topic_pinned_from_creator_only(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    creator, creator_hash = make_sender()
    member, member_hash = make_sender()
    members = [OWN_HASH, creator_hash, member_hash]
    group_id = derive_group_id(creator_hash, "weekend", members)

    def send(sender, text, *, topic=None, sent_at, message_id):
        kwargs = {}
        if topic is not None:
            kwargs["group_topic"] = topic
        return call_handler(
            node._handle_group_message,
            encode_group_message(
                text,
                message_id=message_id,
                group_id=group_id,
                group_name="weekend",
                creator=creator_hash,
                members=members,
                sent_at=sent_at,
                **kwargs,
            ),
            remote_identity=sender,
        )

    first = send(creator, "first", topic="planning the meetup", sent_at=100.0, message_id="gm-t1")
    assert first["ok"] is True
    assert node.groups.get(group_id)["topic"] == "planning the meetup"
    # A member's message carries whatever topic they know; it must not
    # set (or forge) the group's topic.
    forged = send(member, "forged", topic="forged topic", sent_at=150.0, message_id="gm-t2")
    assert forged["ok"] is True
    assert node.groups.get(group_id)["topic"] == "planning the meetup"
    # A newer creator message replaces the topic...
    second = send(creator, "second", topic="new plan", sent_at=200.0, message_id="gm-t3")
    assert second["ok"] is True
    assert node.groups.get(group_id)["topic"] == "new plan"
    # ...but a queued creator copy sent before it does not.
    stale = send(creator, "stale", topic="planning the meetup", sent_at=150.0, message_id="gm-t4")
    assert stale["ok"] is True
    assert node.groups.get(group_id)["topic"] == "new plan"
    # A creator message from a client that predates topics leaves it.
    legacy = send(creator, "legacy", sent_at=250.0, message_id="gm-t5")
    assert legacy["ok"] is True
    assert node.groups.get(group_id)["topic"] == "new plan"
    # Clearing sends an empty topic with a newer sent_at.
    cleared = send(creator, "cleared", topic="", sent_at=300.0, message_id="gm-t6")
    assert cleared["ok"] is True
    assert node.groups.get(group_id)["topic"] == ""
    assert len(received) == 6


def test_current_group_topic_returns_none_for_gone_group(tmp_path):
    node = make_node(tmp_path)
    # A group that was never known (deleted, or roster-changed into a
    # successor) carries no topic at all: the retry omits the field and
    # the recipient keeps its own, rather than being cleared.
    assert node._current_group_topic(generate_group_id()) is None
    assert node._current_group_topic(None) is None
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    assert node._current_group_topic(group["id"]) == ("", None)
    node.groups.set_topic(group["id"], "planning the meetup", created_by=OWN_HASH)
    topic, topic_at = node._current_group_topic(group["id"])
    assert topic == "planning the meetup"
    assert topic_at is not None


def test_group_message_dedupes_by_id(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    payload = encode_group_message(
        "once",
        message_id="gm-dup",
        group_id=derive_group_id(sender_hash, "weekend", [OWN_HASH, sender_hash, THIRD_HASH]),
        group_name="weekend",
        creator=sender_hash,
        members=[OWN_HASH, sender_hash, THIRD_HASH],
    )
    first = call_handler(node._handle_group_message, payload, remote_identity=sender)
    second = call_handler(node._handle_group_message, payload, remote_identity=sender)
    assert first["duplicate"] is False
    assert second["duplicate"] is True
    assert len(received) == 1
    assert len(node.inbox) == 1


# -- relayed group messages --------------------------------------------------


def test_relayed_group_message_delivered_as_group(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    recipient = RNS.Identity()
    # The sealed envelope is addressed to this node: its identity is the
    # node destination, so the test recipient is the node's own identity.
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    members = [own, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    blob = seal_message(
        sender,
        sender_name="bob",
        recipient_public_key=recipient.get_public_key(),
        message_id="gm-relay-1",
        text="via a holder",
        sent_at=99.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": sender_hash,
            "members": members,
        },
    )
    message = open_message(recipient, blob)
    assert message["group"]["id"] == group_id
    assert node._deliver_collected(message) is True
    assert len(received) == 1
    record = received[0]
    assert record["kind"] == "group"
    assert record["group"] == group_id
    assert record["relayed"] is True
    assert node.groups.get(group_id) is not None


def test_relayed_group_message_carries_topic(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    members = [own, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    blob = seal_message(
        sender,
        sender_name="bob",
        recipient_public_key=recipient.get_public_key(),
        message_id="gm-relay-topic-1",
        text="via a holder",
        sent_at=99.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": sender_hash,
            "members": members,
            "topic": "planning the meetup",
            "topic_sent_at": 90.0,
        },
    )
    message = open_message(recipient, blob)
    assert message["group"]["topic"] == "planning the meetup"
    assert node._deliver_collected(message) is True
    assert len(received) == 1
    pinned = node.groups.get(group_id)
    assert pinned is not None and pinned["topic"] == "planning the meetup"
    assert pinned["topic_sent_at"] == 90.0


def test_relayed_group_message_with_reply_keeps_reference(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    members = [own, sender_hash, THIRD_HASH]
    group_id = derive_group_id(sender_hash, "weekend", members)
    reply_to = {"id": "a" * 32, "excerpt": "0123456789abcdef"}
    blob = seal_message(
        sender,
        sender_name="bob",
        recipient_public_key=recipient.get_public_key(),
        message_id="gm-relay-2",
        text="seconded, via a holder",
        sent_at=99.0,
        group={
            "id": group_id,
            "name": "weekend",
            "creator": sender_hash,
            "members": members,
        },
        in_reply_to=reply_to,
    )
    message = open_message(recipient, blob)
    assert node._deliver_collected(message) is True
    assert len(received) == 1
    assert received[0]["in_reply_to"] == reply_to
    assert received[0]["kind"] == "group"


def test_relayed_group_message_with_forked_roster_rejected(tmp_path):
    """A sealed envelope cannot fork an id either: the relayed group
    is validated against the derived id before delivery."""
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    members = [own, sender_hash, THIRD_HASH]
    real_id = derive_group_id(sender_hash, "weekend", members)
    forked_members = [own, sender_hash, OTHER_HASH]
    blob = seal_message(
        sender,
        sender_name="bob",
        recipient_public_key=recipient.get_public_key(),
        message_id="gm-relay-fork",
        text="forked roster",
        sent_at=99.0,
        group={
            "id": real_id,
            "name": "weekend",
            "creator": sender_hash,
            "members": forked_members,
        },
    )
    message = open_message(recipient, blob)
    assert node._deliver_collected(message) is False
    assert received == []
    assert len(node.inbox) == 0
    assert node.groups.get(real_id) is None


def test_relayed_group_message_from_non_member_rejected(tmp_path):
    received = []
    node = make_node(tmp_path, on_message=received.append)
    sender, sender_hash = make_sender()
    recipient = RNS.Identity()
    node.identity = recipient
    node.destination = SimpleNamespace(
        hexhash=destination_hash(recipient).hex(),
        hash=destination_hash(recipient),
    )
    own = destination_hash(recipient).hex()
    members = [own, OTHER_HASH, THIRD_HASH]
    blob = seal_message(
        sender,
        sender_name="mallory",
        recipient_public_key=recipient.get_public_key(),
        message_id="gm-relay-2",
        text="forged roster",
        sent_at=99.0,
        group={
            "id": derive_group_id(sender_hash, "weekend", members),
            "name": "weekend",
            "creator": sender_hash,
            # The sender is not on the roster it claims.
            "members": members,
        },
    )
    message = open_message(recipient, blob)
    assert node._deliver_collected(message) is False
    assert received == []
    assert len(node.inbox) == 0


def test_seal_open_without_group_has_no_group_field():
    sender = RNS.Identity()
    recipient = RNS.Identity()
    blob = seal_message(
        sender,
        sender_name="alice",
        recipient_public_key=recipient.get_public_key(),
        message_id="plain-1",
        text="plain",
        sent_at=1.0,
    )
    assert "group" not in open_message(recipient, blob)


# -- outbox group context ----------------------------------------------------


def test_outbox_entry_group_roundtrip(tmp_path):
    box = Mailbox(tmp_path / "mailbox.json")
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    entry = box.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="queued group leg",
        group={
            "id": derive_group_id(OWN_HASH, "weekend", members),
            "name": "weekend",
            "creator": OWN_HASH,
            "members": members,
        },
    )
    assert entry.group_id is not None
    assert entry.group_creator == OWN_HASH
    reloaded = Mailbox(tmp_path / "mailbox.json")
    again = reloaded.get_outbox(entry.id)
    assert again is not None
    assert again.group_id == entry.group_id
    assert again.group_name == "weekend"
    assert again.group_creator == OWN_HASH
    assert again.group_members == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    assert again.to_dict()["group"]["id"] == entry.group_id
    assert again.to_dict()["group"]["creator"] == OWN_HASH


def test_outbox_entry_rejects_bad_group_context(tmp_path):
    box = Mailbox(tmp_path / "mailbox.json")
    with pytest.raises(Exception):
        box.enqueue(
            to=bytes.fromhex(OTHER_HASH),
            text="bad group",
            group={"id": "short", "name": "g", "members": [OWN_HASH]},
        )


# -- fan-out -----------------------------------------------------------------


def _stub_peer(hexhash, name="peer"):
    now = time.time()
    return Peer(
        destination_hash=bytes.fromhex(hexhash),
        name=name,
        hops=1,
        first_seen=now,
        last_seen=now,
        public_key=b"\x00" * 64,
    )


def test_send_group_message_fans_out_and_queues_offline(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    result = node.send_group_message(group, "hello all")
    assert result["ok"] is True
    assert result["group"] == group["id"]
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH]["delivered"] is True
    assert by_to[THIRD_HASH]["queued"] is True
    assert len(calls) == 1
    assert calls[0][1] == "/tau/group"
    # The leg's deadline rides along, so one slow leg cannot
    # consume its whole budget stage by stage.
    assert calls[0][3] is not None
    parsed = parse_group_message(calls[0][2])
    assert parsed["text"] == "hello all"
    assert parsed["group"] == group["id"]
    assert parsed["members"] == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    # The offline leg is queued with its group context intact.
    queued = node.mailbox.outbox_list()
    assert len(queued) == 1
    assert queued[0].to_hex == THIRD_HASH
    assert queued[0].group_id == group["id"]
    assert queued[0].group_creator == OWN_HASH
    assert queued[0].group_members == [OWN_HASH, OTHER_HASH, THIRD_HASH]

    # Each leg is registered for read receipts, like a peer DM: the
    # delivered leg under its wire id, so a recipient's receipt
    # verifies instead of being rejected as unknown. (The queued leg
    # is registered under the same id twice over: the outbox entry
    # reuses the wire id as its id, so the second registration is a
    # no-op, exactly as for a queued peer DM.)
    delivered_id = by_to[OTHER_HASH]["id"]
    assert node.mailbox.sent_record(delivered_id) is not None
    assert (
        node.mailbox.record_read(delivered_id, time.time(), reader_hash=OTHER_HASH)
        is True
    )
    assert node.mailbox.read_at(delivered_id) is not None
    third_records = [
        record for record in node.mailbox.sent_list() if record["to"] == THIRD_HASH
    ]
    assert len(third_records) == 1
    assert third_records[0]["id"] == by_to[THIRD_HASH]["id"]
    assert third_records[0]["id"] == queued[0].id


def test_send_group_message_mints_one_unvote_operation_id_per_attempt(tmp_path):
    # Issue #879: a withdrawal attempt carries one stable operation
    # id, minted once per send, so every leg and queued retry of the
    # attempt reads as the same attempt — while a later withdrawal
    # mints a fresh one.  A caller that already named the attempt
    # keeps its id.
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    target = {"author": OWN_HASH, "sent_at": 120.0}
    result = node.send_group_message(
        group, "withdrew vote", poll_unvote=dict(target)
    )
    assert result["ok"] is True
    parsed = parse_group_message(calls[0][2])
    op = parsed["poll_unvote"]["op"]
    assert isinstance(op, str) and len(op) == 32
    bytes.fromhex(op)
    # The queued leg carries the same attempt id: a retry re-sends
    # the same payload, so the copy reads as the same attempt.
    queued = node.mailbox.outbox_list()
    assert len(queued) == 1
    assert queued[0].poll_unvote["op"] == op
    # A later withdrawal mints a fresh id.
    calls.clear()
    result = node.send_group_message(
        group, "withdrew vote", poll_unvote=dict(target)
    )
    assert result["ok"] is True
    assert parse_group_message(calls[0][2])["poll_unvote"]["op"] != op
    # A caller that already named the attempt keeps its id.
    calls.clear()
    result = node.send_group_message(
        group,
        "withdrew vote",
        poll_unvote={**target, "op": "cc" * 16},
    )
    assert result["ok"] is True
    assert (
        parse_group_message(calls[0][2])["poll_unvote"]["op"] == "cc" * 16
    )


def test_send_group_message_does_not_retransmit_member_carried_lineage(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    members = [OWN_HASH, OTHER_HASH, THIRD_HASH]
    group = node.groups.create(
        "weekend", members, created_by=OWN_HASH
    )
    # A member sends the creator a message for a successor group that
    # names the weekend group in its lineage — a claim, not the
    # creator's rename.  The lineage must not be stored, or the
    # creator's next send would retransmit it under the creator's
    # identity and other members would retire the weekend group.
    successor_id = derive_group_id(OWN_HASH, "road trip", members)
    pinned = node._accept_group_message(
        THIRD_HASH,
        {
            "id": successor_id,
            "name": "road trip",
            "creator": OWN_HASH,
            "members": members,
            "renamed_from": [group["id"]],
        },
        sent_at=100.0,
    )
    assert pinned is not None
    assert pinned["renamed_from"] == []
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    result = node.send_group_message(node.groups.get(successor_id), "hello all")
    assert result["ok"] is True
    assert len(calls) == 1
    parsed = parse_group_message(calls[0][2])
    assert parsed["renamed_from"] == []


def test_send_group_message_with_reply_carries_reference_on_every_leg(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    reply_to = {"id": "a" * 32, "excerpt": "0123456789abcdef"}
    result = node.send_group_message(group, "seconded", in_reply_to=reply_to)
    assert result["ok"] is True
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH]["delivered"] is True
    assert by_to[THIRD_HASH]["queued"] is True
    # The delivered leg carries the reference on the wire.
    assert len(calls) == 1
    assert parse_group_message(calls[0][2])["in_reply_to"] == reply_to
    # The queued leg keeps the reference in the outbox, so a retry
    # re-sends the quote.
    queued = node.mailbox.outbox_list()
    assert len(queued) == 1
    assert queued[0].in_reply_to == reply_to
    # One inbox record per send — not one per leg — so a wide fan-out
    # cannot evict sent DMs from the shared sent cap; the record
    # carries every leg id, so any leg can still be quoted.
    out_records = [
        entry
        for entry in node.inbox.export_document()["messages"]
        if entry.get("direction") == "out"
    ]
    assert len(out_records) == 1
    sent = out_records[0]
    assert sent["kind"] == "group"
    assert sent["group"] == group["id"]
    assert sent["in_reply_to"] == reply_to
    leg_ids = {leg["id"] for leg in result["results"]}
    assert set(sent["leg_ids"]) == leg_ids
    for leg_id in leg_ids:
        found = node.inbox.find(leg_id, group=group["id"])
        assert found is not None
        assert found["leg_ids"] == sent["leg_ids"]
    # Sent legs stay out of the received listing.
    assert node.inbox.list_messages() == []


def test_send_group_message_carries_location_on_every_leg(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    pin = {"lat": 34.05, "lon": -83.88, "name": "Rock Springs Park"}
    result = node.send_group_message(group, "meet here", location=pin)
    assert result["ok"] is True
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH]["delivered"] is True
    assert by_to[THIRD_HASH]["queued"] is True
    # The delivered leg carries the pin on the wire.
    assert len(calls) == 1
    assert parse_group_message(calls[0][2])["location"] == pin
    # The queued leg keeps the pin in the outbox, so a retry
    # re-sends it.
    queued = node.mailbox.outbox_list()
    assert len(queued) == 1
    assert queued[0].location == pin
    # The one sent record per fan-out carries the pin too.
    out_records = [
        entry
        for entry in node.inbox.export_document()["messages"]
        if entry.get("direction") == "out"
    ]
    assert len(out_records) == 1
    assert out_records[0]["location"] == pin


def test_send_group_message_carries_expiry_to_legs_and_queue(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    calls = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        calls.append((peer.hexhash, path, payload, deadline))
        return {"ok": True}

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    expires_at = time.time() + 300
    result = node.send_group_message(group, "vanish soon", expires_at=expires_at)
    assert result["ok"] is True
    # The delivered leg's payload carries the same deadline.
    assert len(calls) == 1
    parsed = parse_group_message(calls[0][2])
    assert parsed["text"] == "vanish soon"
    assert parsed["expires_at"] == expires_at
    # The queued leg keeps the message expiry, so the outbox (and any
    # sealed relay copy) drops it at the deadline, not at the queue TTL.
    queued = node.mailbox.outbox_list()
    assert len(queued) == 1
    assert queued[0].message_expires_at == expires_at
    assert queued[0].expires_at == expires_at


def test_send_group_message_expired_leg_is_not_delivered(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        if peer.hexhash == OTHER_HASH:
            return {"ok": True, "expired": True}
        raise AssertionError("only the reachable leg should be attempted")

    def fake_resolve(target, timeout=10.0):
        if target == OTHER_HASH:
            return _stub_peer(OTHER_HASH, "bob")
        raise NodeError("unreachable")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    result = node.send_group_message(
        group, "vanish soon", expires_at=time.time() + 300
    )
    assert result["ok"] is False
    by_to = {entry["to"]: entry for entry in result["results"]}
    expired_leg = by_to[OTHER_HASH]
    assert expired_leg.get("delivered") is not True
    assert expired_leg["expired"] is True
    assert "expired" in expired_leg["error"]
    # The receiver never stored it, so no read receipt can ever
    # verify: the send record is forgotten, like a refusal.
    assert node.mailbox.sent_record(expired_leg["id"]) is None
    assert by_to[THIRD_HASH]["queued"] is True


def test_send_group_message_expired_duplicate_still_counts_delivered(tmp_path):
    """Compatibility with pre-fix peers only.

    Current receivers always answer an expired group message with
    ``duplicate=False``, so this ``expired+duplicate`` response can only
    come from a peer that predates that change. Such a peer already saw
    the message, so the leg still counts as delivered.
    """
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        return {"ok": True, "expired": True, "duplicate": True}

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = (  # type: ignore[method-assign]
        lambda target, timeout=10.0: _stub_peer(OTHER_HASH, "bob")
    )
    result = node.send_group_message(
        group, "vanish soon", expires_at=time.time() + 300
    )
    assert result["ok"] is True
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH]["delivered"] is True
    # A duplicate the receiver already saw keeps its delivery
    # confirmation: the message did reach the peer once.
    assert (
        node.mailbox.sent_record(by_to[OTHER_HASH]["id"]) is not None
    )


def test_send_group_message_expired_leg_is_not_queued(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    node.resolve_peer = (  # type: ignore[method-assign]
        lambda target, timeout=10.0: (_ for _ in ()).throw(
            NodeError("unreachable")
        )
    )
    result = node.send_group_message(
        group, "too late", expires_at=time.time() - 1
    )
    assert result["ok"] is False
    # The deadline passed before any leg could be sent: queueing would
    # store entries the next prune removes undelivered, so the legs
    # report expired instead of queued.
    assert all(entry["expired"] is True for entry in result["results"])
    assert all(not entry.get("queued") for entry in result["results"])
    assert node.mailbox.outbox_list() == []


def test_send_group_message_expired_leg_past_deadline_is_not_queued(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()  # started enough for queueing
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    result = node.send_group_message(
        group, "too late", timeout=0.0, expires_at=time.time() - 1
    )
    assert result["ok"] is False
    assert all(entry["expired"] is True for entry in result["results"])
    assert all(not entry.get("queued") for entry in result["results"])
    assert node.mailbox.outbox_list() == []




def test_send_group_message_skips_self_and_records_refusal(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        from tau.node import NotAllowedError

        raise NotAllowedError("not allowed")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = lambda target, timeout=10.0: _stub_peer(  # type: ignore[method-assign]
        target, "peer"
    )
    result = node.send_group_message(group, "hello")
    # Neither leg is delivered or queued: both members refused, and the
    # sender never sends to itself. The fan-out reports failure.
    assert result["ok"] is False
    assert all(entry.get("error") == "not_allowed" for entry in result["results"])
    assert len(result["results"]) == 2
    assert node.mailbox.outbox_list() == []
    # A refused leg leaves no sent record behind: a later receipt
    # for its id must not verify.
    assert node.mailbox.sent_list() == []


def test_send_group_message_treats_not_a_member_as_final(tmp_path):
    from tau.node import NotAMemberError

    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        raise NotAMemberError("peer rejected the request: not a member")

    node._request = fake_request  # type: ignore[method-assign]
    node.resolve_peer = lambda target, timeout=10.0: _stub_peer(  # type: ignore[method-assign]
        target, "peer"
    )
    result = node.send_group_message(group, "hello")
    # A membership refusal is permanent: the legs are reported failed,
    # never queued for retry until their TTL.
    assert result["ok"] is False
    assert all(entry.get("error") == "not_a_member" for entry in result["results"])
    assert node.mailbox.outbox_list() == []


def test_send_group_message_keeps_results_when_outbox_full(tmp_path):
    from tau.mailbox import MailboxFull

    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )

    def unreachable(peer, path, payload, timeout, *, deadline=None):
        raise NodeError("unreachable")

    node._request = unreachable  # type: ignore[method-assign]
    node.resolve_peer = lambda target, timeout=10.0: _stub_peer(  # type: ignore[method-assign]
        target, "peer"
    )
    real_enqueue = node.mailbox.enqueue
    calls = {"n": 0}

    def flaky_enqueue(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] > 1:
            raise MailboxFull("outbox is full")
        return real_enqueue(*args, **kwargs)

    node.mailbox.enqueue = flaky_enqueue  # type: ignore[method-assign]
    result = node.send_group_message(group, "hello")
    # The first leg queued; the second leg's full outbox is a per-leg
    # failure, not a lost fan-out.
    assert result["ok"] is False
    assert len(result["results"]) == 2
    assert result["results"][0].get("queued") is True
    assert result["results"][1].get("ok") is False
    assert result["results"][1]["error"].startswith("could not queue")
    assert len(node.mailbox.outbox_list()) == 1
    # The queued leg is registered under its id (wire id and outbox
    # id are the same here); the leg that could not be queued leaves
    # no sent record behind.
    sent = node.mailbox.sent_list()
    assert len(sent) == 1
    assert sent[0]["to"] == OTHER_HASH
    assert sent[0]["id"] == result["results"][0]["id"]


def test_send_group_message_queues_legs_past_the_deadline(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )

    def no_request(peer, path, payload, timeout, *, deadline=None):
        raise AssertionError("leg attempted past the deadline")

    node._request = no_request  # type: ignore[method-assign]
    # A zero timeout leaves no budget for any attempt: every leg must
    # still reach the outbox instead of being dropped to the deadline,
    # so the members get the message on a later retry.
    result = node.send_group_message(group, "hello", timeout=0.0)
    assert result["ok"] is True
    assert len(result["results"]) == 2
    assert all(entry.get("queued") is True for entry in result["results"])
    queued = node.mailbox.outbox_list()
    assert len(queued) == 2
    assert all(entry.group_id == group["id"] for entry in queued)
    assert all(
        node.mailbox.sent_record(entry["id"]) is not None
        for entry in result["results"]
    )


def test_send_group_message_slow_first_leg_does_not_starve_later_legs(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    attempts = []

    def fake_resolve(target, timeout=10.0):
        return _stub_peer(target, "peer")

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        attempts.append(peer.hexhash)
        if peer.hexhash == OTHER_HASH:
            # An offline member's path wait consumes its whole leg
            # budget before the attempt fails.
            time.sleep(1.2)
            raise NodeError("no path")
        return {"ok": True}

    node.resolve_peer = fake_resolve  # type: ignore[method-assign]
    node._request = fake_request  # type: ignore[method-assign]
    # The roster is attempted in sorted order (OTHER before THIRD).
    # With a single fan-out-wide deadline, the first leg burning its
    # budget left every later member queued without an attempt — the
    # regression behind the flaky
    # test_three_nodes_exchange_group_messages integration failure,
    # where an offline member sorting first starved the online one.
    result = node.send_group_message(group, "hello", timeout=1.0)
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH]["queued"] is True
    assert by_to[THIRD_HASH]["delivered"] is True
    assert attempts == [OTHER_HASH, THIRD_HASH]


def test_send_group_message_rejects_oversized_text_before_any_leg(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    members = [OWN_HASH] + [f"{i:032x}" for i in range(1, 32)]
    group = node.groups.create("big", members, created_by=OWN_HASH)
    calls = []
    node._request = lambda peer, path, payload, timeout, **kwargs: calls.append(peer)  # type: ignore[method-assign]
    node.resolve_peer = lambda target, timeout=10.0: _stub_peer(  # type: ignore[method-assign]
        target, "peer"
    )
    # 2000 four-byte characters fit the DM text limit but exceed the
    # 8 KiB group request once the 32-member roster is included.
    with pytest.raises(NodeError, match="too large"):
        node.send_group_message(group, "\U0001d11e" * 2000)
    assert calls == []
    assert node.mailbox.outbox_list() == []


# -- group file fan-out ------------------------------------------------------


def _stub_group_send_file(node, *, fail_for=()):
    """Replace ``_send_file_bytes`` with a recorder; *fail_for* members raise."""
    calls = []

    def fake_send_file_bytes(
        target,
        data,
        name,
        digest,
        *,
        timeout=300.0,
        discover_timeout=None,
        deadline=None,
        forwarded_from=None,
        group=None,
        voice=False,
    ):
        calls.append(
            (target, name, timeout, discover_timeout, data, deadline, forwarded_from)
        )
        member = target if isinstance(target, str) else target.hexhash
        if member in fail_for:
            raise NodeError("unreachable")
        return {
            "ok": True,
            "id": f"{member[:8]}-transfer",
            "name": name,
            "size": len(data),
            "sha256": digest,
            "to": member,
        }

    node._send_file_bytes = fake_send_file_bytes  # type: ignore[method-assign]
    return calls


def test_send_group_file_fans_out_to_every_member(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    shared = tmp_path / "photo.png"
    shared.write_bytes(b"fake png bytes")
    calls = _stub_group_send_file(node)
    result = node.send_group_file(group, shared)
    assert result["ok"] is True
    assert result["group"] == group["id"]
    assert result["name"] == "weekend"
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert set(by_to) == {OTHER_HASH, THIRD_HASH}
    # The sender is skipped, and each leg is its own transfer.
    assert by_to[OTHER_HASH]["delivered"] is True
    assert by_to[OTHER_HASH]["id"] == f"{OTHER_HASH[:8]}-transfer"
    assert by_to[OTHER_HASH]["name"] == "photo.png"
    assert by_to[OTHER_HASH]["size"] == len(b"fake png bytes")
    assert by_to[THIRD_HASH]["delivered"] is True
    assert by_to[THIRD_HASH]["id"] != by_to[OTHER_HASH]["id"]
    assert len(calls) == 2
    assert {call[0] for call in calls} == {OTHER_HASH, THIRD_HASH}
    # Every leg carries the same bytes, read once up front.
    assert all(call[1] == "photo.png" for call in calls)
    assert all(call[4] == b"fake png bytes" for call in calls)
    # Each leg carries its own deadline, so one slow member cannot
    # consume another member's window.
    assert all(call[5] is not None for call in calls)
    # Nothing is queued: files are direct links only in v1.
    assert node.mailbox.outbox_list() == []


def test_send_group_file_keeps_going_after_a_failed_leg(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    shared = tmp_path / "notes.txt"
    shared.write_bytes(b"hello")
    calls = _stub_group_send_file(node, fail_for={OTHER_HASH})
    result = node.send_group_file(group, shared)
    assert result["ok"] is False
    by_to = {entry["to"]: entry for entry in result["results"]}
    assert by_to[OTHER_HASH].get("delivered") is None
    assert by_to[OTHER_HASH]["error"] == "unreachable"
    assert by_to[THIRD_HASH]["delivered"] is True
    assert len(calls) == 2
    assert node.mailbox.outbox_list() == []


def test_send_group_file_rejects_a_bad_file_before_any_leg(
    tmp_path, monkeypatch
):
    monkeypatch.setattr("tau.node.MAX_FILE_BYTES", 10)
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    big = tmp_path / "big.bin"
    big.write_bytes(b"x" * 11)
    calls = _stub_group_send_file(node)
    with pytest.raises(NodeError, match="outside the"):
        node.send_group_file(group, big)
    assert calls == []


def test_send_group_file_accepts_a_group_id_string(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    shared = tmp_path / "notes.txt"
    shared.write_bytes(b"hello")
    calls = _stub_group_send_file(node)
    result = node.send_group_file(group["id"], shared)
    assert result["ok"] is True
    assert [entry["to"] for entry in result["results"]] == [OTHER_HASH]
    assert len(calls) == 1


def test_send_group_file_self_only_group_sends_nowhere(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    shared = tmp_path / "notes.txt"
    shared.write_bytes(b"hello")
    calls = _stub_group_send_file(node)
    # A group needs at least two members to be created through the
    # store, so a self-only group only reaches the fan-out as a bare
    # record (a corrupt or hand-edited groups.json). The fan-out
    # must still be a no-op, not an error — and must never send to
    # this node itself.
    group = {"id": "a" * 64, "name": "solo", "members": [OWN_HASH]}
    result = node.send_group_file(group, shared)
    assert result["ok"] is True
    assert result["results"] == []
    assert calls == []


def test_send_group_file_timeout_zero_attempts_no_leg(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH], created_by=OWN_HASH
    )
    shared = tmp_path / "notes.txt"
    shared.write_bytes(b"hello")
    calls = _stub_group_send_file(node)
    result = node.send_group_file(group, shared, timeout=0.0)
    assert result["ok"] is False
    assert all(
        entry["error"] == "not attempted: group send time limit reached"
        for entry in result["results"]
    )
    assert calls == []


def test_deliver_entry_re_encodes_group_payload(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    entry = node.mailbox.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="retry me",
        group={
            "id": group["id"],
            "name": "weekend",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        },
    )
    seen = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        seen.append((path, parse_group_message(payload)))
        return {"ok": True}

    node._request = fake_request  # type: ignore[method-assign]
    assert node._deliver_entry(_stub_peer(OTHER_HASH), entry, 5.0) is True
    assert len(seen) == 1
    assert seen[0][0] == "/tau/group"
    assert seen[0][1]["text"] == "retry me"
    assert seen[0][1]["group"] == group["id"]
    assert node.mailbox.get_outbox(entry.id) is None


def test_deliver_entry_re_encodes_group_reply_reference(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    reply_to = {"id": "a" * 32, "excerpt": "0123456789abcdef"}
    entry = node.mailbox.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="seconded",
        group={
            "id": group["id"],
            "name": "weekend",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        },
        in_reply_to=reply_to,
    )
    seen = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        seen.append((path, parse_group_message(payload)))
        return {"ok": True}

    node._request = fake_request  # type: ignore[method-assign]
    assert node._deliver_entry(_stub_peer(OTHER_HASH), entry, 5.0) is True
    assert len(seen) == 1
    assert seen[0][1]["in_reply_to"] == reply_to


def test_deliver_entry_keeps_group_message_expiry(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    expires_at = time.time() + 300
    entry = node.mailbox.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="retry me, then vanish",
        expires_at=expires_at,
        group={
            "id": group["id"],
            "name": "weekend",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        },
    )
    assert entry.message_expires_at == expires_at
    seen = []

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        seen.append((path, parse_group_message(payload)))
        return {"ok": True}

    node._request = fake_request  # type: ignore[method-assign]
    assert node._deliver_entry(_stub_peer(OTHER_HASH), entry, 5.0) is True
    assert len(seen) == 1
    assert seen[0][1]["text"] == "retry me, then vanish"
    # A retry must not silently extend the message: the re-encoded
    # payload carries the original deadline.
    assert seen[0][1]["expires_at"] == expires_at


def test_deliver_entry_drops_expired_group_message(tmp_path):
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    entry = node.mailbox.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="too late",
        expires_at=time.time() + 300,
        group={
            "id": group["id"],
            "name": "weekend",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        },
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        return {"ok": True, "expired": True}

    node._request = fake_request  # type: ignore[method-assign]
    assert node._deliver_entry(_stub_peer(OTHER_HASH), entry, 5.0) is False
    # Terminal outcome: the entry leaves the outbox (a retry would be
    # dropped the same way) and is never reported delivered.
    assert node.mailbox.get_outbox(entry.id) is None
    assert entry.id not in node._delivered_ids


def test_deliver_entry_counts_expired_duplicate_group_message_delivered(tmp_path):
    """Compatibility with pre-fix peers only.

    Current receivers always answer an expired group message with
    ``duplicate=False``, so this ``expired+duplicate`` response can only
    come from a peer that predates that change. Such a peer already saw
    the message, so the queued entry still counts as delivered.
    """
    node = make_node(tmp_path)
    node.reticulum = object()
    group = node.groups.create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    entry = node.mailbox.enqueue(
        to=bytes.fromhex(OTHER_HASH),
        text="already there",
        expires_at=time.time() + 300,
        group={
            "id": group["id"],
            "name": "weekend",
            "creator": OWN_HASH,
            "members": [OWN_HASH, OTHER_HASH],
        },
    )

    def fake_request(peer, path, payload, timeout, *, deadline=None):
        return {"ok": True, "expired": True, "duplicate": True}

    node._request = fake_request  # type: ignore[method-assign]
    assert node._deliver_entry(_stub_peer(OTHER_HASH), entry, 5.0) is True
    assert node.mailbox.get_outbox(entry.id) is None
    assert entry.id in node._delivered_ids


# -- CLI ---------------------------------------------------------------------


def test_parser_group_arguments():
    parser = cli.build_parser()
    args = parser.parse_args(
        ["group", "create", "weekend", "--peer", "bob", "--peer", "carol"]
    )
    assert args.group_command == "create"
    assert args.group_name == "weekend"
    assert args.peer == ["bob", "carol"]

    send_args = parser.parse_args(["group", "send", "weekend", "hello all"])
    assert send_args.group_command == "send"
    assert send_args.group == "weekend"
    assert send_args.message == "hello all"
    assert send_args.expire is None

    # An option between the two positionals is an argparse quirk of
    # `group send` (pre-existing: `--timeout` does the same) — the
    # message goes before the flag, like every other option here.
    ephemeral = parser.parse_args(
        ["group", "send", "weekend", "vanish soon", "--expire", "5m"]
    )
    assert ephemeral.group_command == "send"
    assert ephemeral.expire == "5m"
    assert ephemeral.message == "vanish soon"

    send_file_args = parser.parse_args(
        ["group", "send-file", "weekend", "photo.png"]
    )
    assert send_file_args.group_command == "send-file"
    assert send_file_args.group == "weekend"
    assert str(send_file_args.path) == "photo.png"
    assert send_file_args.timeout == 300.0
    assert send_file_args.discover_timeout == 10.0

    list_args = parser.parse_args(["group", "list"])
    assert list_args.group_command == "list"

    delete_args = parser.parse_args(["group", "delete", "weekend"])
    assert delete_args.group_command == "delete"
    assert delete_args.group == "weekend"

    add_args = parser.parse_args(
        ["group", "add-member", "weekend", "--peer", "carol"]
    )
    assert add_args.group_command == "add-member"
    assert add_args.group == "weekend"
    assert add_args.peer == ["carol"]

    remove_args = parser.parse_args(
        ["group", "remove-member", "weekend", "--peer", "bob"]
    )
    assert remove_args.group_command == "remove-member"
    assert remove_args.group == "weekend"
    assert remove_args.peer == ["bob"]

    messages_args = parser.parse_args(["messages", "--group", "weekend"])
    assert messages_args.group == "weekend"


class _FakeGroupSendFileNode:
    """Stub TauNode for `tau group send-file`: canned fan-out results."""

    response: dict = {}

    def __init__(self, config, **kwargs):
        self.config = config
        self.groups = SimpleNamespace(
            find=lambda target: {"id": "a" * 64, "name": "weekend"}
        )
        self.calls: list = []

    def start(self, **kwargs):
        pass

    def stop(self):
        pass

    def send_group_file(self, group, path, **kwargs):
        self.calls.append((group, str(path), kwargs))
        return _FakeGroupSendFileNode.response


def _run_group_send_file(tmp_path, monkeypatch, argv, response):
    monkeypatch.setattr(cli, "TauNode", _FakeGroupSendFileNode)
    _FakeGroupSendFileNode.response = response
    shared = tmp_path / "photo.png"
    shared.write_bytes(b"fake png bytes")
    return cli.main(
        ["group", "send-file", "--data-dir", str(tmp_path / "node"), "weekend", str(shared), *argv]
    )


def test_group_send_file_cli_reports_empty_group(tmp_path, capsys, monkeypatch):
    code = _run_group_send_file(
        tmp_path,
        monkeypatch,
        [],
        {"ok": True, "group": "a" * 64, "name": "weekend", "results": []},
    )
    assert code == 0
    assert "has no other members" in capsys.readouterr().out


def test_group_send_file_cli_json_reports_failed_leg(tmp_path, capsys, monkeypatch):
    code = _run_group_send_file(
        tmp_path,
        monkeypatch,
        ["--json"],
        {
            "ok": False,
            "group": "a" * 64,
            "name": "weekend",
            "results": [
                {
                    "to": OTHER_HASH,
                    "to_name": "bob",
                    "delivered": True,
                    "id": "x" * 32,
                    "name": "photo.png",
                    "size": 15,
                    "sha256": "0" * 64,
                },
                {
                    "to": THIRD_HASH,
                    "to_name": "",
                    "ok": False,
                    "error": "unreachable",
                },
            ],
        },
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["results"][0]["delivered"] is True
    assert payload["results"][1]["error"] == "unreachable"


def test_group_list_on_empty_store(tmp_path, capsys):
    code = cli.main(["group", "list", "--data-dir", str(tmp_path / "node")])
    assert code == 0
    assert "No groups yet" in capsys.readouterr().out


def test_group_list_json(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    code = cli.main(
        ["group", "list", "--data-dir", str(tmp_path / "node"), "--json"]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1
    assert payload["groups"][0]["name"] == "weekend"
    assert len(payload["groups"][0]["members"]) == 2


def test_group_delete_via_cli(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    code = cli.main(
        ["group", "delete", "weekend", "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    assert "deleted group weekend" in capsys.readouterr().out
    # list_groups reloads from disk, so it sees the other process's delete.
    assert store.list_groups() == []
    assert (
        cli.main(["group", "delete", "weekend", "--data-dir", str(tmp_path / "node")])
        != 0
    )


def _seed_learned_group(tmp_path):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    group = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    return config, store, group


def test_group_leave_via_cli(tmp_path, capsys):
    _, store, group = _seed_learned_group(tmp_path)
    code = cli.main(
        ["group", "leave", "theirs", "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    assert "left group theirs" in capsys.readouterr().out
    assert store.list_groups() == []
    # list_groups/left_groups reload from disk, so they see the CLI's
    # leave; is_left alone reads the in-memory list.
    assert [entry["id"] for entry in store.left_groups()] == [group["id"]]
    # Leaving twice is not an error.
    code = cli.main(
        ["group", "leave", group["id"], "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    assert "already left" in capsys.readouterr().out
    # `group left` lists it, in text and JSON — the text listing prints
    # the full id, so it round-trips straight into `group rejoin`.
    code = cli.main(["group", "left", "--data-dir", str(tmp_path / "node")])
    assert code == 0
    out = capsys.readouterr().out
    assert group["id"] in out
    printed_id = out.strip().splitlines()[0].split(" ")[0]
    assert printed_id == group["id"]
    code = cli.main(
        ["group", "left", "--json", "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1
    assert payload["left"][0]["id"] == group["id"]
    # `group rejoin` restores it, and the next message pins it again.
    code = cli.main(
        ["group", "rejoin", printed_id, "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    assert "rejoined" in capsys.readouterr().out
    assert store.left_groups() == []
    assert (
        store.record(
            group["id"],
            "theirs",
            [OWN_HASH, OTHER_HASH, THIRD_HASH],
            creator=OTHER_HASH,
        )
        is not None
    )
    # --json leave round-trips.
    code = cli.main(
        ["group", "leave", "--json", "theirs", "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"left": group["id"], "name": "theirs"}
    # Unknown groups and never-left ids still error.
    assert (
        cli.main(["group", "leave", "nope", "--data-dir", str(tmp_path / "node")])
        != 0
    )
    assert (
        cli.main(
            ["group", "rejoin", "00" * 16, "--data-dir", str(tmp_path / "node")]
        )
        != 0
    )
    assert (
        cli.main(["group", "rejoin", "xyz", "--data-dir", str(tmp_path / "node")])
        != 0
    )
    assert "invalid group id" in capsys.readouterr().err


def test_group_leave_via_cli_leaves_pinned_successor_too(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    first = store.record(
        derive_group_id(OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    grown_id = derive_group_id(
        OTHER_HASH, "theirs", [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16]
    )
    store.record(
        grown_id,
        "theirs",
        [OWN_HASH, OTHER_HASH, THIRD_HASH, "12" * 16],
        creator=OTHER_HASH,
        sender=THIRD_HASH,
    )
    code = cli.main(
        ["group", "leave", "--json", "theirs", "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["left"] == first["id"]
    assert payload["also_left"] == [grown_id]
    assert store.list_groups() == []
    code = cli.main(
        ["group", "left", "--json", "--data-dir", str(tmp_path / "node")]
    )
    assert json.loads(capsys.readouterr().out)["count"] == 2


def test_group_leave_via_cli_resolves_32_char_name(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    group = store.record(
        derive_group_id(OTHER_HASH, "n" * 32, [OWN_HASH, OTHER_HASH, THIRD_HASH]),
        "n" * 32,
        [OWN_HASH, OTHER_HASH, THIRD_HASH],
        creator=OTHER_HASH,
    )
    code = cli.main(
        ["group", "leave", "n" * 32, "--data-dir", str(tmp_path / "node")]
    )
    assert code == 0
    assert store.list_groups() == []
    assert [entry["id"] for entry in store.left_groups()] == [group["id"]]


def test_group_leave_refuses_group_this_node_created(tmp_path, capsys):
    # No identity file in this data dir: the refusal must come from
    # the group's `local` flag alone, not from loading the identity.
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    store.create("mine", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    code = cli.main(["group", "leave", "mine", "--data-dir", str(tmp_path / "node")])
    assert code == 1
    assert "delete your own group" in capsys.readouterr().err
    assert len(store.list_groups()) == 1


class _FakeGroupNode:
    """Stub TauNode for `tau group add-member` / `remove-member`.

    Resolves peers from the on-disk registry only — no network — and
    answers as the group creator.
    """

    def __init__(self, config, **kwargs):
        self.config = config
        self.groups = GroupStore(config.groups_path)
        self.registry = PeerRegistry(config.peers_path)
        self.started = False
        self.announcements = []

    @property
    def destination_hexhash(self):
        return OWN_HASH

    def start(self, **kwargs):
        self.started = True

    def stop(self):
        self.started = False

    def announce_roster_change(
        self, group, *, added=(), removed=(), timeout=5.0, discover_timeout=None
    ):
        self.announcements.append(
            {"group": group, "added": list(added), "removed": list(removed)}
        )
        return [
            {"to": member, "delivered": True}
            for member in group["members"]
            if member != self.destination_hexhash
        ]

    def resolve_peer(self, target, timeout=10.0):
        peer = self.registry.resolve(target)
        if peer is None:
            raise NodeError(f"unknown peer: {target!r}")
        return peer


def _seed_group_cli(tmp_path, monkeypatch, members=(OWN_HASH, OTHER_HASH)):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    group = store.create("weekend", list(members), created_by=OWN_HASH)
    registry = PeerRegistry(config.peers_path)
    for hexhash, name in (
        (OWN_HASH, "alice"),
        (OTHER_HASH, "bob"),
        (THIRD_HASH, "carol"),
    ):
        registry.upsert(bytes.fromhex(hexhash), b"\x00" * 64, name=name)
    registry.save()
    monkeypatch.setattr(cli, "TauNode", _FakeGroupNode)
    return config, group


def test_group_add_member_via_cli(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(tmp_path, monkeypatch)
    code = cli.main(
        [
            "group",
            "add-member",
            "weekend",
            "--peer",
            "carol",
            "--data-dir",
            str(tmp_path / "node"),
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "carol added to group weekend" in out
    assert group["id"][:8] in out
    store = GroupStore(config.groups_path)
    assert len(store) == 1
    grown = store.list_groups()[0]
    assert grown["members"] == [OWN_HASH, OTHER_HASH, THIRD_HASH]
    assert grown["id"] == derive_group_id(
        OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH, THIRD_HASH]
    )
    assert store.get(group["id"]) is None


def test_group_remove_member_json(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(
        tmp_path, monkeypatch, members=(OWN_HASH, OTHER_HASH, THIRD_HASH)
    )
    code = cli.main(
        [
            "group",
            "remove-member",
            "weekend",
            "--peer",
            "carol",
            "--data-dir",
            str(tmp_path / "node"),
            "--json",
        ]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["previous_id"] == group["id"]
    assert [member["hash"] for member in payload["group"]["members"]] == [
        OWN_HASH,
        OTHER_HASH,
    ]
    assert payload["group"]["id"] == derive_group_id(
        OWN_HASH, "weekend", [OWN_HASH, OTHER_HASH]
    )
    store = GroupStore(config.groups_path)
    assert len(store) == 1


def test_group_remove_member_by_hash_without_registry(
    tmp_path, capsys, monkeypatch
):
    config, group = _seed_group_cli(
        tmp_path, monkeypatch, members=(OWN_HASH, OTHER_HASH, THIRD_HASH)
    )
    # Carol left the registry, but her hash is in the roster: resolving
    # her would wait out discovery, so removal by hash must not need it.
    # (The stub node raises for any peer it cannot resolve, so this test
    # fails outright without the roster fast path.)
    registry = PeerRegistry(config.peers_path)
    registry.forget(THIRD_HASH)
    registry.save()
    code = cli.main(
        [
            "group",
            "remove-member",
            "weekend",
            "--peer",
            THIRD_HASH,
            "--data-dir",
            str(tmp_path / "node"),
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "removed from group weekend" in out
    store = GroupStore(config.groups_path)
    assert store.list_groups()[0]["members"] == [OWN_HASH, OTHER_HASH]


def test_group_change_members_refusals(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(tmp_path, monkeypatch)
    data_dir = str(tmp_path / "node")
    store = GroupStore(config.groups_path)
    learned_id = derive_group_id(OTHER_HASH, "theirs", [OTHER_HASH, THIRD_HASH])
    store.record(
        learned_id, "theirs", [OTHER_HASH, THIRD_HASH], creator=OTHER_HASH
    )

    def _run(argv):
        code = cli.main([*argv, "--data-dir", data_dir])
        assert code != 0
        return capsys.readouterr().err

    assert "already a member" in _run(
        ["group", "add-member", "weekend", "--peer", "bob"]
    )
    assert "unknown peer" in _run(
        ["group", "add-member", "weekend", "--peer", "mallory"]
    )
    assert "only the creator" in _run(
        ["group", "add-member", "theirs", "--peer", "carol"]
    )
    assert "not a member" in _run(
        ["group", "remove-member", "weekend", "--peer", "carol"]
    )
    assert "cannot remove the creator" in _run(
        ["group", "remove-member", "weekend", "--peer", "alice"]
    )
    # Refusals leave the store untouched.
    assert store.list_groups() != []
    assert store.get(group["id"]) == group


def test_group_rename_via_cli(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(tmp_path, monkeypatch)
    code = cli.main(
        [
            "group",
            "rename",
            "weekend",
            "road trip",
            "--data-dir",
            str(tmp_path / "node"),
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "renamed group 'weekend' to 'road trip'" in out
    assert group["id"][:8] in out
    store = GroupStore(config.groups_path)
    assert len(store) == 1
    renamed = store.list_groups()[0]
    assert renamed["name"] == "road trip"
    assert renamed["id"] == derive_group_id(
        OWN_HASH, "road trip", [OWN_HASH, OTHER_HASH]
    )
    assert store.get(group["id"]) is None


def test_group_rename_json_and_same_name(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(tmp_path, monkeypatch)
    code = cli.main(
        [
            "group",
            "rename",
            "weekend",
            "road trip",
            "--data-dir",
            str(tmp_path / "node"),
            "--json",
        ]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["previous_id"] == group["id"]
    assert payload["group"]["name"] == "road trip"
    # Renaming to the current name is a no-op.
    code = cli.main(
        [
            "group",
            "rename",
            "road trip",
            "road trip",
            "--data-dir",
            str(tmp_path / "node"),
        ]
    )
    assert code == 0
    assert "already has that name" in capsys.readouterr().out
    store = GroupStore(config.groups_path)
    assert len(store) == 1


def test_group_rename_refusals(tmp_path, capsys, monkeypatch):
    config, group = _seed_group_cli(tmp_path, monkeypatch)
    data_dir = str(tmp_path / "node")
    store = GroupStore(config.groups_path)
    learned_id = derive_group_id(OTHER_HASH, "theirs", [OTHER_HASH, THIRD_HASH])
    store.record(
        learned_id, "theirs", [OTHER_HASH, THIRD_HASH], creator=OTHER_HASH
    )

    def _run(argv):
        code = cli.main([*argv, "--data-dir", data_dir])
        assert code != 0
        return capsys.readouterr().err

    assert "only the creator" in _run(["group", "rename", "theirs", "new"])
    assert "unknown group" in _run(["group", "rename", "nope", "new"])
    # Refusals leave the store untouched.
    assert store.get(group["id"]) == group
    assert len(store) == 2


def test_group_name_arguments_do_not_clobber_node_name():
    # The group name positional and the shared --name node option must
    # not share a destination: a rename (or create) that announced the
    # group name as the node name would misidentify the node to peers.
    parser = cli.build_parser()
    rename = parser.parse_args(["group", "rename", "weekend", "road trip"])
    assert rename.new_name == "road trip"
    assert getattr(rename, "name", None) is None
    create = parser.parse_args(["group", "create", "weekend", "--peer", "bob"])
    assert create.group_name == "weekend"
    assert getattr(create, "name", None) is None
    # --name still reaches the node name slot when it is given.
    named = parser.parse_args(
        ["--name", "alice", "group", "rename", "weekend", "road trip"]
    )
    assert named.name == "alice"
    assert named.new_name == "road trip"


def test_messages_group_filter(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    inbox = Inbox(config.inbox_path)
    group = GroupStore(config.groups_path).create(
        "weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH
    )
    inbox.append(
        {
            "from": "bob",
            "destination": OTHER_HASH,
            "text": "group hello",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "g-1",
            "kind": "group",
            "group": group["id"],
            "group_name": "weekend",
        }
    )
    inbox.append(
        {
            "from": "bob",
            "destination": OTHER_HASH,
            "text": "plain hello",
            "sent_at": 11.0,
            "received_at": 21.0,
            "id": "m-1",
        }
    )
    code = cli.main(
        [
            "messages",
            "--group",
            "weekend",
            "--data-dir",
            str(tmp_path / "node"),
            "--json",
        ]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1
    assert payload["messages"][0]["text"] == "group hello"

    code = cli.main(
        [
            "messages",
            "--group",
            "nope",
            "--data-dir",
            str(tmp_path / "node"),
            "--json",
        ]
    )
    assert code != 0


def test_visible_reactions_hides_all_when_no_roster_pinned():
    # CodeRabbit Major: with no roster pinned there is no membership
    # to verify, so nothing displays — a stored reaction from a
    # non-member must not surface through an imported copy just
    # because the group was never pinned.  Once a roster pins, the
    # filter keeps members and drops outsiders, as before.
    from tau.groups import visible_reactions

    reactions = [
        {"reactor": "aa" * 16, "reaction": "👍"},
        {"destination": "bb" * 16, "reaction": "👎"},
    ]
    assert visible_reactions(reactions, None) == []
    assert visible_reactions(reactions, {"aa" * 16}) == [reactions[0]]


def test_messages_group_filter_spans_rename(tmp_path, capsys):
    config = TauConfig.resolve(data_dir=tmp_path / "node", name="alice")
    store = GroupStore(config.groups_path)
    group = store.create("weekend", [OWN_HASH, OTHER_HASH], created_by=OWN_HASH)
    inbox = Inbox(config.inbox_path)
    inbox.append(
        {
            "from": "bob",
            "destination": OTHER_HASH,
            "text": "before the rename",
            "sent_at": 10.0,
            "received_at": 20.0,
            "id": "g-1",
            "kind": "group",
            "group": group["id"],
            "group_name": "weekend",
        }
    )
    store.rename(group["id"], "road trip", created_by=OWN_HASH)
    inbox.append(
        {
            "from": "bob",
            "destination": OTHER_HASH,
            "text": "after the rename",
            "sent_at": 11.0,
            "received_at": 21.0,
            "id": "g-2",
            "kind": "group",
            "group": store.find("road trip")["id"],
            "group_name": "road trip",
        }
    )
    code = cli.main(
        [
            "messages",
            "--group",
            "road trip",
            "--data-dir",
            str(tmp_path / "node"),
            "--json",
        ]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 2
    assert [item["text"] for item in payload["messages"]] == [
        "after the rename",
        "before the rename",
    ]
