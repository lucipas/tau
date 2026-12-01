"""Wire protocol for tau.

Every tau node announces a single Reticulum destination named
``tau.node.<identity-hash>``.  Small, signed JSON announcements advertise the
node name.  Once a peer is known, messages are exchanged as requests over an
encrypted Reticulum ``Link``:

    /tau/ping     -> liveness and clock information
    /tau/info     -> static node information
    /tau/message  -> deliver a text message (optionally tagged with a
                     kind, default ``chat``), echo it back
    /tau/file     -> offer a small file transfer (signed header first;
                    the bytes follow over an RNS Resource on the same link)
    /tau/peers    -> ask a peer which peers it has heard from; the answer
                    carries each peer's public key, so the receiver can verify
                    the key derives the reported destination hash (peer exchange)
    /tau/profile  -> ask a peer for its signed public profile; the answer
                    carries the profile document, or nothing when the peer
                    has none (or none newer than the version asked about)
    /tau/typing   -> ephemeral typing indicator for a DM or a group;
                    live-only, never queued or stored

Payloads are JSON encoded as UTF-8 and deliberately size limited: a compromised
or buggy peer must not be able to make us buffer large amounts of data.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
import time
import uuid
from typing import Any, Dict, List, Optional

import RNS

from . import __version__

APP_NAME = "tau"
ASPECT = "node"
ASPECT_FILTER = f"{APP_NAME}.{ASPECT}"
PROTOCOL_VERSION = 1

DEFAULT_TCP_PORT = 4343

MAX_NAME_LENGTH = 48
MAX_MESSAGE_CHARS = 2000
# Message kinds (``tau send --kind``): a short lowercase slug tagging what
# a DM is for — ``chat`` is plain conversation, anything else is a typed
# message a receiver can filter on.  The wire field is optional so old
# peers keep working: a payload without a kind is a chat message.
DEFAULT_MESSAGE_KIND = "chat"
# A private note to self (``tau note``): stored in the local inbox, never
# sent, so it is a record kind like ``group``/``file`` rather than a wire
# kind — see ``_RESERVED_MESSAGE_KINDS`` below.
NOTE_KIND = "note"
MAX_MESSAGE_KIND_LENGTH = 32
# ASCII only: str.isalnum() accepts non-ASCII letters (e.g. "é"), which
# would break the documented slug grammar for consumers that enforce it.
_MESSAGE_KIND_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
# ``group`` and ``file`` are inbox record types, not message kinds: a
# direct message tagged with either would fail inbox validation (a
# "group" text record needs a roster, a "file" one needs file fields)
# and be silently lost — `_record_received` swallows the failure while
# the sender already got success and the seen-id blocks a retry.  So
# they are reserved here, at the one choke point every kind passes
# through, and the wire parser rejects them the same way.  ``note`` is
# reserved the same way: a note is local-only by design (``tau note``
# writes it straight into the inbox), so a peer must not be able to
# send one — a note-kind payload on the wire is rejected, and
# `tau send --kind note` is refused.
_RESERVED_MESSAGE_KINDS = frozenset({"group", "file", "note"})
# A reaction is one unicode emoji or a short text token (``+1``, ``lol``) —
# never an image or a URL.  32 characters leaves room for a multi-codepoint
# emoji sequence while keeping the reaction far inside the request budget.
MAX_REACTION_CHARS = 32
MAX_REQUEST_BYTES = 8 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
ANNOUNCE_MAX_BYTES = 256

# Store-and-forward mail: a sealed (encrypted + signed) message blob is
# larger than a plain message — the plaintext envelope plus Reticulum
# encryption overhead, base64 wrapped for JSON transport — so the mail
# paths get a bigger, separate budget.  Every handler still enforces its
# own per-path limit when parsing.
MAX_MAIL_REQUEST_BYTES = 24 * 1024
MAX_MAIL_BLOB_BYTES = 12 * 1024
MAX_MAIL_TTL = 30 * 24 * 60 * 60

# File transfer: one small file per transfer, direct links only (no
# store-and-forward in v1).  The receiver verifies the SHA-256 of the
# assembled bytes against the signed offer, so the cap also bounds how
# much an accepted-but-spoofed advertisement can make a node buffer.
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_FILE_NAME_LENGTH = 255

REQUEST_PING = "/tau/ping"
REQUEST_INFO = "/tau/info"
REQUEST_MESSAGE = "/tau/message"
REQUEST_FILE = "/tau/file"
REQUEST_MEDIA = "/tau/media"
REQUEST_READ = "/tau/read"
REQUEST_REACT = "/tau/react"
REQUEST_RETRACT = "/tau/dm/retract"
REQUEST_DM_EDIT = "/tau/dm/edit"
REQUEST_PEERS = "/tau/peers"
REQUEST_PROFILE = "/tau/profile"
REQUEST_FOLLOWS = "/tau/follows"
REQUEST_PAGE = "/tau/page"
REQUEST_PAGE_FILE = "/tau/page/file"
REQUEST_MAIL_STORE = "/tau/mail/store"
REQUEST_MAIL_FETCH = "/tau/mail/fetch"
REQUEST_GROUP_MESSAGE = "/tau/group"
REQUEST_TYPING = "/tau/typing"
REQUEST_PATHS = (
    REQUEST_PING,
    REQUEST_INFO,
    REQUEST_MESSAGE,
    REQUEST_FILE,
    REQUEST_MEDIA,
    REQUEST_READ,
    REQUEST_REACT,
    REQUEST_RETRACT,
    REQUEST_DM_EDIT,
    REQUEST_PEERS,
    REQUEST_PROFILE,
    REQUEST_FOLLOWS,
    REQUEST_PAGE,
    REQUEST_PAGE_FILE,
    REQUEST_MAIL_STORE,
    REQUEST_MAIL_FETCH,
    REQUEST_GROUP_MESSAGE,
    REQUEST_TYPING,
)

# Group DMs: a fixed roster, carried in every group message so a
# recipient that has never seen the group can learn (and pin) it.
MAX_GROUP_NAME_LENGTH = 48
MAX_GROUP_MEMBERS = 32
MIN_GROUP_MEMBERS = 2
# A read receipt names at most this many message ids; a receipt is
# batched, but a compromised peer must not make the sender buffer an
# unbounded list.
MAX_READ_IDS = 100


class ProtocolError(ValueError):
    """Raised when a peer sends a malformed or oversized payload."""


def _clean_text(value: str, allow_newlines: bool = False) -> str:
    """Drop control characters, including terminal escape sequences."""
    allowed_whitespace = "\n\t" if allow_newlines else ""
    return "".join(
        char for char in value if char in allowed_whitespace or char.isprintable()
    )


def sanitize_name(name: Any, fallback: str = "anonymous") -> str:
    """Normalise a human readable node name."""
    if not isinstance(name, str):
        return fallback
    cleaned = " ".join(_clean_text(name).split())
    cleaned = cleaned[:MAX_NAME_LENGTH].strip()
    return cleaned or fallback


def normalize_message(text: Any) -> str:
    """Validate and normalise an outgoing or incoming message body."""
    if not isinstance(text, str):
        raise ProtocolError("message text must be a string")
    cleaned = _clean_text(text, allow_newlines=True).strip()
    if not cleaned:
        raise ProtocolError("message text must not be empty")
    if len(cleaned) > MAX_MESSAGE_CHARS:
        raise ProtocolError(f"message is longer than {MAX_MESSAGE_CHARS} characters")
    return cleaned


def normalize_message_kind(kind: Any) -> str:
    """Validate a message kind slug, defaulting an absent one to chat.

    A kind is a short ASCII lowercase slug (``[a-z0-9][a-z0-9_-]*``,
    at most 32 characters) so it is safe to print, compare and filter
    on.  ``None`` — the local default — means plain chat.  ``group``,
    ``file`` and ``note`` are reserved: they name inbox record types,
    and a direct message carrying any of them could never be stored.
    """
    if kind is None:
        return DEFAULT_MESSAGE_KIND
    if not isinstance(kind, str):
        raise ProtocolError("message kind must be a string")
    cleaned = kind.strip().lower()
    if _MESSAGE_KIND_RE.fullmatch(cleaned) is None:
        raise ProtocolError(
            "message kind must match [a-z0-9][a-z0-9_-]{0,31}"
        )
    if cleaned in _RESERVED_MESSAGE_KINDS:
        raise ProtocolError(f"message kind {cleaned!r} is reserved")
    return cleaned


def kind_from_wire(payload: Dict[str, Any]) -> str:
    """Kind from a peer payload: absent means chat, present must be valid.

    An explicit ``null`` is malformed, not chat — only a missing key
    gets the default, so a peer cannot smuggle an invalid kind past
    validation by sending ``null``.
    """
    if "kind" not in payload:
        return DEFAULT_MESSAGE_KIND
    kind = payload["kind"]
    if kind is None:
        raise ProtocolError("message kind must be a string")
    return normalize_message_kind(kind)


def encode(obj: Any, *, max_bytes: Optional[int] = None) -> bytes:
    """Encode *obj* as compact UTF-8 JSON, enforcing an optional size limit."""
    try:
        data = json.dumps(
            obj,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"could not encode payload: {exc}") from exc
    if max_bytes is not None and len(data) > max_bytes:
        raise ProtocolError(
            f"payload of {len(data)} bytes exceeds the {max_bytes} byte limit"
        )
    return data


def decode(raw: Any, *, max_bytes: int = MAX_RESPONSE_BYTES) -> Dict[str, Any]:
    """Decode a JSON object received from a peer."""
    if isinstance(raw, dict):
        # Reticulum's request API may hand back an already unpacked object.
        return raw
    if isinstance(raw, str):
        data = raw.encode("utf-8")
    elif isinstance(raw, (bytes, bytearray, memoryview)):
        data = bytes(raw)
    else:
        raise ProtocolError(f"expected bytes, got {type(raw).__name__}")
    if len(data) > max_bytes:
        raise ProtocolError(
            f"payload of {len(data)} bytes exceeds the {max_bytes} byte limit"
        )
    try:
        obj = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProtocolError(f"invalid JSON payload: {exc}") from exc
    if not isinstance(obj, dict):
        raise ProtocolError("payload must be a JSON object")
    return obj


def build_announce(name: str, *, profile_version: Optional[int] = None) -> bytes:
    """Build the compact app_data advertised in a Reticulum announce.

    ``profile_version`` is the author's current public-profile
    revision, when one is published: a single small integer is all
    the 256-byte budget can spare — the profile itself is fetched
    over a link (``/tau/profile``) by peers that see a newer version
    than the one they hold.  ``None`` (no profile) omits the field,
    so peers that predate profiles keep working.
    """
    payload = {
        "v": PROTOCOL_VERSION,
        "name": sanitize_name(name),
        "proto": APP_NAME,
        "caps": ["message", "ping", "peers", "mail", "file", "read"],
    }
    if (
        isinstance(profile_version, int)
        and not isinstance(profile_version, bool)
        and profile_version >= 1
    ):
        payload["pv"] = profile_version
    data = encode(payload)
    # Reticulum announces have a very small payload budget.  Shorten the name
    # rather than dropping the announcement entirely.
    while len(data) > ANNOUNCE_MAX_BYTES and len(payload["name"]) > 1:
        payload["name"] = payload["name"][:-1]
        data = encode(payload)
    if len(data) > ANNOUNCE_MAX_BYTES:  # pragma: no cover - defensive
        raise ProtocolError("announce payload exceeds the Reticulum budget")
    return data


def parse_announce(app_data: Any) -> Dict[str, Any]:
    """Parse announce app_data, tolerating older or foreign payloads."""
    if not app_data:
        return {
            "v": 0,
            "name": "unknown",
            "proto": None,
            "caps": [],
            "profile_version": None,
        }
    try:
        payload = decode(app_data, max_bytes=ANNOUNCE_MAX_BYTES)
    except ProtocolError:
        return {
            "v": 0,
            "name": "unknown",
            "proto": None,
            "caps": [],
            "profile_version": None,
        }

    caps = payload.get("caps")
    if not isinstance(caps, list):
        caps = []
    profile_version = payload.get("pv")
    if (
        isinstance(profile_version, bool)
        or not isinstance(profile_version, int)
        or profile_version < 1
    ):
        profile_version = None
    return {
        "v": payload.get("v") if isinstance(payload.get("v"), int) else 0,
        "name": sanitize_name(payload.get("name")),
        "proto": payload.get("proto")
        if isinstance(payload.get("proto"), str)
        else None,
        "caps": [cap for cap in caps if isinstance(cap, str)][:16],
        "profile_version": profile_version,
    }


def _clean_expires_at(value: Any) -> Optional[float]:
    """Validate an optional message expiry timestamp.

    ``None`` (absent) means the message never expires.  A present value
    must be a finite number; anything else is a malformed payload.
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtocolError("expires_at must be a finite number")
    try:
        expires_at = float(value)
    except (OverflowError, ValueError) as exc:
        raise ProtocolError("expires_at must be a finite number") from exc
    if not math.isfinite(expires_at):
        raise ProtocolError("expires_at must be a finite number")
    return expires_at


def generate_message_id() -> str:
    """Return a fresh random message identifier (32 hex characters)."""
    return uuid.uuid4().hex


def generate_group_id() -> str:
    """Return a fresh random group identifier (32 hex characters)."""
    return uuid.uuid4().hex


def derive_group_id(creator: str, name: str, members: List[str]) -> str:
    """Derive a group's id from its creator, name and roster.

    The id commits to the roster: a message carrying a different roster
    for the same id cannot verify, so a member cannot fork a group id
    onto a recipient that has not seen it yet — the recipient pins the
    roster that matches the id, and only that roster.  Creating a group
    with a fresh id and an arbitrary roster is still possible, but that
    is unsolicited group creation, gated by the DM allow-list exactly
    like a direct message from a stranger.
    """
    canonical = "\n".join(
        [
            _clean_hexhash(creator, "creator"),
            sanitize_group_name(name),
            *[member.lower() for member in sorted(_clean_member_list(members))],
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def sanitize_group_name(name: Any, fallback: str = "group") -> str:
    """Normalise a human readable group name."""
    if not isinstance(name, str):
        return fallback
    cleaned = " ".join(_clean_text(name).split())
    cleaned = cleaned[:MAX_GROUP_NAME_LENGTH].strip()
    return cleaned or fallback


MAX_GROUP_TOPIC_LENGTH = 140


# Secret groups (#471): a roster attestation binds an opaque group id to
# its name and roster when the id itself cannot — the creator signs the
# canonical ``{group, name, creator, members}`` tuple with their identity,
# and the attestation carries the creator's public key, so any recipient
# can verify it without prior knowledge of the creator: the key must
# hash to the claimed creator destination, and the signature must verify
# over the sorted roster.  A recipient pins the first attestation seen
# for an id and rejects legs whose roster or name disagrees with it, so
# the attestation restores the anti-fork property derivation used to
# give (see :func:`derive_group_id`): only the creator can bind a
# roster to an id, and a member cannot fork an id onto a recipient that
# has not seen it.  The wire field is ``roster_attestation`` on a
# ``group_message`` payload, and the same dict rides in the sealed
# envelope's group block for relayed legs.
ROSTER_ATTESTATION_TYPE = "roster-attestation"


def mint_roster_attestation(
    identity: RNS.Identity,
    *,
    group_id: str,
    name: str,
    creator: str,
    members: List[str],
) -> Dict[str, Any]:
    """Sign a roster attestation for a secret group (see above).

    Raises :class:`ProtocolError` when the inputs are invalid, the
    signer is not the claimed creator, or the identity cannot sign.
    """
    if identity is None:
        raise ProtocolError("roster attestation needs an identity")
    try:
        group = _clean_hexhash(group_id, "group")
        creator = _clean_hexhash(creator, "creator")
        members = sorted(_clean_member_list(members))
    except ProtocolError as exc:
        raise ProtocolError(f"invalid roster attestation: {exc}") from exc
    if creator not in members:
        raise ProtocolError("group creator must be a member of the group")
    creator_key = identity.get_public_key()
    if creator_key is None or len(creator_key) != 64:
        raise ProtocolError("creator identity has no public key to attest with")
    if RNS.Destination.hash(identity, APP_NAME, ASPECT).hex() != creator:
        raise ProtocolError(
            "roster attestation must be signed by the group creator"
        )
    unsigned = {
        "v": 1,
        "type": ROSTER_ATTESTATION_TYPE,
        "group": group,
        "name": sanitize_group_name(name),
        "creator": creator,
        "creator_key": creator_key.hex(),
        "members": members,
    }
    signature = identity.sign(encode(unsigned))
    if signature is None:  # pragma: no cover - identity without private keys
        raise ProtocolError("creator identity cannot sign")
    return {
        **unsigned,
        "sig": base64.b64encode(signature).decode("ascii"),
    }


def verify_roster_attestation(raw: Any) -> Optional[Dict[str, Any]]:
    """Verify a roster attestation; the cleaned dict, or ``None``.

    The attestation is self-contained: the carried public key must
    hash to the claimed creator destination, and the signature must
    verify over the canonical unsigned payload.  Anything malformed,
    mismatched or forged returns ``None`` instead of raising, so
    callers can decide whether a bad attestation rejects the message
    or drops the field.
    """
    if not isinstance(raw, dict):
        return None
    if raw.get("v") != 1 or raw.get("type") != ROSTER_ATTESTATION_TYPE:
        return None
    try:
        group = _clean_hexhash(raw.get("group"), "group")
        creator = _clean_hexhash(raw.get("creator"), "creator")
        members = sorted(_clean_member_list(raw.get("members")))
    except ProtocolError:
        return None
    name = sanitize_group_name(raw.get("name"))
    if creator not in members:
        return None
    creator_key = raw.get("creator_key")
    if not isinstance(creator_key, str) or len(creator_key) != 128:
        return None
    try:
        key_bytes = bytes.fromhex(creator_key)
    except ValueError:
        return None
    signature_text = raw.get("sig")
    if not isinstance(signature_text, str) or not signature_text:
        return None
    try:
        signature = base64.b64decode(signature_text, validate=True)
    except (binascii.Error, ValueError):
        return None
    # Load the carried key into a keyless identity: RNS 1.4.1's
    # ``load_public_key`` returns ``None`` even on success, so the
    # hash is the version-tolerant success signal (see
    # :func:`tau.identity.load_public_key`).
    creator_identity = RNS.Identity(create_keys=False)
    loaded = creator_identity.load_public_key(key_bytes)
    if loaded is False or creator_identity.hash is None:
        return None
    if (
        RNS.Destination.hash(creator_identity, APP_NAME, ASPECT).hex()
        != creator
    ):
        return None
    unsigned = {
        "v": 1,
        "type": ROSTER_ATTESTATION_TYPE,
        "group": group,
        "name": name,
        "creator": creator,
        "creator_key": creator_key.lower(),
        "members": members,
    }
    try:
        verified = creator_identity.validate(signature, encode(unsigned))
    except Exception:
        return None
    if not verified:
        return None
    return {**unsigned, "sig": signature_text}


def roster_attestation_matches(
    attestation: Dict[str, Any],
    *,
    group_id: str,
    name: str,
    creator: str,
    members: List[str],
) -> bool:
    """True when a verified attestation binds this id, name and roster."""
    try:
        group = _clean_hexhash(group_id, "group")
        creator = _clean_hexhash(creator, "creator")
        members = sorted(_clean_member_list(members))
    except ProtocolError:
        return False
    return (
        attestation.get("group") == group
        and attestation.get("name") == sanitize_group_name(name)
        and attestation.get("creator") == creator
        and attestation.get("members") == members
    )


def clean_group_topic(value: Any) -> str:
    """Normalise a group topic: short printable single-line text.

    Anything absent, blank or non-text cleans to ``""`` (no topic); a
    longer value is truncated, mirroring :func:`sanitize_group_name`.
    Callers that must refuse an over-long topic instead check the
    length before cleaning.
    """
    if not isinstance(value, str):
        return ""
    cleaned = " ".join(_clean_text(value).split())
    return cleaned[:MAX_GROUP_TOPIC_LENGTH].strip()


def _clean_member_list(value: Any) -> List[str]:
    """Validate a group roster: 2-32 unique 32-hex destination hashes."""
    if not isinstance(value, list):
        raise ProtocolError("members must be a list of destination hashes")
    members: List[str] = []
    for member in value:
        members.append(_clean_hexhash(member, "member"))
    if len(members) < MIN_GROUP_MEMBERS:
        raise ProtocolError(
            f"a group needs at least {MIN_GROUP_MEMBERS} members"
        )
    if len(members) > MAX_GROUP_MEMBERS:
        raise ProtocolError(
            f"a group has at most {MAX_GROUP_MEMBERS} members"
        )
    if len(set(members)) != len(members):
        raise ProtocolError("group members must be unique")
    return members


def _clean_renamed_from(value: Any) -> List[str]:
    """Validate a rename lineage: predecessor group ids, newest first.

    An absent lineage is ``[]``; a malformed one raises
    :class:`ProtocolError`, like a malformed roster.
    """
    if value is None:
        return []
    if not isinstance(value, list):
        raise ProtocolError("renamed_from must be a list of group ids")
    cleaned: List[str] = []
    for entry in value:
        cleaned.append(_clean_hexhash(entry, "renamed_from"))
    if len(set(cleaned)) != len(cleaned):
        raise ProtocolError("renamed_from must not repeat a group id")
    return cleaned


def encode_group_message(
    text: str,
    *,
    message_id: Optional[str] = None,
    group_id: str,
    group_name: str,
    creator: str,
    members: List[str],
    sent_at: Optional[float] = None,
    group_topic: Optional[str] = None,
    group_topic_sent_at: Optional[float] = None,
    group_announcements_only: Optional[bool] = None,
    group_announcements_sent_at: Optional[float] = None,
    renamed_from: Optional[List[str]] = None,
    in_reply_to: Optional[Dict[str, Any]] = None,
    expires_at: Optional[float] = None,
    edited_at: Optional[float] = None,
    poll_options: Optional[List[str]] = None,
    poll_multiple: Optional[bool] = None,
    poll_vote: Optional[Dict[str, Any]] = None,
    poll_close: Optional[Dict[str, Any]] = None,
    poll_unvote: Optional[Dict[str, Any]] = None,
    location: Optional[Dict[str, Any]] = None,
    beacon: Optional[Dict[str, Any]] = None,
    contact: Optional[Dict[str, Any]] = None,
    roster_attestation: Optional[Dict[str, Any]] = None,
) -> bytes:
    """Encode a group chat message for the ``/tau/group`` request.

    The roster rides in every message, signed by the link identity of
    the sender (the same authentication as a direct message), so a
    recipient that has never seen the group can learn and pin it.  The
    group id is derived from the creator, name and roster (see
    :func:`derive_group_id`), so the roster a message carries must match
    the id it claims.  ``roster_attestation`` carries the creator-signed
    binding instead, for a secret group whose id is opaque (see
    :func:`mint_roster_attestation`): it must verify and match the
    group, name, creator and roster, or the message is refused to
    encode.  ``group_topic`` rides along when given (``""``
    clears it); ``None`` omits it, for senders that predate topics.
    ``group_topic_sent_at`` is the time the topic was set on the
    sender's clock, so the recipient judges the topic by its own
    timestamp rather than the message's send time; ``None`` omits it
    and the recipient falls back to ``sent_at``.
    ``group_announcements_only`` rides along when given: ``True``
    means only the group's creator may post, ``False`` lifts it;
    ``None`` omits it, for senders that predate announcements-only
    groups.  ``group_announcements_sent_at`` is the time the setting
    was changed on the sender's clock, judged the same way as the
    topic's timestamp.
    the id it claims.  ``renamed_from`` carries the group's rename
    lineage (predecessor ids, newest first) when the group was renamed:
    a member that still holds a predecessor learns from this message
    that it was superseded, so it does not keep sending to an id the
    creator retired.  ``in_reply_to`` optionally names the earlier
    message in the group this one quotes, exactly like a direct
    message (see :func:`clean_in_reply_to`).

    ``expires_at`` is an optional sender-set expiry (epoch seconds),
    exactly like a direct message: the receiver shows the deadline and
    purges the message once it passes.

    ``edited_at`` is the signed send time of the edit that rewrote
    this text (epoch seconds): a re-queued edited leg carries it, so
    the recipient stores it as the record's ``edited_at`` and a
    replayed older edit cannot rewind it.  ``None`` omits it.

    ``poll_options`` makes this message a poll: the text is the
    question and the options ride alongside it (validated structurally
    here; the 2-8 distinct, normalised rule is enforced where a poll
    is created).  ``poll_multiple`` marks that poll multiple-choice:
    voters may pick several options, and a vote then carries the
    full set in ``options`` beside the first choice in ``option``
    (see :func:`clean_group_poll_vote`) — a peer that predates
    multiple polls ignores the flag and counts the one choice.
    ``poll_vote`` casts a vote for one option of the
    poll its target names, ``poll_close`` closes that poll, and
    ``poll_unvote`` withdraws the sender's standing vote on that
    poll — the text of any of them still reads as a plain message on
    a client that predates polls.  Only one of the four may be set.

    ``location`` optionally pins a place on the message (see
    :func:`clean_location`): a pin without coordinates is rejected,
    so a caller cannot send a location message that renders nowhere.
    ``contact`` optionally shares a peer's contact card on the
    message (see :func:`clean_contact`): a card without a name or a
    valid destination hash is rejected, so a caller cannot send a
    contact message that renders nowhere.
    ``beacon`` optionally marks the message as one update of a live
    beacon (see :func:`clean_beacon`), exactly like a direct message:
    it rides with the pin on every leg, so each member can tell a
    live update from a one-off pin.
    """
    if sum(
        field is not None
        for field in (poll_options, poll_vote, poll_close, poll_unvote)
    ) > 1:
        raise ProtocolError(
            "a group message can carry only one of poll_options, "
            "poll_vote, poll_close, poll_unvote"
        )
    cleaned_options = None
    if poll_options is not None:
        cleaned_options = _clean_group_poll_options_or_none(poll_options)
        if cleaned_options is None:
            raise ProtocolError("poll options must be a list of short strings")
    cleaned_vote = None
    if poll_vote is not None:
        cleaned_vote = clean_group_poll_vote(poll_vote)
    cleaned_close = None
    if poll_close is not None:
        cleaned_close = clean_group_poll_target(poll_close)
    cleaned_unvote = None
    if poll_unvote is not None:
        cleaned_unvote = clean_group_poll_unvote(poll_unvote)
    payload = {
        "type": "group_message",
        "v": PROTOCOL_VERSION,
        "text": normalize_message(text),
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
        "group": _clean_hexhash(group_id, "group"),
        "group_name": sanitize_group_name(group_name),
        "creator": _clean_hexhash(creator, "creator"),
        "members": _clean_member_list(members),
    }
    if roster_attestation is not None:
        attestation = verify_roster_attestation(roster_attestation)
        if attestation is None or not roster_attestation_matches(
            attestation,
            group_id=group_id,
            name=group_name,
            creator=creator,
            members=members,
        ):
            raise ProtocolError(
                "roster attestation does not verify for this group"
            )
        payload["roster_attestation"] = attestation
    if group_topic is not None:
        payload["group_topic"] = clean_group_topic(group_topic)
    if group_topic_sent_at is not None:
        try:
            topic_at = float(group_topic_sent_at)
        except (TypeError, ValueError, OverflowError):
            topic_at = None
        if topic_at is not None and math.isfinite(topic_at):
            payload["group_topic_sent_at"] = topic_at
    if group_announcements_only is not None:
        payload["group_announcements_only"] = bool(group_announcements_only)
        # The stamp always rides with the flag: a group that was
        # never toggled has no stamp, so it rides as 0.0 — older
        # than any real change, so a later toggle still wins and a
        # queued copy can never overwrite one (see
        # GroupStore.record).  Omitting it broke the wire contract
        # the flag's presence promises.
        try:
            announcements_at = float(group_announcements_sent_at)
        except (TypeError, ValueError, OverflowError):
            announcements_at = None
        if announcements_at is None or not math.isfinite(announcements_at):
            announcements_at = 0.0
        payload["group_announcements_sent_at"] = announcements_at
    if message_id:
        payload["id"] = message_id
    lineage = _clean_renamed_from(renamed_from)
    if lineage:
        payload["renamed_from"] = lineage
    reply_to = clean_in_reply_to(in_reply_to)
    if reply_to is not None:
        payload["in_reply_to"] = reply_to
    cleaned_expires_at = _clean_expires_at(expires_at)
    if cleaned_expires_at is not None:
        payload["expires_at"] = cleaned_expires_at
    if edited_at is not None:
        try:
            edited_value = float(edited_at)
        except (TypeError, ValueError, OverflowError):
            edited_value = None
        if edited_value is not None and math.isfinite(edited_value):
            payload["edited_at"] = edited_value
    if cleaned_options is not None:
        payload["poll_options"] = cleaned_options
    if cleaned_options is not None and poll_multiple:
        payload["poll_multiple"] = True
    if cleaned_vote is not None:
        payload["poll_vote"] = cleaned_vote
    if cleaned_close is not None:
        payload["poll_close"] = cleaned_close
    if cleaned_unvote is not None:
        payload["poll_unvote"] = cleaned_unvote
    cleaned_location = clean_location(location)
    if location is not None and cleaned_location is None:
        raise ProtocolError("location must have a latitude -90..90 and a longitude -180..180")
    if cleaned_location is not None:
        payload["location"] = cleaned_location
    cleaned_contact = clean_contact(contact)
    if contact is not None and cleaned_contact is None:
        raise ProtocolError("contact must have a name and a 32 character hex destination hash")
    if cleaned_contact is not None:
        payload["contact"] = cleaned_contact
    cleaned_beacon = clean_beacon(beacon)
    if beacon is not None and cleaned_beacon is None:
        raise ProtocolError("beacon must have an id, an expiry and a sequence number")
    if cleaned_beacon is not None:
        if cleaned_location is None:
            raise ProtocolError("a beacon update must carry a location pin")
        payload["beacon"] = cleaned_beacon
    return encode(payload, max_bytes=MAX_REQUEST_BYTES)


def parse_group_message(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/group`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "group_message":
        raise ProtocolError("expected a group_message payload")
    text = normalize_message(payload.get("text"))
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        message_id = None
    group = _clean_hexhash(payload.get("group"), "group")
    group_name = sanitize_group_name(payload.get("group_name"))
    creator = _clean_hexhash(payload.get("creator"), "creator")
    members = _clean_member_list(payload.get("members"))
    if creator not in members:
        raise ProtocolError("group creator must be a member of the group")
    raw_attestation = payload.get("roster_attestation")
    attestation = None
    if raw_attestation is not None:
        # A secret group's id is opaque, so the creator-signed roster
        # attestation binds the roster to the id instead of the
        # derivation below.  A present attestation must verify and
        # match the leg, or the message is rejected — a sender that
        # attaches a broken binding is buggy or malicious, and a leg
        # without one cannot verify an opaque id at all.
        attestation = verify_roster_attestation(raw_attestation)
        if attestation is None or not roster_attestation_matches(
            attestation,
            group_id=group,
            name=group_name,
            creator=creator,
            members=members,
        ):
            raise ProtocolError(
                "roster attestation does not verify for this group"
            )
    elif derive_group_id(creator, group_name, members) != group:
        raise ProtocolError("group id does not match its creator and roster")
    raw_topic = payload.get("group_topic")
    # ``None`` — the field absent, or non-text — means the sender
    # predates topics (or sent garbage): the local topic is left alone.
    # A present string, including "", is authoritative: the creator
    # clearing a topic sends "".
    topic = clean_group_topic(raw_topic) if isinstance(raw_topic, str) else None
    raw_topic_at = payload.get("group_topic_sent_at")
    topic_sent_at = None
    if (
        topic is not None
        and isinstance(raw_topic_at, (int, float))
        and not isinstance(raw_topic_at, bool)
    ):
        # Convert before the finiteness check: math.isfinite() on a
        # huge JSON integer raises OverflowError before it can return
        # False, which would fail parsing before any sender policy
        # check runs.
        try:
            topic_sent_at = float(raw_topic_at)
        except OverflowError:
            topic_sent_at = None
        if topic_sent_at is not None and not math.isfinite(topic_sent_at):
            topic_sent_at = None
    # ``None`` — the field absent, or non-boolean — means the sender
    # predates announcements-only groups (or sent garbage): the local
    # setting is left alone.  A present boolean is authoritative.
    raw_announcements = payload.get("group_announcements_only")
    announcements_only = (
        bool(raw_announcements) if isinstance(raw_announcements, bool) else None
    )
    raw_announcements_at = payload.get("group_announcements_sent_at")
    announcements_sent_at = None
    if (
        announcements_only is not None
        and isinstance(raw_announcements_at, (int, float))
        and not isinstance(raw_announcements_at, bool)
    ):
        try:
            announcements_sent_at = float(raw_announcements_at)
        except OverflowError:
            announcements_sent_at = None
        if (
            announcements_sent_at is not None
            and not math.isfinite(announcements_sent_at)
        ):
            announcements_sent_at = None
    raw_edited_at = payload.get("edited_at")
    edited_at = None
    if (
        raw_edited_at is not None
        and isinstance(raw_edited_at, (int, float))
        and not isinstance(raw_edited_at, bool)
    ):
        # A re-queued edited leg carries the edit's send time, so the
        # recipient initializes its edit ordering state; absent — or
        # garbage — means the text was never edited.
        try:
            edited_at = float(raw_edited_at)
        except OverflowError:
            edited_at = None
        if edited_at is not None and not math.isfinite(edited_at):
            edited_at = None
    # A message carrying more than one poll field is contradictory —
    # the sender cannot have meant both — so all of them are dropped
    # and the message reads as plain chat instead of a half-poll.
    parsed_options = _clean_group_poll_options_or_none(
        payload.get("poll_options")
    )
    parsed_vote = _clean_group_poll_vote_or_none(payload.get("poll_vote"))
    parsed_close = _clean_group_poll_target_or_none(payload.get("poll_close"))
    parsed_unvote = _clean_group_poll_unvote_or_none(
        payload.get("poll_unvote")
    )
    if sum(
        field is not None
        for field in (parsed_options, parsed_vote, parsed_close, parsed_unvote)
    ) > 1:
        parsed_options = parsed_vote = parsed_close = parsed_unvote = None
    return {
        "text": text,
        "sent_at": sent_at,
        "id": message_id,
        "group": group,
        "group_name": group_name,
        "creator": creator,
        "members": members,
        "roster_attestation": attestation,
        "group_topic": topic,
        "group_topic_sent_at": topic_sent_at,
        "group_announcements_only": announcements_only,
        "group_announcements_sent_at": announcements_sent_at,
        "renamed_from": _clean_renamed_from(payload.get("renamed_from")),
        "in_reply_to": clean_in_reply_to(payload.get("in_reply_to")),
        "expires_at": _clean_expires_at(payload.get("expires_at")),
        "edited_at": edited_at,
        "poll_options": parsed_options,
        "poll_multiple": (
            True
            if parsed_options is not None
            and payload.get("poll_multiple") is True
            else None
        ),
        "poll_vote": parsed_vote,
        "poll_close": parsed_close,
        "poll_unvote": parsed_unvote,
        "location": clean_location(payload.get("location")),
        "contact": clean_contact(payload.get("contact")),
        "beacon": clean_beacon(payload.get("beacon")),
    }


# Group polls: a poll is a group message carrying its options, a
# vote names the poll by the same logical identity reactions and
# retracts use — the group, the poll author's destination hash, and
# the send time every leg of the poll shares — plus the chosen
# option's index, a close names the same identity, and an unvote
# names it too, withdrawing the sender's standing vote.  A DM poll is
# the same shape without the group: the poll's identity is the
# author's destination hash and the send time, and the conversation
# is the peer instead of the group.  The author of a close must be
# the poll's author (checked where the tally is derived, not on the
# wire: the wire only proves the sender is a group member, or — for a
# DM — the conversation peer).  Like ``in_reply_to``, a malformed
# poll field is dropped instead of rejecting the message — a poll
# from a newer client must still read as a plain message on an older
# one.
MAX_GROUP_POLL_OPTIONS = 8
MIN_GROUP_POLL_OPTIONS = 2
MAX_GROUP_POLL_OPTION_CHARS = 100

# One withdrawal attempt's operation id is this many random bytes,
# hex-encoded (see :func:`clean_group_poll_unvote_op`).
GROUP_POLL_UNVOTE_OP_BYTES = 16


def clean_group_poll_target(value: Any) -> Dict[str, Any]:
    """Validate a group-poll reference: author hash plus shared send time."""
    if not isinstance(value, dict):
        raise ProtocolError("poll target must be an object")
    author = value.get("author")
    if not isinstance(author, str) or len(author) != 32:
        raise ProtocolError("poll target author must be a 32-hex hash")
    try:
        bytes.fromhex(author)
    except ValueError as exc:
        raise ProtocolError("poll target author must be a 32-hex hash") from exc
    sent_at = value.get("sent_at")
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        raise ProtocolError("poll target sent_at must be a number")
    try:
        sent_at = float(sent_at)
    except (OverflowError, ValueError) as exc:
        raise ProtocolError("poll target sent_at must be a number") from exc
    if not math.isfinite(sent_at):
        raise ProtocolError("poll target sent_at must be finite")
    return {"author": author.lower(), "sent_at": sent_at}


def clean_group_poll_unvote_op(value: Any) -> Optional[str]:
    """Validate a poll-unvote operation id, or ``None``.

    The id is one withdrawal attempt's stable identity: 16 random
    bytes as 32 lowercase hex characters (see
    ``GROUP_POLL_UNVOTE_OP_BYTES``), minted once by the sender and
    carried on every leg and retry of that attempt, so a copy with a
    fresh wire id still reads as the same attempt.  An absent or
    malformed id reads as ``None`` — a legacy unvote without one —
    so a malformed id degrades the withdrawal instead of dropping
    it, like any other malformed sub-field.
    """
    if not isinstance(value, str) or len(value) != 2 * GROUP_POLL_UNVOTE_OP_BYTES:
        return None
    # bytes.fromhex skips ASCII whitespace, so a 32-character string
    # of 30 hex digits plus two spaces would pass it — check the
    # characters explicitly, so the id is exactly 32 hex characters
    # as documented.
    if any(c not in "0123456789abcdefABCDEF" for c in value):
        return None
    return value.lower()


def clean_group_poll_unvote(value: Any) -> Dict[str, Any]:
    """Validate a group-poll unvote: its poll target plus operation id.

    The target names the poll (author hash plus shared send time);
    ``op`` names this withdrawal attempt (see
    :func:`clean_group_poll_unvote_op`).  A legacy unvote carries
    no ``op`` and the key is omitted, so stored records keep their
    shape until a sender that mints ids writes one.
    """
    target = clean_group_poll_target(value)
    unvote = {"author": target["author"], "sent_at": target["sent_at"]}
    op = clean_group_poll_unvote_op(value.get("op"))
    if op is not None:
        unvote["op"] = op
    return unvote


def _clean_group_poll_vote_options(value: Any) -> List[int]:
    """Validate a multiple-choice vote's option set.

    A non-empty list of distinct non-negative indices, at most as
    many as a poll can hold options (8).  The range against the
    poll's own options is checked where the vote is tallied, like
    the single ``option`` — this only pins the shape.
    """
    if not isinstance(value, list) or not value:
        raise ProtocolError("poll vote options must be a non-empty list")
    if len(value) > 8:
        raise ProtocolError("poll vote options must list at most 8 options")
    cleaned: List[int] = []
    seen = set()
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int) or item < 0:
            raise ProtocolError(
                "poll vote options must be non-negative integers"
            )
        if item in seen:
            raise ProtocolError("poll vote options must be distinct")
        seen.add(item)
        cleaned.append(item)
    return cleaned


def clean_group_poll_vote(value: Any) -> Dict[str, Any]:
    """Validate a group-poll vote: its poll target plus an option index.

    A multiple-choice vote also carries ``options``: the full set of
    chosen indices (distinct, non-empty, at most 8).  ``option``
    stays required and carries the first choice, so a peer that
    predates multiple polls still validates the vote, hides it as a
    vote, and counts one choice; a current peer tallies the full set
    on a multiple poll.  ``options`` must include ``option``.
    """
    if not isinstance(value, dict):
        raise ProtocolError("poll vote must be an object")
    target = clean_group_poll_target(value.get("target"))
    option = value.get("option")
    if isinstance(option, bool) or not isinstance(option, int) or option < 0:
        raise ProtocolError("poll vote option must be a non-negative integer")
    cleaned: Dict[str, Any] = {"target": target, "option": option}
    options = value.get("options")
    if options is not None:
        cleaned_options = _clean_group_poll_vote_options(options)
        if option not in cleaned_options:
            raise ProtocolError("poll vote options must include the option")
        cleaned["options"] = cleaned_options
    return cleaned


def _clean_group_poll_target_or_none(value: Any) -> Optional[Dict[str, Any]]:
    try:
        return clean_group_poll_target(value)
    except ProtocolError:
        return None


def _clean_group_poll_unvote_or_none(value: Any) -> Optional[Dict[str, Any]]:
    try:
        return clean_group_poll_unvote(value)
    except ProtocolError:
        return None


def _clean_group_poll_vote_or_none(value: Any) -> Optional[Dict[str, Any]]:
    try:
        return clean_group_poll_vote(value)
    except ProtocolError:
        return None


def _clean_group_poll_options_or_none(value: Any) -> Optional[List[str]]:
    """Clean poll options for storage: a list of short strings, else None.

    The semantic rules (2-8 distinct, normalised choices) are enforced
    where a poll is created — see :mod:`tau.group_polls` — so a stored
    or received list only needs to be structurally sound here.
    """
    if not isinstance(value, list):
        return None
    if not MIN_GROUP_POLL_OPTIONS <= len(value) <= MAX_GROUP_POLL_OPTIONS:
        return None
    options: List[str] = []
    for raw in value:
        if not isinstance(raw, str) or not raw:
            return None
        if len(raw) > MAX_GROUP_POLL_OPTION_CHARS:
            return None
        try:
            raw.encode("utf-8")
        except UnicodeEncodeError:
            return None
        options.append(raw)
    return options


def clean_reaction(value: Any) -> str:
    """Validate a reaction token, or ``""`` when it retracts one.

    A reaction is a unicode emoji or a short text token: printable
    characters only, at most :data:`MAX_REACTION_CHARS` long.  An empty
    (or whitespace-only) value is a retraction, not an error — ``tau
    react <id> --clear`` sends exactly that.  Anything else raises
    :class:`ProtocolError`.
    """
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ProtocolError("reaction must be a string")
    cleaned = _clean_text(value).strip()
    if len(cleaned) > MAX_REACTION_CHARS:
        raise ProtocolError(
            f"reaction is longer than {MAX_REACTION_CHARS} characters"
        )
    return cleaned


def reaction_dict(
    target: str,
    reaction: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
    group: Optional[str] = None,
    target_author: Optional[str] = None,
    target_sent_at: Optional[float] = None,
) -> Dict[str, Any]:
    """The ``/tau/react`` payload as a dict, unsigned unless signed.

    The signature — when present — covers every other field, exactly
    like a sealed mail envelope: the sender signs the canonical
    encoding of the payload without ``"sig"`` and attaches the base64
    signature, so the receiver can verify attribution against the link
    identity independently of the transport.

    ``group`` / ``target_author`` / ``target_sent_at`` name the group
    message being reacted to: group messages carry a different wire id
    per recipient leg, so the target id alone only matches the reactor's
    own copy and the author's sent record.  A receiver that does not
    hold the target id can resolve its own copy from this context
    instead (see :func:`tau.node.TauNode._handle_reaction`).
    """
    target = _clean_message_id(target)
    payload: Dict[str, Any] = {
        "type": "reaction",
        "v": PROTOCOL_VERSION,
        "target": target,
        "reaction": clean_reaction(reaction),
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
    }
    if message_id:
        payload["id"] = message_id
    if group is not None:
        payload["group"] = _clean_hexhash(group, "group")
    if target_author is not None:
        payload["target_author"] = _clean_hexhash(target_author, "target_author")
    if target_sent_at is not None:
        if not isinstance(target_sent_at, (int, float)) or isinstance(
            target_sent_at, bool
        ):
            raise ProtocolError("target_sent_at must be a number")
        payload["target_sent_at"] = target_sent_at
    if signature is not None:
        payload["sig"] = signature
    return payload


def encode_reaction(
    target: str,
    reaction: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
) -> bytes:
    """Encode a DM reaction for the ``/tau/react`` request.

    ``target`` names the reacted-to message id; ``reaction`` is the token
    from :func:`clean_reaction` (``""`` retracts the reactor's reaction).
    ``signature`` is the base64 signature over the canonical unsigned
    payload; see :func:`reaction_dict`.
    """
    return encode(
        reaction_dict(
            target,
            reaction,
            message_id=message_id,
            sent_at=sent_at,
            signature=signature,
        ),
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_reaction(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/react`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "reaction":
        raise ProtocolError("expected a reaction payload")
    target = _clean_message_id(payload.get("target"))
    if "reaction" not in payload:
        raise ProtocolError("reaction payload is missing 'reaction'")
    reaction = clean_reaction(payload.get("reaction"))
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        message_id = None
    signature = payload.get("sig")
    if signature is not None:
        if not isinstance(signature, str) or not signature:
            raise ProtocolError("reaction signature must be a base64 string")
        try:
            base64.b64decode(signature, validate=True)
        except ValueError as exc:
            raise ProtocolError(
                "reaction signature is not valid base64"
            ) from exc
    # Group context is advisory: it lets a receiver resolve its own
    # copy of a group message when the target id is not one it holds.
    # Malformed context is dropped, never a reason to reject the
    # reaction — the target id alone is still a valid reaction.
    group = payload.get("group")
    if not isinstance(group, str):
        group = None
    else:
        try:
            group = _clean_hexhash(group, "group")
        except ProtocolError:
            group = None
    target_author = payload.get("target_author")
    if not isinstance(target_author, str):
        target_author = None
    else:
        try:
            target_author = _clean_hexhash(target_author, "target_author")
        except ProtocolError:
            target_author = None
    target_sent_at = payload.get("target_sent_at")
    if not isinstance(target_sent_at, (int, float)) or isinstance(
        target_sent_at, bool
    ):
        target_sent_at = None
    return {
        "target": target,
        "reaction": reaction,
        "sent_at": sent_at,
        "id": message_id,
        "sig": signature,
        "group": group,
        "target_author": target_author,
        "target_sent_at": target_sent_at,
    }


def reaction_unsigned_bytes(raw: Any) -> bytes:
    """Canonical bytes of a reaction payload without its signature.

    Used to verify the signature: the signer signs exactly these bytes,
    and the deterministic encoder reproduces them from the received
    payload regardless of key order on the wire.
    """
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    unsigned = {key: value for key, value in payload.items() if key != "sig"}
    return encode(unsigned, max_bytes=MAX_REQUEST_BYTES)


# Typing indicators: a live "peer is composing" hint, deliberately
# unsigned and ephemeral.  Attribution comes from the link itself —
# the request arrives over the sender's encrypted link, so the
# receiver keys the indicator on the link identity and no signature
# is needed.  A typing event is never queued, stored, or forwarded:
# if no live link exists when it is sent, it is simply lost.
TYPING_STATES = frozenset({"start", "stop"})
# How long a peer counts as typing after their last "start" without a
# "stop": the sender re-sends "start" while still typing, so a stale
# indicator clears itself even when the "stop" is lost.
TYPING_TTL_SECONDS = 8.0


def typing_dict(
    state: str,
    *,
    group: Optional[str] = None,
    sent_at: Optional[float] = None,
) -> Dict[str, Any]:
    """The ``/tau/typing`` payload as a dict.

    ``group`` names the group being typed in (a group id hex hash);
    without it the typing is in the DM with the sender, whose
    identity the receiver already knows from the link.
    """
    if state not in TYPING_STATES:
        raise ProtocolError("typing state must be 'start' or 'stop'")
    payload: Dict[str, Any] = {
        "type": "typing",
        "v": PROTOCOL_VERSION,
        "state": state,
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
    }
    if group is not None:
        payload["group"] = _clean_hexhash(group, "group")
    return payload


def encode_typing(
    state: str,
    *,
    group: Optional[str] = None,
    sent_at: Optional[float] = None,
) -> bytes:
    """Encode a typing event for the ``/tau/typing`` request."""
    return encode(
        typing_dict(state, group=group, sent_at=sent_at),
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_typing(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/typing`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "typing":
        raise ProtocolError("expected a typing payload")
    state = payload.get("state")
    if state not in TYPING_STATES:
        raise ProtocolError("typing state must be 'start' or 'stop'")
    group = payload.get("group")
    if group is not None:
        # Unlike a reaction's advisory group context, the group here
        # is the address: a malformed one names no conversation, so
        # the event is rejected instead of delivered to the wrong one.
        group = _clean_hexhash(group, "group")
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    return {"state": state, "group": group, "sent_at": sent_at}


def retract_dict(
    target: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
    group: Optional[str] = None,
    target_author: Optional[str] = None,
    target_sent_at: Optional[float] = None,
) -> Dict[str, Any]:
    """The ``/tau/dm/retract`` payload as a dict, unsigned unless signed.

    The signature — when present — covers every other field, exactly
    like a reaction: the sender signs the canonical encoding of the
    payload without ``"sig"`` and attaches the base64 signature, so the
    receiver can verify attribution against the link identity
    independently of the transport.  A retract names only the target
    message id; the receiver checks that the caller is that message's
    original sender before deleting anything.

    ``group`` / ``target_author`` / ``target_sent_at`` name the group
    message being retracted, when the target is one: group messages
    carry a different wire id per recipient leg, so the target id
    alone only matches the author's sent record.  A receiver that
    does not hold the target id can resolve its own copy from this
    context instead (see :func:`tau.node.TauNode._handle_retract`).
    """
    target = _clean_message_id(target)
    payload: Dict[str, Any] = {
        "type": "retraction",
        "v": PROTOCOL_VERSION,
        "target": target,
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
    }
    if message_id:
        payload["id"] = message_id
    if group is not None:
        payload["group"] = _clean_hexhash(group, "group")
    if target_author is not None:
        payload["target_author"] = _clean_hexhash(target_author, "target_author")
    if target_sent_at is not None:
        if not isinstance(target_sent_at, (int, float)) or isinstance(
            target_sent_at, bool
        ):
            raise ProtocolError("target_sent_at must be a number")
        payload["target_sent_at"] = target_sent_at
    if signature is not None:
        payload["sig"] = signature
    return payload


def encode_retract(
    target: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
    group: Optional[str] = None,
    target_author: Optional[str] = None,
    target_sent_at: Optional[float] = None,
) -> bytes:
    """Encode a DM retract for the ``/tau/dm/retract`` request.

    ``target`` names the retracted message id.  ``signature`` is the
    base64 signature over the canonical unsigned payload; see
    :func:`retract_dict`.
    """
    return encode(
        retract_dict(
            target,
            message_id=message_id,
            sent_at=sent_at,
            signature=signature,
            group=group,
            target_author=target_author,
            target_sent_at=target_sent_at,
        ),
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_retract(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/dm/retract`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "retraction":
        raise ProtocolError("expected a retraction payload")
    target = _clean_message_id(payload.get("target"))
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        message_id = None
    signature = payload.get("sig")
    if signature is not None:
        if not isinstance(signature, str) or not signature:
            raise ProtocolError("retraction signature must be a base64 string")
        try:
            base64.b64decode(signature, validate=True)
        except ValueError as exc:
            raise ProtocolError(
                "retraction signature is not valid base64"
            ) from exc
    # Group context is advisory: it lets a receiver resolve its own
    # copy of a group message when the target id is not one it holds.
    # Malformed context is dropped, never a reason to reject the
    # retract — the target id alone is still a valid retract.
    group = payload.get("group")
    if not isinstance(group, str):
        group = None
    else:
        try:
            group = _clean_hexhash(group, "group")
        except ProtocolError:
            group = None
    target_author = payload.get("target_author")
    if not isinstance(target_author, str):
        target_author = None
    else:
        try:
            target_author = _clean_hexhash(target_author, "target_author")
        except ProtocolError:
            target_author = None
    target_sent_at = payload.get("target_sent_at")
    if not isinstance(target_sent_at, (int, float)) or isinstance(
        target_sent_at, bool
    ):
        target_sent_at = None
    else:
        # A send time must convert to a finite float: an oversized integer
        # overflows float() later, and a non-finite one names no message.
        try:
            if not math.isfinite(float(target_sent_at)):
                target_sent_at = None
        except OverflowError:
            target_sent_at = None
    return {
        "target": target,
        "sent_at": sent_at,
        "id": message_id,
        "sig": signature,
        "group": group,
        "target_author": target_author,
        "target_sent_at": target_sent_at,
    }


def retract_unsigned_bytes(raw: Any) -> bytes:
    """Canonical bytes of a retract payload without its signature.

    Used to verify the signature: the signer signs exactly these bytes,
    and the deterministic encoder reproduces them from the received
    payload regardless of key order on the wire.
    """
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    unsigned = {key: value for key, value in payload.items() if key != "sig"}
    return encode(unsigned, max_bytes=MAX_REQUEST_BYTES)


def edit_dict(
    target: str,
    text: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
    group: Optional[str] = None,
    target_author: Optional[str] = None,
    target_sent_at: Optional[float] = None,
) -> Dict[str, Any]:
    """The ``/tau/dm/edit`` payload as a dict, unsigned unless signed.

    The signature — when present — covers every other field, exactly
    like a reaction: the sender signs the canonical encoding of the
    payload without ``"sig"`` and attaches the base64 signature, so
    the receiver can verify attribution against the link identity
    independently of the transport.

    ``group`` / ``target_author`` / ``target_sent_at`` name the group
    message being edited, when the target is one: group messages
    carry a different wire id per recipient leg, so the target id
    alone only matches the author's sent record.  A receiver that
    does not hold the target id can resolve its own copy from this
    context instead (see :func:`tau.node.TauNode._handle_dm_edit`).
    """
    target = _clean_message_id(target)
    payload: Dict[str, Any] = {
        "type": "dm_edit",
        "v": PROTOCOL_VERSION,
        "target": target,
        "text": normalize_message(text),
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
    }
    if message_id:
        payload["id"] = message_id
    if group is not None:
        payload["group"] = _clean_hexhash(group, "group")
    if target_author is not None:
        payload["target_author"] = _clean_hexhash(target_author, "target_author")
    if target_sent_at is not None:
        if not isinstance(target_sent_at, (int, float)) or isinstance(
            target_sent_at, bool
        ):
            raise ProtocolError("target_sent_at must be a number")
        payload["target_sent_at"] = target_sent_at
    if signature is not None:
        payload["sig"] = signature
    return payload


def encode_edit(
    target: str,
    text: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    signature: Optional[str] = None,
    group: Optional[str] = None,
    target_author: Optional[str] = None,
    target_sent_at: Optional[float] = None,
) -> bytes:
    """Encode a DM edit for the ``/tau/dm/edit`` request.

    ``target`` names the edited message id, ``text`` is the replacement
    body.  ``signature`` is the base64 signature over the canonical
    unsigned payload; see :func:`edit_dict`.
    """
    return encode(
        edit_dict(
            target,
            text,
            message_id=message_id,
            sent_at=sent_at,
            signature=signature,
            group=group,
            target_author=target_author,
            target_sent_at=target_sent_at,
        ),
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_edit(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/dm/edit`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "dm_edit":
        raise ProtocolError("expected a dm_edit payload")
    target = _clean_message_id(payload.get("target"))
    text = normalize_message(payload.get("text"))
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    else:
        # A huge JSON integer parses fine but cannot become a float
        # timestamp; reject it here rather than crash the handler.
        try:
            sent_at = float(sent_at)
        except OverflowError as exc:
            raise ProtocolError("edit sent_at is out of range") from exc
        if not math.isfinite(sent_at):
            raise ProtocolError("edit sent_at must be a finite timestamp")
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        message_id = None
    signature = payload.get("sig")
    if signature is not None:
        if not isinstance(signature, str) or not signature:
            raise ProtocolError("edit signature must be a base64 string")
        try:
            base64.b64decode(signature, validate=True)
        except ValueError as exc:
            raise ProtocolError(
                "edit signature is not valid base64"
            ) from exc
    # Group context is advisory: it lets a receiver resolve its own
    # copy of a group message when the target id is not one it holds.
    # Malformed context is dropped, never a reason to reject the
    # edit — the target id alone is still a valid edit.
    group = payload.get("group")
    if not isinstance(group, str):
        group = None
    else:
        try:
            group = _clean_hexhash(group, "group")
        except ProtocolError:
            group = None
    target_author = payload.get("target_author")
    if not isinstance(target_author, str):
        target_author = None
    else:
        try:
            target_author = _clean_hexhash(target_author, "target_author")
        except ProtocolError:
            target_author = None
    target_sent_at = payload.get("target_sent_at")
    if not isinstance(target_sent_at, (int, float)) or isinstance(
        target_sent_at, bool
    ):
        target_sent_at = None
    else:
        # A send time must convert to a finite float: an oversized integer
        # overflows float() later, and a non-finite one names no message.
        try:
            if not math.isfinite(float(target_sent_at)):
                target_sent_at = None
        except OverflowError:
            target_sent_at = None
    return {
        "target": target,
        "text": text,
        "sent_at": sent_at,
        "id": message_id,
        "sig": signature,
        "group": group,
        "target_author": target_author,
        "target_sent_at": target_sent_at,
    }


def edit_unsigned_bytes(raw: Any) -> bytes:
    """Canonical bytes of an edit payload without its signature.

    Used to verify the signature: the signer signs exactly these bytes,
    and the deterministic encoder reproduces them from the received
    payload regardless of key order on the wire.
    """
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    unsigned = {key: value for key, value in payload.items() if key != "sig"}
    return encode(unsigned, max_bytes=MAX_REQUEST_BYTES)


def encode_profile_request(known_version: int = 0) -> bytes:
    """Encode a ``/tau/profile`` request.

    ``known_version`` is the newest profile version the requester
    already holds for this peer (0 when none): the peer answers with
    its profile only when its version is newer, so a re-announce of
    an unchanged profile costs one small round trip instead of the
    whole document.
    """
    if isinstance(known_version, bool) or not isinstance(known_version, int):
        raise ProtocolError("known_version must be an integer")
    if known_version < 0:
        raise ProtocolError("known_version must not be negative")
    return encode(
        {
            "type": "profile_request",
            "v": PROTOCOL_VERSION,
            "known_version": known_version,
            "client": f"tau/{__version__}",
        },
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_profile_request(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/profile`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "profile_request":
        raise ProtocolError("expected a profile_request payload")
    known_version = payload.get("known_version", 0)
    if (
        isinstance(known_version, bool)
        or not isinstance(known_version, int)
        or known_version < 0
    ):
        known_version = 0
    return {"known_version": known_version}


def encode_follows_request(known_version: int = 0) -> bytes:
    """Encode a ``/tau/follows`` request.

    ``known_version`` is the newest follow-list version the requester
    already holds for this peer (0 when none): the peer answers with
    its follow list only when its version is newer, so asking again
    about an unchanged list costs one small round trip instead of
    the whole document.
    """
    if isinstance(known_version, bool) or not isinstance(known_version, int):
        raise ProtocolError("known_version must be an integer")
    if known_version < 0:
        raise ProtocolError("known_version must not be negative")
    return encode(
        {
            "type": "follows_request",
            "v": PROTOCOL_VERSION,
            "known_version": known_version,
            "client": f"tau/{__version__}",
        },
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_follows_request(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/follows`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "follows_request":
        raise ProtocolError("expected a follows_request payload")
    known_version = payload.get("known_version", 0)
    if (
        isinstance(known_version, bool)
        or not isinstance(known_version, int)
        or known_version < 0
    ):
        known_version = 0
    return {"known_version": known_version}




def encode_page_request(known_version: int = 0) -> bytes:
    """Encode a ``/tau/page`` request.

    ``known_version`` is the newest page version the requester
    already holds for this peer (0 when none): the peer answers with
    its page only when its version is newer, so asking again about an
    unchanged page costs one small round trip instead of the whole
    document.
    """
    if isinstance(known_version, bool) or not isinstance(known_version, int):
        raise ProtocolError("known_version must be an integer")
    if known_version < 0:
        raise ProtocolError("known_version must not be negative")
    return encode(
        {
            "type": "page_request",
            "v": PROTOCOL_VERSION,
            "known_version": known_version,
            "client": f"tau/{__version__}",
        },
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_page_request(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/page`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "page_request":
        raise ProtocolError("expected a page_request payload")
    known_version = payload.get("known_version", 0)
    if (
        isinstance(known_version, bool)
        or not isinstance(known_version, int)
        or known_version < 0
    ):
        known_version = 0
    return {"known_version": known_version}


def encode_page_file_request(sha256: str) -> bytes:
    """Encode a ``/tau/page/file`` request for one linked file.

    The file is named by its SHA-256 alone: the hash is the trust,
    so the peer answers with the bytes its page lists under that
    hash, and the requester checks the bytes against the hash before
    storing them.
    """
    if not isinstance(sha256, str):
        raise ProtocolError("sha256 must be a hex string")
    digest = sha256.strip().lower()
    if len(digest) != 64:
        raise ProtocolError("sha256 must be 64 hex characters")
    try:
        bytes.fromhex(digest)
    except ValueError as exc:
        raise ProtocolError("sha256 is not valid hex") from exc
    return encode(
        {
            "type": "page_file_request",
            "v": PROTOCOL_VERSION,
            "sha256": digest,
            "client": f"tau/{__version__}",
        },
        max_bytes=MAX_REQUEST_BYTES,
    )


def parse_page_file_request(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/page/file`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "page_file_request":
        raise ProtocolError("expected a page_file_request payload")
    sha256 = payload.get("sha256")
    if not isinstance(sha256, str):
        raise ProtocolError("sha256 must be a hex string")
    digest = sha256.strip().lower()
    if len(digest) != 64:
        raise ProtocolError("sha256 must be 64 hex characters")
    try:
        bytes.fromhex(digest)
    except ValueError as exc:
        raise ProtocolError("sha256 is not valid hex") from exc
    return {"sha256": digest}


def excerpt_hash(text: str) -> str:
    """Short hash of a quoted message's text (first 16 hex of SHA-256).

    A reply carries this alongside the quoted message id so the
    receiver can check the copy it renders against what the sender
    quoted, without trusting any excerpt text on the wire.
    """
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def clean_in_reply_to(value: Any) -> Optional[Dict[str, Any]]:
    """Validate an ``in_reply_to`` reference, or ``None`` when absent.

    The reference names a message id and, optionally, the excerpt hash
    of the text the sender quoted.  A malformed reference is a protocol
    error — the sender is either buggy or trying to smuggle junk past
    the size budget — while a missing one simply means a standalone
    message.

    A group reply may also carry the quoted message's logical
    reference — the ``group`` it was sent to, its ``author``'s
    destination hash, and the ``sent_at`` every leg of the send
    shares — so a member who holds a different leg id for the same
    send can still resolve the quote (see
    ``TauNode.send_group_message``).  The three travel together or
    not at all: a partial logical reference names nothing
    resolvable.  A reference without them keeps the wire-id behavior
    DMs and older group messages use.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ProtocolError("in_reply_to must be an object")
    message_id = value.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        raise ProtocolError("in_reply_to id must be a string of 1-64 characters")
    excerpt = value.get("excerpt")
    if excerpt is not None:
        if (
            not isinstance(excerpt, str)
            or not excerpt
            or len(excerpt) > 32
            or any(char not in "0123456789abcdef" for char in excerpt.lower())
        ):
            raise ProtocolError("in_reply_to excerpt must be a short hex hash")
        excerpt = excerpt.lower()
    group = value.get("group")
    author = value.get("author")
    sent_at = value.get("sent_at")
    if group is None and author is None and sent_at is None:
        return {"id": message_id, "excerpt": excerpt}
    if not isinstance(group, str) or not group or len(group) > 64:
        raise ProtocolError(
            "in_reply_to group must be a string of 1-64 characters"
        )
    if not isinstance(author, str) or not author or len(author) > 64:
        raise ProtocolError(
            "in_reply_to author must be a string of 1-64 characters"
        )
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        raise ProtocolError("in_reply_to sent_at must be a number")
    try:
        finite = math.isfinite(float(sent_at))
    except OverflowError:
        raise ProtocolError("in_reply_to sent_at must be a finite number")
    if not finite:
        raise ProtocolError("in_reply_to sent_at must be a finite number")
    return {
        "id": message_id,
        "excerpt": excerpt,
        "group": group,
        "author": author,
        "sent_at": sent_at,
    }


# A static location pin (``tau send --location``): latitude and
# longitude in decimal degrees, plus an optional place name.  The
# pin rides as a structured field on a message — a ``location``-kind
# DM or a group message — so the receiver can render it with an
# open-in-maps link instead of parsing coordinates out of the text.
# A live beacon (``tau beacon``) is a series of such pins carrying a
# ``beacon`` marker (see :func:`clean_beacon`): the same pin shape,
# plus the beacon id, the update sequence and the beacon's expiry, so
# the receiver can tell a live update from a one-off pin.
MAX_LOCATION_NAME_LENGTH = 200
_LOCATION_ARG_RE = re.compile(
    r"^\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)(?:\s+(.*?))?\s*$"
)


def clean_location(value: Any) -> Optional[Dict[str, Any]]:
    """Validate a location pin, or ``None`` when absent or malformed.

    A malformed pin drops instead of breaking the message that
    carries it — the text still reads — exactly like a malformed
    ``in_reply_to`` drops the quote in the inbox.  Callers that
    must reject a bad pin (``encode_message``) check the input was
    not ``None`` and raise when cleaning returns ``None``.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        return None
    lat = value.get("lat")
    lon = value.get("lon")
    if (
        isinstance(lat, bool)
        or not isinstance(lat, (int, float))
        or isinstance(lon, bool)
        or not isinstance(lon, (int, float))
    ):
        return None
    try:
        lat = float(lat)
        lon = float(lon)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(lat) or not math.isfinite(lon):
        return None
    if not -90.0 <= lat <= 90.0 or not -180.0 <= lon <= 180.0:
        return None
    name = value.get("name")
    if name is not None:
        if not isinstance(name, str):
            return None
        name = name.strip()
        if len(name) > MAX_LOCATION_NAME_LENGTH:
            return None
    cleaned: Dict[str, Any] = {"lat": lat, "lon": lon}
    if name:
        cleaned["name"] = name
    return cleaned


def clean_beacon(value: Any) -> Optional[Dict[str, Any]]:
    """Validate a live-beacon marker, or ``None`` when absent or malformed.

    A beacon update is a location message carrying ``beacon``:
    ``{\"id\": <beacon id>, \"expires_at\": <epoch>, \"seq\": <update
    number>}``.  A malformed marker drops instead of breaking the
    message — the pin still reads — exactly like a malformed
    ``location`` drops.  Callers that must reject a bad marker
    (``encode_message``) check the input was not ``None`` and raise
    when cleaning returns ``None``.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        return None
    beacon_id = value.get("id")
    if (
        not isinstance(beacon_id, str)
        or not beacon_id
        or len(beacon_id) > 64
    ):
        return None
    expires_at = value.get("expires_at")
    if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
        return None
    try:
        expires_at = float(expires_at)
    except (OverflowError, ValueError):
        # A 401-digit integer overflows float(): a remote peer must
        # not be able to abort the channel post handler before
        # signature verification with an oversized expiry.
        return None
    if not math.isfinite(expires_at):
        return None
    seq = value.get("seq")
    if (
        isinstance(seq, bool)
        or not isinstance(seq, int)
        or seq < 1
    ):
        return None
    return {
        "id": beacon_id,
        "expires_at": expires_at,
        "seq": seq,
    }


def parse_location_arg(text: Any) -> Dict[str, Any]:
    """Parse a ``--location`` argument: ``"lat,lon [place name]"``.

    The coordinates are decimal degrees; whitespace around the
    comma is tolerated, and anything after the comma pair is the
    place name.  Raises :class:`ValueError` with a usage-shaped
    message when the argument does not parse.
    """
    if not isinstance(text, str):
        raise ValueError(
            '--location needs "lat,lon [place name]" '
            '(e.g. --location "34.05,-83.88 Rock Springs Park")'
        )
    match = _LOCATION_ARG_RE.match(text)
    if match is None:
        raise ValueError(
            '--location needs "lat,lon [place name]" '
            '(e.g. --location "34.05,-83.88 Rock Springs Park")'
        )
    lat = float(match.group(1))
    lon = float(match.group(2))
    name = match.group(3)
    location = clean_location({"lat": lat, "lon": lon, "name": name})
    if location is None:
        raise ValueError(
            "location out of range: latitude -90..90, longitude -180..180"
            + (
                f", and the place name at most {MAX_LOCATION_NAME_LENGTH} "
                "characters"
                if name is not None and len(name) > MAX_LOCATION_NAME_LENGTH
                else ""
            )
        )
    return location


def location_maps_url(location: Dict[str, Any]) -> str:
    """OpenStreetMap link for a cleaned location pin."""
    return (
        "https://www.openstreetmap.org/?"
        f"mlat={location['lat']}&mlon={location['lon']}"
        f"#map=15/{location['lat']}/{location['lon']}"
    )


def location_default_text(location: Dict[str, Any]) -> str:
    """Message text for a pin sent without its own text: the place name, or the coordinates."""
    name = location.get("name")
    if isinstance(name, str) and name:
        return name
    return f"📍 {location['lat']}, {location['lon']}"


def clean_contact(value: Any) -> Optional[Dict[str, Any]]:
    """Validate a shared contact card, or ``None`` when absent or malformed.

    A card names a peer by display name and destination hash
    (``{"name": ..., "destination_hash": <32 hex>}``) — the
    contact-sharing analogue of a location pin: a structured field
    riding on a message, so the receiver can render it as a card
    and add the peer instead of parsing a hash out of the text.  A
    malformed card drops instead of breaking the message that
    carries it — the text still reads — exactly like a malformed
    pin drops.  Callers that must reject a bad card
    (:func:`encode_message`) check the input was not ``None`` and
    raise when cleaning returns ``None``.

    The name is the sender's claim, not a verified fact: the
    recipient's registry names the peer from its own announce, and
    the card's name is only what the sender called them.  The hash
    is the identity — a 32-character hex destination hash — so the
    recipient can resolve the peer and message them.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        return None
    name = value.get("name")
    if not isinstance(name, str):
        return None
    name = sanitize_name(name, fallback="")
    if not name:
        return None
    try:
        destination_hash = _clean_hexhash(
            value.get("destination_hash"), "destination_hash"
        )
    except ProtocolError:
        return None
    return {"name": name, "destination_hash": destination_hash}


def contact_default_text(contact: Dict[str, Any]) -> str:
    """Message text for a card sent without its own text: the shared peer's name and hash."""
    return f"👤 Shared contact: {contact['name']} ({contact['destination_hash'][:8]}…)"


def encode_message(
    text: str,
    *,
    message_id: Optional[str] = None,
    sent_at: Optional[float] = None,
    expires_at: Optional[float] = None,
    in_reply_to: Optional[Dict[str, Any]] = None,
    location: Optional[Dict[str, Any]] = None,
    kind: Optional[str] = None,
    beacon: Optional[Dict[str, Any]] = None,
    contact: Optional[Dict[str, Any]] = None,
    poll_options: Optional[List[str]] = None,
    poll_multiple: Optional[bool] = None,
    poll_vote: Optional[Dict[str, Any]] = None,
    poll_close: Optional[Dict[str, Any]] = None,
    poll_unvote: Optional[Dict[str, Any]] = None,
) -> bytes:
    """Encode a chat message for the ``/tau/message`` request.

    ``expires_at`` is an optional sender-set expiry (epoch seconds):
    the receiver shows the deadline and purges the message once it
    passes.  It is advisory — a modified client can keep copies — but
    it travels inside the encrypted payload (and inside the signed
    sealed envelope for relayed mail), so a relay cannot extend it.
    ``in_reply_to`` optionally names the earlier message this one
    quotes.  ``location`` optionally pins a place on the message
    (see :func:`clean_location`): a pin without coordinates is
    rejected, so a caller cannot send a location message that
    renders nowhere.  ``contact`` optionally shares a peer's contact
    card on the message (see :func:`clean_contact`): a card without
    a name or a valid destination hash is rejected, so a caller
    cannot send a contact message that renders nowhere.  ``beacon`` optionally marks the message as one
    update of a live beacon (see :func:`clean_beacon`): it rides
    with the pin, so the receiver can tell a live update from a
    one-off pin and show the beacon's expiry; a beacon without a
    pin is rejected, since an update that renders nowhere is noise.

    ``poll_options`` makes this message a poll, exactly like a group
    poll: the text is the question and the options ride alongside it
    (validated structurally here; the 2-8 distinct, normalised rule
    is enforced where a poll is created).  ``poll_multiple`` marks
    that poll multiple-choice: voters may pick several options, and
    a vote then carries the full set in ``options`` beside the first
    choice in ``option`` (see :func:`clean_group_poll_vote`) — a
    peer that predates multiple polls ignores the flag and counts
    the one choice.  ``poll_vote`` casts a vote for one option of the
    poll its target names, ``poll_close``
    closes that poll, and ``poll_unvote`` withdraws a vote on it —
    the text of any still reads as a plain
    message on a client that predates polls.  Only one of the four
    may be set.
    """
    if sum(
        field is not None for field in (poll_options, poll_vote, poll_close, poll_unvote)
    ) > 1:
        raise ProtocolError(
            "a message can carry only one of poll_options, "
            "poll_vote, poll_close, poll_unvote"
        )
    cleaned_options = None
    if poll_options is not None:
        cleaned_options = _clean_group_poll_options_or_none(poll_options)
        if cleaned_options is None:
            raise ProtocolError("poll options must be a list of short strings")
    cleaned_vote = None
    if poll_vote is not None:
        cleaned_vote = clean_group_poll_vote(poll_vote)
    cleaned_close = None
    if poll_close is not None:
        cleaned_close = clean_group_poll_target(poll_close)
    cleaned_unvote = None
    if poll_unvote is not None:
        cleaned_unvote = clean_group_poll_target(poll_unvote)
    payload = {
        "type": "message",
        "v": PROTOCOL_VERSION,
        "text": normalize_message(text),
        "kind": normalize_message_kind(kind),
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "client": f"tau/{__version__}",
    }
    if message_id:
        payload["id"] = message_id
    cleaned_expires_at = _clean_expires_at(expires_at)
    if cleaned_expires_at is not None:
        payload["expires_at"] = cleaned_expires_at
    reply_to = clean_in_reply_to(in_reply_to)
    if reply_to is not None:
        payload["in_reply_to"] = reply_to
    if cleaned_options is not None:
        payload["poll_options"] = cleaned_options
    if cleaned_options is not None and poll_multiple:
        payload["poll_multiple"] = True
    if cleaned_vote is not None:
        payload["poll_vote"] = cleaned_vote
    if cleaned_close is not None:
        payload["poll_close"] = cleaned_close
    if cleaned_unvote is not None:
        payload["poll_unvote"] = cleaned_unvote
    cleaned_location = clean_location(location)
    if location is not None and cleaned_location is None:
        raise ProtocolError("location must have a latitude -90..90 and a longitude -180..180")
    if cleaned_location is not None:
        payload["location"] = cleaned_location
    cleaned_contact = clean_contact(contact)
    if contact is not None and cleaned_contact is None:
        raise ProtocolError("contact must have a name and a 32 character hex destination hash")
    if cleaned_contact is not None:
        payload["contact"] = cleaned_contact
    cleaned_beacon = clean_beacon(beacon)
    if beacon is not None and cleaned_beacon is None:
        raise ProtocolError("beacon must have an id, an expiry and a sequence number")
    if cleaned_beacon is not None:
        if cleaned_location is None:
            raise ProtocolError("a beacon update must carry a location pin")
        payload["beacon"] = cleaned_beacon
    return encode(payload, max_bytes=MAX_REQUEST_BYTES)


def parse_message(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/message`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "message":
        raise ProtocolError("expected a message payload")
    text = normalize_message(payload.get("text"))
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None
    message_id = payload.get("id")
    if not isinstance(message_id, str) or not message_id or len(message_id) > 64:
        message_id = None
    # A message carrying more than one poll field is contradictory —
    # the sender cannot have meant both — so all of them are dropped
    # and the message reads as plain chat instead of a half-poll,
    # exactly like a group message.
    parsed_options = _clean_group_poll_options_or_none(
        payload.get("poll_options")
    )
    parsed_vote = _clean_group_poll_vote_or_none(payload.get("poll_vote"))
    parsed_close = _clean_group_poll_target_or_none(payload.get("poll_close"))
    parsed_unvote = _clean_group_poll_target_or_none(
        payload.get("poll_unvote")
    )
    if sum(
        field is not None
        for field in (parsed_options, parsed_vote, parsed_close, parsed_unvote)
    ) > 1:
        parsed_options = parsed_vote = parsed_close = parsed_unvote = None
    return {
        "text": text,
        "kind": kind_from_wire(payload),
        "sent_at": sent_at,
        "id": message_id,
        "expires_at": _clean_expires_at(payload.get("expires_at")),
        "in_reply_to": clean_in_reply_to(payload.get("in_reply_to")),
        "poll_options": parsed_options,
        "poll_multiple": (
            True
            if parsed_options is not None
            and payload.get("poll_multiple") is True
            else None
        ),
        "poll_vote": parsed_vote,
        "poll_close": parsed_close,
        "poll_unvote": parsed_unvote,
        "location": clean_location(payload.get("location")),
        "contact": clean_contact(payload.get("contact")),
        "beacon": clean_beacon(payload.get("beacon")),
    }


def build_read_receipt(
    reader_identity: Any,
    *,
    message_ids: List[str],
    read_at: Optional[float] = None,
) -> bytes:
    """Encode a signed read receipt for the ``/tau/read`` request.

    A receipt names the message ids its sender has *seen* — one
    receipt can cover many ids, and receipts are never receipted
    themselves.  The payload carries the reader's public key and a
    signature over every other field, so the sender can authenticate
    the receipt without trusting the link alone: the same signed
    payload rides the link when the sender is online and, sealed,
    the mailbox when it is not.  Mirrors the sealed-message signing
    in :mod:`tau.mailbox`.
    """
    if not message_ids:
        raise ProtocolError("read receipt must name at least one message")
    if len(message_ids) > MAX_READ_IDS:
        raise ProtocolError(
            f"read receipt names more than {MAX_READ_IDS} messages"
        )
    ids = []
    for message_id in message_ids:
        cleaned = _clean_message_id(message_id)
        if cleaned not in ids:
            ids.append(cleaned)
    if not ids:
        raise ProtocolError("read receipt must name at least one message")
    if len(ids) > MAX_READ_IDS:
        raise ProtocolError(
            f"read receipt names more than {MAX_READ_IDS} messages"
        )
    timestamp = read_at if isinstance(read_at, (int, float)) else time.time()
    if not math.isfinite(timestamp):
        raise ProtocolError("read_at must be a finite number")
    reader_hash = RNS.Destination.hash(reader_identity, APP_NAME, ASPECT).hex()
    payload: Dict[str, Any] = {
        "type": "read_receipt",
        "v": PROTOCOL_VERSION,
        "ids": ids,
        "read_at": float(timestamp),
        "from": reader_hash,
        "from_key": reader_identity.get_public_key().hex(),
    }
    signature = reader_identity.sign(encode(payload))
    if signature is None:  # pragma: no cover - identity without private keys
        raise ProtocolError("reader identity cannot sign")
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload, max_bytes=MAX_REQUEST_BYTES)


def parse_read_receipt(
    raw: Any, *, remote_identity: Optional[Any] = None
) -> Dict[str, Any]:
    """Validate a signed ``/tau/read`` request body.

    Verifies the signature against the carried public key, checks the
    key derives the claimed reader hash, and — when the link supplied
    an identity — checks that identity is the claimed reader too.  A
    receipt from anyone else, or for ids that fail validation, is
    rejected outright; whether the ids name messages this node actually
    sent is the caller's check (see ``Mailbox.record_read``).
    """
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "read_receipt":
        raise ProtocolError("expected a read_receipt payload")
    ids = payload.get("ids")
    if not isinstance(ids, list) or not ids:
        raise ProtocolError("read receipt must name at least one message")
    if len(ids) > MAX_READ_IDS:
        raise ProtocolError(
            f"read receipt names more than {MAX_READ_IDS} messages"
        )
    cleaned_ids = []
    for message_id in ids:
        cleaned = _clean_message_id(message_id)
        if cleaned not in cleaned_ids:
            cleaned_ids.append(cleaned)
    read_at = payload.get("read_at")
    if isinstance(read_at, bool) or not isinstance(read_at, (int, float)):
        raise ProtocolError("read_at must be a finite number")
    if not math.isfinite(float(read_at)):
        raise ProtocolError("read_at must be a finite number")

    signature_text = payload.get("sig")
    if not isinstance(signature_text, str):
        raise ProtocolError("read receipt is missing its signature")
    try:
        signature = base64.b64decode(signature_text, validate=True)
    except ValueError as exc:
        raise ProtocolError("read receipt signature is not valid base64") from exc
    from_key = payload.get("from_key")
    if not isinstance(from_key, str):
        raise ProtocolError("read receipt is missing its reader key")
    try:
        reader_key = bytes.fromhex(from_key)
    except ValueError as exc:
        raise ProtocolError("read receipt reader key is not hex") from exc
    if len(reader_key) != 64:
        raise ProtocolError("read receipt reader key has the wrong length")
    reader = RNS.Identity(create_keys=False)
    if (
        reader.load_public_key(reader_key) is False
        or reader.hash is None
    ):
        raise ProtocolError("could not load the reader public key")
    claimed_from = payload.get("from")
    if (
        not isinstance(claimed_from, str)
        or RNS.Destination.hash(reader, APP_NAME, ASPECT).hex()
        != claimed_from.lower()
    ):
        raise ProtocolError("reader key does not match the claimed reader")
    if remote_identity is not None:
        if (
            RNS.Destination.hash(remote_identity, APP_NAME, ASPECT).hex()
            != claimed_from.lower()
        ):
            raise ProtocolError("read receipt reader does not match the link")
    unsigned = {k: v for k, v in payload.items() if k != "sig"}
    try:
        verified = reader.validate(signature, encode(unsigned))
    except Exception as exc:
        raise ProtocolError(f"could not verify read receipt: {exc}") from exc
    if not verified:
        raise ProtocolError("read receipt signature does not verify")
    return {
        "ids": cleaned_ids,
        "read_at": float(read_at),
        "from": claimed_from.lower(),
    }


def sanitize_file_name(name: Any) -> str:
    """Reduce *name* to a safe bare file name, or ``""`` when unusable.

    Only the final path component survives — a sender cannot smuggle
    in ``../`` or an absolute path — control characters are dropped
    and the result is capped at :data:`MAX_FILE_NAME_LENGTH`.
    """
    if not isinstance(name, str):
        return ""
    cleaned = "".join(char for char in name if char.isprintable())
    cleaned = cleaned.replace("\\", "/").split("/")[-1].strip()
    if cleaned in ("", ".", ".."):
        return ""
    return cleaned[:MAX_FILE_NAME_LENGTH]


def _clean_forwarded_from(value: Any) -> Dict[str, str]:
    """Normalise a ``forwarded_from`` attribution, or raise.

    The attribution names the file's original sender: a destination
    hash plus the display name the forwarder knew them by.  A
    malformed attribution is a malformed offer — reject it outright
    instead of storing a half-usable claim.
    """
    if not isinstance(value, dict):
        raise ProtocolError("forwarded_from must be an object")
    name = value.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ProtocolError("forwarded_from must name its sender")
    return {
        "hash": _clean_hexhash(value.get("hash"), "forwarded_from.hash"),
        "name": sanitize_name(name),
    }


def clean_forwarded_from_or_none(value: Any) -> Optional[Dict[str, str]]:
    """Normalise a stored ``forwarded_from`` attribution, or ``None``.

    The lenient twin of :func:`_clean_forwarded_from`, for records
    read back from disk: a hand-edited or half-written attribution
    is dropped instead of failing the whole record.
    """
    try:
        return _clean_forwarded_from(value)
    except ProtocolError:
        return None


def build_file_offer(
    sender_identity: Any,
    *,
    transfer_id: str,
    to: str,
    name: str,
    size: int,
    sha256: str,
    sent_at: Optional[float] = None,
    forwarded_from: Optional[Dict[str, Any]] = None,
    group: Optional[str] = None,
    voice: bool = False,
) -> bytes:
    """Encode a signed file offer for the ``/tau/file`` request.

    The offer is the receiver's chance to refuse before any bytes
    move: it names the file, its size and its SHA-256, and carries the
    sender's public key plus a signature over every other field, so
    the receiver can authenticate the offer without trusting the link
    alone.  It also names its intended recipient (``to``): a signed
    offer captured by one peer cannot be replayed to another, because
    the receiver only honors offers addressed to itself.  The transfer
    itself follows as an RNS Resource whose metadata is the transfer
    id, and the receiver re-checks the hash once the bytes are
    assembled.

    ``forwarded_from`` names the file's original sender when this
    transfer is a forward (``{"hash": <destination hash>, "name":
    <display name>}``): it rides inside the signed payload, so the
    attribution travels with the file instead of as a separate text
    leg that can arrive out of order or not at all.  It is the
    forwarder's claim, not proof of origin — the signature proves the
    forwarder said so, the same trust as the old ``Forwarded from``
    text prefix.  Peers that predate this field ignore it; the file
    itself still arrives fine.

    ``group`` names the group this file is posted to, when it is one:
    it rides inside the signed payload, so the receiver can enforce
    group policy — an announcements-only group refuses a member's
    file — before any bytes move, instead of trusting the sender's
    word that the send side already refused it.  Absent on direct
    and broadcast files.

    ``voice`` marks the file as a voice note: it rides inside the
    signed payload, so the receiver stores it on the file record and
    the console renders an audio player instead of a download link.
    Absent (``False``) on ordinary files, and peers that predate the
    field ignore it; the file itself still arrives fine.
    """
    clean_name = sanitize_file_name(name)
    if not clean_name:
        raise ProtocolError("file name must not be empty")
    if not isinstance(size, int) or isinstance(size, bool):
        raise ProtocolError("file size must be an integer")
    if size < 1 or size > MAX_FILE_BYTES:
        raise ProtocolError(
            f"file of {size} bytes exceeds the {MAX_FILE_BYTES} byte limit"
        )
    if not isinstance(sha256, str) or len(sha256) != 64:
        raise ProtocolError("sha256 must be a 64 character hex digest")
    try:
        bytes.fromhex(sha256)
    except ValueError as exc:
        raise ProtocolError("sha256 must be a 64 character hex digest") from exc
    sender_hash = RNS.Destination.hash(sender_identity, APP_NAME, ASPECT).hex()
    payload: Dict[str, Any] = {
        "type": "file_offer",
        "v": PROTOCOL_VERSION,
        "id": _clean_message_id(transfer_id),
        "to": _clean_hexhash(to, "to"),
        "name": clean_name,
        "size": size,
        "sha256": sha256.lower(),
        "sent_at": sent_at if isinstance(sent_at, (int, float)) else time.time(),
        "from": sender_hash,
        "from_key": sender_identity.get_public_key().hex(),
    }
    if forwarded_from is not None:
        payload["forwarded_from"] = _clean_forwarded_from(forwarded_from)
    if group is not None:
        payload["group"] = _clean_hexhash(group, "group")
    if voice is True:
        payload["voice"] = True
    signature = sender_identity.sign(encode(payload))
    if signature is None:  # pragma: no cover - identity without private keys
        raise ProtocolError("sender identity cannot sign")
    payload["sig"] = base64.b64encode(signature).decode("ascii")
    return encode(payload, max_bytes=MAX_REQUEST_BYTES)


def parse_file_offer(
    raw: Any,
    *,
    remote_identity: Optional[Any] = None,
    expected_recipient: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate a signed ``/tau/file`` request body.

    Verifies the signature against the carried public key, checks the
    key derives the claimed sender hash, and — when the link supplied
    an identity — checks that identity is the claimed sender too.  The
    offer must also name its intended recipient: when
    ``expected_recipient`` is given, an offer addressed to anyone
    else is rejected, so a signed offer captured by one peer cannot
    be replayed to another.  A forged, oversized, badly named or
    misaddressed offer is rejected outright; the receiver still
    re-checks the assembled bytes against ``sha256`` after the
    transfer.
    """
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "file_offer":
        raise ProtocolError("expected a file_offer payload")
    transfer_id = _clean_message_id(payload.get("id"))
    to = _clean_hexhash(payload.get("to"), "to")
    if expected_recipient is not None and to != expected_recipient.lower():
        raise ProtocolError("file offer is addressed to another node")
    name = payload.get("name")
    if not isinstance(name, str) or sanitize_file_name(name) != name:
        raise ProtocolError("file name is not a safe bare file name")
    size = payload.get("size")
    if not isinstance(size, int) or isinstance(size, bool):
        raise ProtocolError("file size must be an integer")
    if size < 1 or size > MAX_FILE_BYTES:
        raise ProtocolError(
            f"file of {size} bytes exceeds the {MAX_FILE_BYTES} byte limit"
        )
    sha256 = payload.get("sha256")
    if not isinstance(sha256, str) or len(sha256) != 64:
        raise ProtocolError("sha256 must be a 64 character hex digest")
    try:
        bytes.fromhex(sha256)
    except ValueError as exc:
        raise ProtocolError("sha256 must be a 64 character hex digest") from exc
    sent_at = payload.get("sent_at")
    if not isinstance(sent_at, (int, float)):
        sent_at = None

    signature_text = payload.get("sig")
    if not isinstance(signature_text, str):
        raise ProtocolError("file offer is missing its signature")
    try:
        signature = base64.b64decode(signature_text, validate=True)
    except ValueError as exc:
        raise ProtocolError("file offer signature is not valid base64") from exc
    from_key = payload.get("from_key")
    if not isinstance(from_key, str):
        raise ProtocolError("file offer is missing its sender key")
    try:
        sender_key = bytes.fromhex(from_key)
    except ValueError as exc:
        raise ProtocolError("file offer sender key is not hex") from exc
    if len(sender_key) != 64:
        raise ProtocolError("file offer sender key has the wrong length")
    sender = RNS.Identity(create_keys=False)
    if sender.load_public_key(sender_key) is False or sender.hash is None:
        raise ProtocolError("could not load the sender public key")
    claimed_from = payload.get("from")
    if (
        not isinstance(claimed_from, str)
        or RNS.Destination.hash(sender, APP_NAME, ASPECT).hex()
        != claimed_from.lower()
    ):
        raise ProtocolError("sender key does not match the claimed sender")
    if remote_identity is not None:
        if (
            RNS.Destination.hash(remote_identity, APP_NAME, ASPECT).hex()
            != claimed_from.lower()
        ):
            raise ProtocolError("file offer sender does not match the link")
    unsigned = {k: v for k, v in payload.items() if k != "sig"}
    try:
        verified = sender.validate(signature, encode(unsigned))
    except Exception as exc:
        raise ProtocolError(f"could not verify file offer: {exc}") from exc
    if not verified:
        raise ProtocolError("file offer signature does not verify")
    result: Dict[str, Any] = {
        "id": transfer_id,
        "to": to,
        "name": name,
        "size": size,
        "sha256": sha256.lower(),
        "sent_at": sent_at,
        "from": claimed_from.lower(),
    }
    if payload.get("forwarded_from") is not None:
        # Inside the signed payload, so a tampered attribution fails
        # the signature check above; a malformed one is still a
        # malformed offer.  Absent on offers from older peers.
        result["forwarded_from"] = _clean_forwarded_from(
            payload.get("forwarded_from")
        )
    if payload.get("group") is not None:
        # Inside the signed payload, so a tampered group id fails the
        # signature check above; a malformed one is still a malformed
        # offer.  Absent on offers that are not group files, and on
        # offers from older peers.
        result["group"] = _clean_hexhash(payload.get("group"), "group")
    if payload.get("voice") is True:
        # Inside the signed payload, so a tampered marker fails the
        # signature check above.  Only the literal ``True`` counts:
        # any other value is ignored, so a peer that writes the field
        # some other way cannot smuggle a marker in.  Absent on
        # ordinary files, and on offers from older peers.
        result["voice"] = True
    return result


def _clean_hexhash(value: Any, field: str) -> str:
    if not isinstance(value, str) or len(value) != 32:
        raise ProtocolError(f"{field} must be a 32 character hex hash")
    try:
        bytes.fromhex(value)
    except ValueError as exc:
        raise ProtocolError(f"{field} must be a 32 character hex hash") from exc
    return value.lower()


def _clean_sha256(value: Any, field: str = "sha256") -> str:
    if not isinstance(value, str) or len(value) != 64:
        raise ProtocolError(f"{field} must be a 64 character hex digest")
    try:
        bytes.fromhex(value)
    except ValueError as exc:
        raise ProtocolError(f"{field} must be a 64 character hex digest") from exc
    return value.lower()


def build_media_request(sha256: str) -> bytes:
    """Encode a ``/tau/media`` request for one Tan image, by SHA-256.

    The request names only the digest: the sender already carries the
    size, mime and name on the signed post, and the responder answers
    with a file offer plus a Resource, so no other field is needed
    here — and none is trusted from the requester.
    """
    return encode(
        {
            "type": "media_request",
            "v": PROTOCOL_VERSION,
            "sha256": _clean_sha256(sha256),
        }
    )


def parse_media_request(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/media`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "media_request":
        raise ProtocolError("expected a media_request payload")
    return {"sha256": _clean_sha256(payload.get("sha256"))}


def _clean_message_id(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 64:
        raise ProtocolError("message id must be a string of 1-64 characters")
    return value


def build_mail_store(
    *, to: str, message_id: str, blob: bytes, expires_at: float
) -> bytes:
    """Encode a ``/tau/mail/store`` request: hold *blob* for a peer."""
    payload = {
        "type": "mail_store",
        "v": PROTOCOL_VERSION,
        "to": _clean_hexhash(to, "to"),
        "id": _clean_message_id(message_id),
        "blob": base64.b64encode(blob).decode("ascii"),
        "expires_at": float(expires_at),
    }
    return encode(payload, max_bytes=MAX_MAIL_REQUEST_BYTES)


def parse_mail_store(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/mail/store`` request body."""
    payload = decode(raw, max_bytes=MAX_MAIL_REQUEST_BYTES)
    if payload.get("type") != "mail_store":
        raise ProtocolError("expected a mail_store payload")
    to = _clean_hexhash(payload.get("to"), "to")
    message_id = _clean_message_id(payload.get("id"))
    blob_text = payload.get("blob")
    if not isinstance(blob_text, str) or not blob_text:
        raise ProtocolError("blob must be a base64 string")
    if len(blob_text) > 4 * (MAX_MAIL_BLOB_BYTES // 3 + 2):
        raise ProtocolError("blob is too large")
    try:
        blob = base64.b64decode(blob_text, validate=True)
    except ValueError as exc:
        raise ProtocolError("blob is not valid base64") from exc
    if len(blob) > MAX_MAIL_BLOB_BYTES:
        raise ProtocolError(
            f"blob of {len(blob)} bytes exceeds the {MAX_MAIL_BLOB_BYTES} byte limit"
        )
    expires_at = payload.get("expires_at")
    if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
        raise ProtocolError("expires_at must be a finite number")
    try:
        expires_at = float(expires_at)
    except OverflowError as exc:
        raise ProtocolError("expires_at must be a finite number") from exc
    if not math.isfinite(expires_at):
        raise ProtocolError("expires_at must be a finite number")
    return {
        "to": to,
        "id": message_id,
        "blob": blob,
        "expires_at": expires_at,
    }


def build_mail_fetch(ack_ids: List[str] = ()) -> bytes:
    """Encode a ``/tau/mail/fetch`` request, acking delivered mail ids."""
    payload = {
        "type": "mail_fetch",
        "v": PROTOCOL_VERSION,
        "ack": [_clean_message_id(mid) for mid in list(ack_ids)[:100]],
    }
    return encode(payload, max_bytes=MAX_REQUEST_BYTES)


def parse_mail_fetch(raw: Any) -> Dict[str, Any]:
    """Validate an incoming ``/tau/mail/fetch`` request body."""
    payload = decode(raw, max_bytes=MAX_REQUEST_BYTES)
    if payload.get("type") != "mail_fetch":
        raise ProtocolError("expected a mail_fetch payload")
    ack = payload.get("ack")
    if not isinstance(ack, list):
        ack = []
    cleaned = [
        mid for mid in ack if isinstance(mid, str) and 0 < len(mid) <= 64
    ][:100]
    return {"ack": cleaned}


def response_ok(**fields: Any) -> bytes:
    payload: Dict[str, Any] = {"ok": True, "v": PROTOCOL_VERSION}
    payload.update(fields)
    return encode(payload, max_bytes=MAX_RESPONSE_BYTES)


def response_error(code: str, message: str) -> bytes:
    return encode(
        {
            "ok": False,
            "v": PROTOCOL_VERSION,
            "error": {"code": code, "message": message},
        },
        max_bytes=MAX_RESPONSE_BYTES,
    )


def short_hash(value: str, length: int = 8) -> str:
    """Return a display friendly prefix of a hex hash."""
    return value[:length] if value else ""
