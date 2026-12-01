"""A tau node: discovery, announcements and encrypted peer messaging."""

from __future__ import annotations

import base64
import errno
import hashlib
import logging
import math
import os
import random
import secrets
import socket
import sys
import tempfile
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Sequence, Set, Tuple, Union

import RNS

from . import __version__
from .allowlist import (
    AllowList,
    AllowListError,
    allowlist_lock,
    load_allowlist,
    load_allowlist_or_deny_all,
    save_allowlist,
)
from .auto_backup import START_FAILURE_RETRY_DELAY, AutoBackupScheduler
from .beacons import (
    BEACON_DEFAULT_DURATION,
    BEACON_UPDATE_INTERVAL,
    Beacon,
    BeaconsError,
    beacons_lock,
    load_beacons,
    save_beacons,
)
from .away import (
    AwayError,
    away_lock,
    load_away,
    save_away,
)
from .blocklist import BlockList, load_blocklist_or_block_all
from .config import (
    TauConfig,
    accept_files_enabled,
    announce_interval,
    ensure_rns_stamps_policy,
    send_read_receipts_enabled,
    tcp_listen_endpoints,
    write_rns_config,
)
from .dm_requests import (
    DM_REQUEST_TTL,
    DmRequest,
    list_dm_requests,
    record_dm_request,
)
from .disappearing import group_default_for, peer_default_for
from .group_invites import (
    JOIN_REQUEST_KIND,
    InviteError,
    invite_status,
    list_join_requests,
    load_invites,
    record_join_request,
    resolve_join_request,
    verify_invite_link,
)
from .broadcasts import BroadcastStore
from .groups import GroupStore, pinned_group
from .group_polls import PostError, clean_poll_options, is_group_poll, poll_identity
from .identity import (
    destination_hash as tau_destination_hash,
    load_or_create_identity,
    load_public_key,
)
from .follows import (
    FollowListError,
    FollowListStore,
    load_local_follow_list,
    verify_follow_list,
)
from .inbox import Inbox, InboxError, InboxPersistError
from .instance_lock import (
    InstanceAlreadyRunning,
    InstanceLock,
    NodeError,
    instance_lock_holder,
)
from .lxmf import (
    LXMF_FIELD_TAU_GROUP,
    LXMF_FIELD_TAU_MESSAGE_ID,
    MAX_TAU_MESSAGE_ID_LENGTH,
    LXMFError,
    build_lxmf_group_message,
    build_lxmf_message,
    lxmf_router_delivery_hash,
    lxmf_router_propagation_hash,
    send_lxmf_message,
    start_lxmf_router,
    stop_lxmf_router,
)
from .mailbox import (
    MAX_HOLDERS_PER_MESSAGE,
    TRUSTED_PEER_MIN_AGE_SECONDS,
    Mailbox,
    MailboxError,
    MailboxFull,
    open_sealed_envelope,
    seal_message,
    seal_receipt,
)
from .pages import (
    MAX_PAGE_FILE_BYTES,
    PageError,
    PageStore,
    clean_page_file,
    hash_page_file,
    load_local_page,
    load_page_file,
    store_page_file,
    verify_page,
)
from .peers import DESTINATION_HASH_BYTES, Peer, PeerError, PeerRegistry
from .profile import (
    ProfileError,
    ProfileStore,
    load_local_profile,
    verify_profile,
)
from .tangents.tan import (
    MAX_IMAGE_BYTES,
    TanApp,
    TanError,
    find_post_by_image,
    init_db as init_tan_db,
    media_path,
    media_requires_publication,
    store_media,
)
from .protocol import (
    APP_NAME,
    ASPECT,
    DEFAULT_MESSAGE_KIND,
    GROUP_POLL_UNVOTE_OP_BYTES,
    MAX_FILE_BYTES,
    MAX_MAIL_REQUEST_BYTES,
    MAX_MAIL_TTL,
    MAX_READ_IDS,
    MAX_REQUEST_BYTES,
    MAX_RESPONSE_BYTES,
    PROTOCOL_VERSION,
    REQUEST_FILE,
    REQUEST_INFO,
    REQUEST_GROUP_MESSAGE,
    REQUEST_MAIL_FETCH,
    REQUEST_MAIL_STORE,
    REQUEST_MEDIA,
    REQUEST_MESSAGE,
    REQUEST_PEERS,
    REQUEST_PING,
    REQUEST_PROFILE,
    REQUEST_FOLLOWS,
    REQUEST_PAGE,
    REQUEST_PAGE_FILE,
    REQUEST_READ,
    REQUEST_REACT,
    REQUEST_RETRACT,
    REQUEST_DM_EDIT,
    REQUEST_TYPING,
    ProtocolError,
    TYPING_TTL_SECONDS,
    build_announce,
    build_file_offer,
    build_mail_fetch,
    build_mail_store,
    build_media_request,
    build_read_receipt,
    clean_beacon,
    clean_group_poll_target,
    clean_group_poll_unvote,
    clean_group_poll_unvote_op,
    clean_group_poll_vote,
    clean_in_reply_to,
    clean_contact,
    clean_location,
    clean_reaction,
    decode,
    derive_group_id,
    edit_dict,
    edit_unsigned_bytes,
    encode_group_message,
    encode,
    encode_message,
    encode_follows_request,
    encode_page_file_request,
    encode_page_request,
    encode_profile_request,
    encode_typing,
    generate_message_id,
    contact_default_text,
    location_default_text,
    normalize_message,
    normalize_message_kind,
    parse_announce,
    parse_edit,
    parse_group_message,
    parse_file_offer,
    parse_mail_fetch,
    parse_mail_store,
    parse_media_request,
    parse_message,
    parse_follows_request,
    parse_page_file_request,
    parse_page_request,
    parse_profile_request,
    parse_read_receipt,
    parse_reaction,
    parse_retract,
    parse_typing,
    reaction_dict,
    reaction_unsigned_bytes,
    retract_dict,
    retract_unsigned_bytes,
    response_error,
    response_ok,
    roster_attestation_matches,
    sanitize_file_name,
    sanitize_group_name,
    verify_roster_attestation,
)

log = logging.getLogger(__name__)


def _budget(timeout: float, deadline: Optional[float]) -> float:
    """Clip a network timeout to what is left before a monotonic deadline."""
    if deadline is None:
        return timeout
    return max(0.0, min(timeout, deadline - time.monotonic()))


def _invite_group_summary(group: Dict[str, Any]) -> Dict[str, Any]:
    """The group record a join-request reply carries to the requester."""
    summary: Dict[str, Any] = {
        "id": group["id"],
        "name": group["name"],
        "members": list(group["members"]),
        "creator": group.get("creator", ""),
    }
    if group.get("roster_attestation") is not None:
        # A secret group's joiner pins the group from this reply, so
        # the attestation must ride along — without it the joiner's
        # record() cannot verify the opaque id.
        summary["roster_attestation"] = group["roster_attestation"]
    return summary


def _past(deadline: Optional[float]) -> bool:
    return deadline is not None and time.monotonic() >= deadline


def _remaining(deadline: Optional[float]) -> Optional[float]:
    """Time left before a monotonic deadline, or None when unbounded."""
    if deadline is None:
        return None
    return max(0.0, deadline - time.monotonic())


def _group_announcements_blocks_post(
    group: Dict[str, Any],
    own_hash: str,
    *,
    poll_vote: Optional[Dict[str, Any]] = None,
    poll_unvote: Optional[Dict[str, Any]] = None,
    poll_close: Optional[Dict[str, Any]] = None,
) -> bool:
    """True when *own_hash* may not post to *group* right now.

    An announcements-only group admits posts only from its creator.
    Poll votes, unvotes and poll closes are not posts — members keep
    voting — and reactions, retracts and edits travel on separate
    request types, so they are unaffected.  A group with no recorded
    setting reads as open.

    The exemption covers the vote itself, not whatever rides with
    it: a vote marker must not smuggle a post past the receive
    check, so the receive paths strip a member's vote down to the
    vote before storing it (see
    :meth:`TauNode._announcements_vote_text`).
    """
    return bool(
        group.get("announcements_only")
        and (group.get("creator") or "").lower() != (own_hash or "").lower()
        and poll_vote is None
        and poll_unvote is None
        and poll_close is None
    )


def _read_file_payload(path: Union[str, Path]) -> Tuple[bytes, str, str]:
    """Read and validate a file for sending; returns ``(data, name, sha256)``.

    The read is bounded at one byte past the limit, so an oversized (or
    growing) file is rejected without loading it all.
    """
    source = Path(path).expanduser()
    if not source.is_file():
        raise NodeError(f"no such file: {source}")
    try:
        with source.open("rb") as handle:
            data = handle.read(MAX_FILE_BYTES + 1)
    except OSError as exc:
        raise NodeError(f"could not read {source}: {exc}") from exc
    if len(data) < 1 or len(data) > MAX_FILE_BYTES:
        raise NodeError(
            f"file of {len(data)} bytes is outside the 1..{MAX_FILE_BYTES} "
            "byte limit"
        )
    name = sanitize_file_name(source.name)
    if not name:
        raise NodeError(f"file name {source.name!r} is not usable")
    return data, name, hashlib.sha256(data).hexdigest()


def resolve_received_file(
    record: Dict[str, Any], files_dir: Union[str, Path]
) -> Tuple[Path, bytes]:
    """Return the verified on-disk path and bytes of a stored
    received-file record.

    The record carries the path the bytes were saved to when the file
    arrived (``files/<sender>/<name>``), plus the name, size, and
    SHA-256 the transfer was verified against.  A record is only
    forwardable while those bytes are still there, unchanged: the path
    must resolve inside *files_dir* (a tampered record must not reach
    outside it), the file must exist, and its size and hash must still
    match the record — a moved, deleted, or edited file is an error
    before anything is sent, never a silent forward of the wrong bytes.

    The bytes are read once here and returned alongside the path:
    callers stage those bytes for the transfer instead of re-reading
    the mutable path, so a change between verification and send
    cannot swap in different bytes.
    """
    name = record.get("name")
    if not isinstance(name, str) or sanitize_file_name(name) != name:
        raise NodeError("stored file record has no usable file name")
    size = record.get("size")
    if not isinstance(size, int) or isinstance(size, bool) or size < 1:
        raise NodeError("stored file record has no usable file size")
    digest = record.get("sha256")
    if not isinstance(digest, str) or len(digest) != 64:
        raise NodeError("stored file record has no usable file hash")
    raw_path = record.get("path")
    if not isinstance(raw_path, str) or not raw_path:
        raise NodeError("stored file record has no file path")
    base = Path(files_dir).expanduser()
    try:
        resolved_base = base.resolve()
        candidate = Path(raw_path)
        if not candidate.is_absolute():
            candidate = resolved_base / candidate
        resolved = candidate.resolve()
    except (OSError, RuntimeError) as exc:
        raise NodeError(f"stored file path is not usable: {exc}") from exc
    if resolved != resolved_base and resolved_base not in resolved.parents:
        raise NodeError("stored file path is outside the files directory")
    if not resolved.is_file():
        raise NodeError(
            f"stored file {name} is no longer on disk; it cannot be forwarded"
        )
    try:
        with resolved.open("rb") as handle:
            data = handle.read(MAX_FILE_BYTES + 1)
    except OSError as exc:
        raise NodeError(f"could not read stored file {name}: {exc}") from exc
    if len(data) != size or hashlib.sha256(data).hexdigest() != digest.lower():
        raise NodeError(
            f"stored file {name} changed since it arrived; "
            "it cannot be forwarded"
        )
    return resolved, data


# Reticulum adds framing and resource overhead on top of request payloads.
_REQUEST_WIRE_LIMIT = MAX_REQUEST_BYTES + 2 * 1024
_MAIL_WIRE_LIMIT = MAX_MAIL_REQUEST_BYTES + 2 * 1024
_RESPONSE_WIRE_LIMIT = MAX_RESPONSE_BYTES + 2 * 1024
_DEFAULT_LINK_TIMEOUT = 15.0
_PEER_SAVE_INTERVAL = 5.0
# A busy mesh can announce far more foreign destinations than this
# node will ever talk to; the heard record is capped so it cannot
# grow without bound (see TauNode._record_foreign_announce).
MAX_FOREIGN_ANNOUNCES = 200
_PATHFINDER_MAX_HOPS = 128
_MAIL_INTERVAL = 45.0
_MAIL_REQUEST_TIMEOUT = 6.0
_EXCHANGE_TIMEOUT = 5.0
# Background peer exchange: a few known peers per sweep, each asked at most
# once per _EXCHANGE_INTERVAL, so quiet neighbours still share their peers.
_EXCHANGE_SWEEP_PEERS = 2
_EXCHANGE_INTERVAL = 900.0
# Peers contacted per background sweep.  Each contact can wait out a
# request timeout, so an uncapped sweep over a large registry holds the
# mail lock for minutes and starves announce-triggered rounds; the loop
# runs every _MAIL_INTERVAL seconds, so a cap only spreads the work out.
_MAIL_SWEEP_PEERS = 16
_DEPOSIT_RETRY_AFTER = 3600.0
# A holder record older than this no longer counts toward the holder cap:
# the holder may have shed the copy under its sender quota, so the message
# can be deposited with another relay.  This can let a message end up held
# by more than MAX_HOLDERS_PER_MESSAGE relays when the original holders
# still have their copies — accepted deliberately: extra sealed copies are
# deduped on delivery, while a strict cap could strand mail whose holders
# all shed it.  There is no shed signal from holder to sender, so record
# age is the only evidence available.  The window matches the deposit
# retry interval.
_HOLDER_RECORD_TTL = 3600.0
_FETCH_BLOB_BUDGET = 40 * 1024
# A file offer stays valid this long: the sender advertises the
# Resource right after the offer is accepted, so an offer that is
# never followed by bytes expires instead of letting a stranger
# fill the disk later with an old id.
_FILE_OFFER_TTL = 300.0
# Bounds on offers awaiting their Resource, so accepted offers that
# never receive bytes cannot grow memory without limit.
_MAX_PENDING_FILE_OFFERS = 64
_MAX_PENDING_FILE_OFFERS_PER_SENDER = 4
# Default budget for one file transfer (offer + Resource bytes).
_FILE_TRANSFER_TIMEOUT = 300.0
# Concurrent media pushes a node serves: a global cap, and a per-requester
# cap, so one identified peer cannot tie up the node's push threads or
# saturate a low-bandwidth interface.
_MAX_MEDIA_PUSHES = 4
_MAX_MEDIA_PUSHES_PER_REQUESTER = 2
# A Resource advertisement's data size is the file size plus the
# metadata carried with it (the transfer id: a 3-byte length prefix
# around a msgpack'd 32-character string, 37 bytes in total).  The
# receiver matches advertisements against pending offers with this
# much slack; the exact size and hash are re-checked once the bytes
# are assembled, so the slack only admits a bounded pre-filter.
_FILE_METADATA_OVERHEAD = 64


class PeerRefusedError(NodeError):
    """Raised when a peer explicitly refuses a request.

    Distinct from transport failures: a refusal must never be retried
    over another route (such as LXMF), since that bypasses the peer's
    policy.
    """


class NotAllowedError(PeerRefusedError):
    """Raised when a peer explicitly rejects a request (allow-list denial).

    Distinct from other :class:`NodeError` failures so callers can tell
    an explicit refusal apart from an unreachable peer: a refusal must
    not be silently queued for retry.
    """


class AnnouncementsOnlyError(NotAllowedError):
    """Raised when a peer refuses a group post because the group is announcements-only.

    A subclass of :class:`NotAllowedError`, so every existing refusal
    handler still treats it as an explicit refusal — but distinguishable
    from an allow-list denial, which the recipient may lift later: only
    an announcements-only refusal is final for the queued leg (see
    :meth:`TauNode._deliver_entry`), while an allow-list refusal stays
    queued for retry.
    """


class NotAMemberError(NodeError):
    """Raised when a peer rejects a group message as not a group member.

    A changed roster or a non-member sender is a permanent refusal, so
    the group leg is not queued for retry.
    """


class PeerRejectedError(NodeError):
    """Raised when a peer answers a request with an explicit error code.

    The peer received the request and rejected it (for example an
    invalid edit or a storage failure), which is not a transport
    failure: such a rejection must not be queued for retry — except
    ``storage_failed``, which is transient: the peer could not read
    its inbox or persist the record this time, so callers that retry
    transient failures check :attr:`code` for it.
    """

    def __init__(self, message: str, *, code: Optional[str] = None) -> None:
        super().__init__(message)
        self.code = code


class DeliveryDeferredError(NodeError):
    """A relayed delivery failed transiently and must be retried later.

    Raised by :meth:`TauNode._deliver_collected` when the delivery
    could not be recorded — for example the group-reaction
    authorization cleanup could not persist — so the callers keep
    the held copy instead of dropping or acknowledging it: a local
    held envelope stays held, a fetched one stays unacknowledged,
    and a later sweep retries it.  Distinct from a final refusal
    (blocked, already seen, expired), which returns ``False`` and
    lets the copy go.
    """


def check_tcp_listen_ports(config: TauConfig) -> None:
    """Fail fast when a configured TCP listen port cannot be bound.

    Reticulum is configured with ``panic_on_interface_error = No``, so
    a TCP server interface whose port is already in use fails silently
    inside Reticulum and the node serves with a dead interface.  Probe
    each configured listen endpoint first — with ``SO_REUSEADDR``, the
    way Reticulum's own server socket binds, so a socket merely in
    TIME_WAIT does not trip the check — and raise :class:`NodeError`
    naming the port instead.

    Only ``tau serve`` calls this.  Transient commands share the data
    directory (and config) with a running serve and must keep working
    while it holds the port, so they skip the check.
    """
    for endpoint in tcp_listen_endpoints(config.rns_config_file):
        _probe_tcp_listen(
            endpoint.host,
            endpoint.port,
            prefer_ipv6=endpoint.prefer_ipv6,
            device=endpoint.device,
        )


def _resolve_device_address(device: str, *, prefer_ipv6: bool) -> Optional[str]:
    """Resolve a kernel interface name to the address Reticulum binds.

    Mirrors ``TCPServerInterface.get_address_for_if``: the first address
    of the preferred family on the device, with a scope suffix for
    link-local IPv6.  Returns ``None`` when the device has no usable
    address, so the caller can fall back to the configured host.
    """
    try:
        from RNS.Interfaces import netinfo
    except ImportError:  # pragma: no cover - Reticulum is a hard dep
        return None
    try:
        ifaddr = netinfo.ifaddresses(device)
    except Exception:
        return None
    if not ifaddr:
        return None
    if (prefer_ipv6 or netinfo.AF_INET not in ifaddr) and (
        netinfo.AF_INET6 in ifaddr
    ):
        address = ifaddr[netinfo.AF_INET6][0]["addr"]
        if address.lower().startswith("fe80::"):
            return f"{address}%{device}"
        return address
    if netinfo.AF_INET in ifaddr:
        return ifaddr[netinfo.AF_INET][0]["addr"]
    return None


def _probe_tcp_listen(
    host: str,
    port: int,
    *,
    prefer_ipv6: bool = False,
    device: Optional[str] = None,
) -> None:
    if device is not None:
        # Reticulum binds an address on the device and ignores
        # listen_ip; probe that address, not the wildcard.
        resolved = _resolve_device_address(device, prefer_ipv6=prefer_ipv6)
        if resolved is not None:
            host = resolved
    try:
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except socket.gaierror as exc:
        raise NodeError(
            f"cannot resolve TCP listen address {host}:{port} ({exc}); "
            "the TCP server interface cannot come up"
        ) from exc
    # Mirror Reticulum's address choice (TCPServerInterface
    # .get_address_for_host): prefer IPv6 only when the section asks
    # for it, IPv4 otherwise.
    preferred = socket.AF_INET6 if prefer_ipv6 else socket.AF_INET
    info = next(
        (entry for entry in infos if entry[0] == preferred),
        infos[0],
    )
    family, socktype, proto, _, sockaddr = info
    sock = socket.socket(family, socktype, proto)
    try:
        # On Windows SO_REUSEADDR lets a socket bind a port that
        # another live listener already holds, so the probe would pass
        # when it should fail. Only enable it where it means
        # "TIME_WAIT is fine" (POSIX).
        if sys.platform != "win32":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(sockaddr)
    except OSError as exc:
        if exc.errno == errno.EADDRINUSE:
            raise NodeError(
                f"TCP listen port {port} on {host} is already in use; "
                "another tau node (or another process) is already "
                "listening there. Stop it, or choose a different "
                "TCP listen port"
            ) from exc
        raise NodeError(
            f"cannot listen on TCP {host}:{port}: {exc}; "
            "the TCP server interface cannot come up"
        ) from exc
    finally:
        sock.close()


def _rns_log(message: str) -> None:
    """Send Reticulum's own log lines to stderr, never to stdout."""
    print(message, file=sys.stderr, flush=True)


class _AnnounceHandler:
    """Bridge between Reticulum announces and a :class:`TauNode`.

    The handler listens to *every* announce aspect: ``aspect_filter``
    is None, which Reticulum treats as "no filter" (see
    ``RNS.Transport`` — a set filter only delivers matching announces).
    :meth:`TauNode._on_announce` does the filtering itself, so tau
    peers still become peers while announces from other apps are
    recorded separately instead of being ignored at the transport.
    """

    def __init__(self, node: "TauNode") -> None:
        self.node = node
        self.aspect_filter = None

    def received_announce(
        self,
        destination_hash: bytes,
        announced_identity: RNS.Identity,
        app_data: Optional[bytes],
    ) -> None:
        self.node._on_announce(destination_hash, announced_identity, app_data)


def _read_resource_data(resource: Any) -> Optional[bytes]:
    """Read the assembled bytes of a concluded Resource.

    A received Resource keeps its bytes in a file on disk, so
    ``resource.data`` is an open binary file, not ``bytes`` — read
    it.  (A locally built Resource holds plain bytes instead.)
    """
    raw = getattr(resource, "data", None)
    if raw is None:
        return None
    if hasattr(raw, "read"):
        try:
            return bytes(raw.read())
        except Exception:  # pragma: no cover - defensive
            return None
    try:
        return bytes(raw)
    except Exception:  # pragma: no cover - defensive
        return None


def _create_unique_file(directory: Path, name: str, data: bytes) -> Path:
    """Write *data* to a new file in *directory*, never overwriting.

    The bytes go to a temporary file first, then the finished file is
    linked into place: a name appears only once its content is
    complete, so a concurrent reader — a live backup, the web console —
    never sees a half-written received file.  The temporary file lives
    in a fresh staging directory inside the sender directory: that
    keeps the staging file on the sender directory's own mount (a
    ``files/<sender>`` mount point would make a cross-device link
    fail) while keeping it out of backups, which only enumerate files
    directly inside sender directories.  The staging directory gets a
    unique random suffix, so it can never collide with a received
    file's name, and it is removed once the transfer is published.
    Each candidate is linked with ``os.link``, so an existing name,
    including a symlink, is never replaced; the next numbered name is
    tried instead.  The check and the link are one syscall, so
    concurrent transfers cannot pick the same destination.
    """
    stem = Path(name).stem
    suffix = Path(name).suffix
    staging = Path(tempfile.mkdtemp(prefix=".tau-tmp-", dir=directory))
    fd, tmp_name = tempfile.mkstemp(dir=staging, prefix=".tau-received-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        counter = 1
        while True:
            candidate_name = name if counter == 1 else f"{stem}-{counter}{suffix}"
            candidate = directory / candidate_name
            try:
                os.link(tmp_name, candidate)
            except FileExistsError:
                counter += 1
                continue
            return candidate
    finally:
        # Best effort: a crash between link and cleanup leaves a
        # staging directory behind, which is never enumerated as a
        # received file.
        try:
            os.unlink(tmp_name)
        except OSError:  # pragma: no cover - best effort
            pass
        try:
            staging.rmdir()
        except OSError:  # pragma: no cover - best effort
            pass


class TauNode:
    """A peer in a tau network.

    A node owns one Reticulum identity, announces a ``tau.node`` destination
    and answers requests over encrypted links.  Reticulum cannot be
    re-initialised in the same process, so a node is effectively one-shot: use
    one :class:`TauNode` per process.
    """

    def __init__(
        self,
        config: TauConfig,
        *,
        name: Optional[str] = None,
        registry: Optional[PeerRegistry] = None,
        on_message: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_message_record_only: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_peer: Optional[Callable[[Peer], None]] = None,
        on_foreign: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_delivered: Optional[Callable[[str], None]] = None,
        on_file: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_read: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_reaction: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_retract: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_edit: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_typing: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_beacon_update: Optional[
            Callable[[Beacon, Dict[str, Any]], None]
        ] = None,
    ) -> None:
        self.config = config
        self.name = name or config.name
        self.registry = (
            registry if registry is not None else PeerRegistry(config.peers_path)
        )
        self.mailbox = Mailbox(config.mailbox_path)
        self.inbox = Inbox(config.inbox_path)
        self.groups = GroupStore(getattr(config, "groups_path", None))
        # Broadcast lists: named peer sets for one-to-many DMs, local
        # state like groups — the console lists and sends them, and the
        # store reloads from disk on list so a CLI-created list shows
        # up without restarting the server.
        self.broadcasts = BroadcastStore(getattr(config, "broadcasts_path", None))
        # Public profiles: the local one this node publishes (reloaded
        # from disk on every announce, so a one-shot `tau profile set`
        # reaches peers without a restart) and the received ones, keyed
        # by author, newest signed version only.
        self.profile_store = ProfileStore(
            getattr(config, "profiles_path", None)
        )
        self.local_profile = load_local_profile(
            getattr(config, "profile_path", None)
        )
        # Signed follow lists: the local one this node publishes
        # (reloaded from disk on every fetch, so a one-shot
        # `tau tan publish-follows` reaches peers without a restart)
        # and the received ones, keyed by author, newest signed
        # version only.
        self.follow_list_store = FollowListStore(
            getattr(config, "follow_lists_path", None)
        )
        self.local_follow_list = load_local_follow_list(
            getattr(config, "follow_list_path", None)
        )
        # Personal mesh pages: the local one this node serves (reloaded
        # from disk on every fetch, so a one-shot `tau page publish`
        # reaches peers without a restart) and the received ones, keyed
        # by author, newest signed version only.
        self.page_store = PageStore(getattr(config, "pages_path", None))
        self.local_page = load_local_page(getattr(config, "page_path", None))
        self.on_message = on_message
        # Record-only twin of on_message: the console history write
        # without the live event.  A delivery whose live publication
        # is withheld (a voided-reaction fan-out failed) still calls
        # this one, so the copy is not invisible in the console even
        # though it is in the inbox and marked seen.
        self.on_message_record_only = on_message_record_only
        self.on_peer = on_peer
        # Called with the record the first time a non-tau destination
        # is heard (see _record_foreign_announce); repeats of a known
        # destination do not call it again — unless the cap evicted
        # the destination first, in which case it is new again.
        self.on_foreign = on_foreign
        self.on_delivered = on_delivered
        self.on_file = on_file
        self.on_read = on_read
        self.on_reaction = on_reaction
        self.on_retract = on_retract
        self.on_edit = on_edit
        self.on_typing = on_typing
        # Called with the beacon and its send result after every
        # beacon update goes out (first update and mail-loop ticks
        # alike), so the console can record its own updates in its
        # history like any other sent message; best effort, like
        # the typing fan-out below.
        self.on_beacon_update = on_beacon_update
        # Typing indicators, keyed by conversation — a peer hash for a
        # DM, ``"group:<id>"`` for a group — to ``{peer_hash: expires_at}``.
        # Ephemeral by design: nothing here is persisted, and an entry
        # only lives until its TTL runs out (see _note_typing).
        self._typing: Dict[str, Dict[str, float]] = {}
        self._typing_lock = threading.Lock()
        # Ids whose delivery this node confirmed by a successful send,
        # newest last, capped so a long-lived node does not grow the
        # record without bound.  An outbox entry that disappears without
        # an id here was cancelled, expired, or removed elsewhere — not
        # delivered.
        self._delivered_ids: Deque[str] = deque(maxlen=512)

        self.reticulum: Optional[RNS.Reticulum] = None
        self.identity: Optional[RNS.Identity] = None
        self.destination: Optional[RNS.Destination] = None
        self.lxmf_router: Optional[Any] = None
        # LXMF delivery coordination (see _handle_lxmf_message): the
        # router invokes the delivery callback on its own thread, so
        # deliveries can overlap each other and node shutdown.
        # _lxmf_delivery_lock serialises the dedupe-and-store span so
        # two copies of one message cannot both claim it; the
        # stopping flag plus in-flight count let stop() wait for a
        # delivery already in progress instead of persisting state
        # and releasing the instance lock under it.
        self._lxmf_delivery_lock = threading.Lock()
        self._lxmf_state_lock = threading.Lock()
        self._lxmf_stopping = False
        self._lxmf_inflight = 0
        self._lxmf_drained = threading.Condition(self._lxmf_state_lock)

        self._announce_handler: Optional[_AnnounceHandler] = None
        self._announce_thread: Optional[threading.Thread] = None
        # Non-tau announces heard since this node started (see
        # _record_foreign_announce): destination hex hash to its
        # record, newest first by last sighting.  In-memory only — a
        # restart clears it — and capped at MAX_FOREIGN_ANNOUNCES.
        self._foreign_announces: Dict[str, Dict[str, Any]] = {}
        self._foreign_announces_lock = threading.Lock()
        self._mail_thread: Optional[threading.Thread] = None
        self._scheduled_files_thread: Optional[threading.Thread] = None
        self._auto_backup_thread: Optional[threading.Thread] = None
        self._auto_backup_scheduler = AutoBackupScheduler(self.config)
        self._mail_lock = threading.Lock()
        self._mail_round_threads: Set[threading.Thread] = set()
        self._mail_rounds_lock = threading.Lock()
        self._mail_pending: Set[str] = set()
        self._exchanged_at: Dict[bytes, float] = {}
        self._stop_event = threading.Event()
        self._started_at: Optional[float] = None
        self._links_lock = threading.Lock()
        self._active_links: Set[RNS.Link] = set()
        self._pending_file_offers: Dict[str, Dict[str, Any]] = {}
        self._file_offers_lock = threading.Lock()
        # Media fetches this node asked for: (author, sha256) ->
        # {author, requested_at, event, path, error}.  The event is set
        # when the Resource carrying the bytes concludes (or the fetch
        # fails), so fetch_tan_media can wait on it instead of polling.
        # Concurrent fetches of the same image from the same author
        # share one record and wake together.
        self._pending_media_fetches: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._media_fetches_lock = threading.Lock()
        self._save_lock = threading.Lock()
        self._last_peer_save = 0.0
        self._instance_lock: Optional[InstanceLock] = None
        self._shutdown = False
        self.app: Optional[Any] = None
        self._allowlist: Optional[AllowList] = None
        self._allowlist_lock = threading.RLock()
        self._blocklist: Optional[BlockList] = None
        # (requester, sha256) keys of media pushes still in flight.
        self._media_pushes_lock = threading.Lock()
        self._media_pushes_inflight: set = set()

    @property
    def allowlist(self) -> AllowList:
        """The DM allow-list, loaded lazily from the data directory.

        A list that cannot be parsed fails closed — remote senders are
        denied — mirroring the Tan admission ruleset.
        """
        if self._allowlist is None:
            self._allowlist = load_allowlist_or_deny_all(
                getattr(self.config, "allowlist_path", None)
            )
        return self._allowlist

    def set_allowlist(self, allowlist: AllowList) -> None:
        """Replace the DM allow-list, in memory and on disk.

        The web console uses this so an owner changing the list from
        the console sees it enforced immediately: unlike the CLI,
        whose saved changes only apply when the node restarts, the
        console *is* the running node.  The save holds the
        allow-list file lock, so a CLI command writing the same file
        cannot interleave with it.
        """
        with self._allowlist_lock:
            # Persist first: if the write fails, the running node keeps
            # the policy that is actually on disk.
            with allowlist_lock(self.config.allowlist_path):
                save_allowlist(self.config.allowlist_path, allowlist)
                self._allowlist = allowlist

    def update_allowlist(
        self, transform: Callable[[AllowList], AllowList]
    ) -> AllowList:
        """Atomically apply *transform* to the DM allow-list.

        The saved list is re-read first, so a change another process
        (e.g. the CLI) saved while this node runs is preserved instead
        of overwritten, and a corrupt saved file refuses the edit —
        the CLI refuses the same edit — instead of replacing the file
        with the node's fail-closed fallback. The whole
        read-modify-write is serialised, so overlapping console
        mutations cannot lose each other's changes — and the file lock
        serialises it against the CLI's writers too, which the
        in-process lock alone cannot.  The save is inlined here rather
        than going through :meth:`set_allowlist` so the file lock is
        taken once, not nested.
        """
        with self._allowlist_lock:
            with allowlist_lock(getattr(self.config, "allowlist_path", None)):
                current = load_allowlist(
                    getattr(self.config, "allowlist_path", None)
                )
                updated = transform(current)
                save_allowlist(self.config.allowlist_path, updated)
                self._allowlist = updated
                return updated

    @property
    def read_receipts_enabled(self) -> bool:
        """Whether this node sends read receipts when it reads a DM.

        Read live from ``node.json`` each time, so `tau config
        read-receipts off` takes effect without a restart.  A node
        that never sends receipts simply never does; senders treat
        the absence of a receipt as unknown, not unread-forever.
        """
        return send_read_receipts_enabled(self.config.data_dir)

    @property
    def blocklist(self) -> BlockList:
        """The DM/Tan block-list, loaded lazily from the data directory.

        Checked before the allow-list: blocking an allow-listed peer
        wins.  A list that cannot be parsed fails closed — every
        sender is blocked — so a corrupt list can never silently
        admit a sender the owner meant to silence.
        """
        if self._blocklist is None:
            self._blocklist = load_blocklist_or_block_all(
                getattr(self.config, "blocklist_path", None)
            )
        return self._blocklist

    def set_blocklist(self, blocklist: BlockList) -> None:
        """Replace the cached block-list (e.g. after the console edits it).

        The next enforcement check reads the new list at once, so a
        block or unblock from the console takes effect without a restart.
        """
        self._blocklist = blocklist

    # -- lifecycle ---------------------------------------------------------

    def __enter__(self) -> "TauNode":
        self.start()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.stop()

    @property
    def destination_hexhash(self) -> str:
        if self.destination is None:
            raise NodeError("node has not been started")
        return self.destination.hexhash

    @property
    def local_profile_version(self) -> Optional[int]:
        """The local profile's version, or None when none is published."""
        if self.local_profile is None:
            return None
        return self.local_profile["version"]

    def refresh_local_profile(self) -> bool:
        """Reload the local profile from disk; True when it changed.

        A one-shot ``tau profile set`` writes the file while this node
        serves; the announce path calls this first, so the new version
        rides the next announce without a restart.
        """
        fresh = load_local_profile(getattr(self.config, "profile_path", None))
        if fresh == self.local_profile:
            return False
        self.local_profile = fresh
        return True

    @property
    def local_follow_list_version(self) -> Optional[int]:
        """The local follow list's version, or None when none is published."""
        if self.local_follow_list is None:
            return None
        return self.local_follow_list["version"]

    def refresh_local_follow_list(self) -> bool:
        """Reload the local follow list from disk; True when it changed.

        A one-shot ``tau tan publish-follows`` writes the file while
        this node serves; the fetch handler calls this first, so the
        new version is served without a restart.
        """
        fresh = load_local_follow_list(
            getattr(self.config, "follow_list_path", None)
        )
        if fresh == self.local_follow_list:
            return False
        self.local_follow_list = fresh
        return True

    @property
    def local_page_version(self) -> Optional[int]:
        """The local page's version, or None when none is published."""
        if self.local_page is None:
            return None
        return self.local_page["version"]

    def refresh_local_page(self) -> bool:
        """Reload the local page from disk; True when it changed.

        A one-shot ``tau page publish`` writes the file while this node
        serves; the fetch handler calls this first, so the new version
        is served without a restart.
        """
        fresh = load_local_page(getattr(self.config, "page_path", None))
        if fresh == self.local_page:
            return False
        self.local_page = fresh
        return True

    def _page_allowlist(self) -> AllowList:
        """Who may fetch this node's page (NomadNet-style ``.allowed``).

        Read fresh from disk on every fetch, so a one-shot
        ``tau page allow`` change applies without a restart.  A missing
        file means the page is public; a file that cannot be parsed
        fails closed to deny-all rather than silently publishing.
        """
        try:
            return load_allowlist(
                getattr(self.config, "page_allowlist_path", None)
            )
        except AllowListError as exc:
            log.warning("Ignoring invalid page allow-list: %s", exc)
            return AllowList(enabled=True, allow=frozenset())

    @property
    def started(self) -> bool:
        return self.reticulum is not None

    def start(
        self,
        *,
        announce: bool = True,
        exclusive: bool = False,
        mail_loop: bool = True,
        lxmf: bool = False,
        lxmf_propagation: bool = False,
    ) -> None:
        """Start Reticulum, load the identity and begin answering requests.

        With ``exclusive`` — used by ``tau serve``, the long-lived
        node — starting takes an exclusive lock on the data directory,
        so a second serving node on the same directory fails fast
        instead of corrupting the shared peer registry, mailbox and
        Tan database.  The lock is held until :meth:`stop` (or process
        exit). Transient commands can leave it off to share the directory
        briefly (the mailbox serialises its file across processes).
        Publishing requests the lock and, if it is held, routes the post
        through the running social node instead.
        With ``mail_loop`` off, no background mail sweep runs: a
        one-shot command that flushes the outbox itself (``tau outbox
        retry``) opts out so its own flush cannot lose the mail lock
        to the loop's first round and silently report nothing moved.
        With ``lxmf`` on, an LXMF router also runs alongside the node
        (see :meth:`_start_lxmf_router`); it needs the ``lxmf`` extra
        installed and must start on the main thread.  With
        ``lxmf_propagation`` on (which requires ``lxmf``), the router
        also serves as an LXMF propagation node, holding mail for
        offline recipients.
        """
        if lxmf_propagation and not lxmf:
            raise NodeError("lxmf_propagation requires lxmf")
        if self.reticulum is not None:
            raise NodeError("node is already running")
        if self._shutdown:
            raise NodeError(
                "Reticulum cannot be restarted in the same process; "
                "create a new TauNode in a new process"
            )

        self.config.prepare()
        if exclusive:
            lock = InstanceLock(
                self.config.instance_lock_path, self.config.data_dir
            )
            lock.acquire()
            self._instance_lock = lock
            # The registry was loaded when this node was constructed,
            # before the lock was held: a `tau peers forget` in between
            # could have removed a peer this node would then restore on
            # its next save. Reload under the lock so the in-memory
            # snapshot is no older than the lock itself.
            self.registry.load()
        try:
            self._start(
                announce=announce,
                mail_loop=mail_loop,
                lxmf=lxmf,
                lxmf_propagation=lxmf_propagation,
            )
        except BaseException:
            # Clean up partial startup, including workers and links, before
            # returning the directory to another process.
            try:
                self.stop()
            except Exception:  # pragma: no cover - defensive
                log.debug("Cleanup after a failed start failed", exc_info=True)
                self._stop_workers()
                self._release_instance_lock()
            raise

    def _start(
        self,
        *,
        announce: bool,
        mail_loop: bool = True,
        lxmf: bool = False,
        lxmf_propagation: bool = False,
    ) -> None:
        if not self.config.rns_config_file.exists():
            log.info("No Reticulum config found; writing a default one")
            write_rns_config(
                self.config.rns_config_file,
                auto_interface=True,
                loglevel=self.config.rns_loglevel,
            )
        else:
            # Configs written before the zero-cost stamp policy existed
            # need it merged in, or this node stalls on Reticulum 1.6.1
            # stamp generation before its first announce (issue #642).
            ensure_rns_stamps_policy(self.config.rns_config_file)

        log.info("Starting Reticulum with config %s", self.config.rns_config_dir)
        self.reticulum = RNS.Reticulum(
            configdir=str(self.config.rns_config_dir),
            loglevel=self.config.rns_loglevel,
            logdest=_rns_log,
        )

        self.identity = load_or_create_identity(self.config.identity_path)
        self.destination = RNS.Destination(
            self.identity,
            RNS.Destination.IN,
            RNS.Destination.SINGLE,
            APP_NAME,
            ASPECT,
        )
        self.destination.set_max_request_size(
            max(_REQUEST_WIRE_LIMIT, _MAIL_WIRE_LIMIT)
        )
        self.destination.set_default_app_data(
            lambda: build_announce(
                self.name, profile_version=self.local_profile_version
            )
        )
        self.destination.set_link_established_callback(self._on_incoming_link)

        self._drop_self_peer()

        handlers = {
            REQUEST_PING: self._handle_ping,
            REQUEST_INFO: self._handle_info,
            REQUEST_MESSAGE: self._handle_message,
            REQUEST_GROUP_MESSAGE: self._handle_group_message,
            REQUEST_FILE: self._handle_file,
            REQUEST_MEDIA: self._handle_media,
            REQUEST_READ: self._handle_read,
            REQUEST_REACT: self._handle_reaction,
            REQUEST_RETRACT: self._handle_retract,
            REQUEST_DM_EDIT: self._handle_dm_edit,
            REQUEST_TYPING: self._handle_typing,
            REQUEST_PEERS: self._handle_peers,
            REQUEST_PROFILE: self._handle_profile,
            REQUEST_FOLLOWS: self._handle_follows,
            REQUEST_PAGE: self._handle_page,
            REQUEST_PAGE_FILE: self._handle_page_file,
            REQUEST_MAIL_STORE: self._handle_mail_store,
            REQUEST_MAIL_FETCH: self._handle_mail_fetch,
        }
        for path, handler in handlers.items():
            self.destination.register_request_handler(
                path, handler, allow=RNS.Destination.ALLOW_ALL
            )

        self._announce_handler = _AnnounceHandler(self)
        RNS.Transport.register_announce_handler(self._announce_handler)

        self._stop_event.clear()
        self._started_at = time.time()

        if self.config.announce_interval > 0 or getattr(
            self.config, "announce_interval_live", False
        ):
            # A live loop also starts when the saved interval is 0:
            # the setting may be switched on later, and the loop
            # idles until then instead of needing a restart.
            self._announce_thread = threading.Thread(
                target=self._announce_loop,
                name="tau-announce",
                daemon=True,
            )
            self._announce_thread.start()

        if mail_loop:
            self._mail_thread = threading.Thread(
                target=self._mail_loop,
                name="tau-mail",
                daemon=True,
            )
            self._mail_thread.start()

        if lxmf:
            self._start_lxmf_router(propagation=lxmf_propagation)

        if announce:
            self.announce()

        log.info("tau node %r ready at %s", self.name, self.destination.hexhash)

    def _start_lxmf_router(self, *, propagation: bool = False) -> None:
        """Run an LXMF router on this node's identity.

        The router listens on the LXMF delivery destination derived from
        the node's identity (the address ``tau id`` and ``tau peers``
        already show) and announces it, so LXMF clients can find a path
        to this node.  With ``propagation`` on, the router also serves
        as an LXMF propagation node, holding mail for offline
        recipients.  Incoming LXMF messages are delivered into the DM
        inbox by :meth:`_handle_lxmf_message`, registered as the
        router's delivery callback.  Storage lives under the data
        directory.  Sending over LXMF still follows under the migration
        tracked in issue #67.  A failure here is a node-start failure:
        the caller cleans up via :meth:`stop`.
        """
        assert self.identity is not None  # set above, before this runs
        try:
            self.lxmf_router = start_lxmf_router(
                self.identity,
                self.config.data_dir,
                display_name=self.name,
                propagation=propagation,
                delivery_callback=self._handle_lxmf_message,
            )
        except LXMFError as exc:
            raise NodeError(str(exc)) from exc
        delivery = lxmf_router_delivery_hash(self.lxmf_router)
        log.info(
            "LXMF router running, delivery %s",
            delivery.hex() if delivery is not None else "unknown",
        )
        propagation_hash = lxmf_router_propagation_hash(self.lxmf_router)
        if propagation_hash is not None:
            log.info(
                "LXMF propagation node enabled, propagation %s",
                propagation_hash.hex(),
            )

    def _handle_lxmf_message(self, message: Any) -> None:
        """Deliver one incoming LXMF message into the DM inbox.

        The router invokes this on its own thread with a decrypted
        ``LXMessage`` addressed to this node's delivery destination.
        It mirrors :meth:`_handle_message`: the signature must verify,
        the sender must be a known peer, and the block-list and DM
        allow-list gates apply in the same order.  A message that fails
        any gate is dropped and logged, never stored.  Any failure
        inside the handler is caught and logged — the callback must
        never raise back into the router.

        Deliveries that arrive while the node is stopping are dropped:
        :meth:`stop` sets the flag before tearing the router down and
        waits for deliveries already in flight, so no delivery writes
        to the inbox or notifies listeners after shutdown has
        persisted state and released the instance lock.
        """
        with self._lxmf_state_lock:
            if self._lxmf_stopping:
                log.info("Dropping LXMF message: node is stopping")
                return
            self._lxmf_inflight += 1
        try:
            self._deliver_lxmf_message(message)
        except Exception:  # pragma: no cover - defensive
            log.warning("Could not deliver incoming LXMF message", exc_info=True)
        finally:
            with self._lxmf_state_lock:
                self._lxmf_inflight -= 1
                if self._lxmf_inflight == 0:
                    self._lxmf_drained.notify_all()

    def _deliver_lxmf_message(self, message: Any) -> None:
        """Store one verified LXMF message, or drop it with a log line."""
        if not getattr(message, "signature_validated", False):
            # The router validates the signature against the recalled
            # source identity while unpacking; an unverified message
            # proves nothing about its sender, so it never reaches
            # the inbox — same fail-closed stance as the DM path.
            log.info("Dropping LXMF message with an unverified signature")
            return
        source_hash = getattr(message, "source_hash", None)
        if not isinstance(source_hash, (bytes, bytearray)):
            log.info("Dropping LXMF message with no source hash")
            return
        source_hex = bytes(source_hash).hex()
        sender = None
        for peer in self.registry.all():
            if peer.lxmf_hash == source_hex:
                sender = peer
                break
        if sender is None:
            # The inbox keys on tau destination hashes, and only a
            # known peer maps an LXMF delivery hash to one.  First
            # contact still needs a tau announce; an LXMF-only sender
            # cannot be attributed, so its message is dropped.
            log.info(
                "Dropping LXMF message from unknown sender %s",
                source_hex[:8],
            )
            return
        caller_hash = sender.hexhash
        if self.blocklist.is_blocked(caller_hash):
            log.info(
                "LXMF message from %s denied by the block-list",
                caller_hash,
            )
            return
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "LXMF message from %s denied by the DM allow-list",
                caller_hash,
            )
            return
        fields = getattr(message, "fields", None)
        if isinstance(fields, dict) and fields.get(LXMF_FIELD_TAU_GROUP):
            # A group message rides as the content (see
            # build_lxmf_group_message): it goes through the group
            # handler, not the DM inbox below.
            self._deliver_lxmf_group_message(message, sender)
            return
        content_as_string = getattr(message, "content_as_string", None)
        text = content_as_string() if callable(content_as_string) else None
        if not text:
            log.info(
                "Dropping LXMF message from %s with no readable text",
                caller_hash,
            )
            return
        message_hash = getattr(message, "hash", None)
        if not isinstance(message_hash, (bytes, bytearray)):
            log.info(
                "Dropping LXMF message from %s with no message hash",
                caller_hash,
            )
            return
        # A tau DM sent over LXMF carries its tau message id in the
        # message fields (see build_lxmf_message).  When present and
        # well-formed, the copy is stored under that id, so it is the
        # same message as the direct-path copy: a retraction marker
        # keyed by the tau id covers it, a later retract finds and
        # deletes it, and a direct copy dedupes against it.  A
        # malformed field is ignored — a forged or truncated id must
        # never displace the hash id — and a message without one (a
        # non-tau LXMF client, or an older tau sender) keeps the
        # hash id as before.
        tau_message_id = None
        fields = getattr(message, "fields", None)
        if isinstance(fields, dict):
            carried = fields.get(LXMF_FIELD_TAU_MESSAGE_ID)
            if (
                isinstance(carried, str)
                and carried
                and len(carried) <= MAX_TAU_MESSAGE_ID_LENGTH
            ):
                tau_message_id = carried
        # A propagation copy can redeliver the same message after a
        # router restart, so dedupe on the LXMF hash exactly like the
        # DM path dedupes relayed copies on the tau message id.
        # Tau message ids are capped at 64 characters on the wire, so the
        # 5-char "lxmf:" prefix leaves 59 hex digits of the hash (236 bits,
        # still collision-free in practice).
        message_id = (
            tau_message_id
            if tau_message_id is not None
            else f"lxmf:{bytes(message_hash).hex()[:59]}"
        )
        # The router can invoke this callback concurrently for two
        # copies of one message (direct + propagation), and each copy
        # passes the router's own duplicate check first — so the
        # is_seen check, the inbox scan, the append and the mark_seen
        # below run under one lock.  Without it both copies could
        # pass the checks before either stored anything and the
        # message would land in the inbox twice.
        # The mailbox transaction is held across the retraction check and
        # the append, so a retract that records its marker concurrently
        # either lands first (and the check sees it) or waits until this
        # copy is stored (and then deletes it).  Lock order is delivery
        # lock, then mailbox, then inbox — the same as the retract path.
        with self._lxmf_delivery_lock, self.mailbox.transaction():
            if self.mailbox.is_seen(message_id):
                log.info("Ignoring duplicate LXMF message %s", message_id)
                return
            if any(
                entry.get("id") == message_id
                for entry in self.inbox.list_messages(direction=None)
            ):
                # Stored earlier but interrupted before it was marked seen.
                self.mailbox.mark_seen(message_id)
                log.info("Ignoring duplicate LXMF message %s", message_id)
                return
            if tau_message_id is not None and self.mailbox.is_retracted(
                caller_hash, tau_message_id
            ):
                # The sender retracted this DM before the LXMF copy
                # arrived: drop it the way the direct path drops a
                # retracted message, and leave it unseen so a
                # redelivery re-checks the marker instead of being
                # mistaken for a new message.
                log.info(
                    "Dropping retracted LXMF message %s from %s",
                    tau_message_id,
                    caller_hash,
                )
                return
            try:
                sent_at = float(getattr(message, "timestamp", None) or 0.0)
            except (TypeError, ValueError):
                sent_at = 0.0
            received_at = time.time()
            record = {
                "from": sender.display_name,
                "destination": caller_hash,
                "text": text,
                "sent_at": sent_at,
                "received_at": received_at,
                "id": message_id,
                "expires_at": None,
                "direction": "in",
            }
            log.info(
                "LXMF message from %s (%s): %s",
                sender.display_name,
                caller_hash,
                text,
            )
            try:
                self.inbox.append(record)
            except Exception:
                # Not stored, so leave it unseen: a redelivery can retry it.
                log.warning(
                    "Could not record LXMF message %s", message_id, exc_info=True
                )
                return
            self.mailbox.mark_seen(message_id)
        if self.on_message is not None:
            try:
                self.on_message(record)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_message callback failed", exc_info=True)
        self._maybe_send_away_reply(caller_hash)

    def _deliver_lxmf_group_message(self, message: Any, sender: Any) -> None:
        """Deliver one LXMF message carrying an encoded group message.

        The content is the ``/tau/group`` payload (see
        :func:`tau.lxmf.build_lxmf_group_message`), so it goes through
        the same handler as a direct group request: roster acceptance,
        announcements-only enforcement, dedupe by tau id, retraction
        markers and pending edits all apply exactly as they do on the
        direct path — and the copy lands in the group inbox, never the
        DM inbox.  The sender was already attributed (by LXMF delivery
        hash) and admitted (block-list, allow-list) by
        :meth:`_deliver_lxmf_message` before this runs.  A payload that
        does not parse is dropped with a log line.

        The handler takes the sender's identity, not a hash: it is
        rebuilt from the sender's registered public key, exactly as
        :meth:`_destination_for` does, so the handler attributes the
        message the same way it does a direct request.  The handler's
        signature must keep exactly five parameters — Reticulum counts
        them to decide whether to pass a link id, so adding one (even
        keyword-only) changes the call shape and breaks direct group
        delivery.
        """
        caller_hash = sender.hexhash
        content_as_string = getattr(message, "content_as_string", None)
        text = content_as_string() if callable(content_as_string) else None
        if not text:
            log.info(
                "Dropping LXMF group message from %s with no readable content",
                caller_hash,
            )
            return
        raw = text.encode("utf-8")
        try:
            parse_group_message(raw)
        except ProtocolError as exc:
            log.info(
                "Dropping LXMF group message from %s: %s",
                caller_hash,
                exc,
            )
            return
        identity = RNS.Identity(create_keys=False)
        if not load_public_key(identity, sender.public_key):
            log.info(
                "Dropping LXMF group message from %s: public key unusable",
                caller_hash,
            )
            return
        # The response bytes are the direct path's delivery receipt;
        # LXMF delivery is confirmed by the router's callback instead,
        # so they are discarded here.
        self._handle_group_message(
            REQUEST_GROUP_MESSAGE,
            raw,
            b"",
            identity,
            time.time(),
        )

    def _wait_for_lxmf_deliveries(self) -> None:
        """Wait for in-flight LXMF deliveries, bounded so stop never hangs.

        A delivery is short — a few store lookups and one inbox append —
        so the wait is normally immediate.  If one is wedged (for
        example a listener that never returns), shutdown proceeds after
        the timeout rather than hanging the process.
        """
        with self._lxmf_drained:
            if not self._lxmf_drained.wait_for(
                lambda: self._lxmf_inflight == 0, timeout=10
            ):
                log.warning(
                    "Stopping with %d LXMF deliver%s still in flight",
                    self._lxmf_inflight,
                    "y" if self._lxmf_inflight == 1 else "ies",
                )

    def stop(self) -> None:
        """Stop announcing, close links and persist the peer registry."""
        # No new LXMF delivery starts past this point; deliveries
        # already in flight finish before state is persisted and the
        # instance lock is released (see _handle_lxmf_message).
        with self._lxmf_state_lock:
            self._lxmf_stopping = True
        # Workers must finish before pruning/saving state or releasing the lock.
        self._stop_workers()

        if self.lxmf_router is not None:
            # The router's exit handler persists its state and tears its
            # destinations down; it runs before Reticulum exits because
            # it still needs a live Transport.  It is idempotent, so the
            # atexit handler it registered is a harmless no-op afterwards.
            try:
                stop_lxmf_router(self.lxmf_router)
            except Exception:  # pragma: no cover - defensive
                log.debug("LXMF router shutdown failed", exc_info=True)
            self.lxmf_router = None
        self._wait_for_lxmf_deliveries()

        if self._announce_handler is not None:
            try:
                RNS.Transport.deregister_announce_handler(self._announce_handler)
            except Exception:  # pragma: no cover - defensive
                log.debug("Could not deregister announce handler", exc_info=True)
            self._announce_handler = None

        with self._links_lock:
            links = list(self._active_links)
            self._active_links.clear()
        for link in links:
            try:
                link.teardown()
            except Exception:  # pragma: no cover - defensive
                pass

        try:
            self.mailbox.prune()
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not prune mailbox on shutdown", exc_info=True)

        self._save_peers(force=True)

        if self.reticulum is not None:
            # Reticulum's exit handler redirects sys.stdout/sys.stderr to
            # /dev/null as part of its shutdown.  Preserve the streams so the
            # CLI can still print a result after stopping the node.
            stdout, stderr = sys.stdout, sys.stderr
            try:
                RNS.Reticulum.exit_handler()
            except Exception:  # pragma: no cover - defensive
                log.debug("Reticulum exit handler failed", exc_info=True)
            finally:
                sys.stdout, sys.stderr = stdout, stderr
            self.reticulum = None

        self._shutdown = True
        self._release_instance_lock()

    def _stop_workers(self) -> None:
        self._stop_event.set()
        for worker in (self._announce_thread, self._mail_thread):
            if worker is not None and worker is not threading.current_thread():
                # join() rejects threads whose start() failed or was never called.
                if worker.ident is not None:
                    worker.join()
        # The mail loop spawns the scheduled-file worker and returns,
        # so join it after the mail thread: a transfer in flight must
        # finish (and update the queue) before links are torn down and
        # the instance lock is released, or a replacement node could
        # attempt the same queued file.
        worker = self._scheduled_files_thread
        if worker is not None and worker is not threading.current_thread():
            if worker.ident is not None:
                worker.join()
        # Same for the automatic-backup worker: a live backup still
        # reading state must finish before the instance lock is
        # released, or a replacement node could start on the data
        # directory under it. Guarded like the mail-loop deadline
        # read: a stub node without one (as in the scheduled-files
        # stop test) simply has no backup worker to join.
        worker = getattr(self, "_auto_backup_thread", None)
        if worker is not None and worker is not threading.current_thread():
            if worker.ident is not None:
                worker.join()

    def _release_instance_lock(self) -> None:
        lock, self._instance_lock = self._instance_lock, None
        if lock is not None:
            lock.release()

    # -- announcing and discovery -----------------------------------------

    def announce(self) -> None:
        """Send a signed announce for this node's destination."""
        if self.destination is None:
            raise NodeError("node has not been started")
        # Pick up a profile a one-shot command published since the
        # last announce, so its version rides this one.
        self.refresh_local_profile()
        self.destination.announce(
            app_data=build_announce(
                self.name, profile_version=self.local_profile_version
            )
        )

    def _announce_loop(self) -> None:
        # Waits run in short slices so that a live change to the saved
        # setting (see below) takes effect promptly rather than after
        # the whole previous delay has elapsed.
        slice_seconds = 5.0
        last_announce = time.monotonic()
        while not self._stop_event.is_set():
            # A serve started without --announce-interval follows the
            # saved setting, so a change made on the CLI or in the
            # console takes effect without a restart. A serve started
            # with an explicit flag keeps that flag for its run. A live
            # interval of 0 idles here until the setting is switched
            # back on.
            live = getattr(self.config, "announce_interval_live", False)
            seen: Optional[float] = None
            if live:
                seen = announce_interval(self.config.data_dir)
                if seen == 0:
                    last_announce = time.monotonic()
                    if self._stop_event.wait(slice_seconds):
                        break
                    continue
                interval = max(1.0, seen)
            else:
                interval = max(1.0, float(self.config.announce_interval))
            # Jitter keeps a room full of nodes from announcing in lockstep.
            delay = interval * (0.9 + 0.2 * random.random())
            deadline = last_announce + delay
            changed = False
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if self._stop_event.wait(min(remaining, slice_seconds)):
                    return
                if live and announce_interval(self.config.data_dir) != seen:
                    # Setting changed mid-wait: recompute from the last
                    # announce time under the new interval.
                    changed = True
                    break
            if changed:
                continue
            # Re-check right before announcing so a 0 saved meanwhile
            # suppresses this announce.
            if live and announce_interval(self.config.data_dir) != seen:
                continue
            try:
                self.announce()
            except Exception:  # pragma: no cover - network dependent
                log.warning("Periodic announce failed", exc_info=True)
            last_announce = time.monotonic()

    def _on_announce(
        self,
        announced_hash: bytes,
        identity: Optional[RNS.Identity],
        app_data: Optional[bytes],
    ) -> None:
        if self.destination is None or identity is None:
            return
        if announced_hash == self.destination.hash:
            return
        try:
            if tau_destination_hash(identity) != announced_hash:
                # Not a tau destination: another app on the mesh
                # (LXMF, a sensor, anything else Reticulum carries).
                # Record it and move on — it is never a peer, never
                # triggers a mail round, and its app data is never
                # parsed as a tau announce.
                self._record_foreign_announce(announced_hash)
                return
            info = parse_announce(app_data)
            hops = RNS.Transport.hops_to(announced_hash)
            if hops >= _PATHFINDER_MAX_HOPS:
                hops = 0
            peer = self.registry.upsert(
                announced_hash,
                identity.get_public_key(),
                name=info["name"],
                hops=hops,
                protocol=info["v"],
                caps=info["caps"],
            )
        except (ProtocolError, ValueError) as exc:
            log.debug("Ignoring invalid announce: %s", exc)
            return

        log.info(
            "Discovered %s (%s) at %d hop(s)",
            peer.display_name,
            peer.hexhash,
            peer.hops,
        )
        self._save_peers()
        # The announce carries the peer's profile version, not the
        # profile itself: when it is newer than the version held, fetch
        # the document over a link in the background, best-effort.
        announced_profile = info.get("profile_version")
        if (
            isinstance(announced_profile, int)
            and announced_profile > 0
            and self.reticulum is not None
        ):
            stored = self.profile_store.get(peer.hexhash)
            stored_version = stored["version"] if stored is not None else 0
            if announced_profile > stored_version:
                self._spawn_profile_fetch(peer)
        if self.on_peer is not None:
            try:
                self.on_peer(peer)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_peer callback failed", exc_info=True)

        # A peer (re)appearing is the trigger for store-and-forward: try
        # to hand it anything queued for it, leave sealed copies of other
        # queued mail with it, and collect anything it holds for us.
        self._spawn_mail_round(peer)

    def _record_foreign_announce(self, announced_hash: bytes) -> None:
        """Record an announce that is not for a tau destination.

        The announce handler listens to every aspect (see
        :class:`_AnnounceHandler`), but only ``tau.node`` payloads
        become peers.  Everything else lands here: a bounded,
        in-memory record of the broader announce traffic — the view
        ``rnsd`` shows — with no registry write, no mail round and no
        peer callback.  A destination heard before only bumps its
        count and last-seen time; a new one also calls ``on_foreign``
        once, so a listener can print it live.  A destination the
        cap already evicted counts as new again when it reappears:
        its count restarts and ``on_foreign`` fires once more — the
        record only remembers the newest 200.
        """
        try:
            hops = RNS.Transport.hops_to(announced_hash)
        except Exception:  # pragma: no cover - transport not up yet
            hops = 0
        if hops >= _PATHFINDER_MAX_HOPS:
            hops = 0
        now = time.time()
        key = announced_hash.hex()
        first_sighting = None
        with self._foreign_announces_lock:
            record = self._foreign_announces.get(key)
            if record is None:
                record = {
                    "destination": key,
                    "hops": hops,
                    "first_seen": now,
                    "last_seen": now,
                    "count": 1,
                }
                self._foreign_announces[key] = record
                first_sighting = dict(record)
            else:
                record["hops"] = hops
                record["last_seen"] = now
                record["count"] += 1
            while len(self._foreign_announces) > MAX_FOREIGN_ANNOUNCES:
                oldest = min(
                    self._foreign_announces,
                    key=lambda item: self._foreign_announces[item][
                        "last_seen"
                    ],
                )
                del self._foreign_announces[oldest]
        if first_sighting is not None:
            log.info(
                "Heard non-tau announce %s at %d hop(s)", key, hops
            )
            if self.on_foreign is not None:
                try:
                    self.on_foreign(first_sighting)
                except Exception:  # pragma: no cover - user callback
                    log.warning("on_foreign callback failed", exc_info=True)

    def foreign_announces(self) -> List[Dict[str, Any]]:
        """Non-tau announces heard since this node started, newest first.

        Each entry carries the destination hash, hop count, first/last
        seen times (epoch seconds) and how many times it was heard.
        In-memory only — a restart clears it.
        """
        with self._foreign_announces_lock:
            records = sorted(
                (dict(record) for record in self._foreign_announces.values()),
                key=lambda record: record["last_seen"],
                reverse=True,
            )
        return records

    def _spawn_mail_round(self, peer: Peer) -> None:
        """Run a mail round for an announcing peer on its own thread.

        The thread is tracked so a one-shot caller (``tau outbox
        retry``) can wait for in-flight rounds before reading final
        mailbox state — otherwise a round that delivers after the
        caller's own flush is missed from the report.
        """

        def _run() -> None:
            try:
                self._mail_round_for_peer(peer)
            finally:
                with self._mail_rounds_lock:
                    self._mail_round_threads.discard(threading.current_thread())

        thread = threading.Thread(
            target=_run,
            name="tau-mail-flush",
            daemon=True,
        )
        with self._mail_rounds_lock:
            self._mail_round_threads.add(thread)
        thread.start()

    def _spawn_profile_fetch(self, peer: Peer) -> None:
        """Fetch an announcing peer's newer profile on its own thread.

        Best-effort gossip: a peer that never answers, or answers with
        a profile that fails verification, simply leaves the stored
        copy (or nothing) in place — the next announce with a still
        newer version tries again.  Untracked, unlike mail rounds: no
        caller waits on a profile fetch before reading state.
        """

        def _run() -> None:
            try:
                self.request_profile(peer)
            except Exception:  # pragma: no cover - network dependent
                log.debug(
                    "Could not fetch profile from %s", peer.hexhash, exc_info=True
                )

        threading.Thread(
            target=_run, name="tau-profile-fetch", daemon=True
        ).start()

    def wait_for_mail_rounds(self, timeout: float = 30.0) -> bool:
        """Wait for announce-triggered mail rounds to finish.

        Returns True when no round is in flight.  Rounds spawned while
        waiting are waited for too, until the budget runs out; False
        means some round is still running and the caller should treat
        mailbox state read afterwards as possibly stale.
        """
        deadline = time.time() + max(0.0, timeout)
        while True:
            with self._mail_rounds_lock:
                rounds = [
                    thread
                    for thread in self._mail_round_threads
                    if thread.is_alive()
                ]
            if not rounds:
                return True
            remaining = deadline - time.time()
            if remaining <= 0:
                return False
            for thread in rounds:
                thread.join(timeout=remaining)
                if deadline - time.time() <= 0:
                    break

    def wait_for_delivery(
        self,
        message_id: str,
        *,
        timeout: float,
        poll_interval: float = 1.0,
    ) -> bool:
        """Block until a queued message leaves the outbox, or time out.

        Returns True only when this node confirmed the delivery of the
        entry.  An entry that vanishes without that confirmation was
        cancelled, expired, or removed elsewhere, so the result is False
        at once.  False is also returned when the entry is still queued
        when the deadline passes.  Each pass runs a targeted flush that
        ignores the entry's delivery backoff: the caller explicitly asked
        to wait for this message, so a backoff from an earlier failed
        attempt must not swallow the whole wait.  The flush shares the
        same deadline, so no peer or request starts after it.  The
        queue check is bounded by the time left as well, so a stalled
        mailbox-lock holder cannot keep the wait from reporting expiry.
        Retries stay at `poll_interval`: growing the pause would let the last
        attempt land long before the deadline, so a peer that becomes
        reachable late in the wait would be missed.  The wait never
        removes the entry itself; a message still queued at the deadline
        is left for the background mail loop.
        """
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            remaining = deadline - time.monotonic()
            # The queue check itself is bounded by the time left: a
            # stalled mailbox-lock holder must not keep the wait from
            # reporting expiry, so the check treats an unacquirable lock
            # as "still queued" and the deadline check below ends it.
            if not self._still_queued(message_id, timeout=max(0.0, remaining)):
                return message_id in self._delivered_ids
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self.flush_outbox(
                timeout=min(remaining, _MAIL_REQUEST_TIMEOUT),
                message_id=message_id,
                respect_backoff=False,
                wait_for_lock=min(remaining, 5.0),
                deadline=deadline,
            )
            remaining = deadline - time.monotonic()
            if not self._still_queued(message_id, timeout=max(0.0, remaining)):
                return message_id in self._delivered_ids
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(poll_interval, remaining))

    def _owed_hashes(self) -> Set[bytes]:
        """Destination hashes the node still owes mail or acks to.

        Peers holding mail we have fetched stay too: their pending
        acknowledgements go out with the next fetch.  Peers owed a
        read receipt are kept as well, so pruning cannot strand a
        receipt for a long-unseen sender.
        """
        owed = {entry.to for entry in self.mailbox.outbox_list()}
        owed |= {entry.to for entry in self.mailbox.receipt_outbox_list()}
        for holder in self.mailbox.pending_ack_holders():
            try:
                raw = bytes.fromhex(holder)
            except ValueError:
                continue
            if len(raw) == DESTINATION_HASH_BYTES:
                owed.add(raw)
        return owed

    def _drop_self_peer(self) -> None:
        """Drop this node's own destination from the peer registry.

        The node's own hash can reach the registry indirectly — a list
        naming it, a recalled own identity (see :meth:`wait_for_peer`),
        or a stale ``peers.json`` — so the registry records the node's
        own hash as its self-filter and any self entry already present
        is purged on start, before the mail loop or an announce can
        act on it. A node that has never listed itself is untouched.
        """
        if self.destination is None:
            return
        self.registry.self_hash = self.destination.hash
        if self.registry.remove(self.destination.hash) is not None:
            log.info("Dropped this node from its own peer registry")
            self._save_peers(force=True)

    def _save_peers(self, *, force: bool = False) -> None:
        if self.registry.path is None:
            return
        with self._save_lock:
            now = time.time()
            if not force and now - self._last_peer_save < _PEER_SAVE_INTERVAL:
                return
            try:
                # Pick up aliases set by one-shot commands while this
                # node was serving, before the snapshot below rewrites
                # the registry file — otherwise the save would erase them.
                self.registry.refresh_aliases()
                # Drop peers we have not heard from in a while, so the
                # registry (and every sweep over it, e.g. mail flush) does
                # not accumulate dead entries forever.  Peers with queued
                # mail are spared: fresh mail for a long-unseen peer must
                # not be stranded by the prune.
                # Hold the mailbox lock across the read and the prune so a
                # one-shot process cannot queue mail for a peer between our
                # snapshot of the shared mailbox and the registry save.
                with self.mailbox.transaction():
                    owed = self._owed_hashes()
                    dropped = self.registry.prune(keep=owed)
                    if dropped:
                        log.debug("Pruned %d stale peer(s) from the registry", dropped)
                    self.registry.save()
                self._last_peer_save = now
            except OSError:
                log.warning("Could not save peer registry", exc_info=True)

    # -- request handlers --------------------------------------------------

    def _caller_label(self, remote_identity: Optional[RNS.Identity]) -> Optional[str]:
        if remote_identity is None:
            return None
        for peer in self.registry.all():
            if peer.public_key == remote_identity.get_public_key():
                return peer.hexhash
        # The caller is not in the local registry: derive the tau
        # destination hash from the verified identity.  The identity
        # hash alone is a different value, and the allow-list (and the
        # peer registry) are keyed by destination hash.
        return tau_destination_hash(remote_identity).hex()

    def _handle_ping(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        return response_ok(
            pong=True,
            server=self.name,
            node=self.destination_hexhash,
            time=time.time(),
            caller=self._caller_label(remote_identity),
        )

    def _handle_info(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        payload = self.info()
        payload["caller"] = self._caller_label(remote_identity)
        return response_ok(**payload)

    def _handle_peers(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        peers = self.registry.public_peers(include_keys=True)
        return response_ok(peers=peers[:100], count=len(peers))

    def _handle_profile(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Answer a ``/tau/profile`` request with the local profile.

        The profile is public by design, so any peer may ask — but
        only a version newer than the one the requester already holds
        is sent, so a re-announce of an unchanged profile costs one
        small round trip instead of the whole document.
        """
        try:
            request = parse_profile_request(data)
        except ProtocolError as exc:
            return response_error("bad_request", str(exc))
        # Pick up a profile published since this node started, the
        # same way announce() does.
        self.refresh_local_profile()
        profile = self.local_profile
        if profile is not None and profile["version"] <= request["known_version"]:
            profile = None
        return response_ok(profile=profile)

    def _handle_follows(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Answer a ``/tau/follows`` request with the local follow list.

        The follow list is public by design, like the profile, so any
        peer may ask — but only a version newer than the one the
        requester already holds is sent, so asking again about an
        unchanged list costs one small round trip instead of the whole
        document.
        """
        try:
            request = parse_follows_request(data)
        except ProtocolError as exc:
            return response_error("bad_request", str(exc))
        # Pick up a follow list published since this node started.
        self.refresh_local_follow_list()
        follow_list = self.local_follow_list
        if (
            follow_list is not None
            and follow_list["version"] <= request["known_version"]
        ):
            follow_list = None
        return response_ok(follow_list=follow_list)

    def _handle_page(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Answer a ``/tau/page`` request with the local page.

        The page is public unless its allow-list is enabled, in which
        case only listed destination hashes may fetch it — the
        NomadNet ``.allowed`` rule.  Only a version newer than the one
        the requester already holds is sent, so asking again about an
        unchanged page costs one small round trip instead of the whole
        document.
        """
        try:
            request = parse_page_request(data)
        except ProtocolError as exc:
            return response_error("bad_request", str(exc))
        caller = self._caller_label(remote_identity)
        if not self._page_allowlist().is_allowed(caller):
            return response_error("not_allowed", "page fetch not allowed")
        # Pick up a page published since this node started.
        self.refresh_local_page()
        page = self.local_page
        if page is not None and page["version"] <= request["known_version"]:
            page = None
        return response_ok(page=page)

    def _handle_page_file(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Answer a ``/tau/page/file`` request with one linked file.

        The file is named by its SHA-256 alone, and the bytes are
        checked against that hash before they are sent — the name is
        the trust, so a corrupted blob on disk is never served.  The
        fetch is gated by the same allow-list as the page itself: a
        file is part of the page, so whoever may not fetch the page
        may not fetch its files either.
        """
        try:
            request = parse_page_file_request(data)
        except ProtocolError as exc:
            return response_error("bad_request", str(exc))
        caller = self._caller_label(remote_identity)
        if not self._page_allowlist().is_allowed(caller):
            return response_error("not_allowed", "page fetch not allowed")
        # Pick up a page published since this node started.
        self.refresh_local_page()
        page = self.local_page
        if page is None:
            return response_error("no_page", "no page published")
        entry = next(
            (
                item
                for item in page.get("files", [])
                if item["sha256"] == request["sha256"]
            ),
            None,
        )
        if entry is None:
            return response_error(
                "unknown_file", "no linked file with that SHA-256"
            )
        data = load_page_file(
            getattr(self.config, "page_files_dir", None),
            request["sha256"],
        )
        if data is None:
            return response_error(
                "unavailable", "linked file is not stored on this node"
            )
        return response_ok(
            file={
                "name": entry["name"],
                "sha256": entry["sha256"],
                "size": entry["size"],
                "data": base64.b64encode(data).decode("ascii"),
            }
        )

    def _record_received(self, record: Dict[str, Any]) -> None:
        """Persist a delivered DM to the inbox; never break delivery."""
        try:
            self.inbox.append(record)
        except Exception:  # pragma: no cover - defensive
            log.warning("Could not record received message", exc_info=True)

    def _record_dm_request(
        self,
        message: Dict[str, Any],
        caller_hash: Optional[str],
        received_at: float,
    ) -> None:
        """Hold a DM denied by the allow-list for owner review.

        Best-effort only: the denial has already been decided, so a
        failure here must never change the reply the sender gets.  A
        message with no id cannot be deduped or resolved later, and an
        anonymous sender has nobody to allow-list on accept, so neither
        leaves a request behind — both are still denied as before.
        """
        message_id = message.get("id")
        if not caller_hash or not message_id:
            return
        # sent_at is sender-supplied and the protocol accepts any
        # number for it, including a boolean, NaN, infinity, or an
        # integer too large to convert: the store rejects those on
        # load, so normalize here the way the inbox does (unknown
        # send time) instead of persisting a request that can never
        # be read back.  expires_at is already validated finite by
        # the parser, and in_reply_to by clean_in_reply_to.
        sent_at = message.get("sent_at")
        if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
            sent_at = 0.0
        else:
            try:
                sent_at = float(sent_at)
            except (OverflowError, ValueError):
                sent_at = 0.0
            if sent_at != sent_at or sent_at in (float("inf"), float("-inf")):
                sent_at = 0.0
        try:
            record_dm_request(
                self.config.dm_requests_path,
                DmRequest(
                    id=message_id,
                    sender=caller_hash,
                    text=message["text"],
                    kind=message["kind"],
                    sent_at=sent_at,
                    received_at=received_at,
                    request_expires_at=received_at + DM_REQUEST_TTL,
                    expires_at=message.get("expires_at"),
                    in_reply_to=message.get("in_reply_to"),
                    location=message.get("location"),
                    contact=message.get("contact"),
                    beacon=message.get("beacon"),
                ),
                now=received_at,
            )
        except Exception:  # pragma: no cover - defensive
            log.warning("Could not record DM request", exc_info=True)

    def _has_held_dm_request(self, sender_hash: str, message_id: str) -> bool:
        """True when *sender_hash* has a live held request for *message_id*.

        Used by the retract handler: a sender whose DM is still held
        may retract it even though they are outside the allow-list —
        the retract is signed, so the check is exact, and it records
        a marker without admitting anything else from that sender.
        A store failure reads as no held request, so the retract is
        denied exactly as before.
        """
        try:
            requests = list_dm_requests(self.config.dm_requests_path)
        except Exception:  # pragma: no cover - defensive
            return False
        return any(
            entry.id == message_id and entry.sender == sender_hash
            for entry in requests
        )

    def _record_retraction(
        self, sender_hash: str, message_id: str, *, confirmed: bool = False
    ) -> None:
        """Persist a retraction marker.

        The marker is the durable half of a retract, so a failure to
        persist it propagates: the caller must report the retract as
        failed rather than confirm one a relayed copy could undo.
        With ``confirmed=True`` the retract deleted a stored copy, so
        the marker is confirmed — a flood of unknown-ID markers cannot
        evict it at the cap.
        """
        self.mailbox.record_retraction(sender_hash, message_id, confirmed=confirmed)

    def _record_reaction(
        self,
        record: Dict[str, Any],
        *,
        strict: bool = False,
        publish: bool = True,
    ) -> None:
        """Persist a reaction and fan it out.

        A reaction whose target this node has never seen is still
        stored — the target may arrive later (a relayed copy can land
        after the reaction) — but it is only rendered under a message
        the inbox actually holds, so spraying unknown targets buys a
        peer nothing visible.

        With ``strict=True`` (the receive handler) a storage failure
        raises, so the handler can answer with an error instead of
        acknowledging a reaction it did not store.  Otherwise a failed
        local record is logged and delivery still succeeds — the
        sender's own copy is best-effort; the peer already accepted
        the reaction.

        With ``publish=False`` (the receive handler) the reaction is
        persisted but not fanned out yet: the handler publishes it
        only once authorization has completed, so a reaction the
        recheck refuses or cannot verify is never published live.
        """
        try:
            self.inbox.record_reaction(record)
        except Exception:  # pragma: no cover - storage failure
            log.warning("Could not record reaction", exc_info=True)
            if strict:
                raise
        if publish and self.on_reaction is not None:
            try:
                self.on_reaction(record)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_reaction callback failed", exc_info=True)

    def _publish_reaction(self, record: Dict[str, Any]) -> bool:
        """Fan one reaction record out to the console, best effort.

        The record is already persisted — this is only the callback
        half of :meth:`_record_reaction`, for tombstones the purge
        wrote itself.  The console bridge keeps its own reaction
        cache, seeded into messages appended afterwards, so a void
        that never reaches it would still display.  Returns ``True``
        when the callback ran (or there is no console to tell), and
        ``False`` when it raised, so the caller can withhold the
        live event instead of publishing with a stale cache.
        """
        if self.on_reaction is None:
            return True
        try:
            self.on_reaction(record)
        except Exception:  # pragma: no cover - user callback
            log.warning("on_reaction callback failed", exc_info=True)
            return False
        return True

    def _publish_typing(self, record: Dict[str, Any]) -> None:
        """Fan one typing event out to the console, best effort."""
        if self.on_typing is None:
            return
        try:
            self.on_typing(record)
        except Exception:  # pragma: no cover - user callback
            log.warning("on_typing callback failed", exc_info=True)

    def _note_typing(
        self,
        conversation: str,
        peer_hash: str,
        state: str,
        *,
        group: Optional[str] = None,
        now: Optional[float] = None,
    ) -> None:
        """Record a typing event and fan it out.

        ``conversation`` is the peer hash for a DM or ``"group:<id>"``
        for a group.  A ``"start"`` refreshes the peer's expiry to
        ``now + TYPING_TTL_SECONDS``; a ``"stop"`` drops the entry.
        Expiry is enforced lazily (see :meth:`typing_peers`) and by
        the console's own timer — there is no sweeper thread for an
        event this ephemeral.
        """
        moment = now if now is not None else time.time()
        peer = self.registry.get(peer_hash)
        name = peer.display_name if peer is not None else peer_hash[:8]
        changed = False
        with self._typing_lock:
            entries = self._typing.setdefault(conversation, {})
            # Drop expired entries for this conversation while here,
            # so a long-dead indicator cannot outlive its TTL.
            for other in [
                key for key, expires in entries.items() if expires <= moment
            ]:
                del entries[other]
            if state == "start":
                entries[peer_hash] = moment + TYPING_TTL_SECONDS
                changed = True
            elif peer_hash in entries:
                del entries[peer_hash]
                changed = True
            if not entries:
                del self._typing[conversation]
        if changed:
            self._publish_typing(
                {
                    "conversation": conversation,
                    "peer": peer_hash,
                    "name": name,
                    "state": state,
                    "group": group,
                    "received_at": moment,
                }
            )

    def _clear_typing(self, conversation: str, peer_hash: str) -> None:
        """Drop a peer's typing entry, fanning out a ``stop`` if set.

        A message from a peer ends their typing: they sent what they
        were composing.
        """
        self._note_typing(conversation, peer_hash, "stop")

    def typing_peers(
        self, conversation: str, *, now: Optional[float] = None
    ) -> List[str]:
        """Peer hashes currently typing in *conversation*, expiry-pruned."""
        moment = now if now is not None else time.time()
        with self._typing_lock:
            entries = self._typing.get(conversation, {})
            live = {
                peer: expires
                for peer, expires in entries.items()
                if expires > moment
            }
            if len(live) != len(entries):
                if live:
                    self._typing[conversation] = live
                else:
                    del self._typing[conversation]
            return sorted(live)

    def _notify_message(self, record: Dict[str, Any], *, publish_ok: bool) -> None:
        """Deliver a recorded message to the console callbacks.

        When ``publish_ok`` is False the live event is withheld (a
        voided-reaction fan-out failed), but the console history is
        still written via ``on_message_record_only`` when one is
        wired: ``messages()`` reads only that history, so skipping
        the callback would leave the copy invisible in the console
        even though it is in the inbox and marked seen.  Without a
        record-only callback there is nothing to write to, and the
        live event stays withheld.
        """
        if publish_ok:
            if self.on_message is not None:
                try:
                    self.on_message(record)
                except Exception:  # pragma: no cover - user callback
                    log.warning("on_message callback failed", exc_info=True)
        elif self.on_message_record_only is not None:
            try:
                self.on_message_record_only(record)
            except Exception:  # pragma: no cover - user callback
                log.warning(
                    "on_message_record_only callback failed", exc_info=True
                )

    def _void_stored_reaction(self, target_id: str, caller_hash: str) -> None:
        """Void a reaction this reactor already stored on *target_id*.

        Called when a reaction is refused for group membership: an
        earlier attempt may have stored the reaction before the
        message landed, and the post-store recheck may have failed to
        void it — so the refusal also takes the orphan out.  Without
        this, the retry the failed attempt prompts would be refused
        up front and still leave the orphan displayed.  Best effort:
        a failed void is logged and the refusal still stands.  A
        no-op when nothing from this reactor is stored there.
        """
        try:
            stored = [
                item
                for item in self.inbox.reactions_for(target_id)
                if item.get("destination") == caller_hash and item.get("reaction")
            ]
        except Exception:  # pragma: no cover - defensive
            return
        if not stored:
            return
        latest = stored[-1]
        tombstone = {
            **latest,
            "reaction": "",
            "sent_at": max(float(latest["sent_at"]), time.time()) + 1.0,
            "received_at": time.time(),
        }
        try:
            self.inbox.record_reaction(tombstone)
        except OSError:
            log.warning(
                "Could not void refused group reaction for %s",
                target_id[:8],
                exc_info=True,
            )
        else:
            self._publish_reaction(tombstone)

    def _record_sent(self, record: Dict[str, Any]) -> None:
        """Persist an outgoing DM to the inbox; never break sending.

        The inbox keeps both directions so a reply can quote the
        sender's own earlier message: the receiver renders the quote
        from its copy, and this node renders the peer's reply to it
        from this record.  ``Inbox.list_messages`` still shows
        received messages only.
        """
        try:
            self.inbox.append(record)
        except Exception:  # pragma: no cover - defensive
            log.warning("Could not record sent message", exc_info=True)

    def _maybe_send_away_reply(self, caller_hash: str) -> None:
        """Queue one away reply for *caller_hash*, once per away period.

        Runs after a DM is stored, on either receive path — never
        inside a mailbox transaction, and never blocking on delivery:
        the reply goes straight into the outbox and the serving sweep
        delivers it (a flush is kicked off, since a peer that just
        delivered to us is reachable right now).  Only an established
        peer gets one: a peer outside the registry is a stranger the
        outbox sweep cannot reach anyway (it visits registry peers),
        and a stranger must not learn the owner is away.  Group
        messages, DM requests and blocked peers never reach here —
        groups have their own handler, requests are held before
        storage, and blocked senders are dropped before storage.

        The once-per-peer check, the enqueue and the mark run under
        the away lock, so a direct copy and an LXMF copy racing each
        other still queue exactly one reply.  Any failure is logged
        and swallowed: a missed auto-reply must never break delivery
        of the message that triggered it.
        """
        if not caller_hash:
            return
        away_path = getattr(self.config, "away_path", None)
        if away_path is None:
            return
        peer = self.registry.get(caller_hash)
        if peer is None:
            return
        try:
            with away_lock(away_path):
                try:
                    state = load_away(away_path)
                except AwayError as exc:
                    log.warning(
                        "Away state at %s is unusable (%s); "
                        "sending no auto-reply",
                        away_path,
                        exc,
                    )
                    return
                if not state.enabled:
                    return
                if caller_hash in state.replied_to:
                    return
                text = state.message
                expires_at = None
                default = peer_default_for(
                    getattr(self.config, "disappearing_path", None),
                    caller_hash,
                )
                if default is not None:
                    # A per-conversation disappearing default fills in
                    # the expiry the reply did not pass, exactly like a
                    # manual send to this peer.
                    expires_at = time.time() + default
                message_id = generate_message_id()
                try:
                    entry = self.mailbox.enqueue(
                        to=peer.destination_hash,
                        text=text,
                        to_name=peer.display_name,
                        message_id=message_id,
                        expires_at=expires_at,
                        kind="chat",
                    )
                except MailboxError:
                    # Nothing was queued: do not mark the peer replied,
                    # so their next message retries the reply.
                    log.warning(
                        "Could not queue away reply to %s", caller_hash,
                        exc_info=True,
                    )
                    return
                self._record_sent(
                    {
                        **(
                            {"expires_at": expires_at}
                            if expires_at is not None
                            else {}
                        ),
                        "from": self.name,
                        "destination": peer.hexhash,
                        "text": text,
                        "kind": "chat",
                        "sent_at": time.time(),
                        "received_at": time.time(),
                        "id": message_id,
                        "direction": "out",
                    }
                )
                self.mailbox.record_sent(
                    entry.id,
                    to=peer.destination_hash,
                    text=text,
                    sent_at=entry.created_at,
                )
                save_away(away_path, state.with_replied(caller_hash))
                log.info(
                    "Queued away reply %s to %s",
                    entry.id,
                    peer.destination_hash.hex(),
                )
        except Exception:  # pragma: no cover - defensive
            log.warning(
                "Could not send away reply to %s", caller_hash, exc_info=True
            )
            return
        threading.Thread(
            target=self.flush_outbox,
            kwargs={"timeout": _MAIL_REQUEST_TIMEOUT, "max_peers": 5},
            name="tau-mail-flush",
            daemon=True,
        ).start()

    def _handle_message(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            message = parse_message(data)
        except ProtocolError as exc:
            return response_error("invalid_message", str(exc))

        received_at = time.time()
        caller_hash = self._caller_label(remote_identity)
        if remote_identity is not None:
            # _caller_label falls back to the identity hash for senders
            # outside the registry; the inbox keys on Tau destination
            # hashes, so derive that here instead.
            caller_hash = tau_destination_hash(remote_identity).hex()
        if self.blocklist.is_blocked(caller_hash):
            # The block check runs before the allow-list: blocking an
            # allow-listed peer wins.  The drop is silent — the sender
            # gets a generic delivery failure, never a signal that they
            # are blocked, so blocking leaves no error oracle.  A fake
            # success reply was considered and rejected: the ticket
            # says blocked messages "simply never confirm", and a
            # success reply would falsely confirm delivery and stop
            # the sender's retries.  The message is never stored,
            # never marked seen, and never passed to on_message.
            log.info(
                "Message from %s denied by the block-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "unavailable", "message could not be delivered"
            )
        if message.get("kind") == JOIN_REQUEST_KIND:
            # A join request carries a signed invite token: it is a
            # capability the creator issued, so it is decided here,
            # before the DM allow-list — a stranger holding a valid
            # token is not a stranger any more.  An invalid one is
            # rejected outright (never stored as chat, never a DM
            # request): the kind is never a chat message.
            return self._handle_join_request(message, caller_hash, received_at)
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "Message from %s denied by the DM allow-list",
                caller_hash or "anonymous",
            )
            self._record_dm_request(message, caller_hash, received_at)
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        caller_name = "unknown"
        if caller_hash:
            peer = self.registry.get(caller_hash)
            caller_name = peer.display_name if peer is not None else caller_hash[:8]

        # Store-and-forward retries and relay copies can deliver the same
        # message twice; the id makes delivery idempotent.
        message_id = message.get("id")
        # A delayed direct request past the sender's deadline is dropped
        # unrecorded (and not marked seen), so it is never shown.
        expires_at = message.get("expires_at")
        expired = expires_at is not None and expires_at <= received_at
        if expired:
            log.info("Dropping expired message %s from %s", message_id, caller_hash)
        stored_record: Optional[Dict[str, Any]] = None
        # The seen and retraction checks and the insert run under one
        # mailbox transaction, so a concurrent retract cannot land
        # between the marker check and the append.  Marking seen and
        # recording the message are one delivery: holding the mailbox
        # transaction across both means a live backup never restores a
        # seen marker with no inbox entry (the message would then be
        # rejected as already seen and lost).  The record step takes
        # the inbox transaction inside this one; the order is mailbox
        # first everywhere.
        with self.mailbox.transaction():
            # Re-check inside the transaction: a duplicate delivery
            # that landed while this one was in flight already marked
            # the id seen, and the transaction reloaded that mark —
            # without the re-check both copies would be stored, and a
            # later retract would leave one behind.
            duplicate = bool(message_id and self.mailbox.is_seen(message_id))
            # A message its sender retracted is dropped the same way: the
            # marker outlives the seen cache, so a copy that arrives after
            # the id was evicted still loses to the retract.
            retracted = bool(
                message_id
                and caller_hash
                and self.mailbox.is_retracted(caller_hash, message_id)
            )
            if retracted:
                log.info("Dropping retracted message %s from %s", message_id, caller_hash)
            if not duplicate and not expired and not retracted:
                if message_id:
                    self.mailbox.mark_seen(message_id)
                record = {
                    "from": caller_name,
                    "destination": caller_hash,
                    "text": message["text"],
                    "kind": message["kind"],
                    "sent_at": message["sent_at"],
                    "received_at": received_at,
                    "id": message_id,
                    "expires_at": message.get("expires_at"),
                    "direction": "in",
                }
                if message.get("in_reply_to") is not None:
                    record["in_reply_to"] = message["in_reply_to"]
                if message.get("location") is not None:
                    record["location"] = message["location"]
                if message.get("contact") is not None:
                    record["contact"] = message["contact"]
                if message.get("beacon") is not None:
                    record["beacon"] = message["beacon"]
                if message.get("poll_options") is not None:
                    record["poll_options"] = message["poll_options"]
                if message.get("poll_multiple") is True:
                    record["poll_multiple"] = True
                if message.get("poll_vote") is not None:
                    record["poll_vote"] = message["poll_vote"]
                if message.get("poll_unvote") is not None:
                    record["poll_unvote"] = message["poll_unvote"]
                if message.get("poll_close") is not None:
                    record["poll_close"] = message["poll_close"]
                log.info(
                    "Message from %s (%s): %s",
                    caller_name,
                    caller_hash or "anonymous",
                    message["text"],
                )
                self._record_received(record)
                stored_record = record
        if stored_record is not None and self.on_message is not None:
            try:
                self.on_message(stored_record)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_message callback failed", exc_info=True)
        if stored_record is not None and caller_hash:
            # A message from a peer ends their typing: they sent what
            # they were composing.
            self._clear_typing(caller_hash, caller_hash)
        if stored_record is not None and caller_hash:
            # A stored DM is the only trigger: duplicates, expired and
            # retracted copies never stored, so they never answer.
            self._maybe_send_away_reply(caller_hash)

        return response_ok(
            echo=message["text"],
            kind=message["kind"],
            received_at=received_at,
            server=self.name,
            node=self.destination_hexhash,
            duplicate=duplicate,
            expired=expired,
            retracted=retracted,
        )

    def _handle_join_request(
        self,
        message: Dict[str, Any],
        caller_hash: str,
        received_at: float,
    ) -> bytes:
        """Answer a ``group-join-request`` message (``/tau/message``).

        The message text is the invite link.  A valid token is
        decided here — open groups add the requester at once, closed
        groups record a pending request — and the reply carries the
        outcome plus the group record, so the requester learns the
        roster from the reply itself.  An invalid token gets the same
        generic error whatever failed (unknown group, wrong mode or
        generation, bad signature), so the reply never leaks whether
        a group id is real.
        """
        try:
            result = self._process_join_request(
                message.get("text", ""), caller_hash, received_at
            )
        except InviteError as exc:
            log.info(
                "Join request from %s rejected: %s",
                caller_hash or "anonymous",
                exc,
            )
            return response_error("invalid_invite", "invite link is not valid")
        return response_ok(
            received_at=received_at,
            server=self.name,
            node=self.destination_hexhash,
            **result,
        )

    def _invite_id_evidence(
        self, group_id: str, *, aliases: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """What an id-keyed invite token named when it was minted.

        The live group says so directly; a retired id is evidenced
        by its retired record; and when that record has been evicted
        from the capped retired cache, by the mint-time alias in the
        invite store.  Returns ``{"name", "creator", "created_at"}``
        or ``None`` when the id names nothing known.
        """
        group_id = group_id.lower()
        group = self.groups.get(group_id)
        if group is not None:
            return {
                "name": group.get("name"),
                "creator": group.get("creator"),
                "created_at": group.get("created_at"),
            }
        retired = self.groups.get_retired(group_id)
        if retired is not None:
            return {
                "name": retired.get("name"),
                "creator": retired.get("creator"),
                "created_at": retired.get("created_at"),
            }
        alias = None
        if isinstance(aliases, dict):
            alias = aliases.get(group_id)
        if not isinstance(alias, dict):
            return None
        return {
            "name": alias.get("name"),
            "creator": alias.get("creator"),
            "created_at": alias.get("created_at"),
        }

    def _invite_group_for_id(
        self, group_id: str, *, aliases: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """The live group an id-keyed invite token names, or ``None``.

        A secret group's token carries its opaque id, not its name.
        The id names the live group directly, or — when a roster
        change or rename retired it — its successor: a rename
        successor carries the id in its rename lineage, and a
        roster-rotation successor keeps the retired record's name,
        creator and birth time.  A group that merely reused the
        name matches none of those, so an old link can never admit
        its holder to an unrelated group.
        """
        group_id = group_id.lower()
        group = self.groups.get(group_id)
        if group is not None:
            return group
        evidence = self._invite_id_evidence(group_id, aliases=aliases)
        if evidence is None:
            return None
        name = evidence.get("name")
        creator = evidence.get("creator")
        created_at = evidence.get("created_at")
        if not isinstance(name, str) or not name:
            return None
        for candidate in self.groups.list_groups():
            if group_id in [
                str(entry).lower()
                for entry in (candidate.get("renamed_from") or [])
            ]:
                return candidate
            if (
                candidate.get("name") == name
                and candidate.get("creator") == creator
                and candidate.get("created_at") == created_at
            ):
                return candidate
        return None

    def _resolve_invite_group_id(
        self, group_id: str, *, aliases: Optional[Dict[str, Any]] = None
    ) -> Optional[str]:
        """The name an id-keyed invite token was minted for.

        This is the mint-time name the invite store is keyed by —
        not the group's current name, which a rename may have
        changed — so the mode/generation check reads the right
        record.  The live group itself is resolved separately
        (see :meth:`_invite_group_for_id`).
        """
        evidence = self._invite_id_evidence(group_id, aliases=aliases)
        name = evidence.get("name") if evidence is not None else None
        return name if isinstance(name, str) and name else None

    def _process_join_request(
        self,
        link_text: Any,
        caller_hash: str,
        received_at: float,
    ) -> Dict[str, Any]:
        """Decide a join request; shared by the live and relayed paths.

        Returns ``{"status": ..., "group": ...}`` where status is
        ``added`` (open group), ``pending`` (closed group, request
        recorded), or ``already_member``.  Raises
        :class:`InviteError` for any token or group problem.  The
        decision is idempotent: a retried or relayed duplicate of a
        request that already landed answers ``already_member`` (open)
        or re-records the pending request (closed).
        """
        if not caller_hash:
            raise InviteError("join request needs a sender identity")
        if self.identity is None:
            raise InviteError("node has no identity")
        invites = load_invites(self.config.invites_path)
        aliases = invites.get("aliases")
        if not isinstance(aliases, dict):
            aliases = None
        invite = verify_invite_link(
            link_text,
            identity=self.identity,
            invites=invites,
            resolve_group_id=lambda gid: self._resolve_invite_group_id(
                gid, aliases=aliases
            ),
        )
        own_hash = self.destination_hexhash
        # An id token names its group by opaque id: resolve the
        # live group (or its verified successor) directly, never
        # by bare name — a name a later group reused must not
        # catch the link.  A name token resolves by name instead:
        # the id derives from the roster, so the first join
        # already retires the id it was minted for — resolve the
        # name to the current roster on every join.
        if invite.get("group_id") is not None:
            group = self._invite_group_for_id(
                invite["group_id"], aliases=aliases
            )
            if group is None:
                raise InviteError("invite is not valid for this group")
            if group["name"] != (invite.get("group") or ""):
                # A rename invalidates outstanding invites, exactly
                # like a name token — and the comparison is exact,
                # not casefolded: GroupStore.rename treats a
                # case-only change (Crew -> crew) as a real rename
                # that rotates the id, so the old token must die
                # there too. Revoking under the new name bumps only
                # the new name's record, so the check has to happen
                # here, on the resolved group, or the old token
                # would keep joining the renamed group.
                raise InviteError("invite is not valid for this group")
        else:
            try:
                group = self.groups.find(invite["group"])
            except ValueError as exc:
                raise InviteError("invite is not valid for this group") from exc
        if (
            group is None
            or not group.get("local")
            or group.get("creator") != own_hash
        ):
            raise InviteError("invite is not valid for this group")
        if caller_hash in group["members"]:
            return {
                "status": "already_member",
                "group": _invite_group_summary(group),
            }
        if invite["mode"] == "open":
            members = list(group["members"]) + [caller_hash]
            try:
                new_group = self.groups.update_members(
                    group["id"],
                    members,
                    created_by=own_hash,
                    identity=self.identity,
                )
            except ValueError as exc:
                raise InviteError(str(exc)) from exc
            self._welcome_joiner(new_group, caller_hash)
            return {"status": "added", "group": _invite_group_summary(new_group)}
        record_join_request(
            self.config.join_requests_path,
            group["name"],
            caller_hash,
            now=received_at,
        )
        return {"status": "pending", "group": _invite_group_summary(group)}

    def _welcome_joiner(self, group: Dict[str, Any], peer_hash: str) -> None:
        """Announce a new member to the group, off the request thread.

        The welcome is a group message to the new roster: it pins
        the roster for the joiner (who has never seen the group) and
        tells the existing members someone joined.  It runs on a
        daemon thread because the fan-out can take a while and the
        join request is answered from a link-request handler; a
        queued leg (joiner offline) still delivers on retry.
        """
        peer = self.registry.get(peer_hash)
        name = peer.display_name if peer is not None else peer_hash[:8]

        def _send() -> None:
            try:
                self.send_group_message(
                    group,
                    f"{name} joined {group['name']} via an invite link.",
                    timeout=20.0,
                )
            except Exception:  # pragma: no cover - delivery is best-effort
                log.warning(
                    "Could not send join welcome to %s", group["id"][:8],
                    exc_info=True,
                )

        thread = threading.Thread(
            target=_send, daemon=True, name="tau-join-welcome"
        )
        thread.start()

    def announce_roster_change(
        self,
        group: Dict[str, Any],
        *,
        added: Sequence[str] = (),
        removed: Sequence[str] = (),
        timeout: float = 5.0,
        discover_timeout: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Announce a roster change to the group's new roster.

        The creator rotates the group id on a roster change (#697),
        but the remaining members only learn the successor from the
        next message sent to it — until then a removed member can
        keep posting to the old id and have those messages accepted,
        because every member still holds the old roster.  This
        announcement is a group message to the new roster, the same
        vehicle as the join welcome: receiving it pins the successor
        and retires the predecessor on every remaining member at
        once (the successor names the predecessor in its lineage,
        see :meth:`tau.groups.GroupStore._apply_roster_change`).

        *added* / *removed* are display names.  Returns the
        per-member send results (each ``{"delivered": True}``,
        ``{"queued": True}``, or an ``{"ok": False, "error": ...}``
        failure), unwrapped from :meth:`send_group_message`'s
        summary dict.  The announcement is best-effort: the roster
        change already happened, so a send failure is logged and an
        empty result returned instead of failing the command — and
        members learn the new roster from the next message instead.
        *timeout* is the per-leg budget and is short on purpose:
        an unreachable member gets a queued leg that delivers on
        retry, so a roster command never waits out a full discovery
        window per offline member.  *discover_timeout* caps the
        per-leg peer lookup the same way.
        """
        added = [name for name in added if name]
        removed = [name for name in removed if name]
        if not added and not removed:
            return []
        sentences = []
        if added:
            sentences.append(f"{', '.join(added)} joined {group['name']}.")
        if removed:
            verb = "was" if len(removed) == 1 else "were"
            sentences.append(
                f"{', '.join(removed)} {verb} removed from {group['name']}."
            )
        try:
            summary = self.send_group_message(
                group,
                " ".join(sentences),
                timeout=timeout,
                discover_timeout=discover_timeout,
            )
        except Exception:  # pragma: no cover - delivery is best-effort
            # Log nothing from the group record: the record carries
            # the opaque id, and CodeQL treats any field of it as
            # sensitive — logging the name did not clear the alert
            # either (see #699, whose name-logging alerts are still
            # open on main). A static message is the only safe log.
            log.warning(
                "Could not announce roster change to a group",
                exc_info=True,
            )
            return []
        if isinstance(summary, dict):
            return list(summary.get("results") or [])
        return list(summary or [])

    def list_join_requests(
        self, group_name: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Pending join requests, optionally for one group (by name)."""
        return [
            entry.to_dict()
            for entry in list_join_requests(
                self.config.join_requests_path, group_name=group_name
            )
        ]

    def approve_join_request(
        self, group_name: str, peer_hash: str
    ) -> Dict[str, Any]:
        """Admit a pending join request: roster change + welcome.

        The successor group (new id, same name) is created and a
        welcome group message pins the roster for the new member.
        Raises :class:`ValueError` when there is no pending request,
        the group is unknown, this node did not create it, or the
        peer is banned from the group.
        """
        group = self.groups.find(group_name)
        if group is None:
            raise ValueError(f"unknown group: {group_name!r}")
        own_hash = self.destination_hexhash
        if not group.get("local") or group.get("creator") != own_hash:
            raise ValueError("only the creator can approve join requests")
        # The pending check reads without consuming: the ban refusal
        # below must leave the request pending, so the creator can
        # deny it, or unban the peer and approve them afterwards.
        pending = [
            entry
            for entry in self.list_join_requests(group["name"])
            if entry["peer"] == peer_hash
        ]
        if not pending:
            raise ValueError("no pending join request from that peer")
        if peer_hash in group["members"]:
            # The peer was added some other way: the request is now
            # redundant, so clear it instead of leaving it pending.
            resolve_join_request(
                self.config.join_requests_path, group["name"], peer_hash
            )
            # The roster can change under this call — a removal in
            # another tab or process landing between the membership
            # check above and the resolve — so re-read it before
            # reporting already_member: the request stays resolved
            # (as after a deny) but the call must not claim a peer
            # the successor roster no longer contains is a member.
            # find() raises when the group itself is gone.
            current = self.groups.find(group["name"])
            if peer_hash not in current["members"]:
                raise ValueError(
                    f"roster changed while approving: {peer_hash[:8]} is "
                    f"no longer a member of {group['name']!r}"
                )
            return {"status": "already_member", "group": _invite_group_summary(group)}
        if peer_hash in (group.get("banned") or []):
            raise ValueError(
                f"cannot approve {peer_hash[:8]} into {group['name']!r}:"
                " that peer is banned from the group"
            )
        if not resolve_join_request(
            self.config.join_requests_path, group["name"], peer_hash
        ):
            raise ValueError("no pending join request from that peer")
        members = list(group["members"]) + [peer_hash]
        new_group = self.groups.update_members(
            group["id"], members, created_by=own_hash, identity=self.identity
        )
        peer = self.registry.get(peer_hash)
        name = peer.display_name if peer is not None else peer_hash[:8]
        self.send_group_message(
            new_group,
            f"{name} joined {group['name']} via an invite link.",
            timeout=20.0,
        )
        return {"status": "added", "group": _invite_group_summary(new_group)}

    def deny_join_request(self, group_name: str, peer_hash: str) -> Dict[str, Any]:
        """Refuse a pending join request without changing the roster.

        Raises :class:`ValueError` when there is no pending request
        or this node did not create the group.
        """
        group = self.groups.find(group_name)
        if group is None:
            raise ValueError(f"unknown group: {group_name!r}")
        own_hash = self.destination_hexhash
        if not group.get("local") or group.get("creator") != own_hash:
            raise ValueError("only the creator can deny join requests")
        if not resolve_join_request(
            self.config.join_requests_path, group["name"], peer_hash
        ):
            raise ValueError("no pending join request from that peer")
        return {"status": "denied", "group": _invite_group_summary(group)}

    def _has_retired_group_poll(
        self,
        group_id: str,
        sender: str,
        target: Dict[str, Any],
    ) -> bool:
        """True when a genuine poll by *sender* is on record for *group_id*.

        A retired-group close names its poll by the logical identity
        reactions and retracts use — the poll author's destination
        hash and the shared send time — so the check is the same scan
        the scheduled-close sweep makes (see
        :func:`tau.group_poll_closes._find_poll`): a stored group
        poll in this group's history whose identity is the close's
        target.  A close for a poll this node has never seen is not
        accepted on the strength of the target alone: a removed
        member could mint distinct targets forever and flood the
        capped received history with closes for polls that never
        existed.  A history that cannot be read fails closed — the
        close is deferred, not accepted.

        The history scan is not the whole check: a poll this node
        received can be evicted from the capped inbox before its
        close arrives, so a durable identity recorded when the poll
        landed (see :meth:`_record_group_poll_identity`) validates
        the close as well — a marker that outlives the record it
        names, like a retraction marker.
        """
        inbox = getattr(self, "inbox", None)
        if inbox is None:
            return False
        try:
            history = inbox.list_messages(
                limit=None, group=group_id, direction=None
            )
        except (OSError, ValueError):
            return False
        identity = (sender.lower(), float(target["sent_at"]))
        for record in history:
            if record.get("group") != group_id:
                continue
            if not is_group_poll(record):
                continue
            if poll_identity(record, self.destination_hexhash) != identity:
                continue
            return True
        mailbox = getattr(self, "mailbox", None)
        if mailbox is None:
            return False
        has_identity = getattr(mailbox, "has_group_poll_identity", None)
        if has_identity is None:
            return False
        try:
            return bool(
                has_identity(sender, group_id, target["sent_at"])
            )
        except (OSError, ValueError, TypeError):
            return False

    def _retired_group_poll_unvote_state(
        self,
        group_id: str,
        sender: str,
        poll_target: Dict[str, Any],
        unvote_op: Optional[str] = None,
    ) -> Tuple[bool, Optional[Tuple[float, int]], bool]:
        """This sender's standing withdrawal for a retired-group poll.

        Returns ``(withdrawn, latest_vote, op_seen)``: whether the
        sender's latest word for this poll in this group's history
        is already a withdrawal, the (send time, sequence) of their
        latest vote for it (or ``None`` when they have none on
        record), and whether a stored withdrawal from this sender
        for this poll carries the same operation id as the incoming
        one.  The same scan :meth:`_has_retired_group_poll` makes
        for the poll itself, but for the sender's votes and
        withdrawals: the tally's latest-word-wins rule (see
        :func:`tau.group_polls._poll_tally`) is what decides whether
        a new withdrawal changes anything — a withdrawal after an
        intervening vote is a new withdrawal, not a repeat.  The
        send time is the shared leg time, as the tally reads it: a
        received record's ``sent_at``, a sent record's
        ``leg_sent_at``.  The vote key keeps the sequence because
        the tally orders by (send time, sequence): a vote at the
        same send time but a later sequence is still standing, and
        the durable marker check needs the same tie-breaker.  A
        history that cannot be read fails closed toward "not
        withdrawn": the durable marker still catches the repeat.
        ``op_seen`` is independent of that order: the operation id
        names one withdrawal attempt across copies with different
        wire ids, so a stored copy of the same attempt says
        duplicate even when an equal-time revote outranks it in
        (send time, sequence) order — while a genuinely new
        withdrawal mints a fresh id and never matches.
        """
        inbox = getattr(self, "inbox", None)
        if inbox is None:
            return False, None, False
        try:
            target = clean_group_poll_target(poll_target)
        except ProtocolError:
            return False, None, False
        try:
            history = inbox.list_messages(
                limit=None, group=group_id, direction=None
            )
        except (OSError, ValueError):
            return False, None, False
        sender = (sender or "").lower()
        identity = (target["author"], target["sent_at"])
        latest_vote: Optional[Tuple[float, int]] = None
        latest_unvote: Optional[Tuple[float, int]] = None
        op_seen = False
        for record in history:
            if record.get("group") != group_id:
                continue
            if str(record.get("destination") or "").lower() != sender:
                continue
            sent_at = record.get("leg_sent_at", record.get("sent_at"))
            if isinstance(sent_at, bool) or not isinstance(
                sent_at, (int, float)
            ):
                continue
            key = (float(sent_at), int(record.get("seq") or 0))
            vote = record.get("poll_vote")
            if isinstance(vote, dict):
                vote_target = vote.get("target")
                if isinstance(vote_target, dict) and (
                    vote_target.get("author"),
                    vote_target.get("sent_at"),
                ) == identity:
                    if latest_vote is None or key > latest_vote:
                        latest_vote = key
                continue
            unvote = record.get("poll_unvote")
            if isinstance(unvote, dict) and (
                unvote.get("author"),
                unvote.get("sent_at"),
            ) == identity:
                if latest_unvote is None or key > latest_unvote:
                    latest_unvote = key
                if (
                    unvote_op is not None
                    and clean_group_poll_unvote_op(unvote.get("op"))
                    == unvote_op
                ):
                    op_seen = True
        withdrawn = latest_unvote is not None and (
            latest_vote is None or latest_unvote > latest_vote
        )
        return (withdrawn, latest_vote, op_seen)

    def _retired_group_poll_unvote_duplicate(
        self,
        sender_hash: str,
        group_id: str,
        poll_target: Dict[str, Any],
    ) -> bool:
        """True when this withdrawal was already stored for this poll.

        The history scan says so when the sender's latest word for
        the poll is already a withdrawal, or when a stored copy of
        the same withdrawal attempt carries the same operation id —
        the id names one attempt across copies with different wire
        ids, so a replayed copy is a duplicate even after an
        equal-time revote outranks the stored copy in (send time,
        sequence) order.  The durable marker says so when the
        stored copy itself was evicted from the capped history (see
        :meth:`tau.mailbox.Mailbox.
        has_retired_group_poll_unvote`), which checks the operation
        id the same way.  A withdrawal after an intervening vote
        is not a duplicate — the marker for the earlier withdrawal
        predates that vote, and a genuinely new withdrawal mints a
        fresh operation id.  A missing mailbox, a missing marker
        method, or a malformed target reads as not a duplicate.
        """
        unvote_op = None
        if isinstance(poll_target, dict):
            unvote_op = clean_group_poll_unvote_op(poll_target.get("op"))
        withdrawn, latest_vote, op_seen = (
            self._retired_group_poll_unvote_state(
                group_id, sender_hash, poll_target, unvote_op=unvote_op
            )
        )
        if op_seen:
            return True
        if withdrawn:
            return True
        mailbox = getattr(self, "mailbox", None)
        if mailbox is None:
            return False
        has_unvote = getattr(
            mailbox, "has_retired_group_poll_unvote", None
        )
        if has_unvote is None:
            return False
        try:
            return bool(
                has_unvote(
                    sender_hash,
                    group_id,
                    poll_target,
                    latest_vote_sent_at=(
                        latest_vote[0]
                        if latest_vote is not None
                        else None
                    ),
                    latest_vote_seq=(
                        latest_vote[1]
                        if latest_vote is not None
                        else None
                    ),
                )
            )
        except (OSError, ValueError, TypeError):
            return False

    def _stored_group_message_seq(
        self, message_id: Any, group_id: str
    ) -> Optional[int]:
        """The inbox sequence of a stored group copy, or ``None``.

        The marker for a retired-group poll withdrawal carries the
        stored copy's sequence (see
        :meth:`_record_retired_group_poll_unvote`):
        :meth:`tau.inbox.Inbox.append_group_message` builds its own
        entry, so the caller's record never carries it — look the
        stored copy up by its wire id.  A copy that landed on a
        retry keeps the first copy's sequence, which is the one the
        tally orders by.  ``None`` reads as sequence 0 at the
        marker, the earliest possible, so it never claims to
        outrank a standing vote.
        """
        if not isinstance(message_id, str) or not message_id:
            return None
        inbox = getattr(self, "inbox", None)
        if inbox is None:
            return None
        try:
            stored = inbox.find(message_id, group=group_id)
        except (OSError, ValueError):
            return None
        if stored is None:
            return None
        seq = stored.get("seq")
        if isinstance(seq, bool) or not isinstance(seq, int):
            return None
        return seq if seq > 0 else None

    def _record_retired_group_poll_unvote(
        self,
        sender_hash: str,
        group_id: str,
        poll_target: Optional[Dict[str, Any]],
        unvote_sent_at: Optional[float],
        unvote_seq: Optional[int] = None,
    ) -> None:
        """Mark this sender's retired-group withdrawal as stored.

        Called after the copy lands in history — never before, so a
        failed or deferred append leaves no marker that could
        acknowledge a retry as a duplicate — with the leg send time
        of the stored copy, so a later withdrawal after an
        intervening vote records under its own later time (see
        :meth:`tau.mailbox.Mailbox.record_retired_group_poll_unvote`).
        ``unvote_seq`` is the stored copy's inbox sequence: the
        tally orders by (send time, sequence), so the marker must
        carry the same tie-breaker — a vote at the same send time
        but a later sequence is still standing, and an equal-time
        marker must not suppress the withdrawal that follows it.
        When the target carries the withdrawal attempt's operation
        id it rides in the marker too, so a replayed copy of that
        attempt matches even after an equal-time revote.
        Best-effort, like :meth:`_record_group_poll_identity`: the
        copy is already stored, so a mailbox failure is logged,
        never breaks the delivery.
        """
        if poll_target is None:
            return
        mailbox = getattr(self, "mailbox", None)
        if mailbox is None:
            return
        record_unvote = getattr(
            mailbox, "record_retired_group_poll_unvote", None
        )
        if record_unvote is None:
            return
        try:
            record_unvote(
                sender_hash,
                group_id,
                poll_target,
                unvote_sent_at,
                unvote_seq,
            )
        except (OSError, ValueError, TypeError):
            log.warning(
                "Could not record retired-group poll unvote",
                exc_info=True,
            )

    def _record_group_poll_identity(
        self, record: Dict[str, Any], author_hash: str
    ) -> None:
        """Remember a received group poll past inbox eviction.

        Called after a poll record lands in history, so a close
        arriving after retention evicted the record still validates
        (see :meth:`_has_retired_group_poll`).  Best-effort: the
        poll itself is already stored, so a mailbox failure is
        logged, never breaks the delivery.
        """
        if not is_group_poll(record):
            return
        mailbox = getattr(self, "mailbox", None)
        if mailbox is None:
            return
        record_identity = getattr(
            mailbox, "record_group_poll_identity", None
        )
        if record_identity is None:
            return
        try:
            record_identity(
                author_hash, record.get("group"), record.get("sent_at")
            )
        except (OSError, ValueError, TypeError):
            log.warning(
                "Could not record group poll identity", exc_info=True
            )

    def _matching_retired_group(
        self,
        sender_hash: str,
        group: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """The retained retired record matching the carried group.

        The carried roster must be the exact roster this node retired
        (creator, name and members all match the retained record),
        and both the sender and this node must be on it.  A group
        this node left, or a retired id whose record was evicted from
        the capped retained cache, stays refused.  The id derivation
        (or the attestation, for a secret group) already bound the
        carried roster to the id before this runs — see
        :meth:`_accept_group_message` — so this pins the carried
        roster to the exact roster this node retired.  Returns the
        retained record (a fresh dict), or ``None``.
        """
        group_id = group.get("id") or ""
        if self.groups.is_left(group_id):
            return None
        retired = self.groups.get_retired(group_id)
        if retired is None:
            return None
        if (retired.get("creator") or "").lower() != (
            group.get("creator") or ""
        ).lower():
            return None
        if sanitize_group_name(retired.get("name")) != sanitize_group_name(
            group.get("name")
        ):
            return None
        members = [str(m).lower() for m in (group.get("members") or [])]
        retained = [str(m).lower() for m in (retired.get("members") or [])]
        if sorted(members) != sorted(retained):
            return None
        own_hash = (self.destination_hexhash or "").lower()
        sender = (sender_hash or "").lower()
        if sender not in members or own_hash not in members:
            return None
        return retired

    def _accept_retired_group_poll(
        self,
        sender_hash: str,
        group: Dict[str, Any],
        poll_options: Any,
        held_stored_at: Optional[float],
        held_by: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        """Accept a genuinely in-flight poll for a retained retired group.

        A poll posted while the group was live can arrive after a
        rename or roster change retired its id — on the relayed path,
        from a holder the author's sweep deposited it with before the
        retirement.  Refusing it loses the poll, and a close deferred
        for it (see :meth:`_accept_retired_group_poll_close`) can then
        never resolve.  But a poll carries visible text, so accepting
        one under a retired id must not re-open the smuggled-post hole
        #851 closed: the poll must prove it was posted while the group
        was live, and the proof cannot be its own ``sent_at`` — the
        author controls that clock and can backdate it past the
        retirement.

        The proof is the relay's deposit time against this node's
        retirement time — the two clocks the author controls neither
        of.  ``held_stored_at`` is when the holder that served this
        envelope stored it, on the holder's clock (see
        :meth:`_handle_mail_fetch`); the retained retired record
        carries ``retired_at``, stamped on this node's clock when the
        group was retired (see :meth:`tau.groups.GroupStore._retire`).
        A poll whose envelope was stored before the retirement was
        in flight while the group was live; one stored after it was
        posted under a dead id.  The holder must also not be the
        poll's author: an author serving its own envelope could forge
        the deposit time — and because the deposit time travels
        outside the sealed blob, any holder can report any value,
        while mail is collected from every peer in the registry, so
        the author could equally serve it through a second identity
        it controls.  The holder must therefore be on the retained
        retired roster: roster membership is creator-admitted, so a
        Sybil cannot join it, and only a real (former) member can
        vouch for the deposit time.  Collusion with another member
        is a different, higher bar than a free second identity, and
        matches the trust the roster already carries.  The local-held
        path passes this naturally: the holder is this node, and
        :meth:`_matching_retired_group` already requires this node
        to be on the roster.  A poll with no proof — the live path
        carries none, an old holder sends none, a record retired
        before ``retired_at`` existed has none — stays refused, and
        an ordinary message (no poll options) never takes this path
        at all, so a removed member still cannot post into a retired
        group.  The sender must be on the retired roster with this
        node, and the carried roster must be the retained one (see
        :meth:`_matching_retired_group`).

        Returns the retained retired record for the poll to be stored
        under, without restoring the group (a later ordinary message
        for the retired id is still refused).  The poll is stored
        whole — it is a genuine poll, so its text renders and its
        identity is recorded for its close (see
        :meth:`_record_group_poll_identity`).

        The comparison is strict: a deposit time at or after the
        retirement stamp is refused, even though the two stamps come
        from different clocks and a holder whose clock runs ahead can
        report a genuinely pre-retirement deposit as just past the
        stamp.  That genuine poll is lost — the ordering is
        undecidable from the evidence available, and the alternatives
        are worse: deferring it could never resolve (neither stamp
        changes on retry, so a deferred poll would sit until the
        holder expires the only copy while its close stays
        deferred), and accepting inside a tolerance band would admit
        a poll an honest roster holder stored after the retirement
        with clocks in sync, re-opening the smuggled-post hole the
        roster-member gate was added to close.  Fail closed: the
        strict rule is the terminal position, and the forward-skew
        loss is accepted because it needs the holder's clock to run
        ahead by more than the gap between the deposit and the
        retirement, with NTP discipline at seconds.

        Residual assumption, stated plainly: the two clocks are
        different clocks, so a holder whose clock lags this node's by
        more than the gap between the retirement and a deposit made
        just after it could admit a poll deposited just after the
        retirement.  The author cannot create that skew — only
        exploit skew that already exists, within the minutes after
        the retirement — where a backdated ``sent_at`` needs no skew
        at all and works forever.  Clock discipline (NTP) is what
        bounds the window in practice.
        """
        try:
            clean_poll_options(poll_options)
        except PostError:
            return None
        retired = self._matching_retired_group(sender_hash, group)
        if retired is None:
            return None
        if not isinstance(held_by, str) or not held_by:
            return None
        if held_by.lower() == (sender_hash or "").lower():
            return None
        # The deposit time travels outside the sealed blob, so any
        # holder can report any value — and mail is collected from
        # every peer in the registry, so a removed member can mint a
        # second identity, serve its own post-retirement poll, and
        # backdate the stamp.  Only a holder on the retained roster
        # can vouch for it: roster membership is creator-admitted,
        # so a Sybil cannot join it.
        retained_members = [
            str(member).lower() for member in (retired.get("members") or [])
        ]
        if held_by.lower() not in retained_members:
            return None
        if (
            not isinstance(held_stored_at, (int, float))
            or isinstance(held_stored_at, bool)
            or not math.isfinite(held_stored_at)
        ):
            return None
        retired_at = retired.get("retired_at")
        if (
            not isinstance(retired_at, (int, float))
            or isinstance(retired_at, bool)
            or not math.isfinite(retired_at)
        ):
            return None
        if float(held_stored_at) >= float(retired_at):
            # Fail closed: a deposit time at or after the retirement
            # stamp is refused outright (see the docstring).  This
            # covers this node's own held copies too — both stamps
            # are on this node's clock there, so a later stamp is
            # certainly a later deposit.
            return None
        return retired

    def _accept_retired_group_poll_close(
        self,
        sender_hash: str,
        group: Dict[str, Any],
        poll_close: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Accept a scheduled poll close for a retained retired group.

        A rename or roster change retires the poll's group id, so a
        close the author's sweep sends under it is refused by members
        that already processed the successor — their ``groups.record``
        will not re-pin the retired id, and the sender then drops the
        schedule as terminal, leaving those members' polls open.  A
        close is narrow enough to take on its own: it carries no post,
        pin or vote, only the poll it closes, and the tally takes only
        the poll author's close — so this path validates the sender
        and the original roster against the retained retired record
        and returns that record for the close to be stored under,
        without restoring the group (a later ordinary message for the
        retired id is still refused) and without accepting anything
        but a close.  The sender must be the poll's author and on the
        retired roster with this node, and the carried roster must be
        the retained one: the id derivation (or the attestation, for a
        secret group) already bound the carried roster to the id
        before this runs, and the record comparison pins it to the
        exact roster this node retired.  A group this node left, or a
        retired id whose record was evicted from the capped retained
        cache, stays refused.

        The close must also name a genuine poll: a stored group poll
        in this group's history by this sender with the target's
        send time (see :meth:`_has_retired_group_poll`).  The
        target alone proves nothing — a member removed from the
        successor can mint distinct targets forever, and every
        accepted close consumes a slot in the capped received
        history.  When no such poll is on record yet the close is
        deferred, not discarded: the returned record carries
        ``retired_poll_close_deferred`` instead of
        ``retired_poll_close``, and the handlers answer transiently
        (see :meth:`_handle_group_message` /
        :meth:`_deliver_collected`), so the sender retries once the
        poll arrives — a close can outrun its poll — and nothing is
        stored meanwhile.
        """
        try:
            target = clean_group_poll_target(poll_close)
        except ProtocolError:
            return None
        sender = (sender_hash or "").lower()
        if target["author"] != sender:
            return None
        group_id = group.get("id") or ""
        retired = self._matching_retired_group(sender_hash, group)
        if retired is None:
            return None
        if not self._has_retired_group_poll(group_id, sender, target):
            # No genuine poll by this sender on record yet: the close
            # may have outrun its poll, so defer it instead of
            # discarding it — but store nothing, so a fabricated
            # close cannot flood the capped received history.  The
            # deferred marker tells both receipt paths to answer
            # transiently, so the sender retries once the poll
            # arrives (see _handle_group_message / _deliver_collected).
            retired["retired_poll_close_deferred"] = True
            return retired
        # Transient marker on the returned copy (get_retired hands out
        # a fresh dict, so this never persists): the handlers rewrite
        # a close accepted this way to the canonical close, so a
        # removed member cannot smuggle a post in under the retired
        # id — see _handle_group_message / _deliver_collected.
        retired["retired_poll_close"] = True
        return retired

    def _accept_retired_group_poll_unvote(
        self,
        sender_hash: str,
        group: Dict[str, Any],
        poll_unvote: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Accept a queued vote withdrawal for a retained retired group.

        A rename or roster change retires the poll's group id, so an
        unvote the author's sweep sends under it — a leg queued
        before the retirement — is refused by members that already
        processed the successor: their ``groups.record`` will not
        re-pin the retired id, and the sender then drops the leg as
        terminal, leaving the member's vote standing.  An unvote is
        narrow enough to take on its own, like a close (see
        :meth:`_accept_retired_group_poll_close`): it carries no post,
        pin or vote, only the poll it withdraws from, and the tally
        takes only the voter's own withdrawal — so this path validates
        the sender and the original roster against the retained
        retired record and returns that record for the unvote to be
        stored under, without restoring the group (a later ordinary
        message for the retired id is still refused) and without
        accepting anything but an unvote.  Unlike a close, the sender
        need not be the poll's author — any roster member may
        withdraw their own vote — but the sender must be on the
        retired roster with this node, and the carried roster must be
        the retained one: the id derivation (or the attestation, for
        a secret group) already bound the carried roster to the id
        before this runs, and the record comparison pins it to the
        exact roster this node retired.  A group this node left, or a
        retired id whose record was evicted from the capped retained
        cache, stays refused.

        The unvote must also name a genuine poll: a stored group poll
        in this group's history by the target's author with the
        target's send time (see :meth:`_has_retired_group_poll`).
        The target alone proves nothing — a member removed from the
        successor can mint distinct targets forever, and every
        accepted unvote consumes a slot in the capped received
        history.  When no such poll is on record yet the unvote is
        deferred, not discarded: the returned record carries
        ``retired_poll_unvote_deferred`` instead of
        ``retired_poll_unvote``, and the handlers answer transiently
        (see :meth:`_handle_group_message` /
        :meth:`_deliver_collected`), so the sender retries once the
        poll arrives — an unvote can outrun its poll — and nothing is
        stored meanwhile.  A repeat copy of the same withdrawal is
        acknowledged without storing it: a durable marker (see
        :meth:`tau.mailbox.Mailbox.record_retired_group_poll_unvote`)
        plus a history scan for the same sender and target keep each
        distinct copy from occupying another slot in the capped
        received history — the returned record then carries
        ``retired_poll_unvote_duplicate`` instead.  The marker is
        recorded by the receipt paths only after the copy lands, so
        a failed append leaves no marker behind; and it is keyed by
        the stored copy's send time and inbox sequence, plus the
        withdrawal attempt's operation id when the sender minted
        one, so a later withdrawal after an intervening vote is a
        new withdrawal, not a repeat — and a vote at the same send
        time but a later sequence is still standing, so the marker
        never covers the withdrawal that follows that vote — while
        a replayed copy of the same attempt matches its marker by
        operation id even after such a revote.
        """
        try:
            target = clean_group_poll_unvote(poll_unvote)
        except ProtocolError:
            return None
        group_id = group.get("id") or ""
        retired = self._matching_retired_group(sender_hash, group)
        if retired is None:
            return None
        if not self._has_retired_group_poll(
            group_id, target["author"], target
        ):
            # No genuine poll by the target's author on record yet:
            # the unvote may have outrun its poll, so defer it
            # instead of discarding it — but store nothing, so a
            # fabricated unvote cannot flood the capped received
            # history.  The deferred marker tells both receipt paths
            # to answer transiently, so the sender retries once the
            # poll arrives (see _handle_group_message /
            # _deliver_collected).
            retired["retired_poll_unvote_deferred"] = True
            return retired
        # A repeat copy of the same withdrawal — a fresh wire id for a
        # withdrawal this node already stored — must not append
        # another record: each copy would occupy a slot in the capped
        # received history and eventually evict unrelated messages.
        # The durable marker survives inbox eviction; the history
        # scan covers a copy that landed while the marker was still
        # being recorded.  A different member's withdrawal, a
        # withdrawal from another poll, or a withdrawal after an
        # intervening vote never matches either check.  The marker
        # itself is recorded by the receipt paths only after the copy
        # lands (see _handle_group_message / _deliver_collected), so
        # a failed append leaves no marker behind to acknowledge a
        # retry as a duplicate.
        if self._retired_group_poll_unvote_duplicate(
            sender_hash, group_id, poll_unvote
        ):
            retired["retired_poll_unvote_duplicate"] = True
            return retired
        # Transient marker on the returned copy (get_retired hands out
        # a fresh dict, so this never persists): the handlers rewrite
        # an unvote accepted this way to the canonical unvote, so a
        # removed member cannot smuggle a post in under the retired
        # id — see _handle_group_message / _deliver_collected.
        # The cleaned target rides along so the handlers can record
        # the marker after the append without re-deriving it.
        retired["retired_poll_unvote"] = True
        retired["retired_poll_unvote_target"] = target
        return retired

    def _accept_group_message(
        self,
        sender_hash: str,
        group: Dict[str, Any],
        *,
        sent_at: Optional[float] = None,
        topic_sent_at: Optional[float] = None,
        announcements_sent_at: Optional[float] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        poll_options: Optional[Any] = None,
        held_stored_at: Optional[float] = None,
        held_by: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Validate a group message's roster; pin the group on first sight.

        Returns the pinned group record, or ``None`` when the message
        must be rejected: the sender is not on the roster, this node is
        not on the roster, the id does not derive from the creator,
        name and roster — or, for a secret group, does not carry a
        creator-signed roster attestation binding them — or the roster
        disagrees with the one already pinned for the group id (a
        changed roster means a new group).
        The sender is authenticated by the link identity (direct) or by
        the sealed envelope's signature (relayed), never by the payload;
        the id derivation (or the attestation, for a secret group) is
        what binds the roster to the id, so a member cannot fork an id
        onto a recipient that has not seen it.  A secret leg's
        attestation is verified here, not only in
        :func:`tau.protocol.parse_group_message`, because a relayed leg
        arrives as a sealed envelope and never passes through the
        parser — and the pinned attestation is what later legs are
        judged against.
        The sender is also passed through, so a successor roster only
        replaces a learned group when the creator themself sent it —
        the creator field is only a claim, and any member could
        otherwise forge a successor and hijack sends by group name.
        ``sent_at`` is the message's send time on the sender's clock;
        it is what tells a queued creator message carrying an outdated
        roster (sent before the successor was learned) from an
        intentional creator restore (sent after), so the stale copy
        pins alongside instead of replacing the successor.
        ``poll_close`` is the message's poll-close target, when it
        carries one: a close for a retained retired group is accepted
        on its own narrow path (see
        :meth:`_accept_retired_group_poll_close`) instead of being
        refused with the retired id — except a close naming no poll
        on record yet, which is deferred instead of stored: the
        returned record then carries ``retired_poll_close_deferred``
        and the handlers answer transiently, so the sender retries
        once the poll arrives.
        ``poll_unvote`` is the message's poll-unvote target, when it
        carries one: an unvote for a retained retired group is
        accepted on its own narrow path (see
        :meth:`_accept_retired_group_poll_unvote`) instead of being
        refused with the retired id — except an unvote naming no poll
        on record yet, which is deferred instead of stored, like a
        close: the returned record then carries
        ``retired_poll_unvote_deferred`` and the handlers answer
        transiently, so the sender retries once the poll arrives.
        ``poll_options`` is the message's poll options, when it
        carries any, with ``held_stored_at`` / ``held_by`` the relay
        proof for them: when the ordinary pin refuses the message
        because its group id is retired, a poll is accepted on its
        own narrow path (see :meth:`_accept_retired_group_poll`)
        only when a relay on the retired roster stored its envelope
        before this node retired the group — the comparison is
        strict, a deposit time at or after the retirement stamp is
        refused (see :meth:`_accept_retired_group_poll`).
        The live path carries no proof, so a live poll leg under a
        retired id is still refused; the poll lands instead through a
        holder copy the author's sweep deposited while the group was
        live.
        """
        members = group.get("members") or []
        own_hash = self.destination_hexhash
        if sender_hash not in members or own_hash not in members:
            return None
        creator = group.get("creator") or ""
        group_name = sanitize_group_name(group.get("name"))
        raw_attestation = group.get("roster_attestation")
        attestation = None
        if raw_attestation is not None:
            attestation = verify_roster_attestation(raw_attestation)
            if attestation is None or not roster_attestation_matches(
                attestation,
                group_id=group["id"],
                name=group_name,
                creator=creator,
                members=members,
            ):
                return None
        else:
            try:
                if derive_group_id(creator, group_name, members) != group["id"]:
                    return None
            except (ProtocolError, ValueError):
                return None
        pinned = self.groups.record(
            group["id"],
            group_name,
            members,
            creator=creator,
            sender=sender_hash or "",
            sent_at=sent_at,
            topic=group.get("topic"),
            topic_sent_at=topic_sent_at,
            announcements_only=group.get("announcements_only"),
            announcements_sent_at=announcements_sent_at,
            renamed_from=group.get("renamed_from"),
            roster_attestation=attestation,
        )
        if pinned is not None:
            return pinned
        if poll_close is not None:
            # A close for a retired group id: the roster was retired
            # by a rename or roster change, so the ordinary pin
            # refuses it — but a poll close is narrow enough to take
            # on its own (see _accept_retired_group_poll_close).
            return self._accept_retired_group_poll_close(
                sender_hash, group, poll_close
            )
        if poll_unvote is not None:
            # An unvote for a retired group id: the roster was retired
            # by a rename or roster change, so the ordinary pin
            # refuses it — but a withdrawal is narrow enough to take
            # on its own (see _accept_retired_group_poll_unvote).
            return self._accept_retired_group_poll_unvote(
                sender_hash, group, poll_unvote
            )
        if poll_options is not None:
            # A poll for a retired group id: the roster was retired
            # by a rename or roster change, so the ordinary pin
            # refuses it — but a poll a relay stored before the
            # retirement was posted while the group was live, so it
            # takes its own narrow path (see
            # _accept_retired_group_poll).  Without the relay proof
            # this still refuses: the live path carries none.
            return self._accept_retired_group_poll(
                sender_hash,
                group,
                poll_options,
                held_stored_at,
                held_by,
            )
        return None

    def _handle_group_message(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            message = parse_group_message(data)
        except ProtocolError as exc:
            return response_error("invalid_message", str(exc))

        received_at = time.time()
        caller_hash = self._caller_label(remote_identity)
        if remote_identity is not None:
            caller_hash = tau_destination_hash(remote_identity).hex()
        if self.blocklist.is_blocked(caller_hash):
            # The block check runs before the allow-list: blocking an
            # allow-listed peer wins.  The drop is silent — the sender
            # gets a generic delivery failure, never a signal that they
            # are blocked, so blocking leaves no error oracle.  The
            # message is never stored, never marked seen, and never
            # passed to on_message; the group is not pinned either.
            log.info(
                "Group message from %s denied by the block-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "unavailable", "message could not be delivered"
            )
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "Group message from %s denied by the DM allow-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        caller_name = "unknown"
        if caller_hash:
            peer = self.registry.get(caller_hash)
            caller_name = peer.display_name if peer is not None else caller_hash[:8]

        # A delayed group request past the sender's deadline is dropped
        # before the roster is pinned: an expired request must not add an
        # unseen group or replace a saved roster, and it is never shown.
        # The duplicate flag is NOT reported here: consulting the seen
        # store before membership is established would let any
        # allow-listed caller probe whether this node has seen an
        # arbitrary id — including ids from groups they do not belong
        # to, or direct messages — by sending a well-formed expired
        # payload carrying it.  An expired retry of a message the
        # receiver already saw therefore reports as undelivered on the
        # sender's side; the deadline has passed, so no retry can
        # succeed and the sender drops the leg (see _deliver_entry).
        message_id = message.get("id")
        expires_at = message.get("expires_at")
        if expires_at is not None and expires_at <= received_at:
            log.info(
                "Dropping expired group message %s from %s",
                message_id,
                caller_hash,
            )
            return response_ok(
                echo=message["text"],
                received_at=received_at,
                server=self.name,
                node=self.destination_hexhash,
                group=message["group"],
                duplicate=False,
                expired=True,
            )

        group = self._accept_group_message(
            caller_hash,
            {
                "id": message["group"],
                "name": message["group_name"],
                "creator": message["creator"],
                "members": message["members"],
                "topic": message.get("group_topic"),
                "announcements_only": message.get("group_announcements_only"),
                "renamed_from": message.get("renamed_from") or [],
                "roster_attestation": message.get("roster_attestation"),
            },
            sent_at=message.get("sent_at"),
            topic_sent_at=message.get("group_topic_sent_at"),
            announcements_sent_at=message.get("group_announcements_sent_at"),
            poll_close=message.get("poll_close"),
            poll_unvote=message.get("poll_unvote"),
            poll_options=message.get("poll_options"),
        )
        if group is None:
            log.info(
                "Group message from %s rejected: sender or node not on "
                "the roster, or the roster changed for group %s",
                caller_hash or "anonymous",
                message["group"],
            )
            return response_error(
                "not_a_member", "sender or recipient is not a group member"
            )
        if group.get("retired_poll_close_deferred"):
            # The close names no poll this node has seen yet: answer
            # transiently instead of storing it.  storage_failed is
            # the transient code (see PeerRejectedError), so the
            # sender retries once the poll arrives — and a fabricated
            # close never consumes a slot in the capped history.
            # Nothing is stored and the id is not marked seen, so a
            # re-sent close is re-evaluated, not answered duplicate.
            # The group name is not logged: CodeQL flags the group
            # record as sensitive data, so only the sender hash goes
            # in the log line.
            log.info(
                "Deferring retired-group poll close from %s: its poll "
                "has not arrived yet",
                caller_hash[:8] if caller_hash else "anonymous",
            )
            return response_error(
                "storage_failed",
                "group poll has not arrived yet",
            )
        if group.get("retired_poll_close"):
            # A close accepted under a retired id must not smuggle a
            # post: the sender was removed from the group, so anything
            # beyond the close itself is refused content, not a close.
            # Rewrite it to the canonical close, exactly like the
            # announcements-only path does for votes and closes — and
            # drop any poll, vote or unvote riding with it, so a smuggled
            # poll cannot render either.  The tally reads poll_close, never
            # this text, so the close still counts.
            message["text"] = self._announcements_vote_text(
                group["id"], None, None, message.get("poll_close")
            )
            message["poll_options"] = None
            message["poll_vote"] = None
            message["poll_unvote"] = None
            message["location"] = None
            message["contact"] = None
            message["beacon"] = None
            message["in_reply_to"] = None
            message["edited_at"] = None
        if group.get("retired_poll_unvote_deferred"):
            # The unvote names no poll this node has seen yet: answer
            # transiently instead of storing it, exactly like a
            # deferred close — the sender retries once the poll
            # arrives, and a fabricated unvote never consumes a slot
            # in the capped history.  Nothing is stored and the id is
            # not marked seen, so a re-sent unvote is re-evaluated,
            # not answered duplicate.
            log.info(
                "Deferring retired-group poll unvote from %s: its poll "
                "has not arrived yet",
                caller_hash[:8] if caller_hash else "anonymous",
            )
            return response_error(
                "storage_failed",
                "group poll has not arrived yet",
            )
        if group.get("retired_poll_unvote_duplicate"):
            # This withdrawal was already stored for this sender and
            # poll: acknowledge it without appending another record,
            # so repeated copies cannot evict unrelated inbox history.
            # The sender treats the ok as delivered and drops the leg.
            return response_ok(
                echo=message["text"],
                received_at=received_at,
                server=self.name,
                node=self.destination_hexhash,
                group=group["id"],
                duplicate=True,
                expired=False,
            )
        if group.get("retired_poll_unvote"):
            # An unvote accepted under a retired id must not smuggle a
            # post either: rewrite it to the canonical unvote and drop
            # any poll or vote riding with it, so a smuggled post
            # cannot render.  The tally reads poll_unvote, never this
            # text, so the withdrawal still counts.
            message["text"] = self._announcements_vote_text(
                group["id"], None, message.get("poll_unvote"), None
            )
            message["poll_options"] = None
            message["poll_vote"] = None
            message["location"] = None
            message["contact"] = None
            message["beacon"] = None
            message["in_reply_to"] = None
            message["edited_at"] = None
        if (
            group.get("announcements_only")
            and caller_hash.lower() != (group.get("creator") or "").lower()
            and message.get("poll_vote") is None
            and message.get("poll_unvote") is None
            and message.get("poll_close") is None
        ):
            # Announcements-only is enforced on receipt as well as on
            # send: a member's post must not land even from a client
            # that never learned the setting (or chose to ignore it).
            # Votes, unvotes and poll closes are not posts — members keep
            # voting — and reactions, retracts and edits travel on
            # separate request types, so they are unaffected.
            log.info(
                "Group message from %s dropped: group %s is "
                "announcements-only and the sender is not its creator",
                caller_hash or "anonymous",
                message["group"],
            )
            return response_error(
                "announcements_only",
                "group is announcements-only: only the creator can post",
            )
        if (
            group.get("announcements_only")
            and (caller_hash or "").lower() != (group.get("creator") or "").lower()
            and (
                message.get("poll_vote") is not None
                or message.get("poll_unvote") is not None
                or message.get("poll_close") is not None
            )
        ):
            # A member's vote, unvote or close is not a post, so it
            # passes — but only as that marker: strip whatever text,
            # pin or quote rode with it before the record is built, or
            # the exemption smuggles a post into the group.
            message["text"] = self._announcements_vote_text(
                group["id"],
                message.get("poll_vote"),
                message.get("poll_unvote"),
                message.get("poll_close"),
            )
            message["location"] = None
            message["contact"] = None
            message["beacon"] = None
            message["in_reply_to"] = None

        # Store-and-forward retries and relay copies can deliver the same
        # message twice; the id makes delivery idempotent.
        # Known gap: this live path still consults the node-wide seen
        # store, so a pinned-group member can learn whether an arbitrary
        # id was seen (including ids from other groups or DMs), and the
        # probe marks unseen ids as seen. Only the expired path above is
        # closed; scoping seen entries per group/sender is still open.
        duplicate = bool(message_id and self.mailbox.is_seen(message_id))
        if not duplicate and message_id:
            # A retract that arrived before this copy suppresses it:
            # the group marker names the logical message, so a copy
            # arriving after the retract still loses to it even though
            # its wire id differs per leg.  Answered as a duplicate
            # so the sender does not retry or queue it.
            duplicate = self.mailbox.is_group_retracted(
                caller_hash, group["id"], message.get("sent_at")
            )
        if not duplicate:
            record = {
                "from": caller_name,
                "destination": caller_hash,
                "text": message["text"],
                "sent_at": message["sent_at"],
                "received_at": received_at,
                "id": message_id,
                "kind": "group",
                "group": group["id"],
                "group_name": group["name"],
                "expires_at": message.get("expires_at"),
            }
            if message.get("in_reply_to") is not None:
                record["in_reply_to"] = message["in_reply_to"]
            if message.get("location") is not None:
                record["location"] = message["location"]
            if message.get("contact") is not None:
                record["contact"] = message["contact"]
            if message.get("beacon") is not None:
                record["beacon"] = message["beacon"]
            if message.get("poll_options") is not None:
                record["poll_options"] = message["poll_options"]
            if message.get("poll_multiple") is True:
                record["poll_multiple"] = True
            if message.get("poll_vote") is not None:
                record["poll_vote"] = message["poll_vote"]
            if message.get("poll_unvote") is not None:
                record["poll_unvote"] = message["poll_unvote"]
            if message.get("poll_close") is not None:
                record["poll_close"] = message["poll_close"]
            if message.get("edited_at") is not None:
                # A re-queued edited leg carries the edit's signed send
                # time: the record starts life with its edit ordering
                # state, so a replayed older edit cannot rewind the
                # text this copy already carries (see _handle_dm_edit).
                record["edited_at"] = message["edited_at"]
            log.info(
                "Group message from %s (%s) in %s: %s",
                caller_name,
                caller_hash or "anonymous",
                group["name"],
                message["text"],
            )
            # One delivery: the reaction authorization and the record
            # land together, under the mailbox transaction.  A reaction
            # can outrun the message it names — legs fan out one member
            # at a time — and was stored under the reactor's foreign
            # wire id with its signed group context retained.  Now that
            # this copy is here, move those reactions onto it; only
            # reactors on this group's roster move, so an outsider's
            # reaction never surfaces.  And void any stored reaction
            # on this id from a reactor the roster does not name (a
            # no-context reaction stored before its target arrived,
            # when no roster check could run).  The reconcile, the
            # purge, and the append run in one inbox transaction with
            # a single persist (see Inbox.append_group_message): a
            # non-member's reaction stored between a separate purge
            # and append used to skip every roster check and become
            # readable once the message landed, and that window is
            # gone.  If the combined step fails, the delivery is
            # refused and nothing is recorded or marked seen — the
            # record is written only after the step succeeds, so the
            # sender retries with the same id once the store is
            # healthy.  A failed reconcile is different — it only
            # leaves legitimate reactions stranded (invisible) — so
            # it never breaks delivery.  The voids are fanned out to
            # the console before the record too: the bridge caches
            # reactions separately and seeds appended messages from
            # that cache, so a void that never reaches it would still
            # display.  If a fan-out fails, the message still records
            # (the inbox is clean) but the live event is withheld.
            publish_ok = True
            voided: List[Dict[str, Any]] = []
            if message_id:
                try:
                    with self.mailbox.transaction():
                        if self.mailbox.is_seen(message_id):
                            # A competing delivery marked this id seen
                            # after the pre-check: the transaction
                            # reloaded the mailbox, so this reads the
                            # current on-disk state — skip the append
                            # and the notification, exactly as the
                            # relayed path does (see _deliver_collected).
                            duplicate = True
                        elif self.mailbox.is_group_retracted(
                            caller_hash,
                            group["id"],
                            message.get("sent_at"),
                        ):
                            # A retract landed between the pre-check
                            # and the append: the copy still loses to
                            # it, and the sender is told it is a
                            # duplicate so it is not retried.
                            duplicate = True
                        elif group.get("retired_poll_unvote") and (
                            self._retired_group_poll_unvote_duplicate(
                                caller_hash,
                                group["id"],
                                group.get("retired_poll_unvote_target"),
                            )
                        ):
                            # A competing delivery stored this
                            # withdrawal after the pre-check: the
                            # transaction reloaded the mailbox, so this
                            # reads the current on-disk state — answer
                            # duplicate instead of a second copy.
                            duplicate = True
                        else:
                            pending = self.mailbox.pending_group_edit(
                                caller_hash,
                                group["id"],
                                message.get("sent_at"),
                            )
                            if pending is not None and (
                                record.get("edited_at") is None
                                or float(pending["edited_at"])
                                > float(record["edited_at"])
                            ):
                                # A live edit answered against a copy
                                # this node had not seen yet: the copy
                                # lands already edited, so the old text
                                # never reaches the inbox — and the
                                # re-queued edited leg that follows is
                                # a harmless duplicate (see
                                # record_group_pending_edit).  A copy
                                # that already carries a newer edit
                                # keeps its own text.
                                record["text"] = pending["text"]
                                record["edited_at"] = pending["edited_at"]
                                # An edit of a member's vote cannot
                                # replace the canonical vote text this
                                # copy was sanitized to, or the vote
                                # exemption smuggles a post in.
                                canonical = self._canonical_edit_text(
                                    group, caller_hash, record
                                )
                                if canonical is not None:
                                    record["text"] = canonical
                            voided = self.inbox.append_group_message(
                                record,
                                group=group["id"],
                                author=caller_hash,
                                sent_at=message.get("sent_at"),
                                members=set(group.get("members") or []),
                            )
                            self.mailbox.mark_seen(message_id)
                            if group.get("retired_poll_unvote"):
                                # The withdrawal is stored: mark it
                                # now, next to mark_seen — recording
                                # it here, after the append succeeds,
                                # keeps a failed append retryable
                                # instead of acknowledged as a
                                # duplicate of a copy that never
                                # landed.
                                self._record_retired_group_poll_unvote(
                                    caller_hash,
                                    group["id"],
                                    group.get(
                                        "retired_poll_unvote_target"
                                    ),
                                    message.get("sent_at"),
                                    self._stored_group_message_seq(
                                        message_id, group["id"]
                                    ),
                                )
                            self._record_group_poll_identity(
                                record, caller_hash
                            )
                except OSError:
                    log.warning(
                        "Could not authorize group reactions",
                        exc_info=True,
                    )
                    return response_error(
                        "storage_failed",
                        "could not authorize group reactions",
                    )
                except ValueError:
                    # The inbox needs text: a vote whose poll is not
                    # known yet sanitizes to empty, so it cannot be
                    # stored.  Answer cleanly instead of raising —
                    # the sender retries once the poll arrives.
                    log.info(
                        "Group message %s has no recordable text",
                        message_id,
                    )
                    return response_error(
                        "storage_failed",
                        "group message could not be stored",
                    )
                if not duplicate:
                    for tombstone in voided:
                        if not self._publish_reaction(tombstone):
                            publish_ok = False
            else:
                with self.mailbox.transaction():
                    # An idless copy takes this path, so it must consult
                    # the pending-edit marker too (see the id branch).
                    pending = self.mailbox.pending_group_edit(
                        caller_hash,
                        group["id"],
                        message.get("sent_at"),
                    )
                    if pending is not None and (
                        record.get("edited_at") is None
                        or float(pending["edited_at"])
                        > float(record["edited_at"])
                    ):
                        record["text"] = pending["text"]
                        record["edited_at"] = pending["edited_at"]
                        # As in the id branch: an edit of a member's
                        # vote cannot replace the canonical vote text.
                        canonical = self._canonical_edit_text(
                            group, caller_hash, record
                        )
                        if canonical is not None:
                            record["text"] = canonical
                    self._record_received(record)
                    self._record_group_poll_identity(record, caller_hash)
            if not duplicate:
                self._notify_message(record, publish_ok=publish_ok)
                # A message from a member ends their typing in the
                # group: they sent what they were composing.
                if caller_hash:
                    self._clear_typing(f"group:{group['id']}", caller_hash)

        return response_ok(
            echo=message["text"],
            received_at=received_at,
            server=self.name,
            node=self.destination_hexhash,
            group=group["id"],
            duplicate=duplicate,
            expired=False,
        )

    def _handle_file(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Accept or refuse a signed file offer (``/tau/file``).

        The offer itself carries no bytes — it is the sender asking
        whether the transfer may start.  Acceptance registers a
        pending offer (transfer id, name, size, SHA-256) that the
        link's resource callback matches against the advertised
        Resource; the bytes are verified against the hash again once
        assembled, and never written to disk otherwise.

        Anti-replay: the offer is only honored on a link whose peer
        identified itself — an unidentified link skips the sender
        check, so it is refused outright — and only when the signed
        offer names this node as its recipient, so a captured offer
        cannot be replayed to a third node.  The Resource stage
        additionally binds the transfer to the sender authenticated
        on its link (see ``_on_resource_advertised``).

        Policy: files are off unless the owner opted in with
        ``tau config accept-files on`` — except that a sender on the
        DM allow-list is always allowed, and a sender the allow-list
        excludes is refused even when acceptance is on.  A refusal
        answers ``not_allowed`` so the sender fails fast instead of
        queueing a file nobody wants.
        """
        if remote_identity is None:
            log.info("File offer refused: sender did not identify on the link")
            return response_error(
                "invalid_offer", "sender did not identify on the link"
            )
        expected_recipient = (
            self.destination.hexhash if self.destination is not None else None
        )
        try:
            offer = parse_file_offer(
                data,
                remote_identity=remote_identity,
                expected_recipient=expected_recipient,
            )
        except ProtocolError as exc:
            return response_error("invalid_offer", str(exc))

        sender_hash = offer["from"]
        # A media fetch this node asked for: the offer is the answer
        # to an explicit request for exactly this digest from exactly
        # this author, so it is accepted even when file acceptance is
        # off or the sender is not on the allow-list — the bytes are
        # still hash-verified before they are stored, and the size is
        # capped at the Tan image limit, not the 10 MiB file limit.
        media_fetch = self._is_pending_media_fetch(sender_hash, offer)
        if not media_fetch and not self.allowlist.is_allowed(sender_hash):
            log.info(
                "File offer from %s denied by the DM allow-list",
                sender_hash[:8],
            )
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        explicitly_listed = bool(
            self.allowlist.enabled and sender_hash in self.allowlist.allow
        )
        if not media_fetch and not explicitly_listed and not accept_files_enabled(
            self.config.data_dir
        ):
            log.info(
                "File offer from %s refused: this node does not accept files",
                sender_hash[:8],
            )
            return response_error(
                "not_allowed",
                "this node does not accept files "
                "(see `tau config accept-files on`)",
            )
        if not media_fetch and offer.get("group") is not None:
            # The offer names its group inside the signed payload, so
            # the receiver can enforce group policy itself instead of
            # trusting the sender's send-side refusal: a member's file
            # to an announcements-only group is refused here, before
            # any bytes move.  An unknown group cannot be checked, so
            # it is accepted — the group may simply predate this
            # node's copy of it.  Media fetches skip this: they are
            # answers to an explicit request, not group posts.
            try:
                named_group = self.groups.find(offer["group"])
            except (ValueError, OSError):
                named_group = None
            if (
                named_group is not None
                and named_group.get("announcements_only")
                and sender_hash.lower()
                != (named_group.get("creator") or "").lower()
            ):
                log.info(
                    "File offer from %s refused: group %s is "
                    "announcements-only and the sender is not its creator",
                    sender_hash[:8],
                    named_group["id"][:8],
                )
                return response_error(
                    "announcements_only",
                    "group is announcements-only: only the creator can post",
                )
        self._prune_file_offers()
        with self._file_offers_lock:
            pending = list(self._pending_file_offers.values())
            if len(pending) >= _MAX_PENDING_FILE_OFFERS or (
                sum(1 for item in pending if item["from"] == sender_hash)
                >= _MAX_PENDING_FILE_OFFERS_PER_SENDER
            ):
                return response_error(
                    "busy", "too many file offers are pending; try again later"
                )
            self._pending_file_offers[offer["id"]] = {
                **offer,
                "expires_at": time.time() + _FILE_OFFER_TTL,
            }
        log.info(
            "Accepted file offer %s (%s, %d bytes) from %s",
            offer["id"][:8],
            offer["name"],
            offer["size"],
            sender_hash[:8],
        )
        return response_ok(accepted=True, id=offer["id"], name=offer["name"])

    def _handle_media(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Serve one Tan image to a peer that asked for it (``/tau/media``).

        The request names only the SHA-256.  When this node holds the
        bytes — published here, or fetched earlier — it answers at
        once and pushes the bytes on a fresh link with the normal
        signed file offer, so the transfer keeps every property of a
        file send (hash verified by the receiver, 2 MiB cap).  The
        push runs on a daemon thread: the request handler cannot send
        a Resource itself, and the requester waits on its own link
        for the offer to arrive.  A peer that does not hold the bytes
        answers ``not_found`` instead of stalling the requester.
        """
        if remote_identity is None:
            log.info("Media request refused: requester did not identify on the link")
            return response_error(
                "invalid_request", "requester did not identify on the link"
            )
        try:
            request = parse_media_request(data)
        except ProtocolError as exc:
            return response_error("invalid_request", str(exc))
        caller_hash = tau_destination_hash(remote_identity).hex()
        if self.blocklist.is_blocked(caller_hash):
            # Blocking is silent, as for messages: no signal that the
            # requester is blocked.
            log.info("Media request from %s denied by the block-list", caller_hash)
            return response_error("not_found", "this node does not hold that image")
        sha256 = request["sha256"]
        reservation = self._reserve_media_push(caller_hash, sha256)
        if reservation is None:
            return response_error(
                "busy", "too many media transfers in progress; retry shortly"
            )
        handed_off = False
        try:
            stored = media_path(self.config.data_dir, sha256)
            if stored is None:
                return response_error("not_found", "this node does not hold that image")
            if media_requires_publication(stored):
                # A local upload is served only once a post carries it;
                # until then its bytes stay private to this node.
                conn = init_tan_db(self.config.social_db_path)
                try:
                    published = find_post_by_image(conn, sha256) is not None
                finally:
                    conn.close()
                if not published:
                    return response_error(
                        "not_found", "this node does not hold that image"
                    )
            try:
                payload = stored.read_bytes()
            except OSError as exc:
                log.warning("Could not read stored media %s: %s", sha256[:8], exc)
                return response_error("not_found", "stored image could not be read")
            if hashlib.sha256(payload).hexdigest() != sha256:
                log.warning("Stored media %s failed its hash check; refusing", sha256[:8])
                return response_error("not_found", "stored image failed its hash check")
            requester = RNS.Destination.hash(remote_identity, APP_NAME, ASPECT).hex()
            name = f"tan-{sha256[:12]}.img"
            try:
                conn = init_tan_db(self.config.social_db_path)
                try:
                    post = find_post_by_image(conn, sha256)
                finally:
                    conn.close()
            except Exception:  # pragma: no cover - a broken Tan DB must not block serving
                log.debug("Could not look up the post for media %s", sha256[:8], exc_info=True)
                post = None
            if post is not None:
                image = post.get("image") or {}
                if isinstance(image.get("name"), str) and image["name"]:
                    name = image["name"]

            def _push() -> None:
                try:
                    self._send_file_bytes(
                        requester,
                        payload,
                        name,
                        sha256,
                        timeout=_FILE_TRANSFER_TIMEOUT,
                    )
                except NodeError as exc:
                    log.info(
                        "Media push for %s to %s failed: %s",
                        sha256[:8],
                        requester[:8],
                        exc,
                    )
                finally:
                    self._release_media_push(reservation)

            handed_off = True
            threading.Thread(target=_push, name="tau-media-push", daemon=True).start()
            return response_ok(sending=True, sha256=sha256, size=len(payload), name=name)
        finally:
            if not handed_off:
                self._release_media_push(reservation)

    def _reserve_media_push(
        self, requester: str, sha256: str
    ) -> Optional[Tuple[str, str]]:
        """Claim a push slot for (*requester*, *sha256*), or ``None`` when
        the duplicate, per-requester, or global cap is already reached."""
        key = (requester, sha256)
        with self._media_pushes_lock:
            if key in self._media_pushes_inflight:
                return None
            if len(self._media_pushes_inflight) >= _MAX_MEDIA_PUSHES:
                return None
            per_requester = sum(
                1 for held, _ in self._media_pushes_inflight if held == requester
            )
            if per_requester >= _MAX_MEDIA_PUSHES_PER_REQUESTER:
                return None
            self._media_pushes_inflight.add(key)
        return key

    def _release_media_push(self, key: Tuple[str, str]) -> None:
        with self._media_pushes_lock:
            self._media_pushes_inflight.discard(key)

    def _handle_reaction(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            reaction = parse_reaction(data)
        except ProtocolError as exc:
            return response_error("invalid_reaction", str(exc))

        received_at = time.time()
        if remote_identity is None:
            # A reaction is state keyed by its reactor: without an
            # authenticated link identity there is no reactor to key on,
            # and an anonymous reaction could overwrite anyone's.
            return response_error(
                "unidentified", "identify on the link to react"
            )
        caller_hash = tau_destination_hash(remote_identity).hex()
        # Reactions are signed entries, like Tan likes: the signature
        # covers the whole payload and is verified against the link
        # identity, so attribution does not depend on trusting the
        # transport — a relayed or replayed reaction still has to prove
        # its reactor.  (parse_reaction already checked the base64.)
        signature_text = reaction.get("sig")
        if not signature_text:
            return response_error(
                "invalid_reaction", "reaction is missing its signature"
            )
        try:
            signature = base64.b64decode(signature_text, validate=True)
            unsigned = reaction_unsigned_bytes(data)
        except (ValueError, ProtocolError) as exc:
            return response_error("invalid_reaction", str(exc))
        try:
            verified = remote_identity.validate(signature, unsigned)
        except Exception as exc:
            return response_error(
                "invalid_reaction", f"could not verify reaction: {exc}"
            )
        if not verified:
            return response_error(
                "invalid_reaction", "reaction signature does not verify"
            )
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "Reaction from %s denied by the DM allow-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        caller_name = "unknown"
        if caller_hash:
            peer = self.registry.get(caller_hash)
            caller_name = peer.display_name if peer is not None else caller_hash[:8]

        # A retried or relayed reaction replays with the same id; the
        # latest-per-reactor state makes a replay harmless anyway, but
        # dedupe here keeps the inbox from churning on every retry.
        reaction_id = reaction.get("id")
        # Reactions get their own namespace, keyed by the reactor too, so a
        # reaction id can never mark a direct message id as seen.
        seen_key = f"reaction:{caller_hash}:{reaction_id}" if reaction_id else None
        duplicate = bool(seen_key and self.mailbox.is_seen(seen_key))
        if not duplicate:
            target_id = reaction["target"]
            # Reload first: another process (a one-shot CLI import)
            # may have persisted the target after this node's
            # in-memory copy was read.  Without it, resolve() can
            # miss a just-imported group-message copy, and a
            # reaction naming it would skip both roster checks
            # below — the same reason _handle_retract reloads
            # before resolving.  A failed reload fails closed: the
            # sender can retry, instead of the reaction being
            # stored against a stale view of the inbox.
            try:
                self.inbox.reload()
            except InboxError as exc:
                return response_error(
                    "storage_failed", f"could not read inbox: {exc}"
                )
            try:
                resolved = self.inbox.resolve(target_id)
            except ValueError:
                resolved = None
            if resolved is not None:
                # A reaction may name a group leg id rather than the
                # stored record's canonical id (or a prefix of it):
                # resolve matched the record, so store the reaction
                # under the canonical id — otherwise it never
                # displays under the message listing.
                target_id = str(resolved["id"])
            if (
                resolved is None
                and reaction.get("group") is not None
                and reaction.get("target_author") is not None
                and reaction.get("target_sent_at") is not None
            ):
                # Group sends carry a different wire id per leg, so
                # this target names the reactor's copy, not this
                # node's.  When this node does not hold the target,
                # resolve its own copy from the signed group context
                # instead — the context is covered by the signature
                # verified above, so a relay cannot retarget the
                # reaction onto a different message.  A copy that
                # arrived through an outbox retry carries the shared
                # send time and resolves the same way; only a copy
                # queued before the shared time was recorded falls
                # back to its enqueue time, and then the reaction is
                # still stored under the wire target, and shows for
                # the author, exactly as before.
                # The signed context names the logical message, but
                # a valid signature only proves who chose the
                # context, not that they belong to the group: an
                # allow-listed outsider who learned a group id,
                # author and send time could otherwise sign a
                # reaction onto a message in a group they never
                # joined.  The pinned roster is the trusted
                # membership list — a group message pins it on
                # arrival — so a reactor the roster does not name
                # is refused here.  No roster is pinned yet when
                # the reaction outruns the message; that reaction
                # is stored with its context and can only surface
                # through reconciliation when the message arrives,
                # which checks the roster then.  The lookup is by
                # which checks the roster then.  The lookup is by
                # exact id: a retired id that is also another group's
                # name must not resolve to that group.
                pinned = pinned_group(self.groups, reaction["group"])
                if pinned is not None and caller_hash not in (
                    pinned.get("members") or []
                ):
                    self._void_stored_reaction(target_id, caller_hash)
                    return response_error(
                        "not_a_member",
                        "sender is not a group member",
                    )
                local = self.inbox.find_group_message(
                    reaction["group"],
                    reaction["target_author"],
                    reaction["target_sent_at"],
                )
                if local is not None:
                    target_id = str(local["id"])
                    resolved = local
            if resolved is not None and resolved.get("kind") == "group":
                # A resolved target bypasses the context check above,
                # so check the roster here too: an allow-listed
                # non-member naming a known local group-message id
                # must not get their reaction stored or displayed —
                # including reactions that carry no group context.
                # A missing roster fails closed: the group was deleted
                # A missing roster fails closed: the group was deleted
                # (or the message was imported without one), so there
                # is no membership to verify — and a deleted group has
                # no members left to authorize.  Treating the missing
                # roster as permission let an outsider who learned a
                # message id react to a retained copy.  The lookup is
                # by exact id: a retired id that is also another
                # group's name must not resolve to that group.
                pinned = pinned_group(self.groups, resolved["group"])
                if pinned is None or caller_hash not in (
                    pinned.get("members") or []
                ):
                    self._void_stored_reaction(target_id, caller_hash)
                    return response_error(
                        "not_a_member",
                        "sender is not a group member",
                    )
            record = {
                "target": target_id,
                "reaction": reaction["reaction"],
                "from": caller_name,
                "destination": caller_hash,
                "sent_at": reaction["sent_at"],
                "received_at": received_at,
                "id": reaction_id,
            }
            if reaction.get("group") is not None:
                # Retain the signed context with the stored reaction:
                # when the target copy has not arrived yet, the
                # reaction is stored under the foreign wire id, and
                # reconciliation needs the context to move it onto
                # this node's copy when it lands.
                record["group"] = reaction["group"]
                record["target_author"] = reaction.get("target_author")
                record["target_sent_at"] = reaction.get("target_sent_at")
            if resolved is None and reaction.get("group") is None:
                # Final authorization AND storage under ONE inbox
                # transaction: the lookup, the roster check and the
                # persist hold the cross-process flock, so no other
                # process can import the target between the check
                # and the store.  Previously the check ran, the
                # transaction was released, and a copy imported in
                # between was stored before the post-store recheck
                # could void it — and a failed recheck left the
                # non-member's reaction stored and visible, cleaned
                # up only if the sender happened to retry.  The
                # transaction reloads at entry, so the resolve reads
                # the current on-disk state; a failed entry reload
                # fails closed with storage_failed and nothing is
                # stored.  The post-store recheck below stays as the
                # backstop for a copy that lands after the store.
                # The reaction is persisted here but NOT published:
                # it is fanned out only after the recheck passes
                # (see below), so an unauthorized reaction never
                # reaches the live console.
                authorized = True
                try:
                    with self.inbox.transaction():
                        try:
                            final = self.inbox.resolve(target_id)
                        except ValueError:
                            final = None
                        if final is not None and final.get("kind") == "group":
                            # A missing roster fails closed, as above:
                            # A missing roster fails closed, as above:
                            # the group was deleted, so no membership
                            # can be verified.  The lookup is by exact
                            # id, so a retired id that is also another
                            # group's name does not resolve to it.
                            pinned = pinned_group(self.groups, final["group"])
                            if pinned is None or caller_hash not in (
                                pinned.get("members") or []
                            ):
                                authorized = False
                        if authorized:
                            try:
                                self.inbox.record_reaction(record)
                            except OSError as exc:
                                return response_error(
                                    "storage_failed",
                                    f"could not store reaction: {exc}",
                                )
                except InboxError as exc:
                    return response_error(
                        "storage_failed", f"could not read inbox: {exc}"
                    )
                if not authorized:
                    # Refused before anything was stored; void any
                    # orphan an earlier attempt left behind (its
                    # recheck failed), after the transaction so the
                    # fan-out does not run under the flock.
                    self._void_stored_reaction(target_id, caller_hash)
                    return response_error(
                        "not_a_member",
                        "sender is not a group member",
                    )
            else:
                try:
                    self._record_reaction(record, strict=True, publish=False)
                except OSError as exc:
                    # Do not acknowledge a reaction that was not stored, and
                    # do not mark its id seen — the sender can retry with the
                    # same id and it will be recorded then.
                    return response_error(
                        "storage_failed", f"could not store reaction: {exc}"
                    )
            recheck_voided = False
            if resolved is None and reaction.get("group") is not None:
                # The lookup above can race the message's arrival:
                # the copy may have landed after find_group_message
                # missed it but before this reaction was stored, and
                # the message handler's reconcile already ran — so
                # neither handler would move it again.  Recheck once:
                # if the copy is here now, move the reaction onto it
                # here.  Either order is now covered — a store before
                # the message handler's reconcile is caught there, a
                # store after it is caught here.  A failed recheck
                # never breaks the acknowledged delivery; the reaction
                # stays stored under the foreign id, as before.
                local = self.inbox.find_group_message(
                    reaction["group"],
                    reaction["target_author"],
                    reaction["target_sent_at"],
                )
                if local is not None:
                    # Exact-id lookup: a retired id that is also
                    # Exact-id lookup: a retired id that is also
                    # another group's name must not supply the
                    # roster the reconciliation filters against.
                    pinned = pinned_group(self.groups, reaction["group"])
                    if pinned is not None:
                        try:
                            self.inbox.reconcile_group_reactions(
                                reaction["group"],
                                reaction["target_author"],
                                reaction["target_sent_at"],
                                str(local["id"]),
                                members=set(pinned.get("members") or []),
                            )
                        except Exception:  # pragma: no cover - storage failure
                            log.warning(
                                "Could not reconcile group reaction for %s",
                                reaction["target"][:8],
                                exc_info=True,
                            )
            if resolved is None:
                # A second authorization look after storing: the
                # target can still land after the atomic final
                # check and persist above (the store is atomic with
                # the check, not with a later arrival), so a
                # reaction naming an imported copy with no group
                # context would surface without any roster check
                # ever running.  Reload and resolve the stored
                # target again; if it is now a group message and
                # the reactor is not on its roster, void the
                # reaction just stored with a tombstone, so a
                # replay cannot resurrect it.  A failed recheck
                # fails closed with storage_failed instead of
                # acknowledging a reaction that could not be
                # verified: the sender retries, and the retry's
                # refusal voids the orphan left behind (see
                # _void_stored_reaction), so the reaction does not
                # stay displayed.  The id is not marked seen, so
                # the retry is processed, not deduped away.  The
                # reaction was not published live yet (see below),
                # so a failed recheck also never publishes it.
                try:
                    self.inbox.reload()
                except InboxError as exc:
                    log.warning(
                        "Could not reload inbox to recheck reaction for %s",
                        reaction["target"][:8],
                        exc_info=True,
                    )
                    return response_error(
                        "storage_failed",
                        f"could not recheck reaction: {exc}",
                    )
                else:
                    try:
                        now_resolved = self.inbox.resolve(target_id)
                    except ValueError:
                        now_resolved = None
                    if (
                        now_resolved is not None
                        and now_resolved.get("kind") == "group"
                    ):
                        # Exact-id lookup: a retired id that is also
                        # Exact-id lookup: a retired id that is also
                        # another group's name must not supply the
                        # roster this void check runs against.  A
                        # missing roster fails closed here too: the
                        # target resolved at check time, so the only
                        # way no roster is pinned now is that the
                        # group was deleted between the check and the
                        # store — and a deleted group has no members
                        # left to authorize.
                        pinned = pinned_group(
                            self.groups, now_resolved["group"]
                        )
                        if pinned is None or caller_hash not in (
                            pinned.get("members") or []
                        ):
                            tombstone = {
                                **record,
                                "reaction": "",
                                "sent_at": max(
                                    float(record["sent_at"]), time.time()
                                )
                                + 1.0,
                                "received_at": time.time(),
                            }
                            try:
                                self.inbox.record_reaction(tombstone)
                            except OSError as exc:
                                log.warning(
                                    "Could not void unauthorized reaction "
                                    "for %s",
                                    reaction["target"][:8],
                                    exc_info=True,
                                )
                                return response_error(
                                    "storage_failed",
                                    "could not void unauthorized "
                                    f"reaction: {exc}",
                                )
                            else:
                                # The void is fanned out too: the
                                # bridge cached the reaction when it
                                # was stored, and a void that never
                                # reaches it would still display.
                                # (With the deferred publish below,
                                # the reaction itself was never
                                # fanned out, so this only clears
                                # state the bridge may have seeded
                                # from the inbox.)
                                self._publish_reaction(tombstone)
                                recheck_voided = True
            # Publish only once authorization has completed: the
            # reaction was persisted above but not fanned out, so a
            # reaction the recheck refused or could not verify never
            # reaches the live console.  A reaction the recheck
            # voided is not published here — only its tombstone
            # was fanned out, above.
            if not recheck_voided:
                self._publish_reaction(record)
            if seen_key:
                self.mailbox.mark_seen(seen_key)
            log.info(
                "Reaction from %s (%s) on %s: %s",
                caller_name,
                caller_hash or "anonymous",
                reaction["target"][:8],
                reaction["reaction"] or "(retracted)",
            )

        return response_ok(
            reaction=reaction["reaction"],
            target=reaction["target"],
            received_at=received_at,
            duplicate=duplicate,
        )

    def _handle_typing(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            typing = parse_typing(data)
        except ProtocolError as exc:
            return response_error("invalid_typing", str(exc))

        received_at = time.time()
        if remote_identity is None:
            # A typing indicator is keyed by its sender: without an
            # authenticated link identity there is no sender to key
            # on, and an anonymous event could impersonate anyone.
            return response_error(
                "unidentified", "identify on the link to send typing state"
            )
        caller_hash = tau_destination_hash(remote_identity).hex()
        if self.blocklist.is_blocked(caller_hash):
            # The block check runs before the allow-list, as for
            # messages: blocking wins, and the drop is silent — the
            # sender gets a generic delivery failure, never a signal
            # that they are blocked.
            log.info(
                "Typing event from %s denied by the block-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "unavailable", "typing event could not be delivered"
            )
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "Typing event from %s denied by the DM allow-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        group_id = typing.get("group")
        if group_id is not None:
            group = self.groups.get(group_id)
            if group is None:
                # A group created by another process (``tau group``)
                # is not in this node's cache yet: reload once before
                # refusing, the same reason _handle_reaction reloads
                # its inbox before resolving.
                self.groups.list_groups()
                group = self.groups.get(group_id)
            members = (group or {}).get("members") or []
            if (
                group is None
                or caller_hash not in members
                or self.destination_hexhash not in members
            ):
                return response_error(
                    "not_a_member", "sender is not a group member"
                )
        conversation = f"group:{group_id}" if group_id is not None else caller_hash
        self._note_typing(
            conversation,
            caller_hash,
            typing["state"],
            group=group_id,
            now=received_at,
        )
        return response_ok(
            state=typing["state"],
            group=group_id,
            received_at=received_at,
        )

    def _handle_retract(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            retract = parse_retract(data)
        except ProtocolError as exc:
            return response_error("invalid_retraction", str(exc))

        received_at = time.time()
        if remote_identity is None:
            # A retract deletes someone else's stored copy: without an
            # authenticated link identity there is no sender to check
            # against the message, and an anonymous retract could
            # delete anyone's message.
            return response_error(
                "unidentified", "identify on the link to retract"
            )
        caller_hash = tau_destination_hash(remote_identity).hex()
        # Retracts are signed entries, like reactions: the signature
        # covers the whole payload and is verified against the link
        # identity, so attribution does not depend on trusting the
        # transport — a relayed or replayed retract still has to prove
        # its sender.  (parse_retract already checked the base64.)
        signature_text = retract.get("sig")
        if not signature_text:
            return response_error(
                "invalid_retraction", "retraction is missing its signature"
            )
        try:
            signature = base64.b64decode(signature_text, validate=True)
            unsigned = retract_unsigned_bytes(data)
        except (ValueError, ProtocolError) as exc:
            return response_error("invalid_retraction", str(exc))
        try:
            verified = remote_identity.validate(signature, unsigned)
        except Exception as exc:
            return response_error(
                "invalid_retraction", f"could not verify retraction: {exc}"
            )
        if not verified:
            return response_error(
                "invalid_retraction", "retraction signature does not verify"
            )
        if not self.allowlist.is_allowed(caller_hash):
            if not self._has_held_dm_request(caller_hash, retract["target"]):
                log.info(
                    "Retraction from %s denied by the DM allow-list",
                    caller_hash or "anonymous",
                )
                return response_error(
                    "not_allowed", "sender is not on this node's allow-list"
                )
            # The retract targets the sender's own held DM request:
            # fall through so the verified retract records its marker
            # below.  The message itself stays held, never delivered,
            # and accepting the request later finds the marker and
            # refuses to deliver it.

        # Only the message's original sender may retract it: the stored
        # copy's sender hash must match the caller.  An unknown id is
        # not an error — the message may already be deleted or never
        # have arrived — so a retried retract answers ok with
        # deleted False instead of failing.  The match must be exact:
        # resolve also matches unique prefixes, and a short target
        # must never delete a different message from the same sender.
        # The mailbox transaction is held across the marker decision and
        # the inbox mutation, so a concurrent delivery or import cannot
        # check for the marker, miss this retract, and insert afterwards.
        # Lock order is mailbox, then inbox, everywhere.
        with self.mailbox.transaction():
            # Reload first: another process (a one-shot CLI import) may
            # have persisted the target after this node's in-memory copy
            # was read.
            try:
                self.inbox.reload()
            except InboxError as exc:
                return response_error(
                    "storage_failed", f"could not read inbox: {exc}"
                )
            try:
                stored = self.inbox.resolve(retract["target"])
            except ValueError:
                stored = None
            # Group legs carry a different wire id per recipient, so
            # the target id alone only matches the author's sent
            # record — never this node's copy.  When the signed group
            # context is present, resolve this node's copy from it
            # instead (see _handle_reaction): the context is covered
            # by the signature verified above, so a relay cannot
            # retarget the retract onto a different message.  A copy
            # resolved this way deletes by its own id below.
            group_id = retract.get("group")
            target_author = retract.get("target_author")
            target_sent_at = retract.get("target_sent_at")
            has_group_context = (
                group_id is not None
                and target_author is not None
                and target_sent_at is not None
            )
            target_id = retract["target"]
            if stored is not None and stored.get("id") == retract["target"]:
                pass
            elif has_group_context:
                local = self.inbox.find_group_message(
                    group_id, target_author, target_sent_at
                )
                if local is None:
                    stored = None
                else:
                    stored = local
                    target_id = str(local["id"])
            else:
                stored = None
            # A group creator may retract any member's message
            # (moderation).  The creator is verified against the
            # pinned roster for the group id in the signed context —
            # never against a claim in the payload — and a missing
            # roster fails closed below, exactly as for membership.
            # The signed context names the message's author, so the
            # creator's own hash must differ: an author retracting
            # their own message is not a moderator retract.
            moderator = False
            if has_group_context:
                pinned = pinned_group(self.groups, group_id)
                moderator = (
                    pinned is not None
                    and (pinned.get("creator") or "") == caller_hash
                    and caller_hash != target_author
                )
            try:
                own_hash = self.destination_hexhash
            except NodeError:  # pragma: no cover - a started node has one
                own_hash = ""
            if stored is None and moderator and target_author == own_hash:
                # The author's own copy of their group send is a
                # sent record (direction "out", no member
                # destination, the shared time in leg_sent_at),
                # so the received-copy lookup above never finds
                # it — resolve it by its shared send time.
                sent = self.inbox.find_sent_group_message(
                    group_id, target_sent_at
                )
                if sent is not None:
                    stored = sent
                    target_id = str(sent["id"])
            if stored is None:
                # A group-context marker is keyed by the group, so a
                # caller the pinned roster does not name must not
                # write one: otherwise any authenticated caller could
                # flood the bounded marker store and evict real
                # markers.  But a missing roster must not refuse: a
                # member who has not received any group traffic yet
                # has no pinned roster, and their retract is exactly
                # what must record the marker, so a copy arriving
                # later still loses to it.
                if has_group_context:
                    pinned = pinned_group(self.groups, group_id)
                    if pinned is not None and caller_hash not in (
                        pinned.get("members") or []
                    ):
                        return response_error(
                            "not_a_member",
                            "sender is not a group member",
                        )
                    # A caller retracting someone else's message must
                    # be the group's verified creator (see moderator
                    # above): without a pinned roster there is nothing
                    # to verify against, so fail closed instead of
                    # recording a marker that could never suppress the
                    # message — and a member who is neither the author
                    # nor the creator must not write one either, or
                    # their marker would sit confirmed in the bounded
                    # store while suppressing nothing.
                    if caller_hash != target_author and not moderator:
                        return response_error(
                            "not_sender",
                            "only the message's sender or the group's "
                            "creator can retract it",
                        )
                # No stored copy to check the sender against — the message
                # may already be deleted or never have arrived.  Record the
                # marker anyway: the retract is authenticated, and a copy
                # arriving later (a relayed copy, or one that outlives the
                # seen cache) must still lose to it.  The key carries the
                # author's hash — the caller's own for an author retract,
                # the named author for a moderator retract — so a sender
                # can only ever suppress their own messages, and a
                # creator only ever their own group's.  If the marker
                # cannot be persisted the retract is not confirmed.  A group
                # retract also records the group-context marker, so a
                # copy arriving later under its own leg id still loses
                # to it even though no per-leg id can name it.
                try:
                    marker_sender = target_author if moderator else caller_hash
                    self._record_retraction(marker_sender, retract["target"])
                    if has_group_context:
                        # Confirmed only when a pinned roster names the
                        # caller: a marker for a group with no roster
                        # goes in the unknown pool, so a flood of such
                        # retracts cannot evict confirmed markers.
                        self.mailbox.record_group_retraction(
                            marker_sender,
                            group_id,
                            target_sent_at,
                            confirmed=pinned is not None,
                        )
                except Exception as exc:
                    log.warning(
                        "Could not record retraction marker for %s",
                        retract["target"][:8],
                        exc_info=True,
                    )
                    return response_error(
                        "storage_failed", f"could not record retraction: {exc}"
                    )
                return response_ok(
                    target=retract["target"],
                    received_at=received_at,
                    deleted=False,
                    group_retract=has_group_context,
                )
            # Only a received record counts: an outgoing record also has the
            # caller's hash in ``destination`` (the recipient), so without the
            # direction check a recipient could delete the sender's own copy.
            # A group creator may also retract a member's message: a
            # received copy from the named author, or this node's own
            # sent record when the creator retracts a message this node
            # authored (its direction is "out" and it carries no member
            # destination — the shared send time identifies it).
            is_author = (
                stored.get("direction") == "in"
                and stored.get("destination") == caller_hash
            )
            is_moderated = (
                moderator
                and stored.get("kind") == "group"
                and stored.get("group") == group_id
                and (
                    (
                        stored.get("direction") == "in"
                        and stored.get("destination") == target_author
                    )
                    or (
                        stored.get("direction") == "out"
                        and target_author == own_hash
                    )
                )
            )
            if not (is_author or is_moderated):
                return response_error(
                    "not_sender",
                    "only the message's sender or the group's creator "
                    "can retract it",
                )
            if stored.get("kind") == "file":
                # A saved file lives on disk; Inbox.delete drops only the
                # record, so retracting it would leave the file behind.
                return response_error(
                    "not_supported",
                    "file transfers cannot be retracted",
                )
            if stored.get("kind") == "group":
                # A group message lives in every member's inbox; this
                # leg deletes only this member's copy, and the sender
                # fans the retract out to the rest.  Membership is
                # checked against the pinned roster, exactly as for a
                # group reaction: an allow-listed outsider who learned
                # a group id must not retract a retained copy, and a
                # missing roster fails closed (the group was deleted,
                # so there is no membership to verify).  The author
                # check above already ran: a group record's
                # destination is its author.
                pinned = pinned_group(self.groups, stored.get("group") or "")
                if pinned is None or caller_hash not in (
                    pinned.get("members") or []
                ):
                    return response_error(
                        "not_a_member",
                        "sender is not a group member",
                    )
            # Record the marker before deleting the copy: if it cannot be
            # persisted, nothing is deleted and the retract fails cleanly.
            # (A refused retract records nothing: the message stays, so it
            # must stay deliverable.)  The marker is confirmed: the
            # retract was honoured against a stored copy, so a flood of
            # unknown-ID markers must not evict it at the cap.  A group
            # retract also records the group-context marker, so a copy
            # arriving later under another leg id still loses to it.
            try:
                # The marker is keyed by the message's author, never
                # by the caller: a moderator retract records it under
                # the named author, or a copy arriving later would
                # never match it (delivery checks the author's hash).
                marker_sender = target_author if moderator else caller_hash
                self._record_retraction(marker_sender, target_id, confirmed=True)
                if has_group_context:
                    self.mailbox.record_group_retraction(
                        marker_sender,
                        group_id,
                        target_sent_at,
                        confirmed=True,
                    )
            except Exception as exc:
                log.warning(
                    "Could not record retraction marker for %s",
                    target_id[:8],
                    exc_info=True,
                )
                return response_error(
                    "storage_failed", f"could not record retraction: {exc}"
                )
            # Authorize and delete as one exact-ID operation: the checks
            # above pick the error code, but the delete itself re-verifies
            # the exact id, direction, and sender inside the same inbox
            # transaction, so two concurrent retracts of one short id can
            # never reselect a different record by prefix.  Kind is
            # immutable after append, so the kind checks above cannot go
            # stale between here and the delete.
            try:
                removed = self.inbox.delete_authorized(
                    target_id,
                    direction=str(stored.get("direction") or "in"),
                    destination=str(stored.get("destination") or ""),
                )
            except InboxError as exc:
                return response_error(
                    "storage_failed", f"could not retract message: {exc}"
                )
            if removed is None:
                # A concurrent retract deleted it first: the message is
                # already gone, so answer the same as "not found".
                return response_ok(
                    target=retract["target"],
                    received_at=received_at,
                    deleted=False,
                    group_retract=has_group_context,
                )
            if is_moderated and stored.get("direction") == "out":
                # The retracted message is this node's own send: its
                # queued legs would still deliver it to members who
                # were offline, so cancel them and record the
                # sent-retraction marker, exactly as the sender-side
                # group retract does.  A copy already held by a relay
                # still loses to the group marker recorded above.
                for entry in self.mailbox.outbox_list():
                    if (
                        entry.group_id == group_id
                        and entry.wire_sent_at == float(target_sent_at)
                    ):
                        self.mailbox.remove_outbox(entry.id)
                self.mailbox.record_sent_group_retraction(
                    group_id, float(target_sent_at)
                )
            # The inbox record is gone; a serving console keeps its own
            # copy of the message, so tell it to drop that too — otherwise
            # /api/messages keeps showing the retracted text, including
            # after a restart.  A failing console callback must not fail
            # the retraction itself: the inbox delete already landed.
            if self.on_retract is not None:
                try:
                    self.on_retract(removed)
                except Exception:  # pragma: no cover - console callback
                    log.warning("on_retract callback failed", exc_info=True)
            log.info(
                "Retraction from %s deleted %s",
                caller_hash[:8],
                retract["target"][:8],
            )
            return response_ok(
                target=retract["target"],
                received_at=received_at,
                deleted=True,
                group_retract=has_group_context,
            )


    def _handle_dm_edit(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Apply a signed edit for a DM — or a group message — this node received."""
        try:
            edit = parse_edit(data)
        except ProtocolError as exc:
            return response_error("invalid_edit", str(exc))

        received_at = time.time()
        if remote_identity is None:
            # An edit is state keyed by its editor: without an
            # authenticated link identity there is no editor to key on,
            # and an anonymous edit could rewrite anyone's message.
            return response_error(
                "unidentified", "identify on the link to edit"
            )
        caller_hash = tau_destination_hash(remote_identity).hex()
        # Edits are signed entries, like reactions: the signature covers
        # the whole payload and is verified against the link identity, so
        # attribution does not depend on trusting the transport — a
        # relayed or replayed edit still has to prove its editor.
        # (parse_edit already checked the base64.)
        signature_text = edit.get("sig")
        if not signature_text:
            return response_error("invalid_edit", "edit is missing its signature")
        try:
            signature = base64.b64decode(signature_text, validate=True)
            unsigned = edit_unsigned_bytes(data)
        except (ValueError, ProtocolError) as exc:
            return response_error("invalid_edit", str(exc))
        try:
            verified = remote_identity.validate(signature, unsigned)
        except Exception as exc:
            return response_error(
                "invalid_edit", f"could not verify edit: {exc}"
            )
        if not verified:
            return response_error(
                "invalid_edit", "edit signature does not verify"
            )
        if self.blocklist.is_blocked(caller_hash):
            # The block check runs before the allow-list: blocking an
            # allow-listed peer wins, so a blocked sender cannot rewrite
            # a message already sitting in the inbox either.
            log.info(
                "Edit from %s denied by the block-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "unavailable", "message could not be delivered"
            )
        if not self.allowlist.is_allowed(caller_hash):
            log.info(
                "Edit from %s denied by the DM allow-list",
                caller_hash or "anonymous",
            )
            return response_error(
                "not_allowed", "sender is not on this node's allow-list"
            )
        caller_name = "unknown"
        if caller_hash:
            peer = self.registry.get(caller_hash)
            caller_name = peer.display_name if peer is not None else caller_hash[:8]

        target_id = edit["target"]
        group_id = edit.get("group")
        target_author = edit.get("target_author")
        target_sent_at = edit.get("target_sent_at")
        has_group_context = (
            group_id is not None
            and target_author is not None
            and target_sent_at is not None
        )
        try:
            record = self.inbox.resolve(target_id)
        except ValueError:
            record = None
        if record is not None and record.get("id") == target_id:
            # An exact id match: a DM edit, or a group edit naming
            # this node's own leg id (the sender's record id is one
            # leg's id, so it can match one member's copy directly).
            pass
        elif has_group_context:
            # Group legs carry a different wire id per recipient, so
            # the target id alone only matches the author's sent
            # record — never this node's copy.  Resolve this node's
            # copy from the signed group context instead (see
            # _handle_retract): the context is covered by the
            # signature verified above, so a relay cannot retarget
            # the edit onto a different message.  Reload first: a
            # copy imported by another process may have landed after
            # this node's in-memory copy was read.
            #
            # The mailbox transaction is held across the reload, the
            # resolve, and the marker record below, so a copy landing
            # concurrently cannot slip between the lookup and the
            # marker — the delivery paths check the marker inside the
            # same transaction before they append (see
            # _handle_group_message).  Lock order is mailbox, then
            # inbox, everywhere (see _handle_retract).
            with self.mailbox.transaction():
                try:
                    self.inbox.reload()
                except InboxError as exc:
                    return response_error(
                        "storage_failed", f"could not read inbox: {exc}"
                    )
                record = self.inbox.find_group_message(
                    group_id, target_author, target_sent_at
                )
                if record is None:
                    # No copy yet: the edit is answered edited False,
                    # but it is not forgotten.  A copy arriving later
                    # — a sweep flush that already held the old leg,
                    # or a sealed copy a relay hands over — would
                    # otherwise store the old text, and the re-queued
                    # edited leg would then drop as a duplicate of
                    # it.  Record a pending edit instead, so the copy
                    # lands already edited (see
                    # record_group_pending_edit).  Only the message's
                    # author may plant one, and only a current member
                    # — a missing roster does not refuse, exactly as
                    # for a group retract with no copy yet.
                    if target_author != caller_hash:
                        return response_error(
                            "not_sender",
                            "only the message's sender may edit it",
                        )
                    if (
                        target_sent_at is None
                        or isinstance(target_sent_at, bool)
                        or not isinstance(target_sent_at, (int, float))
                    ):
                        return response_error(
                            "invalid_edit",
                            "group edit is missing the message's "
                            "shared send time",
                        )
                    edit_sent_at = edit.get("sent_at")
                    if (
                        edit_sent_at is None
                        or isinstance(edit_sent_at, bool)
                        or not isinstance(edit_sent_at, (int, float))
                    ):
                        return response_error(
                            "invalid_edit",
                            "edit is missing its signed sent_at",
                        )
                    pinned = pinned_group(self.groups, group_id)
                    if pinned is not None and caller_hash not in (
                        pinned.get("members") or []
                    ):
                        return response_error(
                            "not_a_member",
                            "sender is not a group member",
                        )
                    try:
                        self.mailbox.record_group_pending_edit(
                            caller_hash,
                            group_id,
                            float(target_sent_at),
                            edit["text"],
                            float(edit_sent_at),
                        )
                    except Exception as exc:
                        log.warning(
                            "Could not record pending group edit for %s",
                            target_id[:8],
                            exc_info=True,
                        )
                        return response_error(
                            "storage_failed",
                            f"could not record pending edit: {exc}",
                        )
                    return response_ok(
                        target=target_id,
                        edited=False,
                        received_at=received_at,
                        group_edit=True,
                    )
                target_id = str(record["id"])
        else:
            # An unknown id answers ok with edited: false, so a retried
            # edit is safe (idempotent) — the sender can retry with the
            # same id and it will apply when the message arrives.
            return response_ok(
                target=target_id,
                edited=False,
                received_at=received_at,
            )
        is_group = record.get("kind") == "group"
        # Every ok answer on the group path carries group_edit, so the
        # sender can tell a member that understood the group context
        # from an older member that answered a DM edit ok while
        # keeping its copy (see send_group_edit).
        group_flag = {"group_edit": True} if is_group else {}
        if is_group and not has_group_context:
            # A group message has a different id on every member's
            # copy, so one edit cannot name them all; refuse instead of
            # rewriting a single member's copy.
            return response_error(
                "group_message",
                "group messages cannot be edited; send a new message instead",
            )
        if record.get("kind") == "file":
            return response_error(
                "file_message", "a file record has no text to edit"
            )
        if record.get("direction") != "in":
            # Only an inbound record names its sender in
            # ``destination``: an outbound record is this node's own
            # sent message, and no remote peer may rewrite it.
            return response_error(
                "not_sender", "only the message's sender may edit it"
            )
        if (record.get("destination") or "") != caller_hash:
            return response_error(
                "not_sender", "only the message's sender may edit it"
            )
        if is_group:
            # Like a group retract, an edit must come from a current
            # member: a removed member, or one whose retained copy
            # outlived its membership, may not rewrite it.  A missing
            # roster fails closed.
            pinned = pinned_group(self.groups, record.get("group") or "")
            if pinned is None or caller_hash not in (
                pinned.get("members") or []
            ):
                return response_error(
                    "not_a_member", "sender is not a group member"
                )
        edit_sent_at = edit.get("sent_at")
        if edit_sent_at is None:
            # The signed sent_at is the edit's ordering key.  Falling
            # back to receipt time would let a replayed older edit look
            # new and rewind a newer one.
            return response_error(
                "invalid_edit", "edit is missing its signed sent_at"
            )
        effective_at = float(edit_sent_at)
        previous_edited_at = record.get("edited_at")
        if (
            isinstance(previous_edited_at, (int, float))
            and effective_at <= float(previous_edited_at)
        ):
            # A replayed or retried older edit must not rewind a newer
            # one; the sender's retry with the same id is harmless.
            return response_ok(
                target=target_id,
                edited=False,
                received_at=received_at,
                **group_flag,
            )
        try:
            # An edit of a member's vote in an announcements-only
            # group — or of a close under a retired group id — cannot
            # replace the canonical text with arbitrary content:
            # substitute the canonical rendering for the edit's text
            # (see _canonical_edit_text).  The console callback below
            # sends this text too, so the served copy never shows the
            # smuggled one either.
            edit_text = edit["text"]
            if is_group:
                canonical = self._canonical_edit_text(
                    pinned, caller_hash, record
                )
                if canonical is not None:
                    if canonical:
                        edit_text = canonical
                    else:
                        # The poll has left local history, so the vote
                        # has no rendering — but the copy already
                        # carries a sanitized one.  Keep it, and let
                        # the edit advance edited_at.  (A stored vote
                        # never shows empty text: the inbox rejects
                        # empty records at append, so a vote whose poll
                        # is not known yet is never stored.)
                        edit_text = record["text"]
            # The ownership and ordering checks above read a snapshot;
            # the inbox repeats them atomically so racing edits cannot
            # apply out of order.  A group leg is identified by its own
            # id here — the handler already verified it is the author's
            # message to this member — so the inbox must not re-check
            # direction/destination, which refuses group records.
            if is_group:
                applied = self.inbox.apply_edit(
                    target_id,
                    edit_text,
                    edited_at=effective_at,
                    newer_than_existing=True,
                )
            else:
                applied = self.inbox.apply_edit(
                    target_id,
                    edit_text,
                    edited_at=effective_at,
                    direction="in",
                    destination=caller_hash,
                    newer_than_existing=True,
                )
        except InboxError as exc:
            # Do not acknowledge an edit that was not stored, so the
            # sender can retry with the same id and it will apply then.
            return response_error(
                "storage_failed", f"could not store edit: {exc}"
            )
        if applied is None:
            # The record went away between the lookup and the edit (a
            # concurrent delete or retract): report it as not applied
            # rather than acknowledging an edit that landed nowhere.
            return response_ok(
                target=target_id,
                edited=False,
                received_at=received_at,
                **group_flag,
            )
        # The inbox record is updated; a serving console keeps its own
        # copy of the message, so tell it to show the new text too —
        # otherwise /api/messages keeps showing the original, including
        # after a restart.  A failing console callback must not fail
        # the edit itself: the inbox edit already landed.
        if self.on_edit is not None:
            try:
                self.on_edit(
                    {
                        "target": target_id,
                        "text": edit_text if edit_text is not None else "",
                        "edited_at": effective_at,
                        "from": caller_name,
                        "destination": caller_hash,
                    }
                )
            except Exception:  # pragma: no cover - console callback
                log.warning("on_edit callback failed", exc_info=True)
        log.info(
            "Edit from %s (%s) on %s",
            caller_name,
            caller_hash or "anonymous",
            target_id[:8],
        )
        return response_ok(
            target=target_id,
            edited=True,
            received_at=received_at,
            **group_flag,
        )


    def _record_receipt(
        self, *, reader_hash: str, message_ids: List[str], read_at: float
    ) -> List[str]:
        """Apply a verified receipt: mark the ids read, notify listeners.

        Returns the ids actually recorded.  An id this node never sent,
        or sent to someone other than the reader, is rejected by
        ``Mailbox.record_read`` — a forged receipt changes nothing.
        Receipts are never receipted themselves.
        """
        recorded = []
        for message_id in message_ids:
            if self.mailbox.record_read(
                message_id, read_at, reader_hash=reader_hash
            ):
                recorded.append(message_id)
        if recorded and self.on_read is not None:
            try:
                self.on_read(
                    {
                        "reader": reader_hash,
                        "ids": recorded,
                        "read_at": read_at,
                    }
                )
            except Exception:  # pragma: no cover - user callback
                log.warning("on_read callback failed", exc_info=True)
        return recorded

    def _handle_read(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        """Accept a signed read receipt for messages this node sent."""
        try:
            receipt = parse_read_receipt(data, remote_identity=remote_identity)
        except ProtocolError as exc:
            return response_error("invalid_receipt", str(exc))
        reader_hash = receipt["from"]
        recorded = self._record_receipt(
            reader_hash=reader_hash,
            message_ids=receipt["ids"],
            read_at=receipt["read_at"],
        )
        log.info(
            "Read receipt from %s: %d of %d message(s) recorded",
            reader_hash[:8],
            len(recorded),
            len(receipt["ids"]),
        )
        return response_ok(recorded=recorded, count=len(recorded))

    def _handle_mail_store(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        try:
            store = parse_mail_store(data)
        except ProtocolError as exc:
            return response_error("invalid_mail", str(exc))
        if store["expires_at"] <= time.time():
            return response_error("mail_expired", "envelope has already expired")
        # Quotas are keyed by the peer that asked us to hold the
        # envelope: the sealed blob hides the inner sender, so the
        # depositing peer is the only attribution a holder has.  A
        # long-standing known peer gets the higher quota tier: in the
        # registry 24h+, heard directly rather than via exchange, and
        # with at least one message this node has delivered to it.
        depositor = (
            tau_destination_hash(remote_identity)
            if remote_identity is not None
            else None
        )
        trusted = False
        if depositor is not None:
            peer = self.registry.get(depositor)
            if (
                peer is not None
                and not peer.via_exchange
                and time.time() - peer.first_seen >= TRUSTED_PEER_MIN_AGE_SECONDS
                and peer.delivered_count > 0
            ):
                trusted = True
        try:
            stored = self.mailbox.hold(
                to=bytes.fromhex(store["to"]),
                blob=store["blob"],
                message_id=store["id"],
                expires_at=store["expires_at"],
                depositor=depositor,
                trusted=trusted,
            )
        except MailboxFull as exc:
            return response_error("mailbox_full", str(exc))
        except MailboxError as exc:
            return response_error("invalid_mail", str(exc))
        log.info(
            "Holding sealed mail %s for %s",
            store["id"],
            store["to"],
        )
        return response_ok(stored=stored, duplicate=not stored, id=store["id"])

    def _handle_mail_fetch(
        self,
        path: str,
        data: Any,
        request_id: bytes,
        remote_identity: Optional[RNS.Identity],
        requested_at: float,
    ) -> bytes:
        if remote_identity is None:
            return response_error(
                "unidentified", "identify on the link to fetch held mail"
            )
        recipient = tau_destination_hash(remote_identity)
        try:
            fetch = parse_mail_fetch(data)
        except ProtocolError as exc:
            return response_error("invalid_mail", str(exc))
        for message_id in fetch["ack"]:
            self.mailbox.drop_held(message_id, to=recipient)

        messages: List[Dict[str, Any]] = []
        budget = _FETCH_BLOB_BUDGET
        # Reload under the cross-process lock: a `tau outbox drop-held`
        # in another process removes the envelope from disk, and this
        # node's cached mailbox would otherwise keep handing it out.
        with self.mailbox.transaction():
            envelopes = self.mailbox.held_for(recipient)
        for envelope in envelopes:
            blob_text = base64.b64encode(envelope.blob).decode("ascii")
            if messages and len(blob_text) > budget:
                break
            messages.append(
                {
                    "id": envelope.id,
                    "blob": blob_text,
                    "expires_at": envelope.expires_at,
                    # When this holder stored the envelope, on its
                    # own clock: the recipient needs it to prove a
                    # relayed poll was in flight before its group
                    # was retired (see
                    # TauNode._accept_retired_group_poll).  It
                    # travels outside the sealed blob because the
                    # holder — not the sender — records it.
                    "stored_at": envelope.stored_at,
                }
            )
            budget -= len(blob_text)
            if len(messages) >= 20:
                break
        return response_ok(messages=messages, count=len(messages))

    # -- store-and-forward ---------------------------------------------------

    def _mail_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                # Rounds that found the mail lock busy are retried first,
                # then a capped sweep (outbox targets prioritised inside
                # flush_outbox) keeps each pass short.
                pending = list(self._mail_pending)
                self._mail_pending.clear()
                for hexhash in pending:
                    peer = self.registry.get(bytes.fromhex(hexhash))
                    if peer is not None:
                        self._mail_round_for_peer(peer)
                self.flush_outbox(max_peers=_MAIL_SWEEP_PEERS)
            except Exception:  # pragma: no cover - network dependent
                log.debug("Mail round failed", exc_info=True)
            try:
                self._publish_due_scheduled_posts()
            except Exception:  # pragma: no cover - defensive
                log.debug("Scheduled-post publish failed", exc_info=True)
            try:
                self._close_due_polls()
            except Exception:  # pragma: no cover - defensive
                log.debug("Scheduled poll-close round failed", exc_info=True)
            try:
                self._close_due_group_polls()
            except Exception:  # pragma: no cover - defensive
                log.debug(
                    "Scheduled group poll-close round failed", exc_info=True
                )
            try:
                self._close_due_dm_polls()
            except Exception:  # pragma: no cover - defensive
                log.debug(
                    "Scheduled DM poll-close round failed", exc_info=True
                )
            try:
                self._close_due_channel_polls()
            except Exception:  # pragma: no cover - defensive
                log.debug(
                    "Scheduled channel poll-close round failed", exc_info=True
                )
            try:
                self._publish_due_scheduled_channel_messages()
            except Exception:  # pragma: no cover - defensive
                log.debug("Scheduled channel-message publish failed", exc_info=True)
            try:
                self._publish_due_scheduled_files()
            except Exception:  # pragma: no cover - defensive
                log.debug("Scheduled file send failed", exc_info=True)
            try:
                self._maybe_auto_backup()
            except Exception:  # pragma: no cover - defensive
                log.debug("Automatic backup check failed", exc_info=True)
            try:
                self._fire_due_reminders()
            except Exception:  # pragma: no cover - defensive
                log.debug("Reminder firing failed", exc_info=True)
            try:
                self._send_due_beacon_updates()
            except Exception:  # pragma: no cover - defensive
                log.debug("Beacon update round failed", exc_info=True)
            try:
                self._exchange_sweep(max_peers=_EXCHANGE_SWEEP_PEERS)
            except Exception:  # pragma: no cover - network dependent
                log.debug("Peer exchange sweep failed", exc_info=True)
            # Wake early for the next automatic backup when its interval
            # is shorter than the mail cadence, so a short backup
            # interval is honored instead of running at mail-loop speed.
            # Guarded like every other pass in this loop: a scheduler
            # read failure must not kill the mail loop.
            wait_for = _MAIL_INTERVAL
            try:
                due_in = self._auto_backup_scheduler.next_due_in()
            except Exception:  # pragma: no cover - defensive
                log.debug(
                    "Automatic backup deadline check failed", exc_info=True
                )
            else:
                if due_in is not None:
                    wait_for = min(_MAIL_INTERVAL, due_in)
            if self._stop_event.wait(wait_for):
                break

    def _publish_due_scheduled_posts(self) -> None:
        """Publish Tan posts whose scheduled time has come.

        Only when a Tan app is attached (``tau serve --social``):
        without one there is no publisher, and the queue simply waits
        for a serving node that has one.  A publish failure keeps the
        entry queued — see ``tau.scheduled_posts`` — so this never
        raises into the mail loop.
        """
        app = self.app
        if app is None:
            return
        if not (hasattr(app, "create_post") and hasattr(app, "publish")):
            return
        from .scheduled_channel import channel_contact_refusal
        from .scheduled_posts import publish_due_scheduled_posts

        try:
            result = publish_due_scheduled_posts(
                self.config.scheduled_posts_path,
                app,
                resolve_peer=self.resolve_peer,
                should_stop=self._stop_event.is_set,
                poll_close_path=getattr(
                    self.config, "poll_closes_path", None
                ),
                contact_refusal=lambda contact: channel_contact_refusal(
                    contact,
                    own_hash=self.destination_hexhash,
                    blocklist=self.blocklist,
                ),
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Scheduled-post publish failed", exc_info=True)
            return
        if result["published"]:
            log.info(
                "Published %d scheduled Tan post(s)", result["published"]
            )

    def _close_due_polls(self) -> None:
        """Close Tan polls whose scheduled deadline has come.

        Only when a Tan app is attached (``tau serve --social``): the
        close is the author's own signed entry, so it needs the app,
        and the schedule simply waits for a serving node that has
        one — the same rule as the scheduled-post publish pass above.
        A close that fails for a transient reason keeps its schedule
        for the next pass — see ``tau.poll_closes`` — so this never
        raises into the mail loop.
        """
        app = self.app
        if app is None:
            return
        if not hasattr(app, "close_poll"):
            return
        poll_closes_path = getattr(self.config, "poll_closes_path", None)
        if poll_closes_path is None:
            return
        from .poll_closes import CLOSE_PASS_BUDGET_SECONDS, close_due_polls

        stop_event = getattr(self, "_stop_event", None)
        try:
            result = close_due_polls(
                poll_closes_path,
                app,
                should_stop=stop_event.is_set if stop_event is not None else None,
                deadline=time.monotonic() + CLOSE_PASS_BUDGET_SECONDS,
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Scheduled poll-close round failed", exc_info=True)
            return
        if result["closed"]:
            log.info(
                "Closed %d Tan poll(s) at their scheduled deadline",
                result["closed"],
            )

    def _close_due_group_polls(self) -> None:
        """Close group polls whose scheduled deadline has come.

        No app is needed: a group close is a group message, so any
        serving node can send it.  A close that fails for a transient
        reason keeps its schedule for the next pass — see
        ``tau.group_poll_closes`` — so this never raises into the
        mail loop.
        """
        group_poll_closes_path = getattr(
            self.config, "group_poll_closes_path", None
        )
        if group_poll_closes_path is None:
            return
        from .group_poll_closes import close_due_group_polls
        from .poll_closes import CLOSE_PASS_BUDGET_SECONDS

        stop_event = getattr(self, "_stop_event", None)
        try:
            result = close_due_group_polls(
                group_poll_closes_path,
                self,
                should_stop=stop_event.is_set if stop_event is not None else None,
                deadline=time.monotonic() + CLOSE_PASS_BUDGET_SECONDS,
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Scheduled group poll-close round failed", exc_info=True)
            return
        if result["closed"]:
            log.info(
                "Closed %d group poll(s) at their scheduled deadline",
                result["closed"],
            )

    def _close_due_dm_polls(self) -> None:
        """Close DM polls whose scheduled deadline has come.

        No app is needed: a DM close is a DM, so any serving node
        can send it.  A close that fails for a transient reason
        keeps its schedule for the next pass — see
        ``tau.dm_poll_closes`` — so this never raises into the mail
        loop.
        """
        dm_poll_closes_path = getattr(
            self.config, "dm_poll_closes_path", None
        )
        if dm_poll_closes_path is None:
            return
        from .dm_poll_closes import close_due_dm_polls
        from .poll_closes import CLOSE_PASS_BUDGET_SECONDS

        stop_event = getattr(self, "_stop_event", None)
        try:
            result = close_due_dm_polls(
                dm_poll_closes_path,
                self,
                should_stop=stop_event.is_set if stop_event is not None else None,
                deadline=time.monotonic() + CLOSE_PASS_BUDGET_SECONDS,
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Scheduled DM poll-close round failed", exc_info=True)
            return
        if result["closed"]:
            log.info(
                "Closed %d DM poll(s) at their scheduled deadline",
                result["closed"],
            )

    def _close_due_channel_polls(self) -> None:
        """Close channel polls whose scheduled deadline has come.

        Only when a channel app is attached (``tau serve --channels``):
        a channel close is a channel message, so without one there is
        no publisher, and the schedule simply waits for a serving node
        that has one.  A close that fails for a transient reason keeps
        its schedule for the next pass — see
        ``tau.channel_poll_closes`` — so this never raises into the
        mail loop.
        """
        app = getattr(self, "channel_app", None)
        if app is None:
            return
        channel_poll_closes_path = getattr(
            self.config, "channel_poll_closes_path", None
        )
        if channel_poll_closes_path is None:
            return
        from .channel_poll_closes import close_due_channel_polls
        from .poll_closes import CLOSE_PASS_BUDGET_SECONDS

        stop_event = getattr(self, "_stop_event", None)
        try:
            result = close_due_channel_polls(
                channel_poll_closes_path,
                self,
                app,
                should_stop=stop_event.is_set if stop_event is not None else None,
                deadline=time.monotonic() + CLOSE_PASS_BUDGET_SECONDS,
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug(
                "Scheduled channel poll-close round failed", exc_info=True
            )
            return
        if result["closed"]:
            log.info(
                "Closed %d channel poll(s) at their scheduled deadline",
                result["closed"],
            )

    def _publish_due_scheduled_channel_messages(self) -> None:
        """Publish channel messages whose scheduled time has come.

        Only when a channel app is attached (``tau serve --channels``):
        without one there is no publisher, and the queue simply waits
        for a serving node that has one.  A publish failure keeps the
        entry queued — see ``tau.scheduled_channel`` — so this never
        raises into the mail loop.
        """
        app = getattr(self, "channel_app", None)
        if app is None:
            return
        from .scheduled_channel import (
            channel_contact_refusal,
            publish_due_scheduled_channel_messages,
        )

        try:
            result = publish_due_scheduled_channel_messages(
                self.config.scheduled_channel_messages_path,
                app,
                resolve_peer=self.resolve_peer,
                should_stop=self._stop_event.is_set,
                contact_refusal=lambda contact: channel_contact_refusal(
                    contact,
                    own_hash=self.destination_hexhash,
                    blocklist=self.blocklist,
                ),
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Scheduled channel-message publish failed", exc_info=True)
            return
        if result["published"]:
            log.info(
                "Published %d scheduled channel message(s)",
                result["published"],
            )

    def _publish_due_scheduled_files(self) -> None:
        """Send files whose scheduled time has come, on a worker thread.

        A file transfer can take minutes, so the pass never runs on
        the mail-loop thread and never holds the queue lock across a
        send (see ``tau.scheduled_files``).  At most one pass runs at
        a time: a pass still working when the next mail loop comes
        around is left alone, and the next pass picks up whatever is
        still due.  A failed send keeps the entry queued — see
        ``tau.scheduled_files`` — so this never raises into the mail
        loop.
        """
        thread = self._scheduled_files_thread
        if thread is not None and thread.is_alive():
            return
        from .scheduled_files import publish_due_scheduled_files

        def _run() -> None:
            try:
                result = publish_due_scheduled_files(
                    self.config.scheduled_files_path,
                    self.config.scheduled_files_dir,
                    self._send_scheduled_file,
                    should_stop=self._stop_event.is_set,
                )
            except Exception:  # pragma: no cover - defensive; helper logs
                log.debug("Scheduled-file send pass failed", exc_info=True)
                return
            if result["published"]:
                log.info("Sent %d scheduled file(s)", result["published"])

        thread = threading.Thread(target=_run, name="scheduled-files", daemon=True)
        self._scheduled_files_thread = thread
        thread.start()

    def _maybe_auto_backup(self) -> None:
        """Take an automatic backup when one is due, on a worker thread.

        A backup can take minutes, so the pass never runs on the
        mail-loop thread (see ``tau.auto_backup``). At most one backup
        runs at a time: a backup still working when the next mail loop
        comes around is left alone, and the scheduler's next-due time
        is already past it, so the following pass picks it up. A failed
        backup is logged and the schedule advances — see
        ``tau.auto_backup`` — so this never raises into the mail loop.
        A worker that cannot start at all is recorded with the
        scheduler, which backs off instead of retrying on every pass.
        """
        thread = self._auto_backup_thread
        if thread is not None and thread.is_alive():
            return
        if self._stop_event.is_set():
            return
        if not self._auto_backup_scheduler.due():
            return

        def _run() -> None:
            try:
                self._auto_backup_scheduler.run()
            except Exception:  # pragma: no cover - defensive; helper logs
                log.warning("Automatic backup failed", exc_info=True)
                return

        thread = threading.Thread(target=_run, name="auto-backup", daemon=True)
        self._auto_backup_thread = thread
        try:
            thread.start()
        except RuntimeError:
            # Thread exhaustion: record the failure so the scheduler
            # backs off for a bounded delay instead of retrying
            # thread creation on every mail-loop pass.
            self._auto_backup_scheduler.note_start_failure()
            log.warning(
                "Automatic backup worker failed to start; "
                "retrying in %d seconds",
                int(START_FAILURE_RETRY_DELAY),
                exc_info=True,
            )

    def _fire_due_reminders(self) -> None:
        """Re-ping the owner about snoozed messages whose time has come.

        The reminder itself marks the conversation unread again and
        prints the original text, so the owner sees it in the unread
        view and in the serve log.  A reminder whose message was
        deleted first is dropped — see ``tau.reminders`` — so this
        never raises into the mail loop.
        """
        from .reminders import fire_due_reminders

        # The attached app is the Tan app when serving --social; a
        # node serving without it has no Tan store to verify posts
        # against, so Tan reminders stay due for a later pass — the
        # same rule as channel reminders without --channels.
        app = getattr(self, "app", None)
        tan = app if isinstance(app, TanApp) else None
        try:
            result = fire_due_reminders(
                self.config.reminders_path,
                self.inbox,
                blocklist_path=self.config.blocklist_path,
                channels=getattr(self, "channel_app", None),
                tan=tan,
            )
        except Exception:  # pragma: no cover - defensive; helper logs
            log.debug("Reminder firing failed", exc_info=True)
            return
        if result["fired"]:
            log.info("Fired %d message reminder(s)", len(result["fired"]))
        if result["dropped"]:
            log.debug(
                "Dropped %d reminder(s) whose message is gone",
                len(result["dropped"]),
            )

    def _send_scheduled_file(self, entry: Any, staged_path: Path) -> None:
        """One scheduled file transfer: DM via ``send_file``, group
        via ``send_group_file``, broadcast list via
        ``send_broadcast_file``.

        The staged bytes are re-read and checked against the queue
        entry's descriptor first, so a staged copy that was replaced
        or corrupted after scheduling never goes out under the wrong
        name or hash.  The transfer uses the limits the user set at
        schedule time (``--timeout`` / ``--discover-timeout``).

        A group file resolves its group by the id pinned at schedule
        time, and refuses to send when the roster no longer matches
        the snapshot — a roster change or name reuse must never
        redirect the file to members who were not in the group when
        it was queued; the entry stays queued instead.  A broadcast
        file resolves its list by the name pinned at schedule time
        and refuses on the same terms: the list must still exist and
        its members must still match the snapshot.  A fan-out
        that reaches only some members raises :class:`PartialSend`
        carrying the delivered ones, so the retry sends only to the
        members still owed.
        """
        from .scheduled_files import PartialSend, ScheduledFileError

        try:
            data, name, digest = _read_file_payload(staged_path)
        except NodeError as exc:
            raise ScheduledFileError(str(exc)) from exc
        descriptor = entry.file
        if (
            digest != descriptor["sha256"]
            or name != descriptor["name"]
            or len(data) != descriptor["size"]
        ):
            raise ScheduledFileError(
                f"scheduled file {entry.id} staged bytes do not match "
                "their descriptor"
            )
        if entry.kind == "group":
            if not entry.group_id or not entry.group_members:
                raise NodeError(
                    f"scheduled file {entry.id} has no roster snapshot; "
                    "cancel it and schedule it again"
                )
            try:
                group = self.groups.find(entry.group_id)
            except ValueError as exc:
                raise NodeError(
                    f"scheduled file {entry.id} group no longer exists; "
                    "it stays queued until cancelled"
                ) from exc
            if sorted(group["members"]) != sorted(entry.group_members):
                raise NodeError(
                    f"scheduled file {entry.id} group roster changed "
                    "since scheduling; it stays queued until cancelled"
                )
            result = self.send_group_file(
                group,
                staged_path,
                timeout=entry.timeout,
                discover_timeout=entry.discover_timeout,
                only=list(entry.pending_members) or None,
                voice=descriptor.get("voice") is True,
            )
            if not result.get("ok"):
                delivered = tuple(
                    leg["to"]
                    for leg in result.get("results") or []
                    if leg.get("delivered")
                )
                failed = [
                    leg
                    for leg in result.get("results") or []
                    if not leg.get("delivered")
                ]
                detail = "; ".join(
                    f"{leg.get('to_name') or (leg.get('to') or '')[:8]}: "
                    f"{leg.get('error') or 'unknown error'}"
                    for leg in failed
                )
                raise PartialSend(
                    f"scheduled file {entry.id} failed for "
                    f"{len(failed)} member(s)"
                    + (f": {detail}" if detail else ""),
                    delivered_members=delivered,
                )
            return
        if entry.kind == "broadcast":
            if not entry.group_members:
                raise NodeError(
                    f"scheduled file {entry.id} has no member snapshot; "
                    "cancel it and schedule it again"
                )
            try:
                broadcast = self.broadcasts.find(entry.target)
            except ValueError as exc:
                raise NodeError(
                    f"scheduled file {entry.id} broadcast list no longer "
                    "exists; it stays queued until cancelled"
                ) from exc
            if sorted(broadcast["members"]) != sorted(entry.group_members):
                raise NodeError(
                    f"scheduled file {entry.id} broadcast list members "
                    "changed since scheduling; it stays queued until "
                    "cancelled"
                )
            result = self.send_broadcast_file(
                broadcast,
                staged_path,
                timeout=entry.timeout,
                discover_timeout=entry.discover_timeout,
                only=list(entry.pending_members) or None,
                voice=descriptor.get("voice") is True,
            )
            if not result.get("ok"):
                delivered = tuple(
                    leg["to"]
                    for leg in result.get("results") or []
                    if leg.get("delivered")
                )
                failed = [
                    leg
                    for leg in result.get("results") or []
                    if not leg.get("delivered")
                ]
                detail = "; ".join(
                    f"{leg.get('to_name') or (leg.get('to') or '')[:8]}: "
                    f"{leg.get('error') or 'unknown error'}"
                    for leg in failed
                )
                raise PartialSend(
                    f"scheduled file {entry.id} failed for "
                    f"{len(failed)} member(s)"
                    + (f": {detail}" if detail else ""),
                    delivered_members=delivered,
                )
            return
        self.send_file(
            entry.target,
            staged_path,
            timeout=entry.timeout,
            discover_timeout=entry.discover_timeout,
            voice=descriptor.get("voice") is True,
        )

    def _exchange_sweep(self, *, max_peers: int) -> None:
        """Ask a few known peers for their peers, outside the mail lock.

        Mail rounds only exchange with peers that just announced, so a quiet
        neighbour already in the registry would never share its peers.  This
        sweep covers them, least-recently-asked first, each at most once per
        _EXCHANGE_INTERVAL.
        """
        now = time.time()
        known = {p.destination_hash for p in self.registry.all()}
        self._exchanged_at = {
            key: value
            for key, value in self._exchanged_at.items()
            if key in known
        }
        due = [
            p
            for p in self.registry.all()
            if now - self._exchanged_at.get(p.destination_hash, 0.0)
            >= _EXCHANGE_INTERVAL
        ]
        due.sort(key=lambda p: self._exchanged_at.get(p.destination_hash, 0.0))
        for peer in due[:max_peers]:
            if self._stop_event.is_set():
                break
            self._exchanged_at[peer.destination_hash] = now
            try:
                self.exchange_peers(peer, timeout=_EXCHANGE_TIMEOUT)
            except Exception:  # pragma: no cover - network dependent
                log.debug("Peer exchange with %s failed", peer.hexhash, exc_info=True)

    def _mail_round_for_peer(self, peer: Peer) -> None:
        if not self._mail_lock.acquire(blocking=False):
            # Busy: queue the round for the next mail loop instead of
            # dropping it, so a long sweep can't starve a peer that just
            # announced itself.
            self._mail_pending.add(peer.hexhash)
            return
        try:
            self._flush_peer(peer, _MAIL_REQUEST_TIMEOUT, respect_backoff=False)
            self._collect_mail(peer, _MAIL_REQUEST_TIMEOUT)
        except Exception:  # pragma: no cover - network dependent
            log.debug("Mail round for %s failed", peer.hexhash, exc_info=True)
        finally:
            self._mail_lock.release()
        # Peer exchange runs after the mail lock is released: it is
        # best-effort gossip, and a slow peer must not hold up mail
        # delivery.  Stamping first also keeps the background sweep from
        # re-asking a peer this round just covered.
        self._exchanged_at[peer.destination_hash] = time.time()
        try:
            self.exchange_peers(peer, timeout=_EXCHANGE_TIMEOUT)
        except Exception:  # pragma: no cover - network dependent
            log.debug("Peer exchange with %s failed", peer.hexhash, exc_info=True)

    def flush_outbox(
        self,
        *,
        timeout: float = _MAIL_REQUEST_TIMEOUT,
        max_peers: Optional[int] = None,
        respect_backoff: bool = True,
        to: Optional[bytes] = None,
        message_id: Optional[str] = None,
        wait_for_lock: float = 0.0,
        deadline: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Try to move queued mail: direct delivery, deposits, collection.

        Returns a summary with ``delivered``, ``deposited`` and
        ``received`` counts, plus ``lock_busy`` — True when the sweep
        never ran because the mail lock stayed busy.  Safe to call any
        time the node is running; concurrent rounds are skipped rather
        than queued up.  With ``respect_backoff`` (the default) entries
        whose delivery backoff has not elapsed are left for a later
        round; pass ``False`` when the caller has fresh evidence the
        peer is reachable (an announce).  With ``to`` set, only that
        recipient is contacted — the other queued entries are left for
        a later round.  With ``message_id`` set, only that entry is
        attempted and nothing is deposited with the peer.  With
        ``wait_for_lock`` > 0, wait up to that many seconds for a
        concurrent mail round to finish instead of skipping the sweep;
        0 (the default) keeps the skip-when-busy behaviour, which is
        what the background loop wants.  A one-shot caller that must
        know the outcome waits; a background round never does.  With
        ``deadline`` (a ``time.monotonic()`` value) set, no new peer or
        request starts once it has passed, and each request is bounded
        by the time left before it.
        """
        summary = {
            "delivered": 0,
            "deposited": 0,
            "received": 0,
            "receipts": 0,
            "lock_busy": False,
        }
        if not self.started:
            return summary
        if wait_for_lock > 0:
            acquired = self._mail_lock.acquire(timeout=wait_for_lock)
        else:
            acquired = self._mail_lock.acquire(blocking=False)
        if not acquired:
            summary["lock_busy"] = True
            return summary
        try:
            # A targeted flush shares the caller's deadline: a stalled
            # mailbox-lock holder must not hold the sweep past it.  A
            # background round (no deadline) keeps the unbounded waits.
            self.mailbox.prune(timeout=_remaining(deadline))
            summary["received"] += self._process_local_held()
            peers = self.registry.all()
            if to is not None:
                peers = [p for p in peers if p.destination_hash == to]
            # Peers we owe due mail to go first (stable sort keeps the
            # registry's most-recently-seen order inside each group), so
            # a capped sweep still spends its budget on actual delivery.
            # Backed-off recipients fall in with the rest: they still get
            # visited for deposits and collection when slots remain.
            # A backoff-ignoring round ranks every owed recipient first.
            if respect_backoff:
                targets = {
                    entry.to
                    for entry in self.mailbox.due_outbox(timeout=_remaining(deadline))
                }
            else:
                targets = {
                    entry.to
                    for entry in self.mailbox.outbox_list(timeout=_remaining(deadline))
                }
            # Peers owed queued read receipts are delivered to in the same
            # visit, so they are prioritised alongside message recipients.
            targets |= {entry.to for entry in self.mailbox.receipt_outbox_list()}
            # Peers heard only through exchange come after directly heard
            # ones inside each group, so second-hand entries cannot crowd
            # out reachable peers.
            peers.sort(
                key=lambda p: (p.destination_hash not in targets, p.via_exchange)
            )
            if max_peers is not None:
                peers = peers[:max_peers]
            for peer in peers:
                if _past(deadline):
                    break
                moved = self._flush_peer(
                    peer,
                    timeout,
                    respect_backoff=respect_backoff,
                    message_id=message_id,
                    deadline=deadline,
                )
                summary["delivered"] += moved["delivered"]
                summary["deposited"] += moved["deposited"]
                summary["receipts"] += moved.get("receipts", 0)
                if _past(deadline):
                    break
                summary["received"] += self._collect_mail(
                    peer, timeout, deadline=deadline
                )
        except TimeoutError:
            # A mailbox lock wait ran past the deadline: end the round
            # with what it moved so far; the entries stay queued for a
            # later round.
            log.debug("mailbox lock busy past deadline; ending flush round")
            return summary
        finally:
            self._mail_lock.release()
        # Receipts for messages a reader displayed but could not
        # receipt itself (a one-shot `tau messages` shares this
        # data directory with the serving node and cannot start a
        # second Reticulum instance on its listen port).  A targeted
        # retry touches only its own entry, so it skips this sweep.
        # Flushed after the mail lock is released: resolving an
        # unknown sender can wait seconds for discovery, and that
        # wait must not stall other mail rounds.
        if to is None and message_id is None:
            summary["receipts"] += self._flush_read_receipts()
            # Deferred local edits retry here, on the same round that
            # just moved the mail: a confirmed edit whose final check
            # timed out applies once its siblings have resolved.
            self._retry_pending_local_edits(deadline=deadline)
        return summary

    def _flush_peer(
        self,
        peer: Peer,
        timeout: float,
        *,
        respect_backoff: bool = True,
        message_id: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> Dict[str, int]:
        moved = {"delivered": 0, "deposited": 0, "receipts": 0}
        if respect_backoff:
            due = self.mailbox.due_outbox(
                to=peer.destination_hash, timeout=_remaining(deadline)
            )
        else:
            due = self.mailbox.outbox_list(
                to=peer.destination_hash, timeout=_remaining(deadline)
            )
        if message_id is not None:
            due = [entry for entry in due if entry.id == message_id]
        # A scheduled message never goes early: the not-before time is
        # the sender's instruction, not retry pacing, so even a
        # backoff-ignoring round (a fresh announce, `tau outbox retry`,
        # a delivery wait) leaves it queued until its time comes.
        now = time.time()
        due = [entry for entry in due if not entry.is_scheduled(now)]
        if peer.caps and "mail" not in peer.caps:
            # A pre-mail peer can still receive direct messages, just not
            # hold or hand over sealed envelopes.
            for entry in due:
                if _past(deadline):
                    return moved
                if self._deliver_entry(peer, entry, timeout, deadline=deadline):
                    moved["delivered"] += 1
            if message_id is None:
                moved["receipts"] = self._flush_receipts(peer, timeout)
            return moved

        for entry in due:
            if _past(deadline):
                return moved
            if self._deliver_entry(peer, entry, timeout, deadline=deadline):
                moved["delivered"] += 1

        for entry in self.mailbox.outbox_list(timeout=_remaining(deadline)):
            if _past(deadline):
                return moved
            if entry.to == peer.destination_hash:
                continue
            if message_id is not None and entry.id != message_id:
                continue
            if entry.is_scheduled(now):
                # A sealed copy deposited early could reach the
                # recipient before the scheduled time, so scheduled
                # entries are never deposited ahead of schedule either.
                continue
            holders = {
                holder: deposited_at
                for holder, deposited_at in entry.held_by.items()
                if now - deposited_at < _HOLDER_RECORD_TTL
            }
            if (
                len(holders) >= MAX_HOLDERS_PER_MESSAGE
                and peer.hexhash not in holders
            ):
                continue
            last_deposit = holders.get(peer.hexhash)
            if last_deposit is not None and now - last_deposit < _DEPOSIT_RETRY_AFTER:
                continue
            if self._deposit_entry(peer, entry, timeout, deadline=deadline):
                moved["deposited"] += 1
        if message_id is None:
            moved["receipts"] = self._flush_receipts(peer, timeout)
        return moved

    def _still_queued(self, message_id: str, timeout: Optional[float] = None) -> bool:
        """True if the outbox still holds this entry, reloaded from disk.

        The sweep works from a snapshot, so a cancel can land after the
        snapshot was taken; each delivery attempt re-checks instead of
        trusting the snapshot.  A send already in flight cannot be
        recalled — cancelling only stops future attempts.  With
        ``timeout`` set, the wait for the mailbox lock is bounded by
        it: when the lock cannot be acquired in time the entry is
        treated as still queued, so a caller with its own deadline
        reports expiry instead of blocking past it.
        """
        try:
            with self.mailbox.transaction(timeout=timeout):
                return self.mailbox.get_outbox(message_id) is not None
        except TimeoutError:
            return True

    def _queued_version_matches(
        self,
        message_id: str,
        *,
        text: str,
        edited_at: Optional[float],
        timeout: Optional[float] = None,
    ) -> bool:
        """True if the outbox still holds this entry with this version.

        The sweep works from a snapshot, so an edit can cancel and
        re-queue the leg under the same id with new text after the
        snapshot was taken; the re-queue changes the text (and the
        edit timestamp), so a delivery holding the earlier version
        aborts instead of sending stale text — the replacement
        delivers in a later round.  With ``timeout`` set, a lock wait
        that times out treats the entry as matching (the same
        fail-open as :meth:`_still_queued`): the post-delivery
        removal re-checks before deleting anything.
        """
        try:
            with self.mailbox.transaction(timeout=timeout):
                current = self.mailbox.get_outbox(message_id)
                if current is None:
                    return False
                return (
                    current.text == text and current.edited_at == edited_at
                )
        except TimeoutError:
            return True

    def _remove_queued_version(
        self,
        message_id: str,
        *,
        text: str,
        edited_at: Optional[float],
        timeout: Optional[float] = None,
        block_retract_id: Optional[str] = None,
        discard_sent: bool = False,
    ) -> bool:
        """Remove the queued entry only if it still carries this version.

        A replacement that landed while a send was in flight keeps its
        entry: removing by id alone would delete the edited text the
        recipient has not seen yet.  Returns False when the entry is
        gone or a replacement landed; the caller leaves the replacement
        queued for a later round.

        With ``discard_sent`` set, the leg's sent record is forgotten
        in the same save as the removal, so a failed save leaves both
        for a later attempt instead of stranding the record.

        With ``block_retract_id`` set, the leg is being dropped
        finally, not delivered: the cleanup-blocked marker for that
        retract is written in the same transaction as the removal, so
        a failed save keeps the leg queued instead of losing the
        failure record — and a replacement landing first writes no
        marker, since the replacement leg is still queued.
        """
        with self.mailbox.transaction(timeout=timeout):
            current = self.mailbox.get_outbox(message_id)
            if current is None:
                return False
            if current.text != text or current.edited_at != edited_at:
                return False
            if block_retract_id is not None:
                self.mailbox._record_retract_cleanup_blocked_locked(
                    block_retract_id
                )
            return self.mailbox.remove_outbox(
                message_id, discard_sent=discard_sent
            )

    def _queued_group_recipient_removed(
        self, group_id: str, recipient_hexhash: str
    ) -> bool:
        """True when *recipient* is positively no longer a member of
        the live group continuing *group_id*.

        A roster change retires the old id, so the leg's own roster
        still names the removed member — only the live successor's
        roster tells the truth.  Fail open: an unknown group, a
        successor that cannot be found, or a store read that fails
        means the leg delivers as today; only a positively-known
        removal drops a leg, never a lookup miss.
        """
        try:
            successor = self.groups.successor(group_id)
        except OSError:
            return False
        if successor is None:
            return False
        members = [
            str(member).lower() for member in (successor.get("members") or [])
        ]
        return str(recipient_hexhash).lower() not in members

    def _current_group_topic(
        self, group_id: Optional[str]
    ) -> Optional[Tuple[str, Optional[float]]]:
        """The topic a queued group message should carry on retry, with
        the time it was set (``None`` when unknown).

        Read from the store at delivery time, so a topic set or cleared
        after queueing travels with the retry.  Returns ``None`` when the
        group is gone (deleted, or roster-changed into a successor) or the
        store cannot be read: the retry then omits the topic, and the
        recipient keeps its own, rather than treating it as a clear.
        """
        if not group_id:
            return None
        try:
            # find() reloads from disk, so a topic set by another
            # process (``tau group topic`` while serving) is seen.
            group = self.groups.find(group_id)
        except (ValueError, OSError):  # unknown group, or unreadable store
            return None
        if group is None:
            return None
        topic_at = group.get("topic_sent_at")
        return (
            str(group.get("topic", "") or ""),
            float(topic_at) if isinstance(topic_at, (int, float)) else None,
        )

    def _current_group_announcements(
        self, group_id: Optional[str]
    ) -> Optional[Tuple[bool, Optional[float]]]:
        """The announcements setting a queued group message should carry,
        with the time it was set (``None`` when unknown).

        Read from the store at delivery time, so a setting changed
        after queueing travels with the retry.  Returns ``None`` when
        the group is gone or the store cannot be read: the retry then
        carries no setting, and the recipient keeps its own, rather
        than treating it as a lift.
        """
        if not group_id:
            return None
        try:
            # find() reloads from disk, so a setting changed by
            # another process (``tau group announcements`` while
            # serving) is seen.
            group = self.groups.find(group_id)
        except (ValueError, OSError):  # unknown group, or unreadable store
            return None
        if group is None:
            return None
        ann_at = group.get("announcements_sent_at")
        return (
            bool(group.get("announcements_only", False)),
            float(ann_at) if isinstance(ann_at, (int, float)) else None,
        )

    def _canonical_edit_text(
        self,
        group: Optional[Dict[str, Any]],
        author_hash: str,
        record: Dict[str, Any],
    ) -> Optional[str]:
        """Canonical text for an edited vote or close whose display text is fixed.

        A member's vote or close is not a post, but its display text
        must stay the canonical rendering: an edit of a vote — live,
        or pending against a copy that had not landed yet — cannot
        replace that rendering with arbitrary content, or the vote
        exemption smuggles a post into the group.  The same holds
        for a close stored under a retired group id: the close was
        sanitized to the canonical text on receipt, and an edit —
        live, or pending against a copy that had not landed yet —
        cannot replace it, or the retired-group refusal is bypassed
        by editing the close afterward.  A failed retired-group
        lookup fails closed: it keeps the canonical text rather
        than reading as "not retired" and letting the edit through.
        Returns the canonical text when the record is a non-creator
        member's vote or close in an announcements-only group, or a
        poll close under a retired group id, else None (the edit
        applies normally).  Ordinary messages keep their edits,
        including ones sent before the restriction.
        """
        if record.get("poll_close") is not None:
            group_id = record.get("group")
            if isinstance(group_id, str) and group_id:
                get_retired = getattr(
                    self.groups, "get_retired", None
                )
                if get_retired is not None:
                    try:
                        retired = get_retired(group_id)
                    except Exception:
                        # Unknown, not "not retired": fail closed
                        # and keep the canonical text.
                        return "closed the poll"
                    if retired is not None:
                        return "closed the poll"
        if not (group or {}).get("announcements_only"):
            return None
        if (author_hash or "").lower() == (group.get("creator") or "").lower():
            return None
        if (
            record.get("poll_vote") is None
            and record.get("poll_unvote") is None
            and record.get("poll_close") is None
        ):
            return None
        return self._announcements_vote_text(
            group["id"],
            record.get("poll_vote"),
            record.get("poll_unvote"),
            record.get("poll_close"),
        )

    def _announcements_vote_text(
        self,
        group_id: str,
        poll_vote: Optional[Dict[str, Any]],
        poll_unvote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Display text for a member's vote, unvote or close in an announcements-only group.

        A vote is not a post, but its marker must not smuggle one
        in: a member can attach a valid vote to arbitrary text, a
        pin, or a quote, and the receive check lets the marker
        through.  So the stored copy is rewritten to the vote
        itself — the canonical ``voted: <option>`` rendering when
        the poll is known locally (``withdrew vote`` for an unvote,
        and ``closed the poll`` for a close), empty when it is not.
        An empty rendering is never stored: the inbox needs text, so
        a vote whose poll is not known yet fails the append and the
        sender retries once the poll arrives.  The tally reads
        ``poll_vote`` / ``poll_unvote`` / ``poll_close``, never this
        text, so the vote still counts exactly like a direct one.
        """
        if poll_close is not None:
            return "closed the poll"
        if poll_unvote is not None:
            return "withdrew vote"
        if poll_vote is None:
            return ""
        target = poll_vote.get("target") or {}
        author = target.get("author")
        sent_at = target.get("sent_at")
        if not isinstance(author, str) or not isinstance(sent_at, (int, float)):
            return ""
        try:
            history = self.inbox.list_messages(
                limit=None, group=group_id, direction=None
            )
        except Exception:
            return ""
        for record in history:
            if not is_group_poll(record):
                continue
            identity = poll_identity(record, self.destination_hexhash)
            if identity is None:
                continue
            if identity[0] != author.lower() or identity[1] != float(sent_at):
                continue
            options = record.get("poll_options") or []
            chosen = poll_vote.get("options")
            if (
                isinstance(chosen, list)
                and chosen
                and all(
                    isinstance(item, int)
                    and not isinstance(item, bool)
                    and 0 <= item < len(options)
                    for item in chosen
                )
            ):
                return "voted: " + ", ".join(
                    options[item] for item in sorted(set(chosen))
                )
            option = poll_vote.get("option")
            if isinstance(option, int) and 0 <= option < len(options):
                return f"voted: {options[option]}"
            return ""
        return ""

    def _cancel_queued_edits(
        self,
        target_id: str,
        *,
        group_id: Optional[str] = None,
        exclude_edit_id: Optional[str] = None,
    ) -> List[str]:
        """Cancel still-queued edits of *target_id*; returns cancelled ids.

        A newer edit supersedes a still-queued one for the same
        message: the older edit's legs are dropped so the sweep never
        spends sends on text the editor has already replaced.  The
        receiver's newer-than-existing guard would order them anyway;
        this just avoids the extra legs.  Group-scoped when *group_id*
        is given, so a DM edit never cancels a group edit of a
        different copy.  Legs of the edit named by *exclude_edit_id*
        are never cancelled: a group fan-out queues one leg per
        member, and a later leg must not drop the legs queued before
        it for the same edit.
        """
        cancelled: List[str] = []
        cancelled_edit_ids: Set[str] = set()
        # The leg removals and the abort share one transaction: a
        # flush claiming a deferred apply must never observe the
        # legs gone while the record is still eligible — that
        # intermediate state would apply an edit that did not reach
        # every member.
        with self.mailbox.transaction():
            for entry in self.mailbox.outbox_list():
                edit = getattr(entry, "edit", None)
                if not isinstance(edit, dict):
                    continue
                if edit.get("target") != target_id:
                    continue
                if (
                    exclude_edit_id is not None
                    and edit.get("edit_id") == exclude_edit_id
                ):
                    continue
                if group_id is None:
                    if entry.group_id is not None:
                        continue
                elif entry.group_id != group_id:
                    continue
                if self.mailbox.remove_outbox(entry.id):
                    cancelled.append(entry.id)
                    if isinstance(edit.get("edit_id"), str):
                        cancelled_edit_ids.add(edit["edit_id"])
            # A superseded edit is aborted: a deferred local apply for
            # it must never land — the newer edit owns the local copy
            # now.  Marking it aborted also refuses a record inserted
            # afterwards for the same edit.
            for cancelled_edit_id in cancelled_edit_ids:
                self.mailbox.abort_pending_local_edit(cancelled_edit_id)
        return cancelled

    def _queued_edit_siblings(
        self,
        edit_id: str,
        *,
        exclude: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> List[Any]:
        """Still-queued entries carrying the same edit id.

        Group-edit legs share one edit id, so the siblings of a leg
        are the other members' legs for the same edit.  A DM edit has
        no siblings: one peer, one leg.

        A leg whose stored payload did not survive still belongs to
        the edit — its id is kept as a hint (see
        ``OutboxEntry.group_edit_id``) — so match on that too: a
        corrupt sibling must still block the local edit until the
        fan-out resolves, or the sender sees an edit its recipient
        never received.  With a deadline the mailbox-lock wait is
        bounded by it (``TimeoutError`` when the budget is spent).
        """
        siblings: List[Any] = []
        for candidate in self.mailbox.outbox_list(
            timeout=_remaining(deadline)
        ):
            if exclude is not None and candidate.id == exclude:
                continue
            if getattr(candidate, "group_edit_id", None) == edit_id:
                siblings.append(candidate)
        return siblings

    def _block_retract_cleanup(
        self, retract: Dict[str, Any], *, timeout: Optional[float] = None
    ) -> bool:
        """Durably block local cleanup for a retract whose fan-out failed.

        A leg of the retract was finally refused, rejected, unusable,
        or expired, so a member still holds the message: when the last
        queued leg delivers, the sweep must not drop the sender's
        local copies merely because no sibling legs remain queued
        (see :meth:`_deliver_queued_retract`). The marker lives in the
        mailbox, so it survives across sweep rounds. Returns True when
        the marker was recorded; False when there was no id to record
        or the write failed — the caller must then keep the leg queued
        (or retry the write) instead of treating the fan-out as
        failed-finally. A leg dropped inside the sweep does not take
        this path: :meth:`_remove_queued_version` writes its marker in
        the same transaction as the removal, so a failed write keeps
        the leg instead of losing the failure record.
        """
        retract_id = retract.get("retract_id")
        if not isinstance(retract_id, str) or not retract_id:
            return False
        try:
            self.mailbox.record_retract_cleanup_blocked(
                retract_id, timeout=timeout
            )
        except (TimeoutError, OSError) as exc:
            log.warning(
                "Could not record blocked retract cleanup for %s: %s",
                retract_id,
                exc,
            )
            return False
        return True

    def _queued_retract_siblings(
        self,
        retract_id: str,
        *,
        exclude: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> List[Any]:
        """Still-queued entries carrying the same retract id.

        Group-retract legs share one retract id, so the siblings of a
        leg are the other members' legs for the same retract.  A DM
        retract has no siblings: one peer, one leg.

        A leg whose stored payload did not survive still belongs to
        the retract — its id is kept as a hint (see
        ``OutboxEntry.group_retract_id``) — so match on that too: a
        corrupt sibling must still block the local cleanup until the
        fan-out resolves, or the sender sees a retract its recipient
        never received.  With a deadline the mailbox-lock wait is
        bounded by it (``TimeoutError`` when the budget is spent).
        """
        siblings: List[Any] = []
        for candidate in self.mailbox.outbox_list(
            timeout=_remaining(deadline)
        ):
            if exclude is not None and candidate.id == exclude:
                continue
            if getattr(candidate, "group_retract_id", None) == retract_id:
                siblings.append(candidate)
        return siblings

    def _record_sent_group_retract_locally(
        self,
        target_id: str,
        group_id: str,
        target_sent_at: Optional[float],
        target_author: Optional[str] = None,
    ) -> Tuple[Optional[Dict[str, Any]], List[str]]:
        """Drop this node's own copies of a retracted group send.

        Mirrors the live path in :meth:`send_group_retraction` /
        :func:`tau.cli._retract_group_message`: the inbox record and
        every leg's sent record go, and the group-retraction marker is
        recorded so the serving console drops its legs.  Returns the
        removed inbox record (for the ``on_retract`` callback) and any
        local errors — a caller that sees errors keeps the queued leg
        for a later round instead of losing the retry state.  A record
        that is already gone is fine: the copies are already dropped.
        """
        local_errors: List[str] = []
        removed: Optional[Dict[str, Any]] = None
        try:
            own_hash = self.destination_hexhash
        except NodeError:  # pragma: no cover - a started node has one
            own_hash = ""
        if target_author and own_hash and target_author != own_hash:
            # A moderator retract: the target is this node's received
            # copy of another member's message, not a send of its own.
            # Delete that copy and record no sent-group marker — this
            # node sent nothing to cancel.
            moderated: Optional[Dict[str, Any]] = None
            try:
                resolved = self.inbox.resolve(target_id)
            except ValueError:
                resolved = None
            if (
                resolved is not None
                and resolved.get("direction") == "in"
                and resolved.get("group") == group_id
                and resolved.get("destination") == target_author
            ):
                moderated = resolved
            elif isinstance(target_sent_at, (int, float)) and not isinstance(
                target_sent_at, bool
            ):
                moderated = self.inbox.find_group_message(
                    group_id, target_author, float(target_sent_at)
                )
            if moderated is not None:
                try:
                    removed = self.inbox.delete_authorized(
                        str(moderated["id"]),
                        direction="in",
                        destination=target_author,
                    )
                except InboxError as exc:
                    if not str(exc).startswith("unknown message"):
                        log.warning("Could not delete moderated copy: %s", exc)
                        local_errors.append(f"inbox copy not deleted: {exc}")
            if removed is not None and self.on_retract is not None:
                try:
                    self.on_retract(removed)
                except Exception:  # pragma: no cover - console callback
                    log.warning("on_retract callback failed", exc_info=True)
            return removed, local_errors
        try:
            record = self.inbox.resolve(target_id)
        except ValueError:
            record = None
        leg_ids: List[str] = []
        own_record = (
            record is not None
            and record.get("direction") == "out"
            and record.get("group") == group_id
        )
        if own_record:
            leg_ids = list(record.get("leg_ids") or [])
        if not leg_ids:
            leg_ids = [target_id]
        try:
            # The inbox record goes last: it is the only persisted
            # list of this send's leg ids, so a retry that found it
            # gone could not discard the remaining sent records.
            for leg_id in leg_ids:
                self.mailbox.discard_sent(str(leg_id))
            if (
                isinstance(target_sent_at, (int, float))
                and not isinstance(target_sent_at, bool)
            ):
                self.mailbox.record_sent_group_retraction(
                    group_id, float(target_sent_at)
                )
        except Exception as exc:
            log.warning("Could not drop sent group records: %s", exc)
            local_errors.append(f"sent records not dropped: {exc}")
        if own_record and not local_errors:
            # Only this node's own sent record for this group names
            # the send: resolve() matches the wire id alone, so after
            # the sent copy is pruned it can return an inbound record
            # instead — deleting that would drop a received message.
            try:
                removed = self.inbox.delete(str(record["id"]))
            except InboxError as exc:
                if str(exc).startswith("unknown message"):
                    removed = None
                else:
                    log.warning("Could not delete sent group copy: %s", exc)
                    local_errors.append(f"inbox copy not deleted: {exc}")
        if removed is not None and self.on_retract is not None:
            try:
                self.on_retract(removed)
            except Exception:  # pragma: no cover - console callback
                log.warning("on_retract callback failed", exc_info=True)
        return removed, local_errors

    def _drop_queued_edit(
        self, entry: Any, *, deadline: Optional[float] = None
    ) -> None:
        """Drop a queued edit leg that can never deliver.

        A corrupt stored payload, a refusal, or a member running a
        version without group edits: the leg leaves the outbox now
        instead of lingering until its TTL.  A mailbox lock that stays
        busy leaves the leg for a later round.
        """
        try:
            self._remove_queued_version(
                entry.id,
                text=entry.text,
                edited_at=getattr(entry, "edited_at", None),
                timeout=_remaining(deadline),
            )
        except TimeoutError:
            log.debug(
                "Could not drop queued edit %s: mailbox lock busy; "
                "leaving it for a later round",
                entry.id,
            )

    def _drop_queued_edit_siblings(
        self,
        edit_id: str,
        *,
        exclude: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> None:
        """Drop the still-queued sibling legs of one group edit.

        A refusal of one leg is final for the whole fan-out: the edit
        can no longer complete, so the other members' legs go with it
        instead of lingering until their TTL.  Each drop is
        deadline-bounded and tolerates a busy mailbox lock, like
        :meth:`_drop_queued_edit`.
        """
        try:
            siblings = self._queued_edit_siblings(
                edit_id, exclude=exclude, deadline=deadline
            )
        except TimeoutError:
            log.debug(
                "Could not list queued edit siblings for %s: mailbox "
                "lock busy; leaving them for a later round",
                edit_id,
            )
            return
        for sibling in siblings:
            self._drop_queued_edit(sibling, deadline=deadline)

    def _drop_failed_group_edit_leg(
        self,
        entry: Any,
        *,
        edit_id: Optional[str],
        deadline: Optional[float] = None,
    ) -> bool:
        """Drop a failed group-edit leg and its siblings, atomically.

        One mailbox transaction covers the version check, the sibling
        lookup and every removal: either the leg and its siblings all
        go, or — when the lock stays busy past the deadline — nothing
        does and a later round retries the delivery and the cleanup.
        A failed leg is never removed while a sibling survives to
        deliver later and apply the local edit for a partial fan-out.

        ``edit_id`` is the edit the leg belongs to (from the
        validated payload, or the hint kept for a corrupt one);
        ``None`` matches siblings by group, signed send time and
        replacement text instead.  A replacement that landed while
        the send was in flight keeps its leg.  Returns True when the
        leg was dropped.  Dropping the leg aborts the whole edit, so
        a deferred local apply for it goes too: the sender's copies
        must not show an edit a member never received.
        """
        aborted_ids: Set[str] = set()
        if edit_id is not None:
            aborted_ids.add(edit_id)
        dropped = False
        try:
            with self.mailbox.transaction(timeout=_remaining(deadline)):
                current = self.mailbox.get_outbox(entry.id)
                if current is not None and (
                    current.text == entry.text
                    and current.edited_at
                    == getattr(entry, "edited_at", None)
                ):
                    self._drop_queued_edit(entry, deadline=deadline)
                    if edit_id is not None:
                        self._drop_queued_edit_siblings(
                            edit_id, exclude=entry.id, deadline=deadline
                        )
                    else:
                        try:
                            candidates = self.mailbox.outbox_list(
                                timeout=_remaining(deadline)
                            )
                        except TimeoutError:
                            log.debug(
                                "Could not list queued edit siblings for "
                                "%s: mailbox lock busy; leaving them for a "
                                "later round",
                                entry.id,
                            )
                            candidates = []
                        for sibling in candidates:
                            other = getattr(sibling, "edit", None)
                            if (
                                sibling.id != entry.id
                                and sibling.group_id == entry.group_id
                                and isinstance(other, dict)
                                and entry.sent_at is not None
                                and other.get("sent_at") == entry.sent_at
                                and sibling.text == entry.text
                            ):
                                if sibling.group_edit_id is not None:
                                    aborted_ids.add(sibling.group_edit_id)
                                self._drop_queued_edit(
                                    sibling, deadline=deadline
                                )
                    dropped = True
                # Dropping the leg aborts the whole edit, so a
                # deferred local apply for it goes too — inside this
                # same transaction, so a lock that goes busy
                # afterwards cannot strand the record while the legs
                # are gone.  (A version mismatch means a replacement
                # superseded the edit; its apply belongs to the
                # replacement now.  A leg already gone was cancelled
                # by a path that drops the record itself.)
                if aborted_ids:
                    for aborted_id in aborted_ids:
                        self.mailbox.abort_pending_local_edit(aborted_id)
                elif entry.sent_at is not None:
                    # No id survived anywhere for this edit: match
                    # its deferred apply by replacement text and
                    # signed send time.
                    self.mailbox.drop_pending_local_edits_by_text(
                        entry.text, entry.sent_at
                    )
        except TimeoutError:
            log.debug(
                "Could not drop failed group edit leg %s: mailbox "
                "lock busy; leaving it for a later round",
                entry.id,
            )
            return False
        return dropped

    def _record_sent_edit_locally(
        self,
        target_id: str,
        cleaned: str,
        edited_at: float,
        *,
        peer_hex: str,
    ) -> List[str]:
        """Apply a sent edit to this node's own copies; returns local errors.

        Mirrors the live paths in :meth:`send_edit` /
        :meth:`send_group_edit`: the inbox record and every leg's sent
        record take the new text, guarded so an older edit never
        rewinds a newer one.  A serving console learns through the
        same ``on_edit`` callback an inbound edit uses — one record per
        leg, keyed by that leg's wire id and recipient, exactly as the
        console's own group-edit path records them.  Nothing is
        published when the local copies did not update: the console
        must not show new text the node itself does not hold.
        """
        local_errors: List[str] = []
        try:
            record = self.inbox.resolve(target_id)
        except ValueError:
            record = None
        leg_ids: List[str] = []
        if record is not None:
            leg_ids = list(record.get("leg_ids") or [])
        if not leg_ids:
            leg_ids = [target_id]
        try:
            self.inbox.apply_edit(
                target_id,
                cleaned,
                edited_at=edited_at,
                newer_than_existing=True,
            )
        except (InboxError, OSError) as exc:
            # apply_edit turns a failed persist into InboxError, but
            # the inbox transaction itself can still raise OSError —
            # a lock file that cannot be opened, a reload that cannot
            # read — and that is a local failure too, not a reason
            # for the caller to lose the edit: report it the same way.
            log.warning("Could not record sent edit: %s", exc)
            local_errors.append(f"inbox copy not updated: {exc}")
        for leg_id in leg_ids:
            try:
                self.mailbox.update_sent_text(
                    str(leg_id), cleaned, edited_at=edited_at
                )
            except (MailboxError, OSError) as exc:
                log.warning("Could not update sent edit: %s", exc)
                local_errors.append(f"sent copy not updated: {exc}")
        if local_errors or self.on_edit is None:
            return local_errors
        # The recipient of each leg comes from its sent record; a DM
        # leg names its peer directly, and a group leg whose sent
        # record is gone (pruned) has no console entry to update.
        sent_to: Dict[str, str] = {}
        try:
            for sent in self.mailbox.sent_list():
                if sent.get("id") in leg_ids and isinstance(
                    sent.get("to"), str
                ):
                    sent_to[sent["id"]] = sent["to"]
        except Exception:
            log.debug(
                "Could not read sent records for edit publish",
                exc_info=True,
            )
        for leg_id in leg_ids:
            destination = sent_to.get(leg_id)
            if destination is None:
                if len(leg_ids) == 1 and peer_hex:
                    destination = peer_hex
                else:
                    continue
            try:
                self.on_edit(
                    {
                        "target": leg_id,
                        "text": cleaned,
                        "edited_at": edited_at,
                        "direction": "out",
                        "destination": destination,
                    }
                )
            except Exception:  # pragma: no cover - console callback
                log.warning("on_edit callback failed", exc_info=True)
        return local_errors

    def _claim_pending_local_edit(
        self, edit_id: str, *, deadline: Optional[float] = None
    ) -> Optional[Dict[str, Any]]:
        """Claim a deferred local edit for this round, atomically.

        One mailbox transaction covers the whole decision: confirm
        the record still exists, check for queued siblings, and —
        only when none remain — drop the record, so the caller owns
        the apply.  A cancellation, prune, or live-send abort that
        drops the record first wins the race instead: the claim
        finds no record and the edit never applies.  A sibling still
        queued leaves the record for a later round.  Returns the
        claimed record, or None when there is nothing to apply.
        Raises ``TimeoutError`` when the mailbox lock stays busy
        past the deadline.
        """
        with self.mailbox.transaction(timeout=_remaining(deadline)):
            record = next(
                (
                    item
                    for item in self.mailbox.pending_local_edits()
                    if item.get("edit_id") == edit_id
                ),
                None,
            )
            if record is None:
                return None
            siblings = self._queued_edit_siblings(
                edit_id, deadline=deadline
            )
            if siblings:
                return None
            self.mailbox.drop_pending_local_edit(edit_id)
            return dict(record)

    def _is_terminal_local_edit(self, target: str) -> bool:
        """True when a deferred local apply can never succeed.

        A file record carries no text, so an edit naming one fails
        on every round.  A target that no longer resolves is not
        terminal here: its apply reports no error (nothing to
        update), so the record is dropped by the caller already.
        """
        try:
            record = self.inbox.resolve(target)
        except ValueError:
            return False
        return record.get("kind") == "file"

    def _retry_pending_local_edits(
        self, *, deadline: Optional[float] = None
    ) -> None:
        """Apply deferred local edits whose fan-out has resolved.

        A confirmed edit whose final-sibling check timed out leaves
        a pending record instead of updating the local copies: the
        next round claims it — confirming in one transaction that
        the record still exists and no sibling leg remains — and
        applies the edit, without resending it.  A sibling still
        queued keeps the record for a later round; an edit aborted
        since has its record dropped by the abort path, so the claim
        finds nothing and it never applies here.  A local apply
        that reports errors keeps its record for a later round
        instead of dropping it: the edited-time guards make a
        re-apply of the copies that did update safe.  An OSError
        escaping the apply is treated the same way — the record is
        restored, never lost with the claim.  An apply that can
        never succeed (its target is a file record, which carries
        no text) is dropped instead of restored, so it cannot
        retry forever.  A lock that stays busy past the deadline
        leaves the records for a later round.
        """
        for pending in self.mailbox.pending_local_edits():
            if _past(deadline):
                return
            edit_id = pending.get("edit_id")
            if not isinstance(edit_id, str):
                continue
            try:
                claimed = self._claim_pending_local_edit(
                    edit_id, deadline=deadline
                )
            except TimeoutError:
                return
            if claimed is None:
                continue
            target = claimed.get("target")
            text = claimed.get("text")
            sent_at = claimed.get("sent_at")
            peer_hex = claimed.get("peer_hex")
            if (
                not isinstance(target, str)
                or not target
                or not isinstance(text, str)
                or not text
                or not isinstance(sent_at, (int, float))
                or not isinstance(peer_hex, str)
                or not peer_hex
            ):
                log.warning(
                    "Dropping malformed deferred local apply for edit %s",
                    edit_id,
                )
                continue
            try:
                errors = self._record_sent_edit_locally(
                    target,
                    text,
                    float(sent_at),
                    peer_hex=peer_hex,
                )
            except OSError as exc:
                # A disk failure escaping the local apply (e.g. the
                # inbox lock file could not be opened) must not lose
                # the retry: the claimed record is already dropped,
                # so report it as a failed apply and restore it below.
                log.warning(
                    "Deferred local apply for edit %s failed: %s",
                    edit_id,
                    exc,
                )
                errors = [f"local apply failed: {exc}"]
            if not errors:
                continue
            log.warning(
                "Deferred local apply for edit %s reported: %s",
                edit_id,
                "; ".join(errors),
            )
            if self._is_terminal_local_edit(target):
                # The target can never take the new text — a file
                # record has none — so restoring the record would
                # retry the same failure on every flush.  Drop it
                # instead: the fan-out completed, and the local
                # copies simply keep the file as it was.
                log.warning(
                    "Dropping deferred local apply for edit %s: its "
                    "target can no longer take an edit",
                    edit_id,
                )
                continue
            # The apply failed, so the record goes back for a later
            # round — unless the edit was aborted since the claim,
            # in which case the insertion refuses it.
            try:
                restored = self.mailbox.add_pending_local_edit(
                    claimed,
                    timeout=(
                        _remaining(deadline)
                        if deadline is not None
                        else 0.5
                    ),
                )
            except TimeoutError:
                log.warning(
                    "Deferred local apply for edit %s failed and its "
                    "record could not be restored: mailbox lock busy",
                    edit_id,
                )
            except (MailboxError, OSError) as exc:
                log.warning(
                    "Deferred local apply for edit %s failed and its "
                    "record could not be restored: %s",
                    edit_id,
                    exc,
                )
            else:
                if not restored:
                    log.warning(
                        "Deferred local apply for edit %s failed, but "
                        "its edit was aborted since; not restoring it",
                        edit_id,
                    )

    def _deliver_queued_edit(
        self,
        peer: Peer,
        entry: Any,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> bool:
        """Deliver one queued edit leg; True only on confirmation.

        The retry re-sends the exact bytes signed when the edit was
        first attempted — the same edit id and signed send time — so a
        late or repeated delivery is indistinguishable from a live one
        and the receiver dedupes it by id.  The sender's own copies
        update here, on delivery, so they only ever show an edit that
        landed — and for a group edit only when this was the last
        queued leg for it, so the live path's full-fan-out rule still
        holds.  A serving console learns through the same ``on_edit``
        callback an inbound edit uses.

        An explicit refusal is final: the leg is dropped instead of
        held until its TTL, exactly like a refused queued message —
        and for a group edit its sibling legs go with it, since the
        edit can no longer complete the fan-out the live path would
        have refused.  A member running a version without group edits
        is the same kind of permanent failure.  A transport failure
        records an attempt and leaves the leg queued for the next
        sweep.  A DM edit also rides the sealed relay: the sweep
        deposits it as an edited leg of the original message (see
        _deposit_entry), so an offline peer still gets it from a
        holder.  A group edit rides direct delivery only — there is
        no LXMF or sealed-relay path for it, and no edit is sealed
        into a bundle.
        """
        edit = getattr(entry, "edit", None)
        if not isinstance(edit, dict):
            # Kind "edit" but the payload did not survive storage: it
            # can never deliver, and it must never fall through to the
            # text path and send the replacement as chat.
            log.error(
                "Dropping queued edit %s: stored payload is unusable",
                entry.id,
            )
            if entry.group_id is not None:
                # The corrupt payload took the edit id with it, but
                # the entry keeps it as a hint (see
                # ``OutboxEntry.group_edit_id``).  When even the hint
                # is gone, the sibling legs still share the group, the
                # edit's signed send time and the replacement text, so
                # match on those instead.  Either way a leg that can
                # never deliver aborts the whole edit, like a refusal
                # does — and the leg and its siblings go together, or
                # not at all.
                self._drop_failed_group_edit_leg(
                    entry,
                    edit_id=entry.group_edit_id,
                    deadline=deadline,
                )
            else:
                self._drop_queued_edit(entry, deadline=deadline)
            return False
        try:
            payload_bytes = base64.b64decode(edit["payload_b64"], validate=True)
        except Exception:
            log.error(
                "Dropping queued edit %s: stored payload is not valid base64",
                entry.id,
            )
            if entry.group_id is not None:
                self._drop_failed_group_edit_leg(
                    entry, edit_id=edit["edit_id"], deadline=deadline
                )
            else:
                self._drop_queued_edit(entry, deadline=deadline)
            return False
        try:
            response = self._request(
                peer, REQUEST_DM_EDIT, payload_bytes, timeout, deadline=deadline
            )
        except (PeerRefusedError, NotAMemberError, PeerRejectedError) as exc:
            # A refusal or rejection is final: the peer will not take
            # this edit, so stop retrying rather than holding the leg
            # until its TTL.
            log.warning("Dropping queued edit %s: %s", entry.id, exc)
            if entry.group_id is not None:
                self._drop_failed_group_edit_leg(
                    entry, edit_id=edit["edit_id"], deadline=deadline
                )
            else:
                self._drop_queued_edit(entry, deadline=deadline)
            return False
        except NodeError as exc:
            try:
                self.mailbox.record_attempt(
                    entry.id, error=str(exc), timeout=_remaining(deadline)
                )
            except TimeoutError:
                log.debug(
                    "Could not record failed delivery attempt for %s: "
                    "mailbox lock busy",
                    entry.id,
                )
            return False
        if entry.group_id is not None and not response.get("group_edit"):
            # A member running a version without group edits keeps its
            # copy: the leg can never land, so drop it — and its
            # siblings, since the fan-out can no longer complete.
            log.warning(
                "Dropping queued group edit %s: member runs a version "
                "without group edit",
                entry.id,
            )
            self._drop_failed_group_edit_leg(
                entry, edit_id=edit["edit_id"], deadline=deadline
            )
            return False
        if entry.group_id is None and response.get("edited") is False:
            # The peer had no copy, or a newer edit already landed:
            # the local copy must not change either, exactly as on the
            # live path.
            self._drop_queued_edit(entry, deadline=deadline)
            return False
        # Confirmed: drop the leg, then update the local copies when
        # no sibling leg for this edit remains — a group edit's local
        # copies change only on a full fan-out.  The removal runs
        # first, so two legs delivering concurrently cannot both see
        # each other as outstanding and leave the local copy stale;
        # applying twice is harmless (the guards order by signed time).
        self._delivered_ids.append(entry.id)
        try:
            self.mailbox.record_delivered(
                entry.id,
                timeout=_remaining(deadline),
                via="direct",
            )
            removed = self._remove_queued_version(
                entry.id,
                text=entry.text,
                edited_at=getattr(entry, "edited_at", None),
                timeout=_remaining(deadline),
            )
            if not removed:
                # A replacement landed while the send was in flight:
                # the receiver holds this version, and the edited
                # replacement stays queued for a later round instead
                # of being deleted with it.
                log.info(
                    "Delivered queued edit %s but a replacement is "
                    "queued under the same id; leaving it for a later "
                    "round",
                    entry.id,
                )
                return True
        except TimeoutError:
            # The delivery is confirmed, so report success; the entry
            # stays queued and a later round re-delivers it (the peer
            # dedupes by message id) and retries the bookkeeping.
            log.warning(
                "Delivered queued edit %s but the mailbox lock stayed "
                "busy; leaving it queued for a later round",
                entry.id,
            )
            return True
        try:
            siblings = self._queued_edit_siblings(
                edit["edit_id"], exclude=entry.id, deadline=deadline
            )
        except TimeoutError:
            # The deadline is spent, but the lock may only be busy
            # for a moment: one short grace retry before giving up
            # the local update.  Without it, a confirmed delivery
            # whose leg is already removed would leave the sender's
            # copies stale with no later round to repeat the check.
            try:
                siblings = self._queued_edit_siblings(
                    edit["edit_id"],
                    exclude=entry.id,
                    deadline=time.monotonic() + 0.5,
                )
            except TimeoutError:
                # The mailbox lock stayed busy, so the fan-out cannot
                # be proven complete: defer the local update instead
                # of skipping it.  The record survives restarts; the
                # next flush retries the check and applies the edit
                # once no sibling legs remain queued, without
                # resending it.  An edit aborted since has its record
                # dropped by the abort path, so it never applies — and
                # the insertion itself refuses an edit the abort
                # marked, so a cancellation that landed between the
                # timed-out check and this insertion cannot resurrect
                # it.
                try:
                    recorded = self.mailbox.add_pending_local_edit(
                        {
                            "edit_id": edit["edit_id"],
                            "target": edit["target"],
                            "text": edit["text"],
                            "sent_at": float(edit["sent_at"]),
                            "peer_hex": entry.to_hex,
                        },
                        timeout=0.5,
                    )
                except TimeoutError:
                    log.warning(
                        "Delivered queued edit %s but the mailbox lock "
                        "stayed busy; could not defer the local update "
                        "either, so the sender's copies stay stale",
                        entry.id,
                    )
                except (MailboxError, OSError) as exc:
                    log.warning(
                        "Could not defer the local update for delivered "
                        "queued edit %s: %s",
                        entry.id,
                        exc,
                    )
                else:
                    if recorded:
                        log.warning(
                            "Delivered queued edit %s but the mailbox "
                            "lock stayed busy; deferring the local "
                            "update until a later round",
                            entry.id,
                        )
                    else:
                        log.warning(
                            "Delivered queued edit %s but its edit was "
                            "aborted since; not deferring the local "
                            "update",
                            entry.id,
                        )
                return True
        if not siblings:
            local_errors = self._record_sent_edit_locally(
                edit["target"],
                edit["text"],
                float(edit["sent_at"]),
                peer_hex=entry.to_hex,
            )
            if local_errors:
                # The local apply failed (e.g. the inbox lock or reload
                # failed), so the pending record must survive for a
                # later flush to retry. Keep an existing record, or
                # persist one for this confirmed edit. The insertion
                # refuses an edit aborted since its legs went.
                try:
                    self.mailbox.add_pending_local_edit(
                        {
                            "edit_id": edit["edit_id"],
                            "target": edit["target"],
                            "text": edit["text"],
                            "sent_at": float(edit["sent_at"]),
                            "peer_hex": entry.to_hex,
                        },
                        timeout=_remaining(deadline) or 0.5,
                    )
                except (TimeoutError, MailboxError, OSError) as exc:
                    log.warning(
                        "Could not retain pending local edit %s after a "
                        "failed local apply: %s",
                        edit["edit_id"],
                        exc,
                    )
                return True
            # The fan-out completed here, so a pending record left by
            # an earlier leg's timed-out check is satisfied: drop it
            # rather than letting a later round apply the same edit
            # again.
            try:
                self.mailbox.drop_pending_local_edit(
                    edit["edit_id"], timeout=_remaining(deadline)
                )
            except TimeoutError:
                log.debug(
                    "Could not drop pending local edit %s: mailbox "
                    "lock busy; a later round re-applies it",
                    edit["edit_id"],
                )
        return True

    def _deliver_queued_reaction(
        self,
        peer: Peer,
        entry: Any,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> bool:
        """Deliver one queued reaction leg; True only on confirmation.

        The retry re-sends the exact bytes signed when the reaction
        was first attempted — the same reaction id and signed send
        time — so a late or repeated delivery is indistinguishable
        from a live one and the receiver dedupes it by id.  The
        local reaction is recorded here, on delivery, so the
        reactor's own copy only ever shows a reaction that landed;
        a second leg delivering the same reaction id finds it
        already recorded and does not fan it out twice.

        An explicit refusal is final: the leg is dropped instead of
        held until its TTL, exactly like a refused queued message.
        A transport failure records an attempt and leaves the leg
        queued for the next sweep.  Reactions ride direct delivery
        only — there is no LXMF or sealed-relay path for them in v1.
        """
        reaction = getattr(entry, "reaction", None)
        if not isinstance(reaction, dict):
            # Kind "reaction" but the payload did not survive storage:
            # it can never deliver, and it must never fall through to
            # the text path and send the display string as chat.
            log.error(
                "Dropping queued reaction %s: stored payload is unusable",
                entry.id,
            )
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                )
            except TimeoutError:
                log.debug(
                    "Could not drop unusable queued reaction %s: "
                    "mailbox lock busy; leaving it for a later round",
                    entry.id,
                )
            return False
        try:
            payload_bytes = base64.b64decode(
                reaction["payload_b64"], validate=True
            )
        except Exception:
            log.error(
                "Dropping queued reaction %s: stored payload is not "
                "valid base64",
                entry.id,
            )
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                )
            except TimeoutError:
                log.debug(
                    "Could not drop unusable queued reaction %s: "
                    "mailbox lock busy; leaving it for a later round",
                    entry.id,
                )
            return False
        try:
            self._request(
                peer, REQUEST_REACT, payload_bytes, timeout, deadline=deadline
            )
        except (PeerRefusedError, NotAMemberError) as exc:
            # A refusal is final: the peer will not take this
            # reaction (or no longer counts this node as a member), so
            # stop retrying rather than holding the leg until its TTL.
            log.warning("Dropping queued reaction %s: %s", entry.id, exc)
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                )
            except TimeoutError:
                log.debug(
                    "Could not drop refused queued reaction %s: mailbox "
                    "lock busy; leaving it for a later round",
                    entry.id,
                )
            return False
        except NodeError as exc:
            try:
                self.mailbox.record_attempt(
                    entry.id, error=str(exc), timeout=_remaining(deadline)
                )
            except TimeoutError:
                log.debug(
                    "Could not record failed delivery attempt for %s: "
                    "mailbox lock busy",
                    entry.id,
                )
            return False
        # Confirmed: record the local reaction once — a second leg
        # delivering the same reaction id finds it already recorded
        # and does not fan it out twice — then drop the leg.
        target_id = reaction["target"]
        if not any(
            stored.get("id") == reaction["reaction_id"]
            for stored in self.inbox.reactions_for(target_id)
        ):
            self._record_reaction(
                self._outgoing_reaction_record(
                    target_id,
                    reaction["token"],
                    reaction["reaction_id"],
                    reaction["sent_at"],
                )
            )
        self._delivered_ids.append(entry.id)
        try:
            self.mailbox.record_delivered(
                entry.id,
                timeout=_remaining(deadline),
                via="direct",
            )
            removed = self._remove_queued_version(
                entry.id,
                text=entry.text,
                edited_at=getattr(entry, "edited_at", None),
                timeout=_remaining(deadline),
            )
            if not removed:
                # A replacement landed while the send was in flight:
                # the receiver holds this version, and the edited
                # replacement stays queued for a later round instead
                # of being deleted with it.
                log.info(
                    "Delivered queued reaction %s but a replacement is "
                    "queued under the same id; leaving it for a later "
                    "round",
                    entry.id,
                )
        except TimeoutError:
            # The delivery is confirmed, so report success; the entry
            # stays queued and a later round re-delivers it (the peer
            # dedupes by reaction id) and retries the bookkeeping.
            log.warning(
                "Delivered queued reaction %s but the mailbox lock stayed "
                "busy; leaving it queued for a later round",
                entry.id,
            )
        log.info(
            "Delivered queued reaction %s to %s",
            entry.id,
            peer.hexhash,
        )
        self.registry.record_delivered(peer.destination_hash)
        if self.on_delivered is not None:
            try:
                self.on_delivered(entry.id)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_delivered callback failed", exc_info=True)
        return True

    def _deliver_queued_retract(
        self,
        peer: Peer,
        entry: Any,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> bool:
        """Deliver one queued retract leg; True only on confirmation.

        The retry re-sends the exact bytes signed when the retract
        was first attempted — the same retract id and signed send
        time — so a late or repeated delivery is indistinguishable
        from a live one and the receiver dedupes it by id.  The
        sender's own local copies go when the retract lands, not at
        queue time: the inbox sent record and the mailbox sent record
        are dropped, the sent-retraction marker is recorded, and a
        serving console is told to drop its copy — exactly what a
        live retract does after it succeeds — so the message is gone
        on both sides.  A local cleanup that cannot be persisted
        leaves the leg queued for a later round: the peer already
        deleted their copy, and a retried delivery answers deleted
        False while the bookkeeping is attempted again — dropping
        the leg instead would leave the console entry to reappear
        after a restart with no retry left.

        An explicit refusal or rejection is final: the leg is dropped
        instead of held until its TTL, exactly like a refused queued
        message.  A transport failure records an attempt and leaves
        the leg queued for the next sweep.
        """
        retract = getattr(entry, "retract", None)
        if not isinstance(retract, dict):
            # Kind "retract" but the payload did not survive storage:
            # it can never deliver, and it must never fall through to
            # the text path and send the display string as chat.
            log.error(
                "Dropping queued retract %s: stored payload is unusable",
                entry.id,
            )
            try:
                # The retract id survives a corrupt payload as a hint
                # (see OutboxEntry.group_retract_id): a damaged leg
                # still ends the fan-out, so the marker is written in
                # the same transaction as the removal.
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                    block_retract_id=(
                        getattr(entry, "group_retract_id", None)
                        if getattr(entry, "group_id", None) is not None
                        else None
                    ),
                )
            except (TimeoutError, OSError):
                log.debug(
                    "Could not drop unusable queued retract %s: "
                    "mailbox lock busy or the removal could not be "
                    "saved; leaving it for a later round",
                    entry.id,
                )
            return False
        if getattr(entry, "group_id", None) is not None and (
            not isinstance(retract.get("target_author"), str)
            or not isinstance(retract.get("target_sent_at"), (int, float))
        ):
            # A group retract without its group context cannot name
            # the copy the recipient holds (wire ids differ per leg),
            # so it can never deliver or seal: drop it instead of
            # sending bytes that resolve to nothing.
            log.error(
                "Dropping queued retract %s: group retract is missing "
                "its target author or send time",
                entry.id,
            )
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                    # A leg that can never deliver ends the fan-out
                    # the same way a refusal does: the marker is
                    # written in the same transaction as the removal.
                    block_retract_id=retract.get("retract_id"),
                )
            except (TimeoutError, OSError):
                log.debug(
                    "Could not drop unusable queued group retract %s: "
                    "mailbox lock busy or the removal could not be "
                    "saved; leaving it for a later round",
                    entry.id,
                )
            return False
        try:
            payload_bytes = base64.b64decode(
                retract["payload_b64"], validate=True
            )
        except Exception:
            log.error(
                "Dropping queued retract %s: stored payload is not "
                "valid base64",
                entry.id,
            )
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                    # A leg that can never deliver ends the fan-out
                    # the same way a refusal does: the marker is
                    # written in the same transaction as the removal.
                    block_retract_id=(
                        retract.get("retract_id")
                        if getattr(entry, "group_id", None) is not None
                        else None
                    ),
                )
            except (TimeoutError, OSError):
                log.debug(
                    "Could not drop unusable queued retract %s: mailbox "
                    "lock busy or the removal could not be saved; "
                    "leaving it for a later round",
                    entry.id,
                )
            return False
        try:
            response = self._request(
                peer, REQUEST_RETRACT, payload_bytes, timeout, deadline=deadline
            )
        except (PeerRefusedError, NotAMemberError, PeerRejectedError) as exc:
            if (
                isinstance(exc, PeerRejectedError)
                and getattr(exc, "code", None) == "storage_failed"
            ):
                # Transient: the peer could not persist the retract
                # this time — record an attempt and keep the leg for
                # the next sweep instead of dropping it.
                try:
                    self.mailbox.record_attempt(
                        entry.id, error=str(exc), timeout=_remaining(deadline)
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
            # A refusal or rejection is final: the peer will not take
            # this retract (or no longer counts this node as a member),
            # so stop retrying rather than holding the leg until its TTL.
            log.warning("Dropping queued retract %s: %s", entry.id, exc)
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                    # The fan-out can never complete now: this member
                    # keeps the message, so a later leg must not drop
                    # the sender's local copies. The marker is written
                    # in the same transaction as the removal.
                    block_retract_id=(
                        retract.get("retract_id")
                        if getattr(entry, "group_id", None) is not None
                        else None
                    ),
                )
            except (TimeoutError, OSError):
                log.debug(
                    "Could not drop refused queued retract %s: mailbox "
                    "lock busy or the removal could not be saved; "
                    "leaving it for a later round",
                    entry.id,
                )
            return False
        except NodeError as exc:
            try:
                self.mailbox.record_attempt(
                    entry.id, error=str(exc), timeout=_remaining(deadline)
                )
            except TimeoutError:
                log.debug(
                    "Could not record failed delivery attempt for %s: "
                    "mailbox lock busy",
                    entry.id,
                )
            return False
        if getattr(entry, "group_id", None) is not None and not (
            response.get("group_retract")
        ):
            # An older member answers ok without understanding the
            # group context: it kept its copy, so the leg is not
            # delivered.  Like the live fan-out, that is a final
            # refusal — drop the leg and keep the sender's copies.
            log.warning(
                "Dropping queued retract %s: member runs a version "
                "without group retract",
                entry.id,
            )
            try:
                self._remove_queued_version(
                    entry.id,
                    text=entry.text,
                    edited_at=getattr(entry, "edited_at", None),
                    timeout=_remaining(deadline),
                    # The fan-out can never complete now: the marker
                    # is written in the same transaction as the removal.
                    block_retract_id=retract.get("retract_id"),
                )
            except (TimeoutError, OSError):
                log.debug(
                    "Could not drop queued retract %s: mailbox lock busy "
                    "or the removal could not be saved; leaving it for "
                    "a later round",
                    entry.id,
                )
            return False
        # Confirmed: the peer deleted their copy (or already had it
        # gone).  A cleanup step that cannot be persisted leaves the
        # leg queued for a later round instead of dropping it: the
        # peer's copy is already gone, and a retried delivery answers
        # deleted False while the bookkeeping is attempted again.  A
        # DM's own sent copy goes here; a group message's local copies
        # go only when this was the last queued leg for the retract —
        # the live path's full-fan-out rule — so a partial fan-out
        # keeps the retry state (see
        # :meth:`_record_sent_group_retract_locally`).
        target_id = retract["target"]
        removed = None
        if getattr(entry, "group_id", None) is not None:
            try:
                siblings = self._queued_retract_siblings(
                    retract["retract_id"],
                    exclude=entry.id,
                    deadline=deadline,
                )
            except TimeoutError:
                # The mailbox lock stayed busy, so the fan-out cannot
                # be proven complete: leave the leg queued — a later
                # round re-delivers it (the peer dedupes by retract
                # id) and retries the check.
                log.warning(
                    "Delivered queued retract %s but the mailbox lock "
                    "stayed busy; leaving it queued for a later round",
                    entry.id,
                )
                try:
                    self.mailbox.record_attempt(
                        entry.id,
                        error="could not check for sibling queued retracts",
                        timeout=_remaining(deadline),
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
            if not siblings:
                try:
                    blocked = self.mailbox.is_retract_cleanup_blocked(
                        retract.get("retract_id") or "",
                        timeout=_remaining(deadline),
                    )
                except TimeoutError:
                    # The mailbox lock stayed busy, so the cleanup
                    # decision cannot be made: leave the leg queued —
                    # a later round re-delivers it (the peer dedupes
                    # by retract id) and retries the check.
                    log.warning(
                        "Delivered queued retract %s but the mailbox "
                        "lock stayed busy; leaving it queued for a "
                        "later round",
                        entry.id,
                    )
                    try:
                        self.mailbox.record_attempt(
                            entry.id,
                            error="could not check whether the retract "
                            "cleanup is blocked",
                            timeout=_remaining(deadline),
                        )
                    except TimeoutError:
                        log.debug(
                            "Could not record failed delivery attempt "
                            "for %s: mailbox lock busy",
                            entry.id,
                        )
                    return False
                if blocked:
                    # A sibling leg was finally refused, rejected, or
                    # expired, so a member still holds the message:
                    # the local copies stay, so the retract stays
                    # retryable — the delivered leg itself still goes,
                    # it landed. A refused sibling is not a queued one,
                    # so "no siblings" alone must never authorize the
                    # cleanup (see _block_retract_cleanup).
                    log.warning(
                        "Delivered queued retract %s but a sibling leg "
                        "failed finally; keeping the local copies",
                        entry.id,
                    )
                    removed = None
                    local_errors = []
                else:
                    removed, local_errors = (
                        self._record_sent_group_retract_locally(
                            target_id,
                            entry.group_id,
                            retract.get("target_sent_at"),
                            target_author=retract.get("target_author"),
                        )
                    )
                if local_errors:
                    log.warning(
                        "Delivered queued retract %s but the local copies "
                        "could not be dropped: %s; leaving the leg queued",
                        entry.id,
                        "; ".join(local_errors),
                    )
                    try:
                        self.mailbox.record_attempt(
                            entry.id,
                            error="; ".join(local_errors),
                            timeout=_remaining(deadline),
                        )
                    except TimeoutError:
                        log.debug(
                            "Could not record failed delivery attempt for "
                            "%s: mailbox lock busy",
                            entry.id,
                        )
                    return False
        else:
            try:
                removed = self.inbox.delete_authorized(
                    target_id, direction="out", destination=peer.hexhash
                )
            except InboxError as exc:
                log.warning(
                    "Delivered queued retract %s but the local copy could "
                    "not be deleted: %s; leaving the leg queued",
                    entry.id,
                    exc,
                )
                try:
                    self.mailbox.record_attempt(
                        entry.id, error=str(exc), timeout=_remaining(deadline)
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
            if removed is not None and self.on_retract is not None:
                try:
                    self.on_retract(removed)
                except Exception:  # pragma: no cover - console callback
                    log.warning("on_retract callback failed", exc_info=True)
            try:
                self.mailbox.discard_sent(target_id)
                self.mailbox.record_sent_retraction(target_id)
            except Exception as exc:
                log.warning(
                    "Delivered queued retract %s but the sent record could "
                    "not be dropped: %s; leaving the leg queued",
                    entry.id,
                    exc,
                )
                try:
                    self.mailbox.record_attempt(
                        entry.id, error=str(exc), timeout=_remaining(deadline)
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
        self._delivered_ids.append(entry.id)
        try:
            self.mailbox.record_delivered(
                entry.id,
                timeout=_remaining(deadline),
                via="direct",
            )
            removed_entry = self._remove_queued_version(
                entry.id,
                text=entry.text,
                edited_at=getattr(entry, "edited_at", None),
                timeout=_remaining(deadline),
            )
            if not removed_entry:
                # A replacement landed while the send was in flight:
                # the receiver holds this version, and the edited
                # replacement stays queued for a later round instead
                # of being deleted with it.
                log.info(
                    "Delivered queued retract %s but a replacement is "
                    "queued under the same id; leaving it for a later "
                    "round",
                    entry.id,
                )
        except TimeoutError:
            # The delivery is confirmed, so report success; the entry
            # stays queued and a later round re-delivers it (the peer
            # dedupes by retract id) and retries the bookkeeping.
            log.warning(
                "Delivered queued retract %s but the mailbox lock stayed "
                "busy; leaving it queued for a later round",
                entry.id,
            )
        log.info(
            "Delivered queued retract %s to %s",
            entry.id,
            peer.hexhash,
        )
        self.registry.record_delivered(peer.destination_hash)
        if self.on_delivered is not None:
            try:
                self.on_delivered(entry.id)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_delivered callback failed", exc_info=True)
        return True

    def _deliver_entry(
        self,
        peer: Peer,
        entry: Any,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> bool:
        # The sweep lists the outbox before acting, so a message cancelled
        # by another process (``tau outbox cancel``) can still be sitting
        # in this pass's snapshot. Re-check the queue under the mailbox
        # lock — which reloads the on-disk state — before sending.  The
        # wait for it is bounded by the deadline, like every other lock
        # wait in a targeted flush: a stalled holder must not hold the
        # send past it.
        try:
            with self.mailbox.transaction(timeout=_remaining(deadline)):
                fresh = self.mailbox.get_outbox(entry.id)
                if fresh is None:
                    return False
                if fresh.expires_at <= time.time():
                    # Past its deadline (sender-set expiry or queue TTL) since
                    # the sweep listed it: the receiver would drop the message
                    # anyway, so do not spend a send on it.  The next prune
                    # removes the entry.
                    log.info(
                        "Skipping expired queued message %s to %s",
                        entry.id,
                        peer.hexhash,
                    )
                    return False
        except TimeoutError:
            return False
        if getattr(fresh, "edit", None) is not None or (
            getattr(fresh, "kind", None) == "edit"
        ):
            # A queued edit re-sends its pre-signed bytes, not a text
            # payload — it routes before the group block below, so the
            # announcements-only skip never holds it: an edit revises
            # its author's own post, it is not a new post, and the live
            # edit path applies no such check either.
            return self._deliver_queued_edit(
                peer, fresh, timeout, deadline=deadline
            )
        if getattr(fresh, "retract", None) is not None or (
            getattr(fresh, "kind", None) == "retract"
        ):
            # A queued retract re-sends its pre-signed bytes, not a
            # text payload — so it is dispatched before the group-message
            # encoding and the announcements-only post check, which only
            # apply to posts.  The version check still guards the send.
            if not self._queued_version_matches(
                entry.id,
                text=fresh.text,
                edited_at=fresh.edited_at,
                timeout=_remaining(deadline),
            ):
                return False
            return self._deliver_queued_retract(
                peer, fresh, timeout, deadline=deadline
            )
        # Encode the freshly read entry, not the sweep's snapshot: an
        # edit can cancel and re-queue the leg under the same id with
        # new text after the snapshot was taken, and the snapshot's
        # text would send the original over the edited replacement —
        # which the post-delivery removal would then delete.  The
        # fresh read also carries the edit's timestamp, so the
        # recipient initializes its edit ordering state from it.
        if getattr(fresh, "reaction", None) is not None or (
            getattr(fresh, "kind", None) == "reaction"
        ):
            # A queued reaction re-sends its pre-signed bytes, not a
            # text payload — so it is dispatched before the group-message
            # encoding and the announcements-only post check, which only
            # apply to posts.  The version check still guards the send.
            if not self._queued_version_matches(
                entry.id,
                text=fresh.text,
                edited_at=fresh.edited_at,
                timeout=_remaining(deadline),
            ):
                return False
            return self._deliver_queued_reaction(
                peer, fresh, timeout, deadline=deadline
            )
        if fresh.group_id is not None:
            # This send was retracted after the leg was queued — by a
            # moderator retract that snapshotted the outbox before
            # this leg was enqueued, or by a relayed retract the sweep
            # has not seen. The sent-group marker is the authority:
            # drop the leg instead of delivering a retracted post,
            # and forget its sent record so it does not linger as an
            # undelivered message. A leg whose retraction cannot be
            # checked (mailbox lock busy) stays queued for a later
            # round instead of being sent on an unchecked guess.
            try:
                retracted = self.mailbox.is_sent_group_retracted(
                    fresh.group_id,
                    fresh.wire_sent_at,
                    timeout=_remaining(deadline),
                )
            except TimeoutError:
                log.warning(
                    "Delivered queued group message %s but the mailbox "
                    "lock stayed busy; leaving it queued for a later round",
                    entry.id,
                )
                return False
            if retracted:
                log.info(
                    "Dropping queued group message %s: its send was retracted",
                    entry.id,
                )
                try:
                    removed = self._remove_queued_version(
                        entry.id,
                        text=fresh.text,
                        edited_at=fresh.edited_at,
                        timeout=_remaining(deadline),
                    )
                except (TimeoutError, OSError):
                    log.debug(
                        "Could not drop retracted queued group message "
                        "%s: mailbox lock busy or the removal could not "
                        "be saved; leaving it for a later round",
                        entry.id,
                    )
                    return False
                if removed:
                    try:
                        self.mailbox.discard_sent(entry.id)
                    except OSError:
                        log.debug(
                            "Could not forget the sent record for "
                            "retracted queued group message %s",
                            entry.id,
                        )
                return False
            if fresh.poll_vote is None and fresh.poll_unvote is None and fresh.poll_close is None:
                # This recipient was removed from the group after the
                # leg was queued: the roster change retired the leg's
                # id, but the leg's own roster still names them, so
                # only the live successor's roster tells the truth.
                # Drop the leg instead of delivering a post to someone
                # no longer in the group, and forget its sent record
                # so it does not linger as an undelivered message.
                # Votes, unvotes and poll closes are not posts — they act on a
                # poll the member already holds — so they still go out.
                if self._queued_group_recipient_removed(
                    fresh.group_id, peer.hexhash
                ):
                    log.info(
                        "Dropping queued group message %s: its recipient "
                        "is no longer a member of the group",
                        entry.id,
                    )
                    try:
                        self._remove_queued_version(
                            entry.id,
                            text=fresh.text,
                            edited_at=fresh.edited_at,
                            timeout=_remaining(deadline),
                            discard_sent=True,
                        )
                    except (TimeoutError, OSError):
                        log.debug(
                            "Could not drop queued group message %s for "
                            "a removed member: mailbox lock busy or the "
                            "removal could not be saved; leaving it for "
                            "a later round",
                            entry.id,
                        )
                        return False
                    return False
        send_text = fresh.text
        send_edited_at = fresh.edited_at
        if fresh.group_id is not None:
            group_kwargs: Dict[str, Any] = dict(
                message_id=fresh.id,
                sent_at=fresh.wire_sent_at,
                group_id=fresh.group_id,
                group_name=fresh.group_name,
                creator=fresh.group_creator,
                members=fresh.group_members,
                # The attestation bound to the leg's own id wins: after
                # a rotation the live record no longer carries it.
                roster_attestation=(
                    fresh.group_roster_attestation
                    if fresh.group_roster_attestation is not None
                    else (self.groups.get(fresh.group_id) or {}).get(
                        "roster_attestation"
                    )
                ),
                # The lineage bound to the leg's own id wins, for the
                # same reason: after a rotation the live record no
                # longer carries it, and a retry without it cannot
                # retire the predecessor (see #703).
                renamed_from=(
                    fresh.group_renamed_from
                    if fresh.group_renamed_from is not None
                    else (self.groups.get(fresh.group_id) or {}).get(
                        "renamed_from"
                    )
                    or None
                ),
                in_reply_to=fresh.in_reply_to,
                expires_at=fresh.message_expires_at,
                location=fresh.location,
                contact=fresh.contact,
                beacon=fresh.beacon,
                poll_options=fresh.poll_options,
                poll_multiple=fresh.poll_multiple,
                poll_vote=fresh.poll_vote,
                poll_unvote=fresh.poll_unvote,
                poll_close=fresh.poll_close,
            )
            # Re-read the topic at retry time, not queue time: a topic
            # set or cleared after queueing travels with the retry, and
            # a stale queued copy cannot resurrect one.  Its own set
            # time rides along, since it can postdate the queued message.
            # A group that is gone carries no topic at all (None), so
            # the recipient keeps its own rather than being cleared.
            current = self._current_group_topic(fresh.group_id)
            topic, topic_at = current if current is not None else (None, None)
            # Re-read the announcements setting at retry time, like the
            # topic: a setting changed after queueing travels with the
            # retry.  A queued member post is not delivered once the
            # group has gone announcements-only — it stays queued until
            # its TTL, like any undeliverable leg.  Votes, unvotes and poll
            # closes are not posts, so they still go out.
            announcements = self._current_group_announcements(fresh.group_id)
            ann_only, ann_at = (
                announcements if announcements is not None else (None, None)
            )
            if (
                ann_only
                and self.destination_hexhash.lower()
                != (fresh.group_creator or "").lower()
                and fresh.poll_vote is None
                and fresh.poll_unvote is None
                and fresh.poll_close is None
            ):
                log.info(
                    "Skipping queued group message %s: group %s is "
                    "announcements-only and this node is not its creator",
                    entry.id,
                    fresh.group_id,
                )
                # A skip that records nothing leaves next_attempt_at
                # untouched, so the sweep re-checks this leg every
                # round until its TTL.  Record the skip as a failed
                # attempt — but only while the leg is due: the deposit
                # loop visits the same leg once per holder peer in a
                # sweep, and recording every visit would compound the
                # backoff without a network attempt, delaying delivery
                # for up to an hour after the creator lifts the
                # restriction.  The first skip sets next_attempt_at,
                # so later visits in the same sweep see the leg as not
                # due and record nothing.
                if fresh.is_due():
                    try:
                        self.mailbox.record_attempt(
                            entry.id,
                            error=(
                                "group is announcements-only: only the creator "
                                "can post"
                            ),
                            timeout=_remaining(deadline),
                        )
                    except TimeoutError:
                        log.debug(
                            "Could not record skipped delivery attempt for %s: "
                            "mailbox lock busy",
                            entry.id,
                        )
                return False
            try:
                payload = encode_group_message(
                    send_text,
                    group_topic=topic,
                    group_topic_sent_at=topic_at,
                    group_announcements_only=ann_only,
                    group_announcements_sent_at=ann_at,
                    edited_at=send_edited_at,
                    **group_kwargs,
                )
            except ProtocolError:
                # A topic set after queueing can push the payload past
                # the size limit.  Send without it rather than abort the
                # whole flush round; the recipient keeps its topic.
                try:
                    payload = encode_group_message(
                        send_text,
                        group_topic=None,
                        edited_at=send_edited_at,
                        **group_kwargs,
                    )
                except ProtocolError:
                    log.error(
                        "Queued group message %s to %s cannot be encoded",
                        entry.id,
                        peer.hexhash,
                    )
                    return False
        else:
            payload = encode_message(
                send_text,
                message_id=fresh.id,
                sent_at=fresh.wire_sent_at,
                expires_at=fresh.message_expires_at,
                in_reply_to=fresh.in_reply_to,
                location=fresh.location,
                contact=fresh.contact,
                beacon=fresh.beacon,
                kind=getattr(fresh, "kind", None),
                poll_options=fresh.poll_options,
                poll_vote=fresh.poll_vote,
                poll_unvote=fresh.poll_unvote,
                poll_close=fresh.poll_close,
            )
        # A replacement can still land after the fresh read: abort the
        # send instead of delivering the superseded version — the
        # replacement delivers in a later round.
        if not self._queued_version_matches(
            entry.id,
            text=send_text,
            edited_at=send_edited_at,
            timeout=_remaining(deadline),
        ):
            return False
        via_lxmf = False
        try:
            response = self._request(
                peer,
                REQUEST_GROUP_MESSAGE
                if entry.group_id is not None
                else REQUEST_MESSAGE,
                payload,
                timeout,
                deadline=deadline,
            )
            # A response is a dict; a stubbed request can return None,
            # so guard the lookup.  Scoped to group legs: the direct
            # message path keeps its established handling, where the
            # CLI reports the receiver's expired note.
            if (
                entry.group_id is not None
                and isinstance(response, dict)
                and response.get("expired")
                and not response.get("duplicate")
            ):
                # The receiver dropped the copy because the deadline passed
                # in flight: this is not a confirmed delivery, and no
                # retry can succeed — the receiver will drop it again —
                # so the entry leaves the outbox now instead of lingering
                # until the next prune.  A duplicate the receiver already
                # saw still counts as delivered below.
                log.info(
                    "Dropping queued group message %s: receiver dropped "
                    "it past its expiry",
                    entry.id,
                )
                try:
                    self._remove_queued_version(
                        entry.id,
                        text=send_text,
                        edited_at=send_edited_at,
                        timeout=_remaining(deadline),
                    )
                except TimeoutError:
                    log.warning(
                        "Expired queued message %s could not leave the "
                        "outbox; the mailbox lock stayed busy",
                        entry.id,
                    )
                return False
        except NotAMemberError as exc:
            # Permanent refusal: the recipient will not accept this roster,
            # so stop retrying rather than holding the leg until its TTL.
            # A replacement that landed mid-flight keeps its entry: the
            # refusal names this roster, and the next round refuses the
            # replacement the same way instead of losing it here.
            log.warning("Dropping queued group message %s: %s", entry.id, exc)
            self._remove_queued_version(
                entry.id, text=send_text, edited_at=send_edited_at
            )
            return False
        except NodeError as exc:
            # An explicit refusal (allow-list, block-list) is final: falling
            # back to LXMF would deliver to the peer's separate destination
            # and bypass the policy that refused it.  Only transport
            # failures may try LXMF.
            if isinstance(exc, PeerRefusedError) or not self._still_queued(
                entry.id, timeout=_remaining(deadline)
            ):
                # A group leg refused as announcements-only is a policy
                # refusal, like not-a-member: the group will not take
                # this post, so drop the leg instead of holding it
                # until its TTL.  But the recipient may hold a stale
                # "on": the creator's lift reaches members only via
                # the creator's next message, so a recipient that has
                # not pinned the "off" yet refuses a post the group no
                # longer restricts.  Drop only when this node's own
                # copy agrees the group is announcements-only (and
                # this node is not the creator); otherwise keep the
                # leg queued like an allow-list denial, so it delivers
                # once the recipient catches up.  (The refusal code is
                # distinct — see AnnouncementsOnlyError — so the two
                # cannot be confused.)
                if isinstance(exc, AnnouncementsOnlyError) and entry.group_id is not None:
                    announcements = self._current_group_announcements(
                        entry.group_id
                    )
                    if (
                        announcements is not None
                        and announcements[0]
                        and self.destination_hexhash.lower()
                        != (fresh.group_creator or "").lower()
                    ):
                        log.warning(
                            "Dropping queued group message %s: %s", entry.id, exc
                        )
                        # Bounded by the remaining delivery deadline: an
                        # unbounded wait for the mailbox lock would stall
                        # the flush after the budget expired.  On timeout
                        # the leg stays queued and a later round drops it.
                        try:
                            self._remove_queued_version(
                                entry.id,
                                text=send_text,
                                edited_at=send_edited_at,
                                timeout=_remaining(deadline),
                            )
                        except TimeoutError:
                            log.debug(
                                "Could not drop refused queued group message %s: "
                                "mailbox lock busy; leaving it for a later round",
                                entry.id,
                            )
                        return False
                    log.info(
                        "Keeping queued group message %s: the recipient's "
                        "announcements-only refusal disagrees with this "
                        "node's copy of the group; it stays queued for retry",
                        entry.id,
                    )
                # A cancel may have landed while the direct request was in
                # flight; do not start a fresh send for a cancelled entry.
                try:
                    self.mailbox.record_attempt(
                        entry.id, error=str(exc), timeout=_remaining(deadline)
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
            if not self._deliver_via_lxmf(
                entry,
                timeout,
                group_payload=payload if entry.group_id is not None else None,
            ):
                try:
                    self.mailbox.record_attempt(
                        entry.id, error=str(exc), timeout=_remaining(deadline)
                    )
                except TimeoutError:
                    log.debug(
                        "Could not record failed delivery attempt for %s: "
                        "mailbox lock busy",
                        entry.id,
                    )
                return False
            via_lxmf = True
        if via_lxmf and entry.group_id is not None:
            # LXMF confirms transport, not group acceptance: the
            # receiver's group handler can still refuse the copy — a
            # roster this node has not learned yet, or a stale
            # announcements-only setting — and no receipt comes back
            # to say so.  Marking the leg delivered here would lose
            # the message exactly when the direct path would have
            # kept it queued for retry, so a group leg sent over
            # LXMF stays queued: the next sweep retries direct
            # first, and the receiver dedupes the repeat LXMF copies
            # by tau id.  The attempt is recorded, so the retry
            # follows the usual backoff instead of every sweep.  (A
            # DM has no handler refusal to lose it to, so its LXMF
            # confirmation still counts as delivered.)
            log.info(
                "Group message %s sent over LXMF to %s; keeping it "
                "queued until direct delivery confirms it",
                entry.id,
                peer.hexhash,
            )
            try:
                self.mailbox.record_attempt(
                    entry.id,
                    error="sent over LXMF; awaiting direct confirmation",
                    timeout=_remaining(deadline),
                )
            except TimeoutError:
                log.debug(
                    "Could not record LXMF attempt for %s: "
                    "mailbox lock busy",
                    entry.id,
                )
            return False
        # Record the confirmed delivery before the entry leaves the outbox,
        # so a waiter that sees the entry gone can tell it was delivered.
        self._delivered_ids.append(entry.id)
        try:
            self.mailbox.record_delivered(
                entry.id,
                timeout=_remaining(deadline),
                via="lxmf" if via_lxmf else "direct",
            )
            removed = self._remove_queued_version(
                entry.id,
                text=send_text,
                edited_at=send_edited_at,
                timeout=_remaining(deadline),
            )
            if not removed:
                # A replacement landed while the send was in flight:
                # the receiver holds this version, and the edited
                # replacement stays queued for a later round instead
                # of being deleted with it.
                log.info(
                    "Delivered queued message %s but a replacement is "
                    "queued under the same id; leaving it for a later "
                    "round",
                    entry.id,
                )
        except TimeoutError:
            # The delivery is confirmed, so report success; the entry
            # stays queued and a later round re-delivers it (the peer
            # dedupes by message id) and retries the bookkeeping.
            log.warning(
                "Delivered queued message %s but the mailbox lock stayed "
                "busy; leaving it queued for a later round",
                entry.id,
            )
        log.info(
            "Delivered queued message %s to %s%s",
            entry.id,
            peer.hexhash,
            " over LXMF" if via_lxmf else "",
        )
        self.registry.record_delivered(peer.destination_hash)
        if self.on_delivered is not None:
            try:
                self.on_delivered(entry.id)
            except Exception:  # pragma: no cover - user callback
                log.warning("on_delivered callback failed", exc_info=True)
        return True

    def _deliver_via_lxmf(
        self,
        entry: Any,
        timeout: float,
        *,
        group_payload: Optional[bytes] = None,
    ) -> bool:
        """Try one queued entry over LXMF; True only on confirmation.

        The LXMF router must be running and the recipient must have a
        registered public key — without it no LXMF address can be
        derived.  Delivery is confirmed by the router's callback (the
        peer received it, or a propagation node accepted it); anything
        else leaves the entry queued for the next sweep.

        A group entry carries its encoded ``/tau/group`` payload
        (``group_payload``, built by :meth:`_deliver_entry`): the
        payload rides as the LXMF content, marked so the receiver
        routes it to the group handler instead of the DM inbox (see
        :func:`tau.lxmf.build_lxmf_group_message`).  Without a
        payload a group leg stays queued — LXMF carries only plain
        text, and a bare group text would land as a DM.
        """
        if self.lxmf_router is None or self.identity is None:
            return False
        is_group = getattr(entry, "group_id", None) is not None
        if is_group and group_payload is None:
            return False
        if entry.expires_at <= time.time() or (
            entry.message_expires_at is not None
            and entry.message_expires_at <= time.time()
        ):
            # The deadline passed while the direct request was in
            # flight. The LXMF receiver carries no deadline, so an
            # expired message must not go out over LXMF.
            log.debug(
                "Skipping LXMF send for expired queued message %s",
                entry.id,
            )
            return False
        recipient = self.registry.get(entry.to)
        if recipient is None or not recipient.public_key:
            log.debug(
                "No public key for %s; cannot address an LXMF message",
                entry.to_hex,
            )
            return False
        try:
            if is_group:
                message = build_lxmf_group_message(
                    self.identity,
                    recipient.public_key,
                    group_payload,
                    tau_message_id=entry.id,
                )
            else:
                message = build_lxmf_message(
                    self.identity,
                    recipient.public_key,
                    entry.text,
                    tau_message_id=entry.id,
                )
            return send_lxmf_message(self.lxmf_router, message, timeout=timeout)
        except (LXMFError, ValueError) as exc:
            log.debug(
                "Could not send queued message %s over LXMF: %s",
                entry.id,
                exc,
            )
            return False

    def _deposit_entry(
        self,
        peer: Peer,
        entry: Any,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> bool:
        # Same re-check as _deliver_entry: do not leave a sealed copy
        # with a holder for a message cancelled since the sweep listed it.
        # The wait for the lock is bounded by the deadline, like every
        # other lock wait in a targeted flush.
        try:
            with self.mailbox.transaction(timeout=_remaining(deadline)):
                fresh = self.mailbox.get_outbox(entry.id)
                if fresh is None:
                    return False
                if fresh.expires_at <= time.time():
                    # Past its deadline since the sweep listed it: a holder
                    # would only ever hand the recipient a copy the receiver
                    # drops, so do not deposit it.  The next prune removes
                    # the entry.
                    log.info(
                        "Skipping expired queued message %s for deposit with %s",
                        entry.id,
                        peer.hexhash,
                    )
                    return False
        except TimeoutError:
            return False
        edit = getattr(fresh, "edit", None)
        is_edit = edit is not None or getattr(fresh, "kind", None) == "edit"
        if is_edit:
            if fresh.group_id is not None or (
                isinstance(edit, dict) and edit.get("target_author") is not None
            ):
                # Group edits still ride direct delivery only: legs
                # carry a different wire id per member, so no single
                # sealed copy names every member's copy (see
                # _handle_dm_edit) — a sealed leg naming the sender's
                # id would match nothing on any member.
                log.info(
                    "Skipping deposit of queued group edit %s: group "
                    "edits are not sealed for holders",
                    entry.id,
                )
                return False
            if not isinstance(edit, dict):
                # Kind "edit" but the payload did not survive storage:
                # there is no target to seal a leg for, and sealing
                # the display text would land as chat.
                log.info(
                    "Skipping deposit of queued edit %s: no edit target",
                    entry.id,
                )
                return False
            # A DM edit deposits as an edited leg of the original
            # message (see the seal below): the envelope carries the
            # target's id, the replacement text and the edit's signed
            # send time, so the recipient applies it exactly like a
            # direct edit — no pre-signed edit bytes ride the relay.
        reaction = getattr(fresh, "reaction", None)
        is_reaction = reaction is not None or (
            getattr(fresh, "kind", None) == "reaction"
        )
        if is_reaction:
            if fresh.group_id is not None or (
                isinstance(reaction, dict)
                and reaction.get("target_author") is not None
            ):
                # Group reactions still ride direct delivery only:
                # legs carry a different wire id per member, so no
                # single sealed copy names every member's copy (see
                # _handle_reaction) — a sealed leg naming the
                # reactor's id would match nothing on any member.
                log.info(
                    "Skipping deposit of queued group reaction %s: group "
                    "reactions are not sealed for holders",
                    entry.id,
                )
                return False
            if not isinstance(reaction, dict):
                # Kind "reaction" but the payload did not survive
                # storage: there is no target to seal a leg for, and
                # sealing the display text would land as chat.
                log.info(
                    "Skipping deposit of queued reaction %s: no reaction "
                    "target",
                    entry.id,
                )
                return False
            # A DM reaction deposits as a reaction leg of the target
            # message (see the seal below): the envelope carries the
            # target's id, the token, the signed reaction id and the
            # signed send time, so the recipient applies it exactly
            # like a direct reaction — no pre-signed /tau/react bytes
            # ride the relay.
        retract = getattr(fresh, "retract", None)
        is_retract = retract is not None or (
            getattr(fresh, "kind", None) == "retract"
        )
        if is_retract:
            if not isinstance(retract, dict):
                # Kind "retract" but the payload did not survive
                # storage: there is no target to seal a leg for, and
                # sealing the display text would land as chat.
                log.info(
                    "Skipping deposit of queued retract %s: no retract "
                    "target",
                    entry.id,
                )
                return False
            if fresh.group_id is not None and (
                not isinstance(retract.get("target_author"), str)
                or not isinstance(retract.get("target_sent_at"), (int, float))
            ):
                # A group retract without its group context names no
                # copy the recipient holds (wire ids differ per leg),
                # so sealing it would only spend the holder's quota;
                # the direct retry still delivers it.
                log.info(
                    "Skipping deposit of queued group retract %s: no "
                    "target author or send time",
                    entry.id,
                )
                return False
            # A retract deposits as a retract leg of the target
            # message (see the seal below): the envelope carries the
            # target's id, the signed retract id and the signed send
            # time, so the recipient applies it exactly like a direct
            # retract — no pre-signed /tau/retract bytes ride the relay.
            # A group retract also carries the signed group context,
            # so the recipient resolves its own leg copy even though
            # wire ids differ per member.
        if fresh.group_id is not None and not is_retract:
            # Do not leave a sealed copy with a holder for a member
            # post queued before the group went announcements-only:
            # the recipient drops it on receipt, so depositing it only
            # spends the holder's quota.  Votes, unvotes and poll closes are not
            # posts, so they still deposit — and neither is a retract,
            # which revises the author's own post rather than adding one.
            announcements = self._current_group_announcements(fresh.group_id)
            if (
                announcements is not None
                and announcements[0]
                and self.destination_hexhash.lower()
                != (fresh.group_creator or "").lower()
                and fresh.poll_vote is None
                and fresh.poll_unvote is None
                and fresh.poll_close is None
            ):
                log.info(
                    "Skipping deposit of queued group message %s: group %s "
                    "is announcements-only and this node is not its creator",
                    entry.id,
                    fresh.group_id,
                )
                # Same as the delivery skip: record the skip as a
                # failed attempt, so the backoff moves the leg out of
                # the sweep's way while it stays queued for a later
                # lift, instead of re-checking it every round — but
                # only while the leg is due, or one sweep would record
                # the same skip once per holder peer (see _deliver_entry).
                if fresh.is_due():
                    try:
                        self.mailbox.record_attempt(
                            entry.id,
                            error=(
                                "group is announcements-only: only the creator "
                                "can post"
                            ),
                            timeout=_remaining(deadline),
                        )
                    except TimeoutError:
                        log.debug(
                            "Could not record skipped deposit attempt for %s: "
                            "mailbox lock busy",
                            entry.id,
                        )
                return False
        if (
            fresh.group_id is not None
            and not is_retract
            and fresh.poll_vote is None
            and fresh.poll_unvote is None
            and fresh.poll_close is None
            and self._queued_group_recipient_removed(
                fresh.group_id, fresh.to_hex
            )
        ):
            # The recipient was removed from the group after this leg
            # was queued: do not seal a fresh copy for a holder to hand
            # them.  The leg stays queued — the sweep's delivery pass
            # drops it — so this only refuses the deposit, it never
            # deletes anything.  No attempt is recorded: the leg is
            # about to be dropped, not held for a later lift.
            log.info(
                "Skipping deposit of queued group message %s: its recipient "
                "is no longer a member of the group",
                entry.id,
            )
            return False
        if self.identity is None:
            return False
        recipient = self.registry.get(entry.to)
        if recipient is None:
            # Without the recipient's public key the message cannot be
            # sealed for anyone else to hold; direct delivery only.
            return False
        # Seal the freshly read entry, not the sweep's snapshot: an
        # edit can cancel and re-queue the leg under the same id with
        # new text after the snapshot was taken, and sealing the
        # snapshot would leave a holder with the original text — which
        # the recipient would then store without any edit ordering
        # state.  The edit's timestamp rides inside the signed
        # envelope, exactly like a direct delivery.
        sealed_group = None
        if fresh.group_id is not None:
            sealed_group = {
                "id": fresh.group_id,
                "name": fresh.group_name,
                "creator": fresh.group_creator,
                "members": fresh.group_members,
                # The roster attestation rides in the sealed envelope,
                # so an offline member that receives this copy through
                # store-and-forward can verify a secret group exactly
                # as a direct recipient would; the current record is
                # read at deposit time, like the direct re-send path.
                "roster_attestation": (
                    fresh.group_roster_attestation
                    if fresh.group_roster_attestation is not None
                    else (self.groups.get(fresh.group_id) or {}).get(
                        "roster_attestation"
                    )
                ),
                # The lineage rides in the sealed envelope, so an
                # offline member that receives this copy through
                # store-and-forward retires the predecessor exactly
                # as a direct recipient would; the lineage bound to
                # the leg's own id wins, like the attestation above —
                # after a rotation the live record no longer carries
                # it (see #703).
                "renamed_from": (
                    fresh.group_renamed_from
                    if fresh.group_renamed_from is not None
                    else (self.groups.get(fresh.group_id) or {}).get(
                        "renamed_from"
                    )
                    or None
                ),
            }
            # A relayed copy carries the topic like a direct one, with
            # its own set time, so the recipient judges it the same way.
            # A group that is gone carries none: the recipient keeps
            # its own rather than being cleared.
            current = self._current_group_topic(fresh.group_id)
            if current is not None:
                sealed_group["topic"], sealed_group["topic_sent_at"] = current
            # The announcements setting rides the same way, so a
            # relayed copy pins it exactly like a direct one.
            announcements = self._current_group_announcements(fresh.group_id)
            if announcements is not None:
                (
                    sealed_group["announcements_only"],
                    sealed_group["announcements_sent_at"],
                ) = announcements
        # A DM edit seals as an edited leg of the original message:
        # the envelope carries the target's id, so the recipient's
        # seen-check meets the original and applies the new text
        # instead of storing a second message (see _deliver_collected).
        # It reads as the edited message itself — kind text, sent at
        # the edit's signed time — because the recipient judges it by
        # edited_at, not by kind.  The holder-level id below stays the
        # outbox entry id, so ack/dedupe at the holder is unchanged.
        # A DM reaction seals the same way, as a reaction leg of the
        # target message: the envelope carries the target's id, kind
        # "reaction", the token, the signed reaction id and the signed
        # send time — no pre-signed /tau/react bytes ride the relay,
        # the envelope's own signature is the proof of who reacted.
        # A DM retract seals the same way, as a retract leg of the
        # target message: the envelope carries the target's id, kind
        # "retract", the signed retract id and the signed send time —
        # no pre-signed /tau/retract bytes ride the relay, the
        # envelope's own signature is the proof of who retracted.
        sealed_id = fresh.id
        sealed_kind = getattr(fresh, "kind", None)
        sealed_reaction = None
        if is_edit:
            sealed_id = edit["target"]
            sealed_kind = None
        if is_reaction:
            sealed_id = reaction["target"]
            # A short prefix names the message only to this node; seal
            # the canonical id so the recipient, who matches reactions
            # by exact id, lands it under the message it names.
            try:
                known_target = self.inbox.resolve(sealed_id)
            except ValueError:
                known_target = None
            if (
                known_target is not None
                and known_target.get("kind") != "group"
                and isinstance(known_target.get("id"), str)
            ):
                sealed_id = known_target["id"]
            sealed_kind = "reaction"
            sealed_reaction = {
                "token": reaction["token"],
                "reaction_id": reaction["reaction_id"],
            }
        sealed_retract = None
        if is_retract:
            sealed_id = retract["target"]
            # A short prefix names the message only to this node; seal
            # the canonical id so the recipient, who matches retracts
            # by exact id, lands it under the message it names.
            try:
                known_target = self.inbox.resolve(sealed_id)
            except ValueError:
                known_target = None
            if (
                known_target is not None
                and known_target.get("kind") != "group"
                and isinstance(known_target.get("id"), str)
            ):
                sealed_id = known_target["id"]
            sealed_kind = "retract"
            sealed_retract = {"retract_id": retract["retract_id"]}
            if fresh.group_id is not None:
                # The group context names the retracted copy: legs
                # carry a different wire id per member, so the
                # recipient resolves its own copy from the author and
                # shared send time instead (see _deliver_collected).
                sealed_retract["target_author"] = retract["target_author"]
                sealed_retract["target_sent_at"] = retract["target_sent_at"]
        try:
            blob = seal_message(
                self.identity,
                sender_name=self.name,
                recipient_public_key=recipient.public_key,
                message_id=sealed_id,
                text=fresh.text,
                sent_at=fresh.wire_sent_at,
                group=sealed_group,
                expires_at=fresh.message_expires_at,
                in_reply_to=fresh.in_reply_to,
                location=fresh.location,
                contact=fresh.contact,
                beacon=fresh.beacon,
                kind=sealed_kind,
                edited_at=fresh.edited_at,
                reaction=sealed_reaction,
                retract=sealed_retract,
                poll_options=fresh.poll_options,
                poll_multiple=fresh.poll_multiple,
                poll_vote=fresh.poll_vote,
                poll_unvote=fresh.poll_unvote,
                poll_close=fresh.poll_close,
            )
            payload = build_mail_store(
                to=fresh.to_hex,
                message_id=fresh.id,
                blob=blob,
                expires_at=fresh.expires_at,
            )
        except (MailboxError, ProtocolError) as exc:
            log.debug("Could not seal queued message %s: %s", entry.id, exc)
            return False
        # A replacement can still land after the fresh read: do not
        # deposit the superseded version — it delivers in a later round.
        if not self._queued_version_matches(
            entry.id,
            text=fresh.text,
            edited_at=fresh.edited_at,
            timeout=_remaining(deadline),
        ):
            return False
        try:
            self._request(
                peer, REQUEST_MAIL_STORE, payload, timeout, deadline=deadline
            )
        except NodeError:
            return False
        try:
            self.mailbox.record_deposit(
                entry.id, peer.hexhash, timeout=_remaining(deadline)
            )
        except TimeoutError:
            # The sealed copy is with the holder; the deposit record
            # stays unrecorded, so a later round may deposit it again
            # (the holder dedupes by message id).
            log.warning(
                "Left a sealed copy of %s with %s but the mailbox lock "
                "stayed busy; the deposit is unrecorded",
                entry.id,
                peer.hexhash,
            )
        log.info(
            "Left a sealed copy of %s with %s for %s",
            entry.id,
            peer.hexhash,
            entry.to_hex,
        )
        return True

    def _flush_read_receipts(self) -> int:
        """Send receipts for inbox messages stamped read but unreceipted.

        A one-shot reader stamps ``read_at`` when it displays a DM;
        this sweep — run by the serving node's mail loop and by any
        one-shot flush — is what actually delivers those receipts.
        A sender that cannot be discovered gets its receipt queued by
        hash (see ``send_read_receipts``), so the ids are stamped and
        later sweeps do not repeat the discovery wait.  Returns how
        many receipts were sent or queued.
        """
        if not self.read_receipts_enabled:
            return 0
        if self.identity is None:
            return 0
        # The stamp may have been written by a one-shot `tau messages`
        # in another process; reload before deciding what is owed.
        try:
            self.inbox.reload()
        except Exception:
            log.debug("Could not reload inbox", exc_info=True)
            return 0
        try:
            pending = self.inbox.read_unreceipted()
        except Exception:
            log.debug("Could not list read messages", exc_info=True)
            return 0
        if not pending:
            return 0
        by_peer: Dict[str, List[str]] = {}
        read_times: Dict[str, float] = {}
        for entry in pending:
            peer_hash = str(entry.get("destination") or "")
            message_id = str(entry.get("id") or "")
            if not peer_hash or not message_id:
                continue
            ids = by_peer.setdefault(peer_hash, [])
            if message_id not in ids:
                ids.append(message_id)
            read_times[message_id] = float(entry.get("read_at") or time.time())
        dispatched = 0
        for peer_hash, ids in by_peer.items():
            read_at = max(read_times[mid] for mid in ids)
            try:
                result = self.send_read_receipts(
                    peer_hash, ids, read_at=read_at, timeout=_MAIL_REQUEST_TIMEOUT
                )
            except Exception:
                log.debug(
                    "Could not send read receipt to %s", peer_hash, exc_info=True
                )
                continue
            handled = result.get("ids") or []
            if handled:
                dispatched += 1
                try:
                    self.inbox.mark_receipt_sent(handled)
                except Exception:  # pragma: no cover - defensive
                    log.debug("Could not stamp read receipts", exc_info=True)
        return dispatched

    def _flush_receipts(self, peer: Peer, timeout: float) -> int:
        """Move queued read receipts for *peer*: direct, then deposits.

        Direct delivery uses the signed ``/tau/read`` request, which
        needs no mail capability — a pre-mail peer can still be told
        its messages were read.  Deposits (sealed copies left with a
        holder) need the mail capability, like message deposits, and
        are skipped for a recipient that advertises caps without
        ``read``: an old node would only drop the sealed receipt.
        """
        moved = 0
        # Queued receipts pause while the reader has opted out; they are
        # kept (not discarded) and resume if the setting is turned back on.
        if not self.read_receipts_enabled:
            return 0
        if peer.caps and "read" not in peer.caps:
            return 0
        for entry in self.mailbox.due_receipts(to=peer.destination_hash):
            if self._deliver_receipt_entry(peer, entry, timeout):
                moved += 1
        if peer.caps and "mail" not in peer.caps:
            return moved
        now = time.time()
        for entry in self.mailbox.receipt_outbox_list():
            if entry.to == peer.destination_hash:
                continue
            recipient = self.registry.get(entry.to)
            if recipient is not None and recipient.caps and "read" not in recipient.caps:
                continue
            holders = entry.held_by
            if (
                len(holders) >= MAX_HOLDERS_PER_MESSAGE
                and peer.hexhash not in holders
            ):
                continue
            last_deposit = holders.get(peer.hexhash)
            if last_deposit is not None and now - last_deposit < _DEPOSIT_RETRY_AFTER:
                continue
            if self._deposit_receipt_entry(peer, entry, timeout):
                moved += 1
        return moved

    def _deliver_receipt_entry(self, peer: Peer, entry: Any, timeout: float) -> bool:
        """Send one queued receipt direct over the link to its sender."""
        with self.mailbox.transaction():
            if self.mailbox.get_receipt_outbox(entry.id) is None:
                return False
        if self.identity is None:
            return False
        try:
            payload = build_read_receipt(
                self.identity,
                message_ids=list(entry.message_ids),
                read_at=entry.read_at,
            )
        except ProtocolError as exc:
            log.debug("Could not sign queued receipt %s: %s", entry.id, exc)
            return False
        try:
            self._request(peer, REQUEST_READ, payload, timeout)
        except NodeError as exc:
            self.mailbox.record_receipt_attempt(entry.id, error=str(exc))
            return False
        self.mailbox.remove_receipt_outbox(entry.id)
        log.info("Delivered read receipt %s to %s", entry.id, peer.hexhash)
        return True

    def _deposit_receipt_entry(self, peer: Peer, entry: Any, timeout: float) -> bool:
        """Leave a sealed copy of a receipt with *peer* for its sender."""
        with self.mailbox.transaction():
            if self.mailbox.get_receipt_outbox(entry.id) is None:
                return False
        if self.identity is None:
            return False
        recipient = self.registry.get(entry.to)
        if recipient is None:
            # Without the sender's public key the receipt cannot be
            # sealed for anyone else to hold; direct delivery only.
            return False
        try:
            blob = seal_receipt(
                self.identity,
                sender_name=self.name,
                recipient_public_key=recipient.public_key,
                receipt_id=entry.id,
                message_ids=list(entry.message_ids),
                read_at=entry.read_at,
            )
            payload = build_mail_store(
                to=entry.to_hex,
                message_id=entry.id,
                blob=blob,
                expires_at=entry.expires_at,
            )
        except (MailboxError, ProtocolError) as exc:
            log.debug("Could not seal queued receipt %s: %s", entry.id, exc)
            return False
        with self.mailbox.transaction():
            if self.mailbox.get_receipt_outbox(entry.id) is None:
                return False
        try:
            self._request(peer, REQUEST_MAIL_STORE, payload, timeout)
        except NodeError:
            return False
        self.mailbox.record_receipt_deposit(entry.id, peer.hexhash)
        log.info(
            "Left a sealed copy of receipt %s with %s for %s",
            entry.id,
            peer.hexhash,
            entry.to_hex,
        )
        return True

    def _collect_mail(
        self, peer: Peer, timeout: float, *, deadline: Optional[float] = None
    ) -> int:
        # Without a consumer, fetched mail would be marked seen and acked
        # while never shown to anyone, so leave it held for a live node.
        if self.on_message is None:
            return 0
        if self.identity is None or self.destination is None:
            return 0
        if peer.caps and "mail" not in peer.caps:
            return 0
        acks = self.mailbox.take_pending_acks(peer.hexhash)
        try:
            response = self._request(
                peer,
                REQUEST_MAIL_FETCH,
                build_mail_fetch(acks),
                timeout,
                deadline=deadline,
            )
        except NodeError:
            if acks:
                self.mailbox.add_pending_acks(peer.hexhash, acks)
            return 0

        received = 0
        new_acks: List[str] = []
        for item in response.get("messages") or []:
            if not isinstance(item, dict):
                continue
            message_id = item.get("id")
            blob_text = item.get("blob")
            if not isinstance(message_id, str) or not isinstance(blob_text, str):
                continue
            try:
                blob = base64.b64decode(blob_text, validate=True)
                kind, payload = open_sealed_envelope(self.identity, blob)
            except (ValueError, MailboxError) as exc:
                log.warning("Dropping unreadable held mail %s: %s", message_id, exc)
                # Unreadable is final: ack it so the holder drops
                # the garbage instead of serving it forever.
                new_acks.append(message_id)
                continue
            if kind == "sealed_receipt":
                # A receipt is not a message: record the reads and move
                # on.  The envelope is already acked below, and a
                # receipt is never receipted itself.
                self._record_receipt(
                    reader_hash=payload["from"],
                    message_ids=payload["ids"],
                    read_at=payload["read_at"],
                )
                new_acks.append(message_id)
                continue
            message = payload
            # The holder's deposit time is a late poll's in-flight
            # proof (see _accept_retired_group_poll): a value the
            # sender never supplies is no proof, so only a finite
            # number from the fetch response counts — and only from
            # a holder other than the sender and on the retired
            # roster, which the delivery checks before accepting
            # anything on it.
            stored_at = item.get("stored_at")
            if (
                not isinstance(stored_at, (int, float))
                or isinstance(stored_at, bool)
                or not math.isfinite(stored_at)
            ):
                stored_at = None
            try:
                delivered = self._deliver_collected(
                    message,
                    held_stored_at=stored_at,
                    held_by=peer.hexhash,
                )
            except DeliveryDeferredError as exc:
                # The delivery could not be recorded (for example the
                # group-reaction cleanup could not persist): do NOT
                # ack the envelope, so the holder keeps its copy and
                # a later fetch retries it.  Acking here would let
                # the holder drop the only copy of a message this
                # node never recorded.
                log.warning(
                    "Delivery of held mail %s deferred: %s", message_id, exc
                )
                continue
            if delivered:
                received += 1
            # Delivered, blocked, already seen, or expired: the
            # delivery resolved, so the holder can drop its copy.
            new_acks.append(message_id)
        if new_acks:
            self.mailbox.add_pending_acks(peer.hexhash, new_acks)
        return received

    def _process_local_held(self) -> int:
        """Deliver envelopes addressed to this node that it holds itself."""
        if self.on_message is None:
            return 0
        if self.identity is None or self.destination is None:
            return 0
        received = 0
        for envelope in self.mailbox.held_for(self.destination.hash):
            try:
                kind, payload = open_sealed_envelope(self.identity, envelope.blob)
            except MailboxError as exc:
                log.warning(
                    "Dropping unreadable held mail %s: %s", envelope.id, exc
                )
                payload = None
                kind = None
            if kind == "sealed_receipt" and payload is not None:
                still_held = self.mailbox.drop_held(
                    envelope.id, to=self.destination.hash
                )
                if not still_held:
                    # Dropped by the owner (tau outbox drop-held) after
                    # this sweep listed it: do not record a receipt
                    # for a copy we no longer hold.
                    continue
                self._record_receipt(
                    reader_hash=payload["from"],
                    message_ids=payload["ids"],
                    read_at=payload["read_at"],
                )
                continue
            if kind != "sealed_message" or payload is None:
                # Unreadable: drop the garbage copy.
                self.mailbox.drop_held(
                    envelope.id, to=self.destination.hash
                )
                continue
            # A sealed message is dropped only once its delivery has
            # resolved (delivered, blocked, seen, or expired).  A
            # delivery that fails transiently keeps the copy held
            # for a later sweep: dropping it first would lose the
            # only copy of a message this node never recorded.
            # This check is a fast path only: it reads the serving
            # process's cached held pool, so a drop by another
            # process after the sweep listed the envelope still
            # passes it — the delivery rechecks ownership inside
            # its mailbox transaction (see _deliver_collected)
            # before anything is stored or published.
            if not self.mailbox.is_held(
                envelope.id, to=self.destination.hash
            ):
                # Dropped by the owner (tau outbox drop-held) after this
                # sweep listed it: do not surface a copy we no longer hold.
                continue
            try:
                delivered = self._deliver_collected(
                    payload,
                    held_id=envelope.id,
                    held_to=self.destination.hash,
                    # This node is the holder here, so its own
                    # deposit record is the proof — on its own
                    # clock, the same clock the retirement stamp
                    # uses (see _accept_retired_group_poll).
                    held_stored_at=envelope.stored_at,
                    held_by=self.destination_hexhash,
                )
            except DeliveryDeferredError as exc:
                log.warning(
                    "Delivery of local held mail %s deferred: %s",
                    envelope.id,
                    exc,
                )
                continue
            if delivered:
                received += 1
            self.mailbox.drop_held(envelope.id, to=self.destination.hash)
        return received

    def _apply_relayed_dm_reaction(
        self,
        message: Dict[str, Any],
        *,
        held_id: Optional[str] = None,
        held_to: Optional[bytes] = None,
    ) -> bool:
        """Apply a relayed reaction leg to the DM it names.

        The leg's id is the target message's id (see
        :meth:`_deposit_entry`), and its ``reaction`` field carries
        the token and the signed reaction id.  The sealed envelope's
        own signature proves who reacted — the same authentication a
        relayed message's sender gets — so no separate ``/tau/react``
        signature is re-verified here.  Latest per reactor wins, as
        on the direct path (:meth:`Inbox.record_reaction`): a stale
        leg never rewinds a newer reaction or retraction, and a
        duplicate leg is dropped on its seen key.  A reaction whose
        target has not arrived yet is still stored, so it surfaces
        when the target lands.  Returns True when the reaction landed
        (the delivery counts as received, and the console is told via
        ``on_reaction`` exactly like a direct reaction); False when
        the leg is stale, a duplicate, expired, malformed, or names a
        group message — the copy is resolved either way, so the holder
        can drop it.  Raises :class:`DeliveryDeferredError` when the
        reaction could not be persisted, so the holder keeps its copy
        for a later retry instead of dropping a reaction the
        recipient never got.
        """
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        reaction = message.get("reaction")
        if not isinstance(reaction, dict):
            # A leg with no reaction payload names nothing to apply.
            return False
        token = reaction.get("token")
        reaction_id = reaction.get("reaction_id")
        if (
            not isinstance(token, str)
            or not isinstance(reaction_id, str)
            or not reaction_id
        ):
            return False
        expires_at = message.get("expires_at")
        if expires_at is not None and (
            not isinstance(expires_at, (int, float))
            or isinstance(expires_at, bool)
            or float(expires_at) <= time.time()
        ):
            # An expired leg never applies.
            return False
        sent_at = message.get("sent_at")
        if not isinstance(sent_at, (int, float)) or isinstance(sent_at, bool):
            return False
        # A retried or relayed reaction replays with the same id; the
        # direct path dedupes on the same key (see _handle_reaction).
        seen_key = f"reaction:{sender}:{reaction_id}"
        if self.mailbox.is_seen(seen_key):
            return False
        target_id = message.get("id")
        if not isinstance(target_id, str) or not target_id:
            return False
        # Reload, resolve, authorize and persist under one mailbox and
        # inbox transaction: the group check must see the inbox as it
        # is at the store (another process may have imported the group
        # message since any cached read), and the held-ownership recheck
        # must see a drop made by another process before anything lands.
        with self.mailbox.transaction(), self.inbox.transaction():
            if held_id is not None and not self.mailbox.is_held(
                held_id, to=held_to
            ):
                # Dropped by the owner after this sweep listed it: defer
                # before anything is stored or published.
                raise DeliveryDeferredError(
                    f"held envelope {held_id} no longer held"
                )
            if self.mailbox.is_seen(seen_key):
                return False
            try:
                resolved = self.inbox.resolve(target_id)
            except ValueError:
                resolved = None
            if resolved is not None and resolved.get("id") != target_id:
                # The match must be exact: resolve also matches unique
                # prefixes, and a short target must never delete a
                # different message from the same sender — the direct
                # path treats a prefix match as an unknown target, so
                # this one does too.
                resolved = None
            if resolved is not None and resolved.get("kind") == "group":
                # A DM reaction leg naming a group message is foreign: a
                # group reaction needs the signed group context and the
                # roster check the direct path runs, and the leg carries
                # neither — so it is refused, never stored.
                return False
            # Store under the canonical id of the message it names, so
            # the reaction shows under exact-id lookups even when the
            # sender used a unique prefix.
            canonical_target = (
                resolved["id"]
                if resolved is not None and isinstance(resolved.get("id"), str)
                else target_id
            )
            # A replay of a reaction already stored — same target,
            # reactor, reaction id and send time — arrives when its
            # seen marker never landed (the marker write failed on
            # the first delivery).  Resolve it without touching the
            # stored record: re-merging would rewrite received_at
            # and publish a duplicate update for the same reaction.
            for stored in self.inbox.all_reactions():
                if (
                    stored.get("target") == canonical_target
                    and stored.get("destination") == sender
                    and stored.get("id") == reaction_id
                    and float(stored.get("sent_at") or 0.0) == float(sent_at)
                ):
                    try:
                        self.mailbox.mark_seen(seen_key)
                    except OSError as exc:
                        # The marker stays missing, but the replay is
                        # resolved either way — the next copy is
                        # dropped here again, not re-published.
                        log.warning(
                            "Could not mark relayed reaction %s seen: %s",
                            seen_key,
                            exc,
                        )
                    return False
            record = {
                "target": canonical_target,
                "reaction": token,
                "from": message.get("from_name", ""),
                "destination": sender,
                "sent_at": float(sent_at),
                "received_at": time.time(),
                "id": reaction_id,
            }
            try:
                stored = self.inbox.record_reaction(record)
            except OSError as exc:
                # The reaction never landed: defer instead of resolving
                # the leg, so the holder keeps its copy and a later sweep
                # retries it — resolving here would drop the only copy of
                # a reaction the recipient never got.
                raise DeliveryDeferredError(
                    f"could not persist relayed reaction for {target_id}: {exc}"
                ) from exc
            if stored is None and token:
                # Stale: a newer reaction from this reactor already
                # stands, and the merge dropped this one — the copy is
                # resolved either way.  (A retraction returns None too,
                # but it applied; only a non-empty token losing means
                # stale.  A stale retraction is indistinguishable from an
                # applied one, so it counts as received — the inbox merge
                # is authoritative and the console merges the same way,
                # so nothing visible changes either way.)
                return False
            try:
                self.mailbox.mark_seen(seen_key)
            except OSError as exc:
                # The reaction is already durable in the inbox and
                # inbox merging dedupes a retry, so a failed marker
                # must not abort the held-mail sweep: log it and
                # complete the delivery (and the publish below)
                # instead.  A duplicate copy of this leg is then
                # re-processed rather than dropped on its seen key,
                # but the merge drops it as stale, so nothing is
                # lost or double-counted.
                log.warning(
                    "Could not mark relayed reaction %s seen: %s",
                    seen_key,
                    exc,
                )
        # The reaction is recorded; a failed fan-out only means the
        # live console missed this update, exactly as on the direct
        # path — the console reseeds from the inbox.
        self._publish_reaction(record)
        return True

    def _apply_relayed_dm_edit(
        self, message: Dict[str, Any], edited_at: float
    ) -> bool:
        """Apply a relayed edited leg to the DM it revises.

        The leg's id is the original message's id (see
        :meth:`_deposit_entry`), so the copy it revises is already
        stored.  Only the message's own author may rewrite it, and
        only a newer edit applies — the direct-path rules in
        :meth:`_handle_dm_edit`, enforced again atomically by
        :meth:`Inbox.apply_edit`.  Returns True when the edit landed
        (the delivery counts as received, and the console is told via
        ``on_edit`` exactly like a direct edit); False when the leg is
        stale, foreign, or names a record that is gone — the copy is
        resolved either way, so the holder can drop it.  Raises
        :class:`DeliveryDeferredError` when the edit could not be
        persisted, so the holder keeps its copy for a later retry
        instead of dropping an edit the recipient never got.
        """
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        try:
            record = self.inbox.resolve(message["id"])
        except ValueError:
            record = None
        if record is None:
            # The original went away between the seen-check and the
            # lookup (a concurrent delete or retract): nothing to
            # rewrite, and the leg is resolved.
            return False
        if (
            record.get("kind") == "group"
            or record.get("direction") != "in"
            or (record.get("destination") or "") != sender
        ):
            return False
        try:
            applied = self.inbox.apply_edit(
                message["id"],
                message.get("text", ""),
                edited_at=edited_at,
                direction="in",
                destination=sender,
                newer_than_existing=True,
            )
        except InboxPersistError as exc:
            # The edit never landed: defer instead of resolving the
            # leg, so the holder keeps its copy and a later sweep
            # retries it — resolving here would drop the only copy
            # of an edit the recipient never got.
            raise DeliveryDeferredError(
                f"could not persist relayed edit for {message['id']}: {exc}"
            ) from exc
        except InboxError:
            # A file record has no text to edit: the leg is resolved.
            return False
        if applied is None:
            # Stale (an older edit lost to a newer one) or the record
            # went away mid-apply: resolved either way.
            return False
        if self.on_edit is not None:
            try:
                self.on_edit(
                    {
                        "target": message["id"],
                        "text": applied.get("text", ""),
                        "edited_at": edited_at,
                        "from": message.get("from_name", ""),
                        "destination": sender,
                    }
                )
            except Exception:  # pragma: no cover - console callback
                log.warning("on_edit callback failed", exc_info=True)
        return True

    def _stored_dm_edit_target(self, message: Dict[str, Any]) -> bool:
        """True when the inbox already holds the DM a relayed copy revises.

        The seen set is capped and evicts old ids, so a stored DM can
        outlive its seen marker: an edit leg for it would otherwise
        fall through to the store path and land as a second copy of
        the message.  Only an inbound DM from the copy's own sender
        counts — group records and sent copies never do.
        """
        message_id = message.get("id")
        if not isinstance(message_id, str) or not message_id:
            return False
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        try:
            record = self.inbox.resolve(message_id)
        except ValueError:
            return False
        return (
            record.get("kind") != "group"
            and record.get("direction") == "in"
            and (record.get("destination") or "") == sender
        )

    def _restore_relayed_original_metadata(
        self, message: Dict[str, Any]
    ) -> None:
        """Restore a leg-stored message's original metadata, if it needs it.

        An edited leg that beats its original stores as the message
        itself, with the edit's send time and none of the original's
        expiry, reply link, location, or poll state.  When the
        original arrives later it is a duplicate — but its metadata is
        authoritative, so merge it onto the stored record while the
        edited text and ``edited_at`` stand.  A plain stored original
        already has its own metadata, so a duplicate copy changes
        nothing.  When the original arrives already expired, the
        stored leg expires with it: it is removed transactionally
        rather than stamped with a past expiry the inbox would keep
        listing until a later purge.  Only a stored record that
        actually carries an edit is ever removed, and only by exact
        id — a plain original re-delivered with a past expiry, or a
        sender-chosen prefix of another message's id, removes
        nothing.  A failed persist raises
        :class:`DeliveryDeferredError` so the envelope is retried
        instead of acknowledged with unrestored metadata.
        """
        if message.get("group") is not None:
            return
        if message.get("edited_at") is not None:
            # A leg, not the original: the edit path above owns it.
            return
        message_id = message.get("id")
        if not isinstance(message_id, str) or not message_id:
            return
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        sent_at = message.get("sent_at")
        if not isinstance(sent_at, (int, float)) or isinstance(sent_at, bool):
            return
        expires_at = message.get("expires_at")
        if (
            isinstance(expires_at, (int, float))
            and not isinstance(expires_at, bool)
            and float(expires_at) <= time.time()
        ):
            # The original expired before it arrived: the stored leg
            # is the same message, so it expires with it.  The inbox
            # method removes only an exact-id record that actually
            # carries an edit and belongs to this sender, all inside
            # one transaction — a plain original re-delivered with a
            # past expiry, or a sender-chosen prefix of another
            # message's id, removes nothing.
            try:
                self.inbox.remove_expired_relayed_leg(
                    message_id, direction="in", destination=sender
                )
            except InboxPersistError as exc:
                raise DeliveryDeferredError(
                    "could not remove expired relayed message "
                    f"{message_id}: {exc}"
                ) from exc
            return
        try:
            self.inbox.restore_original_metadata(
                message_id,
                sent_at=float(sent_at),
                expires_at=expires_at,
                in_reply_to=message.get("in_reply_to"),
                location=message.get("location"),
                contact=message.get("contact"),
                beacon=message.get("beacon"),
                poll_options=message.get("poll_options"),
                poll_vote=message.get("poll_vote"),
                poll_unvote=message.get("poll_unvote"),
                poll_close=message.get("poll_close"),
                kind=message.get("kind") or None,
                direction="in",
                destination=sender,
            )
        except InboxPersistError as exc:
            raise DeliveryDeferredError(
                f"could not restore original metadata for {message_id}: {exc}"
            ) from exc

    def _apply_relayed_dm_retract(
        self,
        message: Dict[str, Any],
        *,
        held_id: Optional[str] = None,
        held_to: Optional[bytes] = None,
    ) -> bool:
        """Apply a relayed retract leg to the DM it names.

        The leg's id is the target message's id (see
        :meth:`_deposit_entry`), and its ``retract`` field carries
        the signed retract id.  The sealed envelope's own signature
        proves who retracted — the same authentication a relayed
        message's sender gets — so no separate ``/tau/retract``
        signature is re-verified here.  Only the message's original
        sender may retract it, exactly as on the direct path
        (:meth:`_handle_retract`): a retraction marker is recorded
        before the copy is deleted, so a copy arriving later still
        loses to it, and a duplicate leg is dropped on its seen key.
        A retract whose target has not arrived yet still records its
        marker, so the original loses to it when it lands.  Returns
        True when the retract landed (the delivery counts as
        received, and the console is told via ``on_retract`` exactly
        like a direct retract); False when the leg is stale, a
        duplicate, expired, malformed, or names a group message or a
        file — the copy is resolved either way, so the holder can
        drop it.  Raises :class:`DeliveryDeferredError` when the
        retract could not be persisted, so the holder keeps its copy
        for a later retry instead of dropping a retract the
        recipient never got.  A message delivered over LXMF is stored
        under an LXMF id the retract cannot name, so that copy stays
        — the same limit as a direct retract (see #248).
        """
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        retract = message.get("retract")
        if not isinstance(retract, dict):
            # A leg with no retract payload names nothing to apply.
            return False
        retract_id = retract.get("retract_id")
        if (
            not isinstance(retract_id, str)
            or not retract_id
        ):
            return False
        expires_at = message.get("expires_at")
        if expires_at is not None and (
            not isinstance(expires_at, (int, float))
            or isinstance(expires_at, bool)
            or float(expires_at) <= time.time()
        ):
            # An expired leg never applies.
            return False
        sent_at = message.get("sent_at")
        if not isinstance(sent_at, (int, float)) or isinstance(sent_at, bool):
            return False
        # A retried or relayed retract replays with the same id; the
        # direct path answers a retried retract ok with deleted False
        # (see _handle_retract), and the same key dedupes it here.
        seen_key = f"retract:{sender}:{retract_id}"
        if self.mailbox.is_seen(seen_key):
            return False
        target_id = message.get("id")
        if not isinstance(target_id, str) or not target_id:
            return False
        # Reload, resolve, authorize and persist under one mailbox and
        # inbox transaction: the group check must see the inbox as it
        # is at the store (another process may have imported the group
        # message since any cached read), and the held-ownership recheck
        # must see a drop made by another process before anything lands.
        removed = None
        with self.mailbox.transaction(), self.inbox.transaction():
            if held_id is not None and not self.mailbox.is_held(
                held_id, to=held_to
            ):
                # Dropped by the owner after this sweep listed it: defer
                # before anything is stored or published.
                raise DeliveryDeferredError(
                    f"held envelope {held_id} no longer held"
                )
            if self.mailbox.is_seen(seen_key):
                return False
            try:
                resolved = self.inbox.resolve(target_id)
            except ValueError:
                resolved = None
            if resolved is not None and resolved.get("id") != target_id:
                # The match must be exact: resolve also matches unique
                # prefixes, and a short target must never authorize (or
                # claim to delete) a different message from the same
                # sender — the direct path treats a prefix match as an
                # unknown target, so this one does too.  Without this,
                # the marker below is recorded and success reported
                # while delete_authorized (exact id only) leaves the
                # received message in place.
                resolved = None
            if resolved is not None and resolved.get("kind") == "group":
                # A DM retract leg naming a group message is foreign: a
                # group retract needs the signed group context and the
                # roster check the direct path runs, and the leg carries
                # neither — so it is refused, never stored.
                return False
            if resolved is not None and resolved.get("kind") == "file":
                # A saved file lives on disk; Inbox.delete drops only the
                # record, so retracting it would leave the file behind —
                # the direct path refuses those retracts too.
                return False
            if resolved is not None and (
                resolved.get("direction") != "in"
                or (resolved.get("destination") or "") != sender
            ):
                # Only a received record from this sender counts: an
                # outgoing record also has the sender's hash in
                # ``destination`` (the recipient), so without the
                # direction check a recipient could delete the sender's
                # own copy.
                return False
            # Record the marker before deleting the copy: if it cannot be
            # persisted, nothing is deleted and the retract is deferred.
            # (A refused retract records nothing: the message stays, so it
            # must stay deliverable.)  The marker is confirmed only when
            # it deleted a stored copy — an unknown target guards an id
            # the node never held, so it goes in the unconfirmed pool
            # exactly as the direct path records it, or a flood of
            # unknown-ID retracts could evict a confirmed marker
            # protecting a real deletion.
            try:
                self._record_retraction(
                    sender, target_id, confirmed=resolved is not None
                )
            except Exception as exc:
                raise DeliveryDeferredError(
                    f"could not record relayed retraction for {target_id}: {exc}"
                ) from exc
            if resolved is not None:
                # Authorize and delete as one exact-ID operation: the
                # checks above pick the refusal, but the delete itself
                # re-verifies the exact id, direction, and sender
                # inside the same inbox transaction, so two concurrent
                # retracts of one short id can never reselect a
                # different record by prefix.
                try:
                    removed = self.inbox.delete_authorized(
                        target_id,
                        direction="in",
                        destination=sender,
                    )
                except InboxError as exc:
                    raise DeliveryDeferredError(
                        f"could not persist relayed retraction for "
                        f"{target_id}: {exc}"
                    ) from exc
            try:
                self.mailbox.mark_seen(seen_key)
            except OSError as exc:
                # The retract is already durable (marker recorded, copy
                # deleted) and the marker suppresses a retry, so a failed
                # seen marker must not abort the held-mail sweep: log it
                # and complete the delivery (and the publish below)
                # instead.  A duplicate copy of this leg is then
                # re-processed rather than dropped on its seen key,
                # but the marker drops it as already retracted, so
                # nothing is lost or double-counted.
                log.warning(
                    "Could not mark relayed retract %s seen: %s",
                    seen_key,
                    exc,
                )
        # The retract is recorded; a failed fan-out only means the
        # live console missed this update, exactly as on the direct
        # path — the console reseeds from the inbox.
        if removed is not None and self.on_retract is not None:
            try:
                self.on_retract(removed)
            except Exception:  # pragma: no cover - console callback
                log.warning("on_retract callback failed", exc_info=True)
        return True

    def _cancel_queued_group_send(
        self, group_id: str, sent_at: float
    ) -> None:
        """Cancel this node's still-queued legs for one group send.

        Removes every outbox leg for ``(group_id, sent_at)`` and
        records the sent-group retraction marker, so a later sweep
        cannot deliver the retracted post to members who were
        offline.  Raises :class:`DeliveryDeferredError` when the
        cancellation could not be persisted: the caller must then
        leave the retract unmarked-seen, so a retry finishes the
        cancellation instead of dropping the only copy of a
        retract whose legs are still queued.
        """
        try:
            for entry in self.mailbox.outbox_list():
                if (
                    entry.group_id == group_id
                    and entry.wire_sent_at == sent_at
                ):
                    self.mailbox.remove_outbox(entry.id)
                    # A cancelled leg never went out: forget its sent
                    # record too, or the retracted post lingers in
                    # the sender's history as an undelivered message.
                    self.mailbox.discard_sent(entry.id)
            self.mailbox.record_sent_group_retraction(group_id, sent_at)
        except Exception as exc:
            # The message stays group-neutral: a secret group's opaque
            # id must not reach the log through this error (see the
            # CodeQL clear-text-logging alerts on main). The cause
            # stays chained for debugging.
            raise DeliveryDeferredError(
                "could not cancel queued legs for a retracted group send"
            ) from exc

    def _apply_relayed_group_retract(
        self,
        message: Dict[str, Any],
        *,
        held_id: Optional[str] = None,
        held_to: Optional[bytes] = None,
    ) -> bool:
        """Apply a relayed group-retract leg to the copy it names.

        The leg's id is the author's wire id for the message (see
        :meth:`_deposit_entry`); its ``retract`` field carries the
        signed retract id plus the group context (author and shared
        send time), and its ``group`` field names the group — so the
        recipient resolves its own leg copy even though wire ids
        differ per member.  The sealed envelope's own signature
        proves who retracted, exactly as on the direct path
        (:meth:`_handle_retract`): only the message's author or the
        group's creator may retract it, the group-context marker is
        recorded so a copy arriving later still loses, and a duplicate
        leg is dropped on its seen key.  A retract whose target has
        not arrived yet still records its marker, so the original
        loses to it when it lands.  Returns True when the retract
        landed (the delivery counts as received, and the console is
        told via ``on_retract`` exactly like a direct retract); False
        when the leg is stale, a duplicate, expired, malformed, or
        refuses authorization — the copy is resolved either way, so
        the holder can drop it.  Raises :class:`DeliveryDeferredError`
        when the retract could not be persisted, so the holder keeps
        its copy for a later retry instead of dropping a retract the
        recipient never got.
        """
        sender = message.get("from") if isinstance(message.get("from"), str) else ""
        retract = message.get("retract")
        if not isinstance(retract, dict):
            # A leg with no retract payload names nothing to apply.
            return False
        retract_id = retract.get("retract_id")
        if not isinstance(retract_id, str) or not retract_id:
            return False
        group = message.get("group")
        if not isinstance(group, dict):
            return False
        group_id = group.get("id")
        target_author = retract.get("target_author")
        target_sent_at = retract.get("target_sent_at")
        if (
            not isinstance(group_id, str)
            or not group_id
            or not isinstance(target_author, str)
            or not target_author
            or not isinstance(target_sent_at, (int, float))
            or isinstance(target_sent_at, bool)
        ):
            # No group context to resolve by: the target id alone
            # only matches the author's sent record, never this
            # node's copy.
            return False
        expires_at = message.get("expires_at")
        if expires_at is not None and (
            not isinstance(expires_at, (int, float))
            or isinstance(expires_at, bool)
            or float(expires_at) <= time.time()
        ):
            # An expired leg never applies.
            return False
        sent_at = message.get("sent_at")
        if not isinstance(sent_at, (int, float)) or isinstance(sent_at, bool):
            return False
        # A retried or relayed retract replays with the same id; the
        # direct path answers a retried retract ok with deleted False
        # (see _handle_retract), and the same key dedupes it here.
        seen_key = f"retract:{sender}:{retract_id}"
        if self.mailbox.is_seen(seen_key):
            return False
        target_id = message.get("id")
        if not isinstance(target_id, str) or not target_id:
            return False
        # Reload, resolve, authorize and persist under one mailbox and
        # inbox transaction: the group check must see the inbox as it
        # is at the store (another process may have imported the group
        # message since any cached read), and the held-ownership
        # recheck must see a drop made by another process before
        # anything lands.
        removed = None
        with self.mailbox.transaction(), self.inbox.transaction():
            if held_id is not None and not self.mailbox.is_held(
                held_id, to=held_to
            ):
                # Dropped by the owner after this sweep listed it: defer
                # before anything is stored or published.
                raise DeliveryDeferredError(
                    f"held envelope {held_id} no longer held"
                )
            if self.mailbox.is_seen(seen_key):
                return False
            # Resolve this node's copy from the signed group context:
            # the envelope's signature (verified by open_message)
            # covers the context, so a relay cannot retarget the
            # retract onto a different message.
            local = self.inbox.find_group_message(
                group_id, target_author, target_sent_at
            )
            stored = local
            local_id = str(local["id"]) if local is not None else None
            # A group creator may retract any member's message
            # (moderation).  The creator is verified against the
            # pinned roster for the group id in the signed context —
            # never against a claim in the payload.
            pinned = pinned_group(self.groups, group_id)
            moderator = (
                pinned is not None
                and (pinned.get("creator") or "") == sender
                and sender != target_author
            )
            try:
                own_hash = self.destination_hexhash
            except NodeError:  # pragma: no cover - a started node has one
                own_hash = ""
            if stored is None and moderator and target_author == own_hash:
                # The author's own copy of their group send is a sent
                # record (direction "out", no member destination, the
                # shared time in leg_sent_at), so the received-copy
                # lookup above never finds it — resolve it by its
                # shared send time.
                sent = self.inbox.find_sent_group_message(
                    group_id, target_sent_at
                )
                if sent is not None:
                    stored = sent
                    local_id = str(sent["id"])
            if stored is None:
                # A group-context marker is keyed by the group, so a
                # caller the pinned roster does not name must not
                # write one: otherwise any authenticated caller could
                # flood the bounded marker store and evict real
                # markers.  But a missing roster must not refuse: a
                # member who has not received any group traffic yet
                # has no pinned roster, and their retract is exactly
                # what must record the marker, so a copy arriving
                # later still loses to it.
                if pinned is not None and sender not in (
                    pinned.get("members") or []
                ):
                    return False
                # A caller retracting someone else's message must be
                # the group's verified creator (see moderator above):
                # without a pinned roster there is nothing to verify
                # against, so fail closed instead of recording a marker
                # that could never suppress the message — and a member
                # who is neither the author nor the creator must not
                # write one either, or their marker would sit confirmed
                # in the bounded store while suppressing nothing.
                if sender != target_author and not moderator:
                    return False
                # No stored copy to check the sender against — the
                # message may already be deleted or never have
                # arrived.  Record the marker anyway: the retract is
                # authenticated, and a copy arriving later (a relayed
                # copy, or one that outlives the seen cache) must
                # still lose to it.  The key carries the author's hash
                # — the caller's own for an author retract, the named
                # author for a moderator retract — so a sender can
                # only ever suppress their own messages, and a
                # creator only ever their own group's.
                try:
                    marker_sender = (
                        target_author if moderator else sender
                    )
                    self._record_retraction(
                        marker_sender, target_id, confirmed=pinned is not None
                    )
                    self.mailbox.record_group_retraction(
                        marker_sender,
                        group_id,
                        target_sent_at,
                        confirmed=pinned is not None,
                    )
                except Exception as exc:
                    raise DeliveryDeferredError(
                        f"could not record relayed retraction for "
                        f"{target_id}: {exc}"
                    ) from exc
                if moderator and target_author == own_hash:
                    # The retracted post is this node's own send and
                    # its sent record is already gone — a direct
                    # retract, or an earlier relayed attempt that
                    # deleted the copy before its cancellation
                    # failed.  Cancel the still-queued legs here, so
                    # a retry after a failed cancellation finishes
                    # the job instead of returning with the legs
                    # still deliverable.
                    self._cancel_queued_group_send(
                        group_id, float(target_sent_at)
                    )
                try:
                    self.mailbox.mark_seen(seen_key)
                except OSError as exc:
                    # The retract is already durable (marker
                    # recorded) and the marker suppresses a retry, so
                    # a failed seen marker must not abort the held-mail
                    # sweep: log it and complete the delivery instead.
                    log.warning(
                        "Could not mark relayed retract %s seen: %s",
                        seen_key,
                        exc,
                    )
                return True
            # Only the message's author or the group's creator may
            # retract it: a received copy from the named author, or
            # this node's own sent record when the creator retracts a
            # message this node authored (its direction is "out" and
            # it carries no member destination — the shared send time
            # identifies it).
            is_author = (
                stored.get("direction") == "in"
                and stored.get("destination") == sender
            )
            is_moderated = (
                moderator
                and stored.get("kind") == "group"
                and stored.get("group") == group_id
                and (
                    (
                        stored.get("direction") == "in"
                        and stored.get("destination") == target_author
                    )
                    or (
                        stored.get("direction") == "out"
                        and target_author == own_hash
                    )
                )
            )
            if not (is_author or is_moderated):
                return False
            # Membership is checked against the pinned roster, exactly
            # as for a group reaction: an allow-listed outsider who
            # learned a group id must not retract a retained copy, and
            # a missing roster fails closed (the group was deleted, so
            # there is no membership to verify).
            if pinned is None or sender not in (pinned.get("members") or []):
                return False
            # Record the marker before deleting the copy: if it cannot
            # be persisted, nothing is deleted and the retract is
            # deferred.  (A refused retract records nothing: the
            # message stays, so it must stay deliverable.)  The marker
            # is confirmed: the retract was honoured against a stored
            # copy, so a flood of unknown-ID markers must not evict it
            # at the cap.  A group retract also records the
            # group-context marker, so a copy arriving later under
            # another leg id still loses to it.
            try:
                # The marker is keyed by the message's author, never
                # by the caller: a moderator retract records it under
                # the named author, or a copy arriving later would
                # never match it (delivery checks the author's hash).
                marker_sender = target_author if moderator else sender
                self._record_retraction(
                    marker_sender, local_id, confirmed=True
                )
                self.mailbox.record_group_retraction(
                    marker_sender,
                    group_id,
                    target_sent_at,
                    confirmed=True,
                )
            except Exception as exc:
                raise DeliveryDeferredError(
                    f"could not record relayed retraction for {local_id}: "
                    f"{exc}"
                ) from exc
            # Authorize and delete as one exact-ID operation: the
            # checks above pick the refusal, but the delete itself
            # re-verifies the exact id, direction, and sender inside
            # the same inbox transaction, so two concurrent retracts
            # of one short id can never reselect a different record
            # by prefix.
            try:
                removed = self.inbox.delete_authorized(
                    local_id,
                    direction=str(stored.get("direction") or "in"),
                    destination=str(stored.get("destination") or ""),
                )
            except InboxError as exc:
                raise DeliveryDeferredError(
                    f"could not persist relayed retraction for "
                    f"{local_id}: {exc}"
                ) from exc
            if is_moderated and stored.get("direction") == "out":
                # The moderated post is this node's own send: its
                # queued legs would still deliver it to members who
                # were offline, so cancel them before the retract is
                # marked seen — a failed cancellation defers the
                # delivery (see _cancel_queued_group_send) instead
                # of leaving the legs deliverable after the retract
                # is already seen.
                self._cancel_queued_group_send(
                    group_id, float(target_sent_at)
                )
            try:
                self.mailbox.mark_seen(seen_key)
            except OSError as exc:
                # The retract is already durable (marker recorded, copy
                # deleted) and the marker suppresses a retry, so a failed
                # seen marker must not abort the held-mail sweep: log it
                # and complete the delivery (and the publish below)
                # instead.  A duplicate copy of this leg is then
                # re-processed rather than dropped on its seen key,
                # but the marker drops it as already retracted, so
                # nothing is lost or double-counted.
                log.warning(
                    "Could not mark relayed retract %s seen: %s",
                    seen_key,
                    exc,
                )
        # The retract is recorded; a failed fan-out only means the
        # live console missed this update, exactly as on the direct
        # path — the console reseeds from the inbox.
        if removed is not None and self.on_retract is not None:
            try:
                self.on_retract(removed)
            except Exception:  # pragma: no cover - console callback
                log.warning("on_retract callback failed", exc_info=True)
        return True

    def _deliver_collected(
        self,
        message: Dict[str, Any],
        *,
        held_id: Optional[str] = None,
        held_to: Optional[bytes] = None,
        held_stored_at: Optional[float] = None,
        held_by: Optional[str] = None,
    ) -> bool:
        """Hand a decrypted relayed message to the user, at most once.

        ``held_id`` names the local held envelope this copy came
        from (the local-held sweep passes it; the fetch path does
        not).  When given, ownership is rechecked inside the mailbox
        transaction that guards the store: the sweep's pre-delivery
        ``is_held`` reads the serving process's cached held pool, so
        a drop by another process (``tau outbox drop-held``) after
        the sweep listed the envelope is invisible to it — but the
        transaction reloads the mailbox from disk, so the recheck
        sees the drop and the delivery is deferred before anything
        is stored or published.

        ``held_stored_at`` / ``held_by`` are the relay proof for a
        group poll: when the holder that served this envelope stored
        it, on the holder's clock, and which peer served it (see
        :meth:`_accept_retired_group_poll`).  A poll for a retired
        group id is accepted only on that proof, so a relayed leg
        without it — an old holder, a local copy with no record —
        is refused exactly like a live one.
        """
        sender = message.get("from")
        if self.blocklist.is_blocked(
            sender if isinstance(sender, str) else None
        ):
            # Same silent drop as a direct message, checked before the
            # allow-list.  Do not mark it seen: another holder's copy
            # may still be delivered if the sender is unblocked later.
            log.info(
                "Relayed message from %s denied by the block-list",
                sender or "unknown",
            )
            return False
        if message.get("kind") == JOIN_REQUEST_KIND:
            # Same interception as the live path: a relayed join
            # request is decided, never stored as chat and never a
            # DM request.  Processing is idempotent, so a duplicate
            # relayed copy re-answers instead of double-adding, and
            # the delivery counts as resolved either way.
            try:
                self._process_join_request(
                    message.get("text", ""),
                    sender if isinstance(sender, str) else "",
                    time.time(),
                )
            except InviteError as exc:
                log.info(
                    "Relayed join request from %s rejected: %s",
                    sender or "unknown",
                    exc,
                )
            return True
        if not self.allowlist.is_allowed(
            sender if isinstance(sender, str) else None
        ):
            # The sender hash in a sealed envelope is authenticated
            # (open_message verifies it against the signing key), so
            # this is the same admission decision as a direct message.
            # Do not mark it seen: another holder's copy may still be
            # delivered if the sender is admitted later.
            log.info(
                "Relayed message from %s denied by the DM allow-list",
                sender or "unknown",
            )
            return False
        if message.get("kind") == "reaction":
            # A relayed reaction leg: a queued DM reaction the
            # sender's sweep deposited with a holder (see
            # _deposit_entry).  It names the reacted-to message, so
            # it is applied, never stored as chat — the target is a
            # message this node sent, so it is not in the seen set
            # the branch below checks.
            return self._apply_relayed_dm_reaction(
                message, held_id=held_id, held_to=held_to
            )
        if message.get("kind") == "retract":
            if isinstance(message.get("group"), dict):
                # A relayed group-retract leg: a queued group retract
                # the sender's sweep deposited with a holder (see
                # _deposit_entry).  It carries the signed group
                # context, so the recipient resolves its own leg copy
                # even though wire ids differ per member.
                return self._apply_relayed_group_retract(
                    message, held_id=held_id, held_to=held_to
                )
            # A relayed retract leg: a queued DM retract the
            # sender's sweep deposited with a holder (see
            # _deposit_entry).  It names the retracted message, so
            # it is applied, never stored as chat — the target is a
            # message this node received, so it is in the seen set
            # the branch below checks.
            return self._apply_relayed_dm_retract(
                message, held_id=held_id, held_to=held_to
            )
        if self.mailbox.is_seen(message["id"]) or self._stored_dm_edit_target(
            message
        ):
            # An already-seen id carrying a newer edit time is an
            # edited leg of a DM: a queued edit the sender's sweep
            # deposited with a holder (see _deposit_entry).  Only the
            # message's own author may rewrite it, and only a newer
            # edit applies — the direct-path rules in _handle_dm_edit.
            # An expired leg never applies.  A leg whose original has
            # not arrived yet is not seen at all, so it stores as the
            # message itself (with the edit time as its edited_at);
            # the original arriving later is a duplicate, but its
            # metadata is restored onto the stored leg first (see
            # _restore_relayed_original_metadata).  A stored DM can
            # also outlive its seen marker (the seen set evicts old
            # ids), so the stored-record check above keeps its legs
            # from landing as second copies.
            if message.get("group") is None:
                edited_at = message.get("edited_at")
                expires_at = message.get("expires_at")
                if (
                    isinstance(edited_at, (int, float))
                    and not isinstance(edited_at, bool)
                    and (
                        expires_at is None
                        or (
                            isinstance(expires_at, (int, float))
                            and not isinstance(expires_at, bool)
                            and float(expires_at) > time.time()
                        )
                    )
                ):
                    return self._apply_relayed_dm_edit(
                        message, float(edited_at)
                    )
                self._restore_relayed_original_metadata(message)
            return False
        expires_at = message.get("expires_at")
        if expires_at is not None and expires_at <= time.time():
            # Past the sender's deadline: do not record or show it.
            log.info("Dropping expired relayed message %s", message["id"])
            return False
        group = message.get("group")
        pinned: Optional[Dict[str, Any]] = None
        if group is not None:
            sender = message.get("from")
            pinned = self._accept_group_message(
                sender if isinstance(sender, str) else "",
                group,
                sent_at=message.get("sent_at"),
                topic_sent_at=group.get("topic_sent_at"),
                announcements_sent_at=group.get("announcements_sent_at"),
                poll_close=message.get("poll_close"),
                poll_unvote=message.get("poll_unvote"),
                poll_options=message.get("poll_options"),
                held_stored_at=held_stored_at,
                held_by=held_by,
            )
            if pinned is None:
                log.info(
                    "Relayed group message from %s rejected: sender or "
                    "node not on the roster, or the roster changed",
                    sender or "unknown",
                )
                return False
            if pinned.get("retired_poll_close_deferred"):
                # Same as the live path, but a relayed delivery
                # defers by raising: returning False would ack the
                # envelope and let the holder drop the only copy of
                # a close its poll may still validate (see
                # DeliveryDeferredError).
                log.info(
                    "Deferring relayed retired-group poll close from "
                    "%s: its poll has not arrived yet for group %s",
                    sender[:8] if sender else "unknown",
                    pinned.get("name"),
                )
                raise DeliveryDeferredError(
                    "group poll has not arrived yet"
                )
            if pinned.get("retired_poll_close"):
                # Same as the live path: a close accepted under a
                # retired id must not smuggle a post — rewrite it to
                # the canonical close and drop any poll, vote or unvote
                # riding with it.
                message["text"] = self._announcements_vote_text(
                    pinned["id"], None, None, message.get("poll_close")
                )
                message["poll_options"] = None
                message["poll_vote"] = None
                message["poll_unvote"] = None
                message["location"] = None
                message["contact"] = None
                message["beacon"] = None
                message["in_reply_to"] = None
                message["edited_at"] = None
            if pinned.get("retired_poll_unvote_deferred"):
                # Same as the live path, but a relayed delivery
                # defers by raising: returning False would ack the
                # envelope and let the holder drop the only copy of
                # an unvote its poll may still validate (see
                # DeliveryDeferredError).
                log.info(
                    "Deferring relayed retired-group poll unvote from "
                    "%s: its poll has not arrived yet for group %s",
                    sender[:8] if sender else "unknown",
                    pinned.get("name"),
                )
                raise DeliveryDeferredError(
                    "group poll has not arrived yet"
                )
            if pinned.get("retired_poll_unvote_duplicate"):
                # Same as the live path: a repeat copy is acknowledged
                # without storing it, so the holder drops the envelope
                # instead of this node appending another record.
                return True
            if pinned.get("retired_poll_unvote"):
                # Same as the live path: an unvote accepted under a
                # retired id must not smuggle a post — rewrite it to
                # the canonical unvote and drop any poll or vote
                # riding with it.
                message["text"] = self._announcements_vote_text(
                    pinned["id"], None, message.get("poll_unvote"), None
                )
                message["poll_options"] = None
                message["poll_vote"] = None
                message["location"] = None
                message["contact"] = None
                message["beacon"] = None
                message["in_reply_to"] = None
                message["edited_at"] = None
            if (
                pinned.get("announcements_only")
                and (sender or "").lower() != (pinned.get("creator") or "").lower()
                and message.get("poll_vote") is None
                and message.get("poll_unvote") is None
                and message.get("poll_close") is None
            ):
                # Same rule as the live path: a member's post to an
                # announcements-only group does not land, even from a
                # holder.
                log.info(
                    "Dropping relayed group message from %s: group %s is "
                    "announcements-only and the sender is not its creator",
                    sender or "unknown",
                    pinned["id"],
                )
                return False
            if (
                pinned.get("announcements_only")
                and (sender or "").lower() != (pinned.get("creator") or "").lower()
                and (
                    message.get("poll_vote") is not None
                    or message.get("poll_unvote") is not None
                    or message.get("poll_close") is not None
                )
            ):
                # Same as the live path: a member's vote, unvote or
                # close passes, but only as that marker — strip
                # whatever text, pin or quote rode with it.
                message["text"] = self._announcements_vote_text(
                    pinned["id"],
                    message.get("poll_vote"),
                    message.get("poll_unvote"),
                    message.get("poll_close"),
                )
                message["location"] = None
                message["contact"] = None
                message["beacon"] = None
                message["in_reply_to"] = None
        record = {
            "from": message["from_name"],
            "destination": message["from"],
            "text": message["text"],
            "kind": message.get("kind") or DEFAULT_MESSAGE_KIND,
            "sent_at": message["sent_at"],
            "received_at": time.time(),
            "id": message["id"],
            "relayed": True,
            "expires_at": message.get("expires_at"),
            "direction": "in",
        }
        if pinned is not None:
            record["kind"] = "group"
            record["group"] = pinned["id"]
            record["group_name"] = pinned["name"]
        if message.get("in_reply_to") is not None:
            record["in_reply_to"] = message["in_reply_to"]
        if message.get("location") is not None:
            record["location"] = message["location"]
        if message.get("contact") is not None:
            record["contact"] = message["contact"]
        if message.get("beacon") is not None:
            record["beacon"] = message["beacon"]
        if message.get("poll_options") is not None:
            record["poll_options"] = message["poll_options"]
        if message.get("poll_multiple") is True:
            record["poll_multiple"] = True
        if message.get("poll_vote") is not None:
            record["poll_vote"] = message["poll_vote"]
        if message.get("poll_unvote") is not None:
            record["poll_unvote"] = message["poll_unvote"]
        if message.get("poll_close") is not None:
            record["poll_close"] = message["poll_close"]
        if message.get("edited_at") is not None:
            # A relayed copy of an edited leg carries the edit's send
            # time inside its signed envelope: the record starts life
            # with its edit ordering state, exactly like a direct one.
            record["edited_at"] = message["edited_at"]
        log.info(
            "Message from %s (%s) via store-and-forward: %s",
            message["from_name"],
            message["from"],
            message["text"],
        )
        # One delivery: mark seen and record under the mailbox
        # transaction, so a live backup never restores a seen marker
        # with no inbox entry (see _handle_message).  Re-check inside
        # the transaction, as there: a duplicate that landed while
        # this one was in flight already marked the id seen.
        # For a group message the authorization cleanup and the
        # record land together in one inbox transaction (see
        # Inbox.append_group_message), exactly as a direct group
        # message does: a non-member's reaction stored between a
        # separate purge and append used to skip every roster check
        # and become readable once the message landed.  If that
        # combined step fails, the delivery is deferred, not
        # refused: DeliveryDeferredError propagates to the callers,
        # which keep the held copy and leave the envelope
        # unacknowledged, so a later sweep retries it.  A failed
        # reconcile never breaks delivery — it only leaves
        # legitimate reactions stranded.  If a fan-out fails, the
        # message still records (the inbox is clean) but the live
        # event is withheld.  The retraction check runs inside the
        # same transaction, so a concurrent retract cannot land
        # between the marker check and the append — the marker
        # outlives the seen cache, so a relayed copy arriving after
        # the id was evicted still loses to it.  Group copies check
        # the group-context marker as well as the id marker, since
        # legs carry different wire ids.
        publish_ok = True
        recorded = False
        if pinned is not None:
            try:
                with self.mailbox.transaction():
                    if held_id is not None and not self.mailbox.is_held(
                        held_id, to=held_to
                    ):
                        # Dropped by the owner (tau outbox drop-held)
                        # after this sweep listed it.  The transaction
                        # reloaded the mailbox, so this reads the
                        # current on-disk state, not the serving
                        # process's cache — defer before anything is
                        # stored or published.
                        raise DeliveryDeferredError(
                            f"held envelope {held_id} no longer held"
                        )
                    if self.mailbox.is_seen(message["id"]):
                        return False
                    if pinned.get("retired_poll_unvote") and (
                        self._retired_group_poll_unvote_duplicate(
                            sender
                            if isinstance(sender, str)
                            else "",
                            pinned["id"],
                            pinned.get("retired_poll_unvote_target"),
                        )
                    ):
                        # A competing delivery stored this withdrawal
                        # after the pre-check: ack without storing a
                        # second copy.
                        log.info(
                            "Dropping duplicate relayed retired-group "
                            "poll unvote %s",
                            message["id"],
                        )
                        return False
                    if self.mailbox.is_group_retracted(
                        message.get("from")
                        if isinstance(message.get("from"), str)
                        else "",
                        pinned["id"],
                        message.get("sent_at"),
                    ) or self.mailbox.is_retracted(
                        message.get("from")
                        if isinstance(message.get("from"), str)
                        else "",
                        message["id"],
                    ):
                        # A retract that arrived before this relayed
                        # copy suppresses it: the group marker names
                        # the logical message, so a copy arriving
                        # after the retract still loses to it even
                        # though its wire id differs per leg, and the
                        # id marker covers a copy retracted after it
                        # arrived.  The copy is dropped, never stored.
                        log.info(
                            "Dropping retracted relayed group message %s",
                            message["id"],
                        )
                        return False
                    pending = self.mailbox.pending_group_edit(
                        message.get("from")
                        if isinstance(message.get("from"), str)
                        else "",
                        pinned["id"],
                        message.get("sent_at"),
                    )
                    if pending is not None and (
                        record.get("edited_at") is None
                        or float(pending["edited_at"])
                        > float(record["edited_at"])
                    ):
                        # A live edit answered against a copy this
                        # node had not seen yet: the relayed copy
                        # lands already edited, exactly as a direct
                        # one does (see _handle_group_message).
                        record["text"] = pending["text"]
                        record["edited_at"] = pending["edited_at"]
                        # As in the direct path: an edit of a
                        # member's vote cannot replace the canonical
                        # vote text.
                        canonical = self._canonical_edit_text(
                            pinned,
                            message.get("from")
                            if isinstance(message.get("from"), str)
                            else "",
                            record,
                        )
                        if canonical is not None:
                            record["text"] = canonical
                    voided = self.inbox.append_group_message(
                        record,
                        group=pinned["id"],
                        author=message.get("from"),
                        sent_at=message.get("sent_at"),
                        members=set(pinned.get("members") or []),
                    )
                    self.mailbox.mark_seen(message["id"])
                    if pinned.get("retired_poll_unvote"):
                        # The withdrawal is stored: mark it now, next
                        # to mark_seen — recording it here, after the
                        # append succeeds, keeps a failed append
                        # retryable instead of acknowledged as a
                        # duplicate of a copy that never landed.
                        self._record_retired_group_poll_unvote(
                            sender
                            if isinstance(sender, str)
                            else "",
                            pinned["id"],
                            pinned.get("retired_poll_unvote_target"),
                            message.get("sent_at"),
                            self._stored_group_message_seq(
                                message.get("id"), pinned["id"]
                            ),
                        )
                    self._record_group_poll_identity(
                        record,
                        message.get("from")
                        if isinstance(message.get("from"), str)
                        else "",
                    )
            except OSError as exc:
                raise DeliveryDeferredError(
                    "could not authorize group reactions for "
                    f"{message['id']}"
                ) from exc
            except ValueError:
                # The sealed payload carries no recordable text (the
                # direct path normalizes this at parse time; a sealed
                # envelope does not): nothing can be stored, so this
                # is a final refusal and the copy can go.
                log.warning(
                    "Dropping unrecordable relayed group message %s",
                    message["id"],
                )
                return False
            for tombstone in voided:
                if not self._publish_reaction(tombstone):
                    publish_ok = False
            recorded = True
        else:
            with self.mailbox.transaction():
                if held_id is not None and not self.mailbox.is_held(
                    held_id, to=held_to
                ):
                    # Dropped by the owner (tau outbox drop-held)
                    # after this sweep listed it.  The transaction
                    # reloaded the mailbox, so this reads the current
                    # on-disk state, not the serving process's cache
                    # — defer before anything is stored or published.
                    raise DeliveryDeferredError(
                        f"held envelope {held_id} no longer held"
                    )
                if self.mailbox.is_seen(message["id"]):
                    pass
                elif message.get("group") is None and self.mailbox.is_retracted(
                    sender if isinstance(sender, str) else "", message["id"]
                ):
                    # A retract the sender issued after this copy was sealed
                    # still wins: the marker outlives the seen cache, so a
                    # relayed copy is dropped, never stored.  (Group
                    # copies are checked in the branch above, against
                    # the group-context marker as well as the id one.)
                    log.info("Dropping retracted relayed message %s", message["id"])
                else:
                    self.mailbox.mark_seen(message["id"])
                    self._record_received(record)
                    recorded = True
        if recorded:
            self._notify_message(record, publish_ok=publish_ok)
        return recorded

    # -- application layer -------------------------------------------------

    def add_request_handler(self, path: str, handler: Any) -> None:
        """Register an extra request handler on this node's destination."""
        if self.destination is None:
            raise NodeError("node has not been started")
        if not isinstance(path, str) or not path.startswith("/"):
            raise NodeError("request path must start with '/'")
        self.destination.register_request_handler(
            path, handler, allow=RNS.Destination.ALLOW_ALL
        )

    def attach_app(self, app: Any) -> Any:
        """Attach an application layer such as ``TanApp`` to this node."""
        if self.destination is None:
            raise NodeError("node has not been started")
        if self.app is not None:
            raise NodeError("an application layer is already attached")
        app.attach(self)
        self.app = app
        return app

    # -- outgoing requests -------------------------------------------------

    def info(self) -> Dict[str, Any]:
        """Return a description of this node."""
        if self.destination is None:
            raise NodeError("node has not been started")
        interfaces: List[Dict[str, Any]] = []
        try:
            interfaces = [
                {
                    "name": getattr(interface, "name", "unknown"),
                    "online": bool(getattr(interface, "online", False)),
                }
                for interface in RNS.Transport.interfaces[:16]
            ]
        except Exception:  # pragma: no cover - introspection only
            pass
        lxmf_delivery = lxmf_router_delivery_hash(self.lxmf_router)
        lxmf_propagation = lxmf_router_propagation_hash(self.lxmf_router)
        return {
            "name": self.name,
            "destination": self.destination.hexhash,
            "protocol": PROTOCOL_VERSION,
            "version": __version__,
            "rns_version": getattr(RNS, "__version__", "unknown"),
            "uptime": round(time.time() - (self._started_at or time.time()), 1),
            "peers": len(self.registry),
            "mailbox": self.mailbox.counts(),
            "interfaces": interfaces,
            "lxmf": {
                "enabled": self.lxmf_router is not None,
                "delivery": lxmf_delivery.hex() if lxmf_delivery else None,
                "propagation": (
                    lxmf_propagation.hex() if lxmf_propagation else None
                ),
            },
        }

    def resolve_peer(
        self, target: Union[str, bytes, Peer], *, timeout: float = 10.0
    ) -> Peer:
        """Find a peer by record, destination hash, prefix or name.

        Technologies like Reticulum are path based: if only a destination hash
        is known, a path request is sent and the call waits for the announce.
        """
        if isinstance(target, Peer):
            if self._is_self(target.destination_hash):
                raise NodeError("cannot resolve this node as a peer")
            return target

        try:
            peer = self.registry.resolve(target)
        except PeerError:
            raise
        if peer is not None:
            if self._is_self(peer.destination_hash):
                raise NodeError("cannot resolve this node as a peer")
            return peer

        if self.destination is None:
            raise NodeError(f"unknown peer {target!r} (node has not been started)")

        if isinstance(target, bytes):
            dest_hash = target
        elif isinstance(target, str) and len(target.strip()) == 32:
            try:
                dest_hash = bytes.fromhex(target.strip())
            except ValueError as exc:
                raise NodeError(f"invalid destination hash: {target!r}") from exc
        else:
            raise NodeError(f"unknown peer: {target!r}")

        return self.wait_for_peer(dest_hash, timeout=timeout)

    def _is_self(self, destination_hash: bytes) -> bool:
        """True when *destination_hash* is this node's own destination.

        The destination may be a bare stand-in with only a hexhash
        (see the group tests): a missing ``hash`` simply never matches.
        """
        if self.destination is None:
            return False
        own = getattr(self.destination, "hash", None)
        return own is not None and destination_hash == own

    def wait_for_peer(self, dest_hash: bytes, *, timeout: float = 10.0) -> Peer:
        """Wait for an announce that reveals the identity behind a hash."""
        if len(dest_hash) != 16:
            raise NodeError("destination hash must be 16 bytes")
        if self._is_self(dest_hash):
            # Reticulum remembers the node's own announced identity, so
            # recalling the node's own hash would succeed and register
            # the node as its own peer — the circular loop behind #618.
            raise NodeError("cannot resolve this node as a peer")
        # Monotonic, so a backward wall-clock step cannot stretch the
        # wait past the caller's budget.
        deadline = time.monotonic() + max(0.0, timeout)
        try:
            RNS.Transport.request_path(dest_hash)
        except Exception:  # pragma: no cover - network dependent
            log.debug("Path request failed", exc_info=True)

        while time.monotonic() < deadline:
            peer = self.registry.get(dest_hash)
            if peer is not None:
                return peer
            identity = RNS.Identity.recall(dest_hash)
            if identity is not None:
                if tau_destination_hash(identity) != dest_hash:
                    raise NodeError("announced identity does not match destination")
                info = parse_announce(getattr(identity, "app_data", None))
                return self.registry.upsert(
                    dest_hash,
                    identity.get_public_key(),
                    name=info["name"],
                    protocol=info["v"],
                    caps=info["caps"],
                )
            time.sleep(0.1)

        raise NodeError(
            "peer did not announce within "
            f"{timeout:.1f}s; check the interface and announce interval"
        )

    def _queue_read_receipts(
        self, dest_hash: bytes, message_ids: List[str], read_at: float
    ) -> List[Any]:
        """Queue receipts for *dest_hash*, at most MAX_READ_IDS per entry.

        ``Mailbox.queue_receipt`` (and the wire payload) reject batches
        over 100 ids, so a longer list is split here rather than left
        unreceipted.
        """
        entries = []
        for start in range(0, len(message_ids), MAX_READ_IDS):
            entries.append(
                self.mailbox.queue_receipt(
                    to=dest_hash,
                    message_ids=message_ids[start : start + MAX_READ_IDS],
                    read_at=read_at,
                )
            )
        return entries

    def send_read_receipts(
        self,
        target: Union[str, bytes, Peer],
        message_ids: List[str],
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        read_at: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Tell *target* that its messages were read.

        One signed receipt covers up to ``MAX_READ_IDS`` message ids;
        a longer list is split into one receipt per batch, sent direct
        or queued per batch.  When the sender is reachable the receipt
        goes direct over the link; otherwise it is queued in the
        receipts outbox and rides store-and-forward like a message —
        including when the sender cannot even be discovered: a known
        destination hash is enough to queue by, so a failed discovery
        neither drops the receipt nor repeats on every sweep.  A node
        that opted out never sends receipts (returns
        ``{"ok": False, "disabled": True}``).  Receipts are never
        receipted themselves.
        """
        if not self.started:
            raise NodeError("node has not been started")
        if self.identity is None:
            raise NodeError("node has not been started")
        if not self.read_receipts_enabled:
            return {"ok": False, "disabled": True, "ids": []}
        ids = []
        for message_id in message_ids:
            if isinstance(message_id, str) and message_id and message_id not in ids:
                ids.append(message_id)
        if not ids:
            return {"ok": True, "ids": [], "recorded": []}
        try:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
        except (NodeError, PeerError):
            # Discovery failed: queue by destination hash so
            # store-and-forward can deliver the receipt when the
            # sender is reachable, instead of dropping it and waiting
            # out discovery again on the next sweep.
            dest_hash = self._target_hash(target)
            if dest_hash is None:
                raise
            stamp = read_at if isinstance(read_at, (int, float)) else time.time()
            entries = self._queue_read_receipts(dest_hash, ids, stamp)
            return {
                "ok": True,
                "queued": True,
                "receipt_id": entries[0].id,
                "receipt_ids": [entry.id for entry in entries],
                "ids": ids,
            }
        stamp = read_at if isinstance(read_at, (int, float)) else time.time()
        if len(ids) > MAX_READ_IDS:
            # One receipt names at most MAX_READ_IDS messages; send the
            # rest as further receipts.  A failed chunk is left out of
            # "ids" so the caller retries only that chunk later.
            handled: List[str] = []
            recorded: List[Any] = []
            ok = True
            for start in range(0, len(ids), MAX_READ_IDS):
                chunk = ids[start : start + MAX_READ_IDS]
                try:
                    result = self.send_read_receipts(
                        peer,
                        chunk,
                        timeout=timeout,
                        read_at=stamp,
                    )
                except Exception:
                    log.debug("Could not send a read receipt chunk", exc_info=True)
                    ok = False
                    continue
                handled.extend(result.get("ids") or [])
                recorded.extend(result.get("recorded") or [])
                ok = ok and bool(result.get("ok"))
            return {"ok": ok, "ids": handled, "recorded": recorded}
        if peer.caps and "read" not in peer.caps:
            # An old peer cannot consume a receipt, and a receipt it can
            # never read would only occupy a queue slot for its whole TTL.
            # Nothing is queued; the messages are treated as handled.
            return {"ok": True, "skipped": True, "ids": ids, "recorded": []}
        try:
            payload = build_read_receipt(
                self.identity, message_ids=ids, read_at=stamp
            )
            response = self._request(peer, REQUEST_READ, payload, timeout)
        except (NodeError, ProtocolError):
            entry = self.mailbox.queue_receipt(
                to=peer.destination_hash, message_ids=ids, read_at=stamp
            )
            return {"ok": True, "queued": True, "receipt_id": entry.id, "ids": ids}
        return {
            "ok": True,
            "ids": ids,
            "recorded": response.get("recorded", []),
        }

    def send_message(
        self,
        target: Union[str, bytes, Peer],
        text: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        queue: bool = True,
        expires_at: Optional[float] = None,
        in_reply_to: Optional[Dict[str, Any]] = None,
        kind: Optional[str] = None,
        location: Optional[Dict[str, Any]] = None,
        beacon: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        poll_options: Optional[List[str]] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        send_after: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Send a text message to a peer and return the decoded response.

        With ``queue`` enabled (the default), a message whose peer cannot
        be reached is stored in the local outbox instead of being lost:
        the returned dict has ``queued: True`` and the message id, and
        delivery is retried automatically whenever the peer — or any peer
        willing to hold a sealed copy — is heard from.  ``kind`` tags the
        message (``chat`` by default); it travels on the wire, survives
        queueing, and is stored in the recipient's inbox.  ``location``
        pins a place on the message (see :func:`clean_location`): it
        travels the same way, and a pin without an explicit kind is
        tagged ``location`` so the receiver can filter on it.
        ``beacon`` marks the message as one update of a live beacon
        (see :func:`clean_beacon`): it rides with the pin, through
        queueing and sealed relay copies alike, so the receiver can
        tell a live update from a one-off pin; a beacon without a pin
        is rejected, since an update that renders nowhere is noise.

        ``poll_options`` makes this send a poll, exactly like a group
        poll: the text is the question and the options ride alongside
        it (validated with the Tan poll rules — 2-8 distinct, short,
        normalised choices).  ``poll_vote`` casts a vote for one option
        of the poll its target names, ``poll_close`` closes that
        poll, and ``poll_unvote`` withdraws a vote on it; all three
        ride the same way, through queueing and the queued
        re-send.  At most one of the four may be set.  A poll, vote,
        unvote or close is recorded with the wire send time under
        ``leg_sent_at`` (the record's own ``sent_at`` is the local
        record time), so the tally can name the poll by the
        (author, sent_at) identity the wire carries.

        ``expires_at`` is an optional sender-set expiry (epoch seconds):
        it travels in the message payload and inside sealed relay
        envelopes, the receiver purges the message once it passes, and
        a queued copy expires at the same deadline.  Expiry is
        cooperative — a modified client can keep copies — so this is
        hygiene, not a guarantee.  When ``expires_at`` is None and the
        send is not scheduled, a per-conversation disappearing default
        (``tau disappearing``) fills it in instead.

        ``in_reply_to`` quotes an earlier message in the same
        conversation: ``{"id": <wire id>, "excerpt": <short hash>}``.
        The reference travels the direct and the store-and-forward
        paths alike, and the sent message is recorded in the inbox so
        the peer's reply to it can be rendered from local history.

        ``send_after`` schedules the message (epoch seconds): instead
        of attempting delivery now, the message is queued with a
        not-before time and the outbox delivers it once that time
        arrives — even when the peer is reachable.  The scheduled
        time is local only; the recipient sees a normal message.
        """
        normalized = normalize_message(text)
        reply_to = clean_in_reply_to(in_reply_to)
        clean_kind = normalize_message_kind(kind)
        cleaned_location = clean_location(location)
        if location is not None and cleaned_location is None:
            raise NodeError(
                "location must have a latitude -90..90 and a longitude -180..180"
            )
        cleaned_contact = clean_contact(contact)
        if contact is not None and cleaned_contact is None:
            raise NodeError(
                "contact must have a name and a 32 character hex destination hash"
            )
        cleaned_beacon = clean_beacon(beacon)
        if beacon is not None and cleaned_beacon is None:
            raise NodeError(
                "beacon must have an id, an expiry and a sequence number"
            )
        if cleaned_beacon is not None and cleaned_location is None:
            raise NodeError("a beacon update must carry a location pin")
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_close, poll_unvote)
        ) > 1:
            raise NodeError(
                "a message can carry only one of poll_options, "
                "poll_vote, poll_close, poll_unvote"
            )
        cleaned_options: Optional[List[str]] = None
        if poll_options is not None:
            try:
                cleaned_options = clean_poll_options(poll_options)
            except PostError as exc:
                raise NodeError(str(exc)) from exc
        cleaned_vote: Optional[Dict[str, Any]] = None
        if poll_vote is not None:
            try:
                cleaned_vote = clean_group_poll_vote(poll_vote)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll vote: {exc}") from exc
        cleaned_close: Optional[Dict[str, Any]] = None
        if poll_close is not None:
            try:
                cleaned_close = clean_group_poll_target(poll_close)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll close: {exc}") from exc
        cleaned_unvote: Optional[Dict[str, Any]] = None
        if poll_unvote is not None:
            try:
                cleaned_unvote = clean_group_poll_target(poll_unvote)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll unvote: {exc}") from exc
        # One send time for the wire and the records: the sent record
        # carries it under leg_sent_at (see the docstring), and a
        # queued copy re-sends with the same time, so the poll's
        # identity is the same on both ends.
        wire_sent_at = time.time()
        # The poll fields the sent record carries, plus the shared
        # wire time; empty for a plain message, so ordinary records
        # gain no new field.
        poll_record: Dict[str, Any] = {}
        if cleaned_options is not None:
            poll_record["poll_options"] = cleaned_options
        if cleaned_vote is not None:
            poll_record["poll_vote"] = cleaned_vote
        if cleaned_close is not None:
            poll_record["poll_close"] = cleaned_close
        if cleaned_unvote is not None:
            poll_record["poll_unvote"] = cleaned_unvote
        if poll_record:
            poll_record["leg_sent_at"] = wire_sent_at
        if cleaned_contact is not None and kind is None:
            # A card without an explicit kind is a contact message, so
            # the receiver can filter on it; an explicit kind wins.  It
            # wins over a pin on the same message: the card is the
            # message's point, the pin rides along.
            clean_kind = "contact"
        elif cleaned_location is not None and kind is None:
            # A pin without an explicit kind is a location message, so
            # the receiver can filter on it; an explicit kind wins.
            clean_kind = "location"
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                )
            try:
                send_after = float(send_after)
            except (OverflowError, ValueError) as exc:
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                ) from exc
            if not math.isfinite(send_after):
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                )
        if send_after is not None and not queue:
            # A scheduled message is queued by definition: with queueing
            # refused there is nowhere for it to wait until its time, so
            # refuse the combination before anything is recorded.
            raise NodeError(
                "cannot schedule a message without queueing: "
                "send_after requires queue=True"
            )
        if expires_at is None and send_after is None:
            # A per-conversation disappearing default fills in the
            # expiry the send did not pass: the payload, the queued
            # copy and the sent record all carry it, exactly like an
            # explicit --expire.  The target hash is best-effort here
            # (a name nobody has resolved yet has no hash to look up),
            # and a corrupt defaults file fails open with a warning
            # inside peer_default_for — a send must never break over it.
            dest_hash = self._target_hash(target)
            default = (
                peer_default_for(
                    getattr(self.config, "disappearing_path", None),
                    dest_hash.hex(),
                )
                if dest_hash is not None
                else None
            )
            if default is not None:
                expires_at = time.time() + default
        message_id = generate_message_id()
        payload = encode_message(
            normalized,
            message_id=message_id,
            sent_at=wire_sent_at,
            kind=clean_kind,
            expires_at=expires_at,
            in_reply_to=reply_to,
            location=cleaned_location,
            contact=cleaned_contact,
            beacon=cleaned_beacon,
            poll_options=cleaned_options,
            poll_vote=cleaned_vote,
            poll_close=cleaned_close,
            poll_unvote=cleaned_unvote,
        )
        peer: Optional[Peer] = None
        try:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
            # Remember the send (and its recipient) before the request: the
            # recipient's message callback can send a read receipt back
            # before this request returns, and that receipt must already
            # verify.  A refused or failed send is forgotten below.
            self.mailbox.record_sent(
                message_id,
                to=peer.destination_hash,
                text=normalized,
            )
            if send_after is not None:
                # Scheduled: no delivery attempt now, even when the peer
                # is reachable — the entry leaves the outbox only once
                # its time arrives (every flush path honours it).
                try:
                    entry = self.mailbox.enqueue(
                        to=peer.destination_hash,
                        text=normalized,
                        to_name=peer.display_name,
                        message_id=message_id,
                        expires_at=expires_at,
                        in_reply_to=reply_to,
                        location=cleaned_location,
                        contact=cleaned_contact,
                        beacon=cleaned_beacon,
                        kind=clean_kind,
                        send_after=send_after,
                        sent_at=wire_sent_at,
                        poll_options=cleaned_options,
                        poll_vote=cleaned_vote,
                        poll_close=cleaned_close,
                        poll_unvote=cleaned_unvote,
                    )
                except MailboxError:
                    # Nothing was queued: forget the sent record made
                    # above, so a rejected schedule does not linger in
                    # sent history as a message that never went anywhere.
                    self.mailbox.discard_sent(message_id)
                    raise
                if self.registry.get(peer.destination_hash) is None:
                    # A caller can hand send_message a Peer that never
                    # entered the registry (resolve_peer returns Peer
                    # objects as-is); flush_outbox only visits registry
                    # peers, so register it now or the scheduled message
                    # would wait until another path registers the peer.
                    self.registry.upsert(
                        peer.destination_hash, peer.public_key, name=peer.name
                    )
                self._record_sent(
                    {
                        **({"expires_at": expires_at} if expires_at is not None else {}),
                        "from": self.name,
                        "destination": peer.hexhash,
                        "text": normalized,
                        "kind": clean_kind,
                        "sent_at": time.time(),
                        "received_at": time.time(),
                        "id": message_id,
                        "direction": "out",
                        **({"in_reply_to": reply_to} if reply_to is not None else {}),
                        **(
                            {"location": cleaned_location}
                            if cleaned_location is not None
                            else {}
                        ),
                        **(
                            {"contact": cleaned_contact}
                            if cleaned_contact is not None
                            else {}
                        ),
                        **(
                            {"beacon": cleaned_beacon}
                            if cleaned_beacon is not None
                            else {}
                        ),
                        **poll_record,
                    }
                )
                self.mailbox.record_sent(
                    entry.id,
                    to=peer.destination_hash,
                    text=normalized,
                    sent_at=entry.created_at,
                )
                log.info(
                    "Scheduled message %s for %s at %s",
                    entry.id,
                    peer.destination_hash.hex(),
                    entry.send_after,
                )
                return {
                    "ok": True,
                    "v": PROTOCOL_VERSION,
                    "queued": True,
                    "id": entry.id,
                    "to": entry.to_hex,
                    "expires_at": entry.expires_at,
                    "send_after": entry.send_after,
                }
            response = self._request(peer, REQUEST_MESSAGE, payload, timeout)
            self.mailbox.record_delivered(message_id, via="direct")
            if isinstance(response, dict):
                # Only this node's own outbox may report a message as
                # queued, with a real local entry id. A peer that claims
                # queued (with an arbitrary id, or none at all) must not
                # be trusted: both consumers read response["queued"]/
                # response["id"] verbatim, so a spoofed claim misreports
                # delivery in the console and can make the CLI raise
                # KeyError on the missing id. Always name the outbound
                # wire message with the local id, never one the peer
                # supplied, so callers (console history, JSON output)
                # match what was actually sent and recorded — delivery
                # reports and reactions key off this id.
                response["id"] = message_id
                response.pop("expires_at", None)
                response.pop("to", None)
                response["queued"] = False
                if expires_at is not None:
                    # The effective expiry (explicit or per-conversation
                    # default) so callers can record the outgoing copy's
                    # deadline; the peer's own value was dropped above.
                    response["expires_at"] = expires_at
            self._record_sent(
                {
                    **({"expires_at": expires_at} if expires_at is not None else {}),
                    "from": self.name,
                    "destination": peer.hexhash,
                    "text": normalized,
                    "kind": clean_kind,
                    "sent_at": time.time(),
                    "received_at": time.time(),
                    "id": message_id,
                    "direction": "out",
                    **({"in_reply_to": reply_to} if reply_to is not None else {}),
                    **(
                        {"location": cleaned_location}
                        if cleaned_location is not None
                        else {}
                    ),
                    **(
                        {"contact": cleaned_contact}
                        if cleaned_contact is not None
                        else {}
                    ),
                    **(
                        {"beacon": cleaned_beacon}
                        if cleaned_beacon is not None
                        else {}
                    ),
                    **poll_record,
                }
            )
            if self.registry.get(peer.destination_hash) is None:
                # A caller can hand send_message a Peer that never entered
                # the registry (resolve_peer returns Peer objects as-is);
                # a peer we just reached is a known peer, so record it
                # before stamping the delivery — otherwise the history
                # is silently lost and the peer never earns its quota tier.
                self.registry.upsert(
                    peer.destination_hash, peer.public_key, name=peer.name
                )
            self.registry.record_delivered(peer.destination_hash)
            return response
        except PeerRefusedError:
            # The peer is online and explicitly refused the message —
            # allow-list (NotAllowedError) or block-list ("unavailable"
            # answers as a plain PeerRefusedError); queueing it would
            # retry a refusal until its TTL expires, and a caller that
            # counts queued as delivered (the DM poll-close sweep)
            # would treat the refused message as sent.  A refusal is
            # terminal, never queued: the class contract says so
            # ("a refusal must never be retried"), and every other
            # send path already treats it that way.
            if peer is not None:
                self.mailbox.discard_sent(message_id)
            raise
        except NodeError:
            if not queue or not self.started:
                if peer is not None:
                    self.mailbox.discard_sent(message_id)
                raise
            dest_hash = (
                peer.destination_hash
                if peer is not None
                else self._target_hash(target)
            )
            if dest_hash is None or self._is_self(dest_hash):
                # A self-targeted send is rejected, never queued for
                # store-and-forward to our own hash.
                if peer is not None:
                    self.mailbox.discard_sent(message_id)
                raise
            entry = self.mailbox.enqueue(
                to=dest_hash,
                text=normalized,
                to_name=peer.display_name if peer is not None else "",
                message_id=message_id,
                expires_at=expires_at,
                in_reply_to=reply_to,
                location=cleaned_location,
                contact=cleaned_contact,
                beacon=cleaned_beacon,
                kind=clean_kind,
                sent_at=wire_sent_at,
                poll_options=cleaned_options,
                poll_vote=cleaned_vote,
                poll_close=cleaned_close,
                poll_unvote=cleaned_unvote,
                # A scheduled send to an undiscovered peer queues here:
                # the not-before time must survive the fallback, or the
                # message would go out as soon as the peer is heard from.
                send_after=send_after,
            )
            self._record_sent(
                {
                    **({"expires_at": expires_at} if expires_at is not None else {}),
                    "from": self.name,
                    "destination": dest_hash.hex(),
                    "text": normalized,
                    "kind": clean_kind,
                    "sent_at": time.time(),
                    "received_at": time.time(),
                    "id": message_id,
                    "direction": "out",
                    **({"in_reply_to": reply_to} if reply_to is not None else {}),
                    **(
                        {"location": cleaned_location}
                        if cleaned_location is not None
                        else {}
                    ),
                    **(
                        {"contact": cleaned_contact}
                        if cleaned_contact is not None
                        else {}
                    ),
                    **(
                        {"beacon": cleaned_beacon}
                        if cleaned_beacon is not None
                        else {}
                    ),
                    **poll_record,
                }
            )
            self.mailbox.record_sent(
                entry.id,
                to=dest_hash,
                text=normalized,
                sent_at=entry.created_at,
            )
            log.info(
                "Peer %s is unreachable; queued message %s in the outbox",
                dest_hash.hex(),
                entry.id,
            )
            threading.Thread(
                target=self.flush_outbox,
                kwargs={"timeout": _MAIL_REQUEST_TIMEOUT, "max_peers": 5},
                name="tau-mail-flush",
                daemon=True,
            ).start()
            return {
                "ok": True,
                "v": PROTOCOL_VERSION,
                "queued": True,
                "id": entry.id,
                "to": entry.to_hex,
                "expires_at": entry.expires_at,
                **(
                    {"send_after": entry.send_after}
                    if entry.send_after is not None
                    else {}
                ),
            }

    def _group_reply_reference(
        self, group_id: str, reply_to: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Attach the logical reference to a group reply, when known.

        The wire id in ``reply_to`` names the leg this node holds, but
        every other member holds a different leg id for the same send,
        so the reply also carries the (group, author, shared
        ``sent_at``) triple every leg shares — the same triple
        reactions and retracts already use to name the logical
        message — and each recipient resolves the quote against its
        own copy.  The quoted message is looked up in the local
        inbox (a received message, or one of this node's own sent
        group messages, whose record carries every leg id); a
        still-queued leg of this node's own send is not in the inbox
        yet, so the outbox entry's shared send time covers it, with
        this node as the author.  A reference the local stores
        cannot resolve — or one that already carries the triple —
        is returned unchanged: the send never fails for want of a
        reference its own history cannot supply, and the wire id
        still renders for the sender.
        """
        if (
            reply_to.get("group") is not None
            and reply_to.get("author") is not None
            and reply_to.get("sent_at") is not None
        ):
            return reply_to
        try:
            # A copy imported by another process (``tau import`` while
            # ``tau serve`` runs) must be visible here, or the reply
            # leaves without the triple it could have carried — the
            # same reason _handle_reaction reloads before resolving.
            # A failed reload fails soft here, not closed: the
            # reference is best effort, and the send must not fail
            # because the inbox could not be re-read.
            self.inbox.reload()
        except (InboxError, OSError):
            pass
        quoted = None
        try:
            quoted = self.inbox.resolve(str(reply_to["id"]))
        except ValueError:
            quoted = None
        if (
            quoted is not None
            and quoted.get("kind") == "group"
            and quoted.get("group") == group_id
        ):
            sent_at = quoted.get("leg_sent_at")
            if sent_at is None:
                sent_at = quoted.get("sent_at")
            author = quoted.get("destination") or self.destination_hexhash
            if isinstance(sent_at, (int, float)) and not isinstance(
                sent_at, bool
            ):
                return {
                    **reply_to,
                    "group": group_id,
                    "author": author,
                    "sent_at": sent_at,
                }
            return reply_to
        entry = self.mailbox.get_outbox(str(reply_to["id"]))
        if entry is not None and entry.group_id == group_id:
            return {
                **reply_to,
                "group": group_id,
                "author": self.destination_hexhash,
                "sent_at": entry.wire_sent_at,
            }
        return reply_to

    def send_group_message(
        self,
        group: Union[str, Dict[str, Any]],
        text: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        queue: bool = True,
        in_reply_to: Optional[Dict[str, Any]] = None,
        expires_at: Optional[float] = None,
        send_after: Optional[float] = None,
        poll_options: Optional[List[str]] = None,
        poll_multiple: Optional[bool] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        beacon: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Fan *text* out to every member of a group except this node.

        *group* is a group id, id prefix, name, or group record.  Each
        leg is a ``/tau/group`` request carrying the roster; a member
        that cannot be reached is queued in the outbox (with the group
        context, so a retry re-sends the group payload) unless it
        explicitly refused the message.  Each leg is bounded by
        ``timeout``: the stages of one delivery share that leg's
        budget, and a leg the deadline leaves no time to attempt is
        queued the same way instead of dropped.  Returns a
        per-member result list: ``delivered``, ``queued``, or an
        ``error`` for that leg.

        ``in_reply_to`` quotes an earlier message in the group:
        ``{\"id\": <wire id>, \"excerpt\": <short hash>}``.  The
        reference travels on every leg, through queued legs and
        sealed relay copies, exactly like a direct-message reply.
        Before the fan-out it is enriched with the quoted message's
        logical identity — the group, its author's destination hash,
        and the shared ``sent_at`` every leg of the send carries
        (see ``_group_reply_reference``) — because the wire id names
        only the leg this node holds: every other member holds a
        different leg id for the same send, so a bare wire id would
        render as unavailable on their consoles.  Each send is
        recorded once in the local inbox (direction out,
        like a sent DM), with every leg id in ``leg_ids`` — so the
        sender's own group message can itself be quoted and a peer's
        reply to it renders — without one record per leg evicting
        sent DMs from the shared sent cap.

        ``expires_at`` is an optional sender-set expiry (epoch seconds),
        exactly like a direct message: it travels in every leg's
        payload, a queued leg expires at the same deadline, and the
        receiver purges the message once it passes.  When ``expires_at``
        is None and the send is not scheduled, a per-conversation
        disappearing default (``tau disappearing``) fills it in instead.

        ``send_after`` schedules the message (epoch seconds), exactly
        like a direct message: instead of attempting delivery now,
        every leg is queued with the not-before time and the outbox
        delivers it once that time arrives — even when the member is
        reachable.  The scheduled time is local only; each member
        sees a normal group message, and the legs keep the shared
        send time, so reactions and retracts still name the logical
        message.

        ``poll_options`` makes this send a poll: the text is the
        question and the options ride on every leg (validated with
        the Tan poll rules — 2-8 distinct, short, normalised
        choices).  ``poll_multiple`` marks that poll multiple-choice:
        voters may pick several options (see
        :func:`tau.group_polls._poll_tally`); it only rides with
        ``poll_options``.  ``poll_vote`` casts a vote for one option of the
        poll its target names, ``poll_unvote`` withdraws the sender's
        standing vote on that poll, and ``poll_close`` closes that
        poll; all ride on every leg the same way, and a queued leg
        re-sends the same poll payload on retry.  A withdrawal mints
        its operation id here when the caller did not name one, so
        every leg and retry of the attempt carries the same identity
        (see :func:`tau.protocol.clean_group_poll_unvote_op`).  At most one of the
        four may be set.

        ``location`` pins a place on the message (see
        :func:`clean_location`): it rides on every leg, through
        queued legs and sealed relay copies, exactly like a direct
        message pin.  ``contact`` shares a peer's contact card on
        the message (see :func:`clean_contact`): it rides on every
        leg the same way.  ``beacon`` marks the message as one update of
        a live beacon (see :func:`clean_beacon`), exactly like a
        direct message: it rides with the pin on every leg.
        """
        if isinstance(group, str):
            group = self.groups.find(group)
        creator = group.get("creator") or ""
        if not creator:
            raise NodeError(
                "group record has no creator; delete it and re-create it"
            )
        if _group_announcements_blocks_post(
            group,
            self.destination_hexhash,
            poll_vote=poll_vote,
            poll_unvote=poll_unvote,
            poll_close=poll_close,
        ):
            raise NodeError(
                "group is announcements-only: only the creator can post"
            )
        normalized = normalize_message(text)
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_unvote, poll_close)
        ) > 1:
            raise NodeError(
                "a group message can carry only one of poll_options, "
                "poll_vote, poll_unvote, poll_close"
            )
        cleaned_options: Optional[List[str]] = None
        if poll_options is not None:
            try:
                cleaned_options = clean_poll_options(poll_options)
            except PostError as exc:
                raise NodeError(str(exc)) from exc
        if poll_multiple and poll_options is None:
            raise NodeError(
                "poll_multiple needs poll_options: only a poll can be "
                "multiple-choice"
            )
        cleaned_vote: Optional[Dict[str, Any]] = None
        if poll_vote is not None:
            try:
                cleaned_vote = clean_group_poll_vote(poll_vote)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll vote: {exc}") from exc
        cleaned_close: Optional[Dict[str, Any]] = None
        if poll_close is not None:
            try:
                cleaned_close = clean_group_poll_target(poll_close)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll close: {exc}") from exc
        cleaned_unvote: Optional[Dict[str, Any]] = None
        if poll_unvote is not None:
            try:
                cleaned_unvote = clean_group_poll_unvote(poll_unvote)
            except ProtocolError as exc:
                raise NodeError(f"invalid poll unvote: {exc}") from exc
            if cleaned_unvote.get("op") is None:
                # One attempt, one identity: mint the operation id
                # here, once per send, so every leg and queued retry
                # of this withdrawal carries the same one (see
                # :func:`tau.protocol.clean_group_poll_unvote_op`) —
                # a copy with a fresh wire id still reads as the
                # same attempt, while a later withdrawal mints a
                # fresh one.  A caller that already named the
                # attempt keeps its id.
                cleaned_unvote = {
                    **cleaned_unvote,
                    "op": secrets.token_hex(GROUP_POLL_UNVOTE_OP_BYTES),
                }
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                )
            try:
                send_after = float(send_after)
            except (OverflowError, ValueError) as exc:
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                ) from exc
            if not math.isfinite(send_after):
                raise NodeError(
                    "send_after must be a finite number of epoch seconds"
                )
        if send_after is not None and not queue:
            # A scheduled message is queued by definition: with queueing
            # refused there is nowhere for it to wait until its time, so
            # refuse the combination before anything is recorded.
            raise NodeError(
                "cannot schedule a message without queueing: "
                "send_after requires queue=True"
            )
        if expires_at is None and send_after is None:
            # Same disappearing default as send_message, keyed by the
            # group id: every leg carries the same expiry.
            default = group_default_for(
                getattr(self.config, "disappearing_path", None),
                group["id"],
            )
            if default is not None:
                expires_at = time.time() + default
        reply_to = clean_in_reply_to(in_reply_to)
        if reply_to is not None:
            reply_to = self._group_reply_reference(group["id"], reply_to)
        cleaned_location = clean_location(location)
        if location is not None and cleaned_location is None:
            raise NodeError(
                "location must have a latitude -90..90 and a longitude -180..180"
            )
        cleaned_contact = clean_contact(contact)
        if contact is not None and cleaned_contact is None:
            raise NodeError(
                "contact must have a name and a 32 character hex destination hash"
            )
        cleaned_beacon = clean_beacon(beacon)
        if beacon is not None and cleaned_beacon is None:
            raise NodeError(
                "beacon must have an id, an expiry and a sequence number"
            )
        if cleaned_beacon is not None and cleaned_location is None:
            raise NodeError("a beacon update must carry a location pin")
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        context = {
            "id": group["id"],
            "name": group["name"],
            "creator": creator,
            "members": list(group["members"]),
            # Bound to this id: a queued leg keeps it after a rotation.
            "roster_attestation": group.get("roster_attestation"),
            # Bound to this id too: a queued leg keeps the lineage
            # after a rotation, so its retry still retires the
            # predecessor (see #703).
            "renamed_from": group.get("renamed_from"),
        }
        # Leg ids that were delivered or queued (never a refused leg:
        # its id reached nobody, so nobody can quote it).
        sent_leg_ids: List[str] = []
        results: List[Dict[str, Any]] = []
        any_queued = False
        # One send time for every leg: the wire id still differs per
        # leg, but the legs share the send time, so a reaction can name
        # the logical message by (group, author, sent_at) and every
        # member can resolve its own copy (see _handle_reaction).
        sent_at = time.time()
        # Check the full group request size once, before any leg is sent
        # or queued, so an oversized message fails cleanly up front rather
        # than aborting the fan-out partway through.
        try:
            encode_group_message(
                normalized,
                message_id=generate_message_id(),
                sent_at=sent_at,
                group_id=group["id"],
                group_name=group["name"],
                creator=creator,
                members=list(group["members"]),
                roster_attestation=group.get("roster_attestation"),
                group_topic=group.get("topic", ""),
                group_topic_sent_at=group.get("topic_sent_at"),
                group_announcements_only=group.get("announcements_only", False),
                group_announcements_sent_at=group.get("announcements_sent_at"),
                renamed_from=group.get("renamed_from") or None,
                in_reply_to=reply_to,
                expires_at=expires_at,
                poll_options=cleaned_options,
                poll_multiple=poll_multiple,
                poll_vote=cleaned_vote,
                poll_unvote=cleaned_unvote,
                poll_close=cleaned_close,
                location=cleaned_location,
                contact=cleaned_contact,
                beacon=cleaned_beacon,
            )
        except ProtocolError as exc:
            raise NodeError(
                f"group message is too large to send with its roster ({exc}); "
                "shorten the message"
            ) from exc
        for member in members:
            message_id = generate_message_id()
            # One deadline bounds each leg, and the budget is per leg:
            # the stages of a single delivery (resolve, path, link,
            # response) share the leg's budget instead of each taking
            # the full timeout, but one member's leg must not consume
            # another's.  The roster is in sorted-hash order, so who
            # runs first is arbitrary — with a single fan-out-wide
            # deadline, an offline member sorted first burned the whole
            # budget waiting for a path that could never appear, and
            # every later (reachable) member was queued without an
            # attempt.  A per-leg deadline reserves the full attempt
            # window for every member while keeping each leg capped at
            # ``timeout``.
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            if send_after is not None:
                # Scheduled: no delivery attempt now, even when the
                # member is reachable — the leg leaves the outbox only
                # once its time arrives (every flush path honours it).
                # Resolve the member first, like a direct send does: a
                # roster member this node has never heard from is not
                # in the registry, and the sweep only visits registry
                # peers, so without the resolve the leg could sit
                # undelivered after its time even though Reticulum
                # already knows the member.  A failed resolve still
                # queues the leg — the announce path registers the
                # member and triggers a round when it appears, exactly
                # as for an unreachable member.
                peer = None
                if budget > 0.0:
                    try:
                        peer = self.resolve_peer(
                            member,
                            timeout=min(
                                discover_timeout
                                if discover_timeout is not None
                                else min(timeout, 10.0),
                                budget,
                            ),
                        )
                    except NodeError:
                        peer = None
                try:
                    entry = self.mailbox.enqueue(
                        to=bytes.fromhex(member),
                        text=normalized,
                        to_name=peer.display_name if peer is not None else "",
                        message_id=message_id,
                        expires_at=expires_at,
                        group=context,
                        sent_at=sent_at,
                        send_after=send_after,
                        in_reply_to=reply_to,
                        location=cleaned_location,
                        contact=cleaned_contact,
                        beacon=cleaned_beacon,
                        poll_options=cleaned_options,
                        poll_multiple=poll_multiple,
                        poll_vote=cleaned_vote,
                        poll_unvote=cleaned_unvote,
                        poll_close=cleaned_close,
                    )
                except MailboxError as queue_exc:
                    # A schedule past the message's own expiry is
                    # rejected at enqueue: report the leg as failed and
                    # keep going, so the legs already queued are not
                    # lost with the exception.
                    results.append(
                        {
                            "to": member,
                            "to_name": "",
                            "ok": False,
                            "error": f"could not queue: {queue_exc}",
                            "id": message_id,
                        }
                    )
                    continue
                self.mailbox.record_sent(
                    entry.id,
                    to=bytes.fromhex(member),
                    text=normalized,
                    sent_at=entry.wire_sent_at,
                )
                sent_leg_ids.append(entry.id)
                any_queued = True
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "queued": True,
                        "id": entry.id,
                        "expires_at": entry.expires_at,
                        "send_after": entry.send_after,
                    }
                )
                continue
            payload = encode_group_message(
                normalized,
                message_id=message_id,
                sent_at=sent_at,
                group_id=group["id"],
                group_name=group["name"],
                creator=creator,
                members=list(group["members"]),
                roster_attestation=group.get("roster_attestation"),
                group_topic=group.get("topic", ""),
                group_topic_sent_at=group.get("topic_sent_at"),
                group_announcements_only=group.get("announcements_only", False),
                group_announcements_sent_at=group.get("announcements_sent_at"),
                renamed_from=group.get("renamed_from") or None,
                in_reply_to=reply_to,
                expires_at=expires_at,
                poll_options=cleaned_options,
                poll_multiple=poll_multiple,
                poll_vote=cleaned_vote,
                poll_unvote=cleaned_unvote,
                poll_close=cleaned_close,
                location=cleaned_location,
                contact=cleaned_contact,
                beacon=cleaned_beacon,
            )
            peer: Optional[Peer] = None
            if budget <= 0.0:
                # Out of time for another attempt — but the leg must
                # not be dropped to the deadline: queueing is local
                # disk I/O, so the member still gets the message on a
                # later retry, exactly as if the attempt had failed to
                # reach them.
                if expires_at is not None and expires_at <= time.time():
                    # The deadline passed while reaching this member:
                    # queueing would store a leg the next prune removes
                    # undelivered, so report it as expired instead.
                    self.mailbox.discard_sent(message_id)
                    results.append(
                        {
                            "to": member,
                            "to_name": "",
                            "ok": False,
                            "expired": True,
                            "error": "expired: the deadline passed before "
                            "this leg could be sent",
                            "id": message_id,
                        }
                    )
                    continue
                if not queue or not self.started:
                    results.append(
                        {
                            "to": member,
                            "to_name": "",
                            "ok": False,
                            "error": "not attempted: group send time limit reached",
                            "id": message_id,
                        }
                    )
                    continue
                try:
                    entry = self.mailbox.enqueue(
                        to=bytes.fromhex(member),
                        text=normalized,
                        to_name="",
                        message_id=message_id,
                        expires_at=expires_at,
                        group=context,
                        sent_at=sent_at,
                        in_reply_to=reply_to,
                        location=cleaned_location,
                        contact=cleaned_contact,
                        beacon=cleaned_beacon,
                        poll_options=cleaned_options,
                        poll_multiple=poll_multiple,
                        poll_vote=cleaned_vote,
                        poll_unvote=cleaned_unvote,
                        poll_close=cleaned_close,
                    )
                except MailboxError as queue_exc:
                    results.append(
                        {
                            "to": member,
                            "to_name": "",
                            "ok": False,
                            "error": f"could not queue: {queue_exc}",
                            "id": message_id,
                        }
                    )
                    continue
                self.mailbox.record_sent(
                    entry.id,
                    to=bytes.fromhex(member),
                    text=normalized,
                    sent_at=entry.wire_sent_at,
                )
                sent_leg_ids.append(entry.id)
                any_queued = True
                results.append(
                    {
                        "to": member,
                        "to_name": "",
                        "queued": True,
                        "id": entry.id,
                        "expires_at": entry.expires_at,
                    }
                )
                continue
            try:
                peer = self.resolve_peer(
                    member,
                    timeout=min(
                        discover_timeout
                        if discover_timeout is not None
                        else min(timeout, 10.0),
                        budget,
                    ),
                )
                # Remember the leg before the request so a read receipt
                # from this member verifies; a refused or unqueued leg
                # is forgotten below.
                self.mailbox.record_sent(
                    message_id,
                    to=bytes.fromhex(member),
                    text=normalized,
                )
                # Pass the leg's deadline through: without it, path
                # discovery, link establishment and the response could
                # each consume the leg's budget on a slow link, and
                # one leg could take close to three timeouts.
                response = self._request(
                    peer,
                    REQUEST_GROUP_MESSAGE,
                    payload,
                    _remaining(deadline) or 0.0,
                    deadline=deadline,
                )
                if response.get("expired") and not response.get("duplicate"):
                    # The receiver dropped the copy: the deadline passed
                    # while the request was in flight. That is not a
                    # delivery, and a queued retry would be dropped the
                    # same way, so the leg fails here.  A duplicate the
                    # receiver already saw still counts as delivered.
                    self.mailbox.discard_sent(message_id)
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name,
                            "ok": False,
                            "expired": True,
                            "error": "expired: the receiver dropped it — "
                            "past its expiry",
                            "id": message_id,
                        }
                    )
                    continue
                self.mailbox.record_delivered(message_id, via="direct")
                sent_leg_ids.append(message_id)
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name,
                        "delivered": True,
                        "id": message_id,
                        "rtt": response.get("_rtt"),
                    }
                )
            except (NotAllowedError, NotAMemberError) as exc:
                # The member is online and explicitly refused; queueing
                # would retry a refusal until its TTL expires.
                self.mailbox.discard_sent(message_id)
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": "not_allowed"
                        if isinstance(exc, NotAllowedError)
                        else "not_a_member",
                        "id": message_id,
                    }
                )
            except NodeError as exc:
                if not queue or not self.started:
                    self.mailbox.discard_sent(message_id)
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name if peer is not None else "",
                            "ok": False,
                            "error": str(exc),
                            "id": message_id,
                        }
                    )
                    continue
                if expires_at is not None and expires_at <= time.time():
                    # The deadline passed during discovery or the
                    # attempt: queueing would store a leg the next prune
                    # removes undelivered, so report it as expired.
                    self.mailbox.discard_sent(message_id)
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name if peer is not None else "",
                            "ok": False,
                            "expired": True,
                            "error": "expired: the deadline passed before "
                            "this leg could be sent",
                            "id": message_id,
                        }
                    )
                    continue
                try:
                    entry = self.mailbox.enqueue(
                        to=bytes.fromhex(member),
                        text=normalized,
                        to_name=peer.display_name if peer is not None else "",
                        message_id=message_id,
                        expires_at=expires_at,
                        group=context,
                        sent_at=sent_at,
                        in_reply_to=reply_to,
                        location=cleaned_location,
                        contact=cleaned_contact,
                        beacon=cleaned_beacon,
                        poll_options=cleaned_options,
                        poll_multiple=poll_multiple,
                        poll_vote=cleaned_vote,
                        poll_unvote=cleaned_unvote,
                        poll_close=cleaned_close,
                    )
                except MailboxError as queue_exc:
                    # The outbox is full (or the write failed): record the
                    # leg as failed and keep going, so the legs already
                    # delivered or queued are not lost with the exception.
                    self.mailbox.discard_sent(message_id)
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name if peer is not None else "",
                            "ok": False,
                            "error": f"could not queue: {queue_exc}",
                            "id": message_id,
                        }
                    )
                    continue
                # A queued leg is registered under its outbox id, like
                # a queued peer DM, so a receipt for it verifies. When
                # resolve already succeeded the wire id was registered
                # above (the outbox reuses it as its id, so this is a
                # no-op); when resolve failed, this is the leg's only
                # record, and without it the receipt would be rejected
                # as unknown.
                self.mailbox.record_sent(
                    entry.id,
                    to=bytes.fromhex(member),
                    text=normalized,
                    sent_at=entry.wire_sent_at,
                )
                sent_leg_ids.append(entry.id)
                any_queued = True
                # Log no leg data: the member hash and the outbox id
                # both read as sensitive to CodeQL here (the leg's
                # entry carries the group's lineage), so a static
                # message is the only safe log — the queued leg is
                # visible in the outbox listing.
                log.info(
                    "A member is unreachable; queued a group message "
                    "in the outbox",
                )
                results.append(
                    {
                        "to": member,
                        "to_name": entry.to_name,
                        "queued": True,
                        "id": entry.id,
                        "expires_at": entry.expires_at,
                    }
                )
        # One inbox record per send, not one per leg: a 31-member group
        # would otherwise write 31 records (and 31 inbox.json saves)
        # and evict sent DMs from the shared sent cap.  The record
        # carries every delivered-or-queued leg id so any leg can be
        # quoted; it has no single member destination, so a direct
        # reply can never resolve against it.  ``leg_sent_at`` is the
        # legs' shared send time: a later retract names the logical
        # message by (group, author, leg_sent_at), since the legs
        # carry different wire ids.
        if sent_leg_ids:
            self._record_sent(
                {
                    **({"expires_at": expires_at} if expires_at is not None else {}),
                    "from": self.name,
                    "destination": "",
                    "text": normalized,
                    "kind": "group",
                    "group": group["id"],
                    "group_name": group["name"],
                    "sent_at": time.time(),
                    "received_at": time.time(),
                    "id": sent_leg_ids[0],
                    "leg_ids": list(sent_leg_ids),
                    "leg_sent_at": sent_at,
                    "direction": "out",
                    **({"in_reply_to": reply_to} if reply_to is not None else {}),
                    **(
                        {"location": cleaned_location}
                        if cleaned_location is not None
                        else {}
                    ),
                    **(
                        {"contact": cleaned_contact}
                        if cleaned_contact is not None
                        else {}
                    ),
                    **(
                        {"beacon": cleaned_beacon}
                        if cleaned_beacon is not None
                        else {}
                    ),
                    **(
                        {"poll_options": cleaned_options}
                        if cleaned_options is not None
                        else {}
                    ),
                    **(
                        {"poll_multiple": True}
                        if cleaned_options is not None and poll_multiple
                        else {}
                    ),
                    **(
                        {"poll_vote": cleaned_vote}
                        if cleaned_vote is not None
                        else {}
                    ),
                    **(
                        {"poll_close": cleaned_close}
                        if cleaned_close is not None
                        else {}
                    ),
                    **(
                        {"poll_unvote": cleaned_unvote}
                        if cleaned_unvote is not None
                        else {}
                    ),
                }
            )
        if any_queued:
            threading.Thread(
                target=self.flush_outbox,
                kwargs={"timeout": _MAIL_REQUEST_TIMEOUT, "max_peers": 5},
                name="tau-mail-flush",
                daemon=True,
            ).start()
        # Aggregate success only when every leg was delivered or queued;
        # an explicit refusal or unqueued failure is a failed fan-out.
        all_ok = all(r.get("delivered") or r.get("queued") for r in results)
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            # The one send time every leg shares: the console stores
            # it on each outbound history entry, so reacting to a leg
            # from the console names the logical message (see
            # WebBridge.react) instead of a post-delivery timestamp no
            # member's copy carries.
            "sent_at": sent_at,
            **({"expires_at": expires_at} if expires_at is not None else {}),
            "results": results,
        }

    # -- live location beacons ---------------------------------------------

    def start_beacon(
        self,
        target: str,
        location: Dict[str, Any],
        *,
        group: bool = False,
        broadcast: bool = False,
        channel: bool = False,
        coarse: bool = False,
        duration: float = BEACON_DEFAULT_DURATION,
        interval: float = BEACON_UPDATE_INTERVAL,
        location_file: Optional[str] = None,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        now: Optional[float] = None,
    ) -> Beacon:
        """Start a live beacon for a DM peer, a group, a broadcast
        list, or a channel, and return it.

        Resolves the conversation first — a peer by name or hash, a
        group by id, prefix or name, a broadcast list by name, a
        channel by name (which this node must have joined) — so a
        beacon can never start for a target this node cannot name.
        The first update is the caller's job
        (:meth:`send_beacon_update`): the beacon is stored with its
        next update one interval out, so the mail loop cannot
        double-send it in the same round.
        """
        now = time.time() if now is None else now
        if sum((group, broadcast, channel)) > 1:
            raise NodeError(
                "a beacon targets a group, a broadcast list, or a "
                "channel — not more than one"
            )
        target_id = ""
        if group:
            self.groups.list_groups()  # reload: a group made by another process
            record = self.groups.find(target)
            if record is None:
                raise NodeError(f"unknown group: {target!r}")
            target_hash = record["id"]
            target_kind = "group"
            target_name = record["name"]
        elif broadcast:
            try:
                record = self.broadcasts.find(target)
            except ValueError as exc:
                raise NodeError(str(exc)) from exc
            target_hash = record["name"]
            target_kind = "broadcast"
            target_name = record["name"]
            # Pin the list's stable id: the name can be renamed or
            # reused after a delete, and a tick must never retarget
            # the beacon at a different list's members.
            target_id = record["id"]
        elif channel:
            # Local import: the channel store is only needed here.
            from .channels import ChannelError, clean_channel_name, init_db, is_member

            try:
                name = clean_channel_name(target)
            except ChannelError as exc:
                raise NodeError(str(exc)) from exc
            conn = init_db(self.config.channels_db_path)
            try:
                member = is_member(conn, name)
            finally:
                conn.close()
            if not member:
                raise NodeError(
                    f"not a member of channel {name!r}; join it first"
                )
            target_hash = name
            target_kind = "channel"
            target_name = name
        else:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
            target_hash = peer.hexhash
            target_kind = "dm"
            target_name = peer.display_name
        try:
            with beacons_lock(self.config.beacons_path):
                beacons = load_beacons(self.config.beacons_path)
                beacon = beacons.start(
                    target=target_hash,
                    target_kind=target_kind,
                    target_name=target_name,
                    target_id=target_id,
                    location=location,
                    coarse=coarse,
                    duration=duration,
                    interval=interval,
                    location_file=location_file,
                    now=now,
                )
                save_beacons(self.config.beacons_path, beacons)
        except BeaconsError as exc:
            raise NodeError(str(exc)) from exc
        return beacon

    def _send_broadcast_beacon_update(
        self,
        beacon: Beacon,
        text: str,
        location: Dict[str, Any],
        marker: Dict[str, Any],
        *,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Fan one beacon update out to a broadcast list's members.

        Members are resolved at each tick, like ``tau broadcast
        send``: removing someone from the list stops their updates
        at the next tick, and adding someone starts theirs.  The
        list itself is resolved by the stable id the beacon pinned
        at start — never by name alone — so a rename keeps the tick
        on the same list and a deleted list recreated under the old
        name never receives the owner's position.  Each
        leg is one ordinary DM carrying the pin and the beacon
        marker, so no list metadata ever reaches a recipient — and
        a member that cannot be reached queues the update in the
        outbox like any other message.  A refused or failed leg is
        reported on that leg and never stops the rest, the group
        fan-out's per-leg discipline.  Returns the group fan-out's
        shape — ``results`` legs plus the shared ``sent_at`` — so
        the console records the update the same way.
        """
        try:
            if beacon.target_id:
                broadcast = self.broadcasts.find_by_id(beacon.target_id)
            else:
                # A beacon stored before lists carried stable ids
                # resolves by name, as before.
                broadcast = self.broadcasts.find(beacon.target)
        except ValueError as exc:
            raise NodeError(str(exc)) from exc
        own_hash = self.destination_hexhash
        members = [m for m in broadcast["members"] if m != own_hash]
        if not members:
            # A self-only list has no one to send to: fail the tick
            # like a deleted list, so the update stays due instead
            # of counting as sent (all([]) would say success).
            raise NodeError(
                f"broadcast list {broadcast['name']} has no members to send to"
            )
        sent_at = time.time() if now is None else now
        results: List[Dict[str, Any]] = []
        for member in members:
            peer = self.registry.get(member)
            display = peer.display_name if peer is not None else ""
            try:
                leg = self.send_message(
                    bytes.fromhex(member),
                    text,
                    location=location,
                    beacon=marker,
                    kind="location",
                )
            except (NotAllowedError, NodeError, MailboxError) as exc:
                # The member refused, or the send could not even be
                # queued: report the leg and keep going, so one bad
                # member never silences the rest of the list.
                results.append(
                    {
                        "to": member,
                        "to_name": display,
                        "ok": False,
                        "error": str(exc),
                    }
                )
                continue
            # A delivered leg answers ``ok`` with no ``queued`` flag;
            # a queued leg carries ``queued: True`` (see
            # :meth:`send_message`).
            results.append(
                {
                    "to": member,
                    "to_name": display,
                    "delivered": bool(leg.get("ok")) and not leg.get("queued"),
                    "queued": bool(leg.get("queued")),
                    "id": leg.get("id"),
                }
            )
        all_ok = all(
            leg.get("delivered") or leg.get("queued") for leg in results
        )
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "broadcast": broadcast["name"],
            "sent_at": sent_at,
            "results": results,
        }

    def _send_channel_beacon_update(
        self,
        beacon: Beacon,
        text: str,
        location: Dict[str, Any],
        marker: Dict[str, Any],
        *,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Post one beacon update into a channel.

        The update is one ordinary channel message carrying the pin
        and the beacon marker, published through the channel app —
        the attached one when this node serves with ``--channels``,
        else a transient one, the same way ``tau channel send``
        publishes from a one-shot node.  Membership is re-checked
        on every tick by the send itself: a channel left since start
        fails the tick (and stays due) instead of posting into a
        room this node no longer belongs to.
        """
        from .channels import ChannelApp, ChannelError

        app = getattr(self, "channel_app", None)
        if app is None:
            app = ChannelApp(self.config, self.identity, name=self.name)
            app.node = self
        tick_now = now if now is not None else time.time()
        # Each tick expires once it is stale — two intervals out, or
        # when the beacon itself ends — so ticks never pile up
        # against the channel's stored-message cap.  Expiring with
        # the beacon alone would still store every tick of a long
        # beacon (480 at the 60 s minimum over 8 h).
        tick_expires_at = min(beacon.expires_at, tick_now + beacon.interval * 2)
        try:
            message = app.send(
                beacon.target,
                text,
                location=location,
                beacon=marker,
                expires_at=tick_expires_at,
            )
        except ChannelError as exc:
            raise NodeError(str(exc)) from exc
        try:
            # Bound the fan-out like the gossip relays: an unbounded
            # publish walks every registry peer in turn, 15 s each,
            # on the mail loop.
            published = app.publish(message, fanout=app.gossip_fanout)
        except ChannelError as exc:
            raise NodeError(str(exc)) from exc
        if published.get("peers", 0) > 0 and published.get("delivered", 0) == 0:
            # Peers were attempted but none received the update: the
            # tick stays due instead of advancing the schedule, so
            # the next round retries it rather than silently
            # dropping a round of live location.
            raise NodeError(
                "channel beacon update reached no peers "
                f"({published.get('peers')} attempted)"
            )
        return {"message": message, "published": published}

    def send_beacon_update(
        self, beacon: Beacon, *, now: Optional[float] = None
    ) -> Dict[str, Any]:
        """Send one update for *beacon* and advance its schedule.

        The position is resolved at send time — a position file is
        re-read, a coarse beacon is rounded — so the update carries
        where the sender is now, not where they were at start.  The
        update is a location message with the beacon marker, sent
        through the normal paths, so an unreachable peer queues it
        in the outbox like any other message.  A peer that explicitly
        refuses the update ends it as failed instead (the schedule
        still advances, like a queued update, so the refusal is not
        retried every mail-loop round).  Only the counters move
        on disk: a stop racing this send keeps its effect, since the
        persist step writes back just the sequence and the next
        update time.
        """
        now = time.time() if now is None else now
        try:
            location = beacon.current_location()
        except BeaconsError as exc:
            raise NodeError(str(exc)) from exc
        seq = beacon.updates_sent + 1
        marker = beacon.wire_marker(seq)
        text = location_default_text(location)
        if beacon.target_kind == "group":
            self.groups.list_groups()  # reload: a group made by another process
            record = self.groups.find(beacon.target)
            if record is None:
                raise NodeError(f"unknown group: {beacon.target!r}")
            result = self.send_group_message(
                record,
                text,
                location=location,
                beacon=marker,
                kind="location",
            )
        elif beacon.target_kind == "channel":
            result = self._send_channel_beacon_update(
                beacon, text, location, marker, now=now
            )
        elif beacon.target_kind == "broadcast":
            result = self._send_broadcast_beacon_update(
                beacon, text, location, marker, now=now
            )
        else:
            try:
                result = self.send_message(
                    bytes.fromhex(beacon.target),
                    text,
                    location=location,
                    beacon=marker,
                    kind="location",
                )
            except PeerRefusedError as exc:
                # A refused update can never land: the peer is online
                # and said no, so the update is terminally failed
                # instead of queued — but the schedule still advances,
                # like a queued update does, or the beacon would stay
                # due and retry the same refusal every mail-loop round.
                log.warning(
                    "Beacon update for %s refused: %s",
                    beacon.target_name or beacon.target,
                    exc,
                )
                result = {"ok": False, "refused": True, "error": str(exc)}
        beacon.updates_sent = seq
        beacon.next_update_at = now + beacon.interval
        try:
            with beacons_lock(self.config.beacons_path):
                stored = load_beacons(self.config.beacons_path)
                current = stored.get(beacon.id)
                if current is not None:
                    current.updates_sent = seq
                    current.next_update_at = beacon.next_update_at
                    save_beacons(self.config.beacons_path, stored)
        except BeaconsError as exc:  # pragma: no cover - disk failure
            log.warning("Could not persist beacon update: %s", exc)
        self._publish_beacon_update(beacon, result)
        return result

    def _publish_beacon_update(
        self, beacon: Beacon, result: Dict[str, Any]
    ) -> None:
        """Fan one beacon update out to the console, best effort."""
        if self.on_beacon_update is None:
            return
        try:
            self.on_beacon_update(beacon, result)
        except Exception:  # pragma: no cover - user callback
            log.warning("on_beacon_update callback failed", exc_info=True)

    def _send_due_beacon_updates(self) -> None:
        """Send the beacon updates whose time has come.

        Runs in the mail loop, next to the scheduled-post publish:
        the store is re-read from disk each round, so a ``tau
        beacon`` command in another process is picked up without a
        restart.  A failed update logs and stays due — the next
        round retries it — and a failure here never raises into the
        mail loop.
        """
        try:
            with beacons_lock(self.config.beacons_path):
                beacons = load_beacons(self.config.beacons_path)
                now = time.time()
                due = [
                    beacon
                    for beacon in beacons.active(now)
                    if beacon.is_due(now)
                ]
        except BeaconsError as exc:
            log.warning("Could not load beacons: %s", exc)
            return
        for beacon in sorted(due, key=lambda b: b.next_update_at):
            try:
                self.send_beacon_update(beacon)
            except (NodeError, BeaconsError, MailboxError) as exc:
                log.warning(
                    "Beacon update for %s failed: %s",
                    beacon.target_name or beacon.target,
                    exc,
                )

    def _fan_out_file(
        self,
        members: List[str],
        data: bytes,
        name: str,
        digest: str,
        *,
        timeout: float,
        discover_timeout: Optional[float],
        limit_label: str,
        forwarded_from: Optional[Dict[str, Any]] = None,
        group_id: Optional[str] = None,
        voice: bool = False,
    ) -> Tuple[List[Dict[str, Any]], bool]:
        """Fan already-read file bytes out to *members*, one transfer each.

        The shared per-leg loop for :meth:`send_group_file` and
        :meth:`send_broadcast_file`: each leg is its own
        ``_send_file_bytes`` transfer, bounded by its own share of
        ``timeout`` (the per-leg deadline discipline from
        ``send_group_message``), so one slow member cannot consume
        another member's window.  A member that cannot be reached or
        refuses the offer is a failed leg, not a queued one — files
        are direct links only in v1.  Returns the per-member results
        (``delivered`` with transfer id/name/size/sha256, or an
        ``error``) and whether every leg was delivered.  *members*
        must already exclude this node; *limit_label* names the
        fan-out in the not-attempted error (``"group send"``,
        ``"broadcast send"``).
        """
        results: List[Dict[str, Any]] = []
        for member in members:
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            found = self.registry.get(bytes.fromhex(member))
            peer_name = found.display_name if found is not None else ""
            if budget <= 0.0:
                results.append(
                    {
                        "to": member,
                        "to_name": peer_name,
                        "ok": False,
                        "error": (
                            "not attempted: "
                            f"{limit_label} time limit reached"
                        ),
                    }
                )
                continue
            leg_discover = (
                min(discover_timeout, budget)
                if discover_timeout is not None
                else None
            )
            try:
                sent = self._send_file_bytes(
                    member,
                    data,
                    name,
                    digest,
                    timeout=budget,
                    discover_timeout=leg_discover,
                    deadline=deadline,
                    forwarded_from=forwarded_from,
                    group=group_id,
                    voice=voice,
                )
                results.append(
                    {
                        "to": member,
                        "to_name": peer_name,
                        "delivered": True,
                        "id": sent["id"],
                        "name": sent["name"],
                        "size": sent["size"],
                        "sha256": sent["sha256"],
                    }
                )
            except NodeError as exc:
                results.append(
                    {
                        "to": member,
                        "to_name": peer_name,
                        "ok": False,
                        "error": str(exc),
                    }
                )
        # Aggregate success only when every leg was delivered; a
        # failed leg is a failed fan-out (there is no queue for files).
        all_ok = all(r.get("delivered") for r in results)
        return results, all_ok

    def send_group_file(
        self,
        group: Union[str, Dict[str, Any]],
        path: Union[str, Path],
        *,
        timeout: float = _FILE_TRANSFER_TIMEOUT,
        discover_timeout: Optional[float] = None,
        only: Optional[Sequence[str]] = None,
        forwarded_from: Optional[Dict[str, Any]] = None,
        voice: bool = False,
    ) -> Dict[str, Any]:
        """Fan a file out to every member of a group except this node.

        *group* is a group id, id prefix, name, or group record.  Each
        leg is one ``send_file`` transfer (its own transfer id and
        ``/tau/file`` offer, hash verified by the receiver, 10 MiB
        limit).  Files are direct links only in v1, like ``send_file``:
        a member that cannot be reached or refuses the offer is a
        failed leg, not a queued one.  Each leg is bounded by
        ``timeout`` — the per-leg deadline discipline from
        ``send_group_message``, so one slow member cannot consume
        another member's window.  The file is read once up front, so
        every leg carries the same bytes even if the file changes
        mid-fan-out.  With *only* set, legs go only to those member
        hashes — a scheduled retry's still-owed members, so a partial
        fan-out never redelivers to members who already received the
        file.  Returns a per-member result list:
        ``delivered`` (with the transfer id, name, size and sha256)
        or an ``error`` for that leg.
        """
        if isinstance(group, str):
            group = self.groups.find(group)
        if _group_announcements_blocks_post(
            group, self.destination_hexhash
        ):
            raise NodeError(
                "group is announcements-only: only the creator can post"
            )
        # Read the file once, before any leg is sent, so a missing or
        # oversized file fails cleanly up front rather than aborting
        # the fan-out partway through.
        data, name, digest = _read_file_payload(path)
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        if only is not None:
            wanted = set(only)
            members = [m for m in members if m in wanted]
        results, all_ok = self._fan_out_file(
            members,
            data,
            name,
            digest,
            timeout=timeout,
            discover_timeout=discover_timeout,
            limit_label="group send",
            forwarded_from=forwarded_from,
            group_id=group["id"],
            voice=voice,
        )
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            "results": results,
        }

    def send_broadcast_file(
        self,
        broadcast: Union[str, Dict[str, Any]],
        path: Union[str, Path],
        *,
        timeout: float = _FILE_TRANSFER_TIMEOUT,
        discover_timeout: Optional[float] = None,
        only: Optional[Sequence[str]] = None,
        voice: bool = False,
    ) -> Dict[str, Any]:
        """Fan a file out to every member of a broadcast list.

        *broadcast* is a list name or a broadcast record.  Each leg
        is one ``send_file`` transfer (its own transfer id and
        ``/tau/file`` offer, hash verified by the receiver, 10 MiB
        limit) — the same fan-out as :meth:`send_group_file`, except
        each member gets an ordinary one-to-one file transfer and no
        list metadata ever reaches a recipient, exactly as
        ``tau broadcast send`` sends ordinary DMs.  Files are direct
        links only in v1, like ``send_file``: a member that cannot be
        reached or refuses the offer is a failed leg, not a queued
        one.  Each leg is bounded by ``timeout`` — the per-leg
        deadline discipline from ``send_group_file``, so one slow
        member cannot consume another member's window.  The file is
        read once up front, so every leg carries the same bytes even
        if the file changes mid-fan-out.  With *only* set, legs go
        only to those member hashes — a scheduled retry's still-owed
        members, so a partial fan-out never redelivers to members who
        already received the file.  Returns a per-member result list:
        ``delivered`` (with the transfer id, name, size and sha256)
        or an ``error`` for that leg.
        """
        if isinstance(broadcast, str):
            broadcast = self.broadcasts.find(broadcast)
        # Read the file once, before any leg is sent, so a missing or
        # oversized file fails cleanly up front rather than aborting
        # the fan-out partway through.
        data, name, digest = _read_file_payload(path)
        own_hash = self.destination_hexhash
        members = [m for m in broadcast["members"] if m != own_hash]
        if only is not None:
            wanted = set(only)
            members = [m for m in members if m in wanted]
        results, all_ok = self._fan_out_file(
            members,
            data,
            name,
            digest,
            timeout=timeout,
            discover_timeout=discover_timeout,
            limit_label="broadcast send",
            voice=voice,
        )
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "broadcast": broadcast["name"],
            "results": results,
        }

    def send_file(
        self,
        target: Union[str, bytes, Peer],
        path: Union[str, Path],
        *,
        timeout: float = _FILE_TRANSFER_TIMEOUT,
        discover_timeout: Optional[float] = None,
        progress_callback: Optional[Callable[[float], None]] = None,
        deadline: Optional[float] = None,
        forwarded_from: Optional[Dict[str, Any]] = None,
        voice: bool = False,
    ) -> Dict[str, Any]:
        """Send a small file to a peer over an RNS Resource.

        The receiver first gets a signed ``/tau/file`` offer (name,
        size, SHA-256) and may refuse it — a refused or unreachable
        peer raises instead of queueing, because files are direct
        links only in v1 (no store-and-forward).  Once accepted, the
        bytes travel as a Resource on the same link; the receiver
        verifies the hash before writing anything to disk.
        ``deadline`` is a monotonic cutoff for the whole transfer:
        every stage (discovery, link, offer, resource) is capped by
        the time left before it, instead of each taking the full
        ``timeout`` in turn.  ``forwarded_from`` names the file's
        original sender when this transfer is a forward; it rides in
        the signed offer so the attribution travels with the file.
        ``voice`` marks the file as a voice note; it rides in the
        signed offer the same way, so the receiver stores it on the
        file record.
        """
        data, name, digest = _read_file_payload(path)
        return self._send_file_bytes(
            target,
            data,
            name,
            digest,
            timeout=timeout,
            discover_timeout=discover_timeout,
            progress_callback=progress_callback,
            deadline=deadline,
            forwarded_from=forwarded_from,
            voice=voice,
        )

    def _send_file_bytes(
        self,
        target: Union[str, bytes, Peer],
        data: bytes,
        name: str,
        digest: str,
        *,
        timeout: float = _FILE_TRANSFER_TIMEOUT,
        discover_timeout: Optional[float] = None,
        progress_callback: Optional[Callable[[float], None]] = None,
        deadline: Optional[float] = None,
        forwarded_from: Optional[Dict[str, Any]] = None,
        group: Optional[str] = None,
        voice: bool = False,
    ) -> Dict[str, Any]:
        """Send already-read file bytes to a peer over an RNS Resource.

        The shared transfer body for ``send_file`` and
        ``send_group_file``: the fan-out reads the file once so every
        leg carries identical bytes.  ``deadline`` bounds the whole
        transfer — see ``send_file``.  ``group`` names the group the
        file is posted to, when it is one: it rides inside the signed
        offer, so the receiver can enforce group policy before any
        bytes move.
        """
        if self.identity is None:
            raise NodeError("node has not been started")
        transfer_id = generate_message_id()
        discover = (
            discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0)
        )
        peer = self.resolve_peer(
            target,
            timeout=_budget(discover, deadline),
        )
        # The offer names its recipient, so a captured offer cannot be
        # replayed to a third node: address it to this peer.
        offer = build_file_offer(
            self.identity,
            transfer_id=transfer_id,
            to=peer.destination_hash.hex(),
            name=name,
            size=len(data),
            sha256=digest,
            forwarded_from=forwarded_from,
            group=group,
            voice=voice,
        )
        link = self._open_link(peer, min(timeout, 30.0), deadline=deadline)
        try:
            # The offer request runs on this link, and the Resource
            # follows on the same link — the receiver's resource
            # callback matches the advertisement against this offer.
            self._request_on_link(
                link, REQUEST_FILE, offer, 20.0, deadline=deadline
            )
            # The offer may have answered just as the deadline passed:
            # do not start a transfer with no time left to finish it.
            if _past(deadline):
                raise NodeError(
                    f"deadline passed before sending file {transfer_id[:8]}"
                )
            concluded = threading.Event()
            state: Dict[str, Any] = {}

            def on_concluded(resource: Any) -> None:
                state["status"] = getattr(resource, "status", None)
                concluded.set()

            def on_progress(resource: Any) -> None:
                if progress_callback is None:
                    return
                try:
                    progress_callback(float(resource.get_progress()))
                except Exception:  # pragma: no cover - user callback
                    log.debug("file progress callback failed", exc_info=True)

            resource = RNS.Resource(
                data,
                link,
                metadata=transfer_id,
                advertise=False,
                callback=on_concluded,
                progress_callback=on_progress,
            )
            # Advertise exactly once: the constructor would also
            # advertise by default, and a second advertise job
            # corrupts the transfer's timing and cancels it.
            resource.advertise()
            # The resource wait is capped by the deadline, not the
            # full timeout again: the stages above already consumed
            # part of the leg's budget.
            wait_for = (
                _remaining(deadline) if deadline is not None else timeout
            )
            if not concluded.wait(wait_for):
                try:
                    resource.cancel()
                except Exception:  # pragma: no cover - defensive
                    pass
                raise NodeError(
                    f"file transfer {transfer_id[:8]} did not finish "
                    f"within {timeout:.0f}s"
                )
            if state.get("status") != RNS.Resource.COMPLETE:
                raise NodeError(
                    f"file transfer {transfer_id[:8]} failed "
                    f"(status={state.get('status')})"
                )
            return {
                "ok": True,
                "v": PROTOCOL_VERSION,
                "id": transfer_id,
                "name": name,
                "size": len(data),
                "sha256": digest,
                "to": peer.hexhash,
            }
        finally:
            try:
                link.teardown()
            except Exception:  # pragma: no cover - defensive
                pass

    def fetch_tan_media(
        self,
        author: Union[str, bytes, Peer],
        sha256: str,
        *,
        timeout: float = 60.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Fetch one Tan image from *author* by its SHA-256.

        Asks the author over ``/tau/media``; the author answers at
        once and pushes the bytes as a signed file offer plus an RNS
        Resource on a fresh link.  This node accepts that offer only
        because it asked for exactly this digest from exactly this
        author (see :meth:`_handle_file`) — the transfer is still
        hash-verified before anything is written, and the bytes land
        in the local media store, so this node can serve them onward.
        Returns the media store path.  Raises :class:`NodeError`
        when the author does not hold the image, refuses, or the
        transfer does not conclude within *timeout*.
        """
        if self.identity is None:
            raise NodeError("node has not been started")
        digest = str(sha256).strip().lower()
        if len(digest) != 64:
            raise NodeError("sha256 must be a 64 character hex digest")
        try:
            bytes.fromhex(digest)
        except ValueError as exc:
            raise NodeError("sha256 must be a 64 character hex digest") from exc
        cached = media_path(self.config.data_dir, digest)
        if cached is not None:
            return {
                "ok": True,
                "v": PROTOCOL_VERSION,
                "sha256": digest,
                "path": str(cached),
                "size": cached.stat().st_size,
                "cached": True,
            }
        peer = self.resolve_peer(
            author,
            timeout=min(timeout, 10.0) if discover_timeout is None else discover_timeout,
        )
        author_hash = peer.hexhash
        key = (author_hash, digest)
        record: Dict[str, Any] = {
            "author": author_hash,
            "event": threading.Event(),
            "requested_at": time.time(),
        }
        with self._media_fetches_lock:
            self._prune_media_fetches_locked()
            existing = self._pending_media_fetches.get(key)
            # The first caller owns the request; a concurrent caller for the
            # same image from the same author waits on that same transfer.
            owner = existing is None
            if existing is None:
                self._pending_media_fetches[key] = record
            else:
                record = existing
        event = record["event"]
        try:
            if owner:
                link = self._open_link(peer, min(timeout, 30.0))
                try:
                    response = self._request_on_link(
                        link,
                        REQUEST_MEDIA,
                        build_media_request(digest),
                        20.0,
                    )
                finally:
                    try:
                        link.teardown()
                    except Exception:  # pragma: no cover - defensive
                        pass
                if not response.get("ok"):
                    raise NodeError(
                        f"media fetch refused: {response.get('error', 'unknown error')}"
                    )
            if not event.wait(timeout):
                raise NodeError(
                    f"media transfer {digest[:8]} did not finish within {timeout:.0f}s"
                )
            if record.get("error") is not None:
                raise NodeError(str(record["error"]))
            path = record.get("path")
            if path is None:  # pragma: no cover - defensive
                raise NodeError("media transfer concluded without a stored path")
            return {
                "ok": True,
                "v": PROTOCOL_VERSION,
                "sha256": digest,
                "path": str(path),
                "size": int(record.get("size") or 0),
                "cached": False,
            }
        finally:
            if owner:
                with self._media_fetches_lock:
                    if record.get("path") is None and record.get("error") is None:
                        # Wake any waiters sharing this transfer: it will not arrive.
                        record["error"] = "media fetch ended before the image arrived"
                    event.set()
                    if self._pending_media_fetches.get(key) is record:
                        del self._pending_media_fetches[key]

    def _prune_media_fetches_locked(self) -> None:
        """Drop expired pending media fetches; caller holds the lock."""
        now = time.time()
        expired = [
            key
            for key, record in self._pending_media_fetches.items()
            if now - float(record.get("requested_at", now)) > 300.0
        ]
        for key in expired:
            del self._pending_media_fetches[key]

    def send_reaction(
        self,
        target: Union[str, bytes, Peer],
        message_id: str,
        reaction: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Send a reaction to a peer's DM and return the decoded response.

        ``message_id`` names the reacted-to message, ``reaction`` is one
        emoji or short text token (``""`` retracts the sender's reaction
        to that message).  Reactions are their own signed message kind:
        the payload is signed with this node's Reticulum identity and
        verified by the receiver against the link identity, exactly like
        a sealed mail envelope — and the receiver resolves state per
        (message, reactor) with the latest reaction winning.

        With ``queue`` enabled (the default), a reaction whose peer
        cannot be reached is stored in the local outbox instead of
        being lost: the returned dict has ``queued: True`` and the
        reaction id, and the mail sweep delivers the same pre-signed
        bytes when the peer is heard from again.  A queued DM
        reaction also rides the sealed relay: the sweep deposits a
        reaction leg with a holder, so an offline peer gets it from a
        holder; group reactions stay direct-only.  The local reaction
        is recorded when the reaction is delivered, not at queue time,
        so the reactor's own copy only ever shows a reaction that
        actually landed.  An explicit refusal (allow-list, block-list)
        is final and is never queued.
        """
        token = clean_reaction(reaction)
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("reaction target must be a message id of 1-64 characters")
        payload_bytes, reaction_id, sent_at = self._signed_reaction_payload(
            target_id, token
        )
        peer: Optional[Peer] = None
        try:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
            response = self._request(peer, REQUEST_REACT, payload_bytes, timeout)
        except (PeerRefusedError, NotAMemberError):
            # An explicit refusal (allow-list, block-list) is final:
            # queueing it would deliver to a peer that already said
            # no.  Not-a-member is final here too: the receiver can
            # return it for a reaction naming a group message whose
            # roster excludes this node, and the sweep would only
            # drop the queued leg as a refusal anyway.
            raise
        except NodeError:
            if not queue or not self.started:
                raise
            dest_hash = (
                peer.destination_hash
                if peer is not None
                else self._target_hash(target)
            )
            if dest_hash is None or self._is_self(dest_hash):
                raise
            try:
                entry = self.mailbox.enqueue(
                    to=dest_hash,
                    text=token or "reaction cleared",
                    to_name=peer.display_name if peer is not None else "",
                    sent_at=sent_at,
                    reaction={
                        "target": target_id,
                        "token": token,
                        "reaction_id": reaction_id,
                        "sent_at": sent_at,
                        "payload_b64": base64.b64encode(payload_bytes).decode(
                            "ascii"
                        ),
                    },
                )
            except MailboxError as qexc:
                # Report a full outbox as a delivery error the CLI and
                # web API already map, not as an unhandled mailbox error.
                raise NodeError(f"could not queue reaction: {qexc}") from qexc
            return {
                "ok": False,
                "queued": True,
                "target": target_id,
                "reaction": token,
                "cleared": not token,
                "id": reaction_id,
                "queued_id": entry.id,
            }
        # Record the outgoing reaction locally, so the reactor sees it
        # under the message in their own inbox and console.
        self._record_reaction(
            self._outgoing_reaction_record(
                target_id, token, reaction_id, sent_at
            )
        )
        return dict(response, id=reaction_id)

    def _signed_reaction_payload(
        self,
        target_id: str,
        token: str,
        *,
        group: Optional[str] = None,
        target_author: Optional[str] = None,
        target_sent_at: Optional[float] = None,
    ) -> Tuple[bytes, str, float]:
        """Build and sign one reaction payload.

        Returns ``(payload_bytes, reaction_id, sent_at)``.  The
        reaction id is part of the signed payload, so a fan-out that
        reuses these bytes sends every member the same reaction — one
        id, one signature — instead of a fresh reaction per leg.  The
        signed ``sent_at`` is returned too, so the local record uses
        the time the payload was signed, not the moment the legs
        finished: a reaction signed before a clear but recorded after
        it would otherwise carry the later time and its local copy
        would replace the clear, while receivers — who order by the
        signed time — keep it.

        ``group`` / ``target_author`` / ``target_sent_at`` name the
        group message being reacted to, when the target is one: group
        sends carry a different wire id per leg, so the target id
        alone only matches the reactor's copy and the author's sent
        record, and a receiver needs the context to find its own copy.
        """
        if self.identity is None:
            raise NodeError("node has not been started")
        reaction_id = generate_message_id()
        sent_at = time.time()
        payload = reaction_dict(
            target_id,
            token,
            message_id=reaction_id,
            sent_at=sent_at,
            group=group,
            target_author=target_author,
            target_sent_at=target_sent_at,
        )
        canonical = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        signature = self.identity.sign(canonical)
        if signature is None:  # pragma: no cover - identity without private keys
            raise NodeError("could not sign reaction")
        payload["sig"] = base64.b64encode(signature).decode("ascii")
        return encode(payload, max_bytes=MAX_REQUEST_BYTES), reaction_id, sent_at

    def _outgoing_reaction_record(
        self, target_id: str, token: str, reaction_id: str, sent_at: float
    ) -> Dict[str, Any]:
        """The local inbox record for a reaction this node sent.

        ``sent_at`` is the signed send time from the payload builder,
        so the local copy orders the same way receivers order it (see
        :meth:`_signed_reaction_payload`); ``received_at`` is when the
        legs finished.
        """
        return {
            "target": target_id,
            "reaction": token,
            "from": self.name,
            "destination": self.destination_hexhash
            if self.destination is not None
            else "",
            "sent_at": sent_at,
            "received_at": time.time(),
            "id": reaction_id,
        }

    def send_group_reaction(
        self,
        group: Union[str, Dict[str, Any]],
        message_id: str,
        reaction: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        target_author: Optional[str] = None,
        target_sent_at: Optional[float] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Fan a reaction to a group message out to every member.

        *group* is a group id, id prefix, name, or group record.
        The reaction is built and signed once — one reaction id —
        and the same bytes go to every member except this node, one
        leg per member with the same per-leg timeout a group send
        uses, so one slow member cannot starve the rest.  The local
        copy is recorded once, when at least one leg delivered.

        Group sends carry a different wire id per leg, so the target
        id alone would only match the reactor's copy and the author's
        sent record.  The signed payload therefore also carries the
        message's group, author and send time (``target_author`` /
        ``target_sent_at``: the author and ``sent_at`` of the copy
        being reacted to), and a receiver that does not hold the
        target id resolves its own copy from that context instead —
        see :meth:`_handle_reaction`.  Copies that arrived through an
        outbox retry carry the shared send time and resolve the same
        way; only a copy queued before the shared time was recorded
        falls back to its enqueue time, and then its reaction is
        still stored, and shows for the author, exactly as a DM
        reaction to an unknown target would.

        A failed leg reports an ``error`` instead of queueing when the
        member explicitly refused (allow-list, block-list, not a
        member) or when ``queue`` is disabled.  A leg that fails
        because the member cannot be reached is queued in the outbox
        instead — one entry per member, carrying the same pre-signed
        payload — and the mail sweep delivers it when the member is
        heard from again.  Returns a per-member result list; ``ok``
        is true only when every member received the reaction.
        """
        token = clean_reaction(reaction)
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("reaction target must be a message id of 1-64 characters")
        if isinstance(group, str):
            group = self.groups.find(group)
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        if not members:
            # A usage error, not a delivery failure: the console maps
            # it to a 400 and the CLI prints it plain, instead of a
            # 502 / a misleading "peer offline" suffix.
            raise ValueError("group has no other members to react to")
        payload_bytes, reaction_id, sent_at = self._signed_reaction_payload(
            target_id,
            token,
            group=group["id"],
            target_author=target_author,
            target_sent_at=target_sent_at,
        )
        results: List[Dict[str, Any]] = []
        for member in members:
            # One deadline bounds each leg, exactly as in
            # send_group_message: the stages of a single delivery
            # share the leg's budget, but one member's leg must not
            # consume another's.
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            if budget <= 0.0:
                results.append(
                    {
                        "to": member,
                        "to_name": "",
                        "ok": False,
                        "error": "not attempted: group reaction time limit reached",
                        "id": reaction_id,
                    }
                )
                continue
            peer: Optional[Peer] = None
            try:
                peer = self.resolve_peer(
                    member,
                    timeout=min(
                        discover_timeout
                        if discover_timeout is not None
                        else min(timeout, 10.0),
                        budget,
                    ),
                )
                response = self._request(
                    peer,
                    REQUEST_REACT,
                    payload_bytes,
                    _remaining(deadline) or 0.0,
                    deadline=deadline,
                )
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name,
                        "delivered": True,
                        "id": reaction_id,
                        "rtt": response.get("_rtt"),
                    }
                )
            except (NotAllowedError, NotAMemberError) as exc:
                # The member is online and explicitly refused; a
                # reaction has no outbox to queue into, so the leg
                # is simply reported as failed.
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": "not_allowed"
                        if isinstance(exc, NotAllowedError)
                        else "not_a_member",
                        "id": reaction_id,
                    }
                )
            except PeerRefusedError as exc:
                # An explicit refusal from an online member (for
                # example a block-list entry) is final: report the
                # leg as failed rather than queueing it.
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": str(exc),
                        "id": reaction_id,
                    }
                )
            except NodeError as exc:
                if queue and self.started:
                    # Unreachable, not refused: queue this leg so the
                    # sweep delivers the same signed reaction when
                    # the member is heard from again.
                    try:
                        entry = self.mailbox.enqueue(
                            to=bytes.fromhex(member),
                            text=token or "reaction cleared",
                            to_name=peer.display_name if peer is not None else "",
                            group={
                                "id": group["id"],
                                "name": group["name"],
                                "creator": group["creator"],
                                "members": group["members"],
                            },
                            sent_at=sent_at,
                            reaction={
                                "target": target_id,
                                "token": token,
                                "reaction_id": reaction_id,
                                "sent_at": sent_at,
                                "target_author": target_author,
                                "target_sent_at": target_sent_at,
                                "payload_b64": base64.b64encode(
                                    payload_bytes
                                ).decode("ascii"),
                            },
                        )
                    except MailboxError as qexc:
                        # A full outbox (or a failed write) fails only
                        # this leg: the remaining members are still
                        # tried and delivered legs still get recorded.
                        results.append(
                            {
                                "to": member,
                                "to_name": peer.display_name
                                if peer is not None
                                else "",
                                "ok": False,
                                "error": f"{exc}; could not queue: {qexc}",
                                "id": reaction_id,
                            }
                        )
                        continue
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name
                            if peer is not None
                            else "",
                            "queued": True,
                            "queued_id": entry.id,
                            "id": reaction_id,
                        }
                    )
                    continue
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": str(exc),
                        "id": reaction_id,
                    }
                )
        if any(result.get("delivered") for result in results):
            # Record the outgoing reaction once, so the reactor sees
            # it under the message in their own inbox and console —
            # the same id every member recorded.
            self._record_reaction(
                self._outgoing_reaction_record(
                    target_id, token, reaction_id, sent_at
                )
            )
        all_ok = all(result.get("delivered") for result in results)
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            "target": target_id,
            "reaction": token,
            "cleared": not token,
            "id": reaction_id,
            "queued": sum(1 for result in results if result.get("queued")),
            "results": results,
        }

    def send_typing(
        self,
        target: Union[str, bytes, Peer],
        state: str,
        *,
        group: Optional[Union[str, Dict[str, Any]]] = None,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Send a typing event to a peer, or fan it out to a group.

        ``state`` is ``"start"`` or ``"stop"``; ``group`` (an id, id
        prefix, name, or group record) types in that group instead of
        a DM.  Typing is live-only in v1: unlike ``send_message``
        there is no outbox queue — a typing event that cannot be
        delivered now is stale by the time the peer returns, so an
        unreachable peer raises :class:`NodeError` instead of
        queueing, exactly like reactions.
        """
        if state not in ("start", "stop"):
            raise NodeError("typing state must be 'start' or 'stop'")
        if group is not None:
            return self.send_group_typing(
                group,
                state,
                timeout=timeout,
                discover_timeout=discover_timeout,
            )
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        payload_bytes = encode_typing(state)
        response = self._request(peer, REQUEST_TYPING, payload_bytes, timeout)
        return dict(response, state=state, to=peer.hexhash)

    def send_group_typing(
        self,
        group: Union[str, Dict[str, Any]],
        state: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Fan a typing event out to every member of a group.

        *group* is a group id, id prefix, name, or group record.  The
        same payload bytes go to every member except this node, one
        leg per member with the same per-leg timeout a group send
        uses, so one slow member cannot starve the rest.  A failed leg
        reports an ``error`` instead of queueing: typing is live-only.
        Returns a per-member result list; ``ok`` is true only when
        every member received the event.
        """
        if state not in ("start", "stop"):
            raise NodeError("typing state must be 'start' or 'stop'")
        if isinstance(group, str):
            group = self.groups.find(group)
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        if not members:
            # A usage error, not a delivery failure: the console maps
            # it to a 400 and the CLI prints it plain, instead of a
            # 502 / a misleading "peer offline" suffix.
            raise ValueError("group has no other members to type to")
        payload_bytes = encode_typing(state, group=group["id"])
        results: List[Dict[str, Any]] = []
        for member in members:
            # One deadline bounds each leg, exactly as in
            # send_group_message: the stages of a single delivery
            # share the leg's budget, but one member's leg must not
            # consume another's.
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            if budget <= 0.0:
                results.append(
                    {
                        "to": member,
                        "to_name": "",
                        "ok": False,
                        "error": "not attempted: group typing time limit reached",
                        "state": state,
                    }
                )
                continue
            peer: Optional[Peer] = None
            try:
                peer = self.resolve_peer(
                    member,
                    timeout=min(
                        discover_timeout
                        if discover_timeout is not None
                        else min(timeout, 10.0),
                        budget,
                    ),
                )
                response = self._request(
                    peer,
                    REQUEST_TYPING,
                    payload_bytes,
                    _remaining(deadline) or 0.0,
                    deadline=deadline,
                )
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name,
                        "delivered": True,
                        "state": state,
                        "rtt": response.get("_rtt"),
                    }
                )
            except (NotAllowedError, NotAMemberError) as exc:
                # The member is online and explicitly refused; typing
                # has no outbox to queue into, so the leg is simply
                # reported as failed.
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": "not_allowed"
                        if isinstance(exc, NotAllowedError)
                        else "not_a_member",
                        "state": state,
                    }
                )
            except NodeError as exc:
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": str(exc),
                        "state": state,
                    }
                )
        all_ok = all(result.get("delivered") for result in results)
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            "state": state,
            "results": results,
        }

    def send_retraction(
        self,
        target: Union[str, bytes, Peer],
        message_id: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Ask a peer to delete one of this node's sent DMs, and return
        the decoded response.

        ``message_id`` names the sent message.  The retract is its own
        signed message kind: the payload is signed with this node's
        Reticulum identity and verified by the receiver against the link
        identity, exactly like a reaction — and the receiver only deletes
        a message this node actually sent.  A retract for an unknown id
        answers ok with ``deleted`` False, so retries are safe.

        With ``queue`` enabled (the default), a retract whose peer
        cannot be reached is stored in the local outbox instead of
        being lost: the returned dict has ``queued: True`` and the
        retract id, and the mail sweep delivers the same pre-signed
        bytes when the peer is heard from again.  A queued DM retract
        also rides the sealed relay: the sweep deposits a retract leg
        with a holder, so an offline peer gets it from a holder;
        group retracts ride the same way (see
        :meth:`send_group_retraction`).  The sender's own local copies are
        removed when the retract is delivered, not at queue time, so
        the sender's history only ever loses a message that actually
        landed.  An explicit refusal (allow-list, block-list) or a
        peer rejection (not the sender, a file, an invalid retract)
        is final and is never queued.
        """
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("retract target must be a message id of 1-64 characters")
        if self.identity is None:
            raise NodeError("node has not been started")
        payload_bytes, retract_id, sent_at = self._signed_retraction_payload(
            target_id
        )
        peer: Optional[Peer] = None
        try:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
            try:
                response = self._request(
                    peer, REQUEST_RETRACT, payload_bytes, timeout
                )
            except PeerRejectedError as exc:
                if getattr(exc, "code", None) == "storage_failed":
                    # The peer could not read its inbox or persist
                    # the marker this time — a transient failure, not
                    # a refusal: queue the retract like a transport
                    # failure instead of dropping it as final.
                    raise NodeError(str(exc)) from exc
                raise
        except (PeerRefusedError, NotAMemberError, PeerRejectedError):
            # An explicit refusal (allow-list, block-list) or a peer
            # rejection (not the sender, a file, an invalid retract)
            # is final: queueing it would deliver to a peer that
            # already said no.  Not-a-member is final here too: the
            # receiver can return it for a retract naming a group
            # message whose roster excludes this node, and the sweep
            # would only drop the queued leg as a refusal anyway.
            raise
        except NodeError:
            if not queue or not self.started:
                raise
            dest_hash = (
                peer.destination_hash
                if peer is not None
                else self._target_hash(target)
            )
            if dest_hash is None or self._is_self(dest_hash):
                raise
            try:
                existing = next(
                    (
                        item
                        for item in self.mailbox.outbox_list()
                        if item.kind == "retract"
                        and isinstance(item.retract, dict)
                        and item.retract.get("target") == target_id
                        and item.to == dest_hash
                        and item.expires_at > time.time()
                    ),
                    None,
                )
            except TimeoutError:
                # The mailbox lock is busy: the enqueue below either
                # takes it or raises as it did before the dedupe
                # check, so a busy lock never turns into a duplicate.
                existing = None
            if existing is not None:
                # A retract for this message is already queued: a
                # second one would only re-delete the same message
                # under a new id, so report the queued one instead of
                # storing a duplicate leg.
                return {
                    "ok": False,
                    "queued": True,
                    "target": target_id,
                    "id": existing.retract["retract_id"],
                    "queued_id": existing.id,
                }
            try:
                entry = self.mailbox.enqueue(
                    to=dest_hash,
                    text="retraction",
                    to_name=peer.display_name if peer is not None else "",
                    sent_at=sent_at,
                    retract={
                        "target": target_id,
                        "retract_id": retract_id,
                        "sent_at": sent_at,
                        "payload_b64": base64.b64encode(payload_bytes).decode(
                            "ascii"
                        ),
                    },
                )
            except MailboxError as qexc:
                # Report a full outbox as a delivery error the CLI and
                # web API already map, not as an unhandled mailbox error.
                raise NodeError(f"could not queue retract: {qexc}") from qexc
            return {
                "ok": False,
                "queued": True,
                "target": target_id,
                "id": retract_id,
                "queued_id": entry.id,
            }
        return dict(response, id=retract_id)

    def _signed_retraction_payload(
        self,
        target_id: str,
        *,
        group: Optional[str] = None,
        target_author: Optional[str] = None,
        target_sent_at: Optional[float] = None,
    ) -> Tuple[bytes, str, float]:
        """Build and sign one retract payload.

        Returns ``(payload_bytes, retract_id, sent_at)``.  The
        retract id is part of the signed payload, so a fan-out that
        reuses these bytes sends every member the same retract — one
        id, one signature — instead of a fresh retract per leg.

        ``group`` / ``target_author`` / ``target_sent_at`` name the
        group message being retracted, when the target is one: group
        sends carry a different wire id per leg, so the target id
        alone only matches the author's sent record, and a receiver
        needs the context to find its own copy.
        """
        if self.identity is None:
            raise NodeError("node has not been started")
        retract_id = generate_message_id()
        sent_at = time.time()
        payload = retract_dict(
            target_id,
            message_id=retract_id,
            sent_at=sent_at,
            group=group,
            target_author=target_author,
            target_sent_at=target_sent_at,
        )
        canonical = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        signature = self.identity.sign(canonical)
        if signature is None:  # pragma: no cover - identity without private keys
            raise NodeError("could not sign retraction")
        payload["sig"] = base64.b64encode(signature).decode("ascii")
        return encode(payload, max_bytes=MAX_REQUEST_BYTES), retract_id, sent_at

    def _resolve_group_for_fanout(
        self, group: Union[str, Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Resolve a group record for a fan-out (retract, edit, ...).

        *group* is a group id, id prefix, name, or group record.
        An exact id resolves exactly: a retired id reaches its
        retained roster, never a same-named live group — the name
        fallback in find() must not hijack a fan-out to another
        group's members (see GroupStore.get_retired).  An unresolved
        32-hex id (e.g. retired before retained records existed)
        must not fall back to a live group that merely shares its
        name.  Only a hex string can be an id: a 32-character
        non-hex name still resolves through find().  ValueError,
        like find(): this is an unknown group, not a delivery
        failure, and the CLI reports the two differently.
        """
        if not isinstance(group, str):
            return group
        record = self.groups.get(group)
        if record is None:
            record = self.groups.get_retired(group)
        if record is None:
            stripped = group.strip()
            if len(stripped) == 32:
                try:
                    bytes.fromhex(stripped)
                except ValueError:
                    pass
                else:
                    raise ValueError(f"unknown group: {group!r}")
        return record if record is not None else self.groups.find(group)

    def send_group_retraction(
        self,
        group: Union[str, Dict[str, Any]],
        message_id: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        target_sent_at: Optional[float] = None,
        target_author: Optional[str] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Fan a retraction of a group message out to every member.

        *group* is a group id, id prefix, name, or group record.
        The retract is built and signed once — one retract id — and
        the same bytes go to every member except this node, one leg
        per member with the same per-leg timeout a group send uses,
        so one slow member cannot starve the rest.  The payload
        carries the signed group context (group, author, shared send
        time), so each member resolves its own copy even though legs
        carry different wire ids (see :meth:`_handle_retract`).

        ``target_author`` names the message's author: it defaults to
        this node (an author retracting their own message).  A group
        creator retracting a member's message passes that member's
        hash instead, so receivers can resolve the author's copy —
        and the creator's fan-out reaches the author too, whose sent
        record the retract deletes (see :meth:`_handle_retract`).

        A leg still queued in the outbox when the retract runs is
        cancelled first, so an offline member never receives a message
        that was already retracted — the live retract still goes out
        to them, so a copy that reached them another way (a relay
        holder) is deleted and the group marker suppresses any copy
        arriving later.  Returns a per-member result list; ``ok`` is
        true only when every member received the retract.

        With ``queue`` enabled (the default), a leg whose member
        cannot be reached is stored in the local outbox instead of
        being lost — one entry per member, carrying the same
        pre-signed payload — and the mail sweep delivers it when the
        member is heard from again, and deposits a sealed copy with a
        holder so an offline member gets it from a holder.  A leg
        that fails because the member explicitly refused (allow-list,
        block-list, not a member) or runs a version without group
        retract is final and is never queued.  The sender's own local
        copies go only when the fan-out completes: a queued leg keeps
        them, so the retract stays retryable (see
        :meth:`_deliver_queued_retract`).
        """
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("retract target must be a message id of 1-64 characters")
        if (
            target_sent_at is None
            or isinstance(target_sent_at, bool)
            or not isinstance(target_sent_at, (int, float))
        ):
            raise NodeError(
                "group retract needs the message's shared send time; "
                "messages sent before group retracts landed carry no "
                "leg send time, so this one cannot be retracted"
            )
        group = self._resolve_group_for_fanout(group)
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        if not members:
            # A usage error, not a delivery failure: the console maps
            # it to a 400 and the CLI prints it plain, instead of a
            # 502 / a misleading "peer offline" suffix.
            raise ValueError("group has no other members to retract from")
        cancelled: List[str] = []
        for entry in self.mailbox.outbox_list():
            if (
                entry.group_id == group["id"]
                and entry.wire_sent_at == float(target_sent_at)
            ):
                if self.mailbox.remove_outbox(entry.id):
                    cancelled.append(entry.id)
        payload_bytes, retract_id, sent_at = self._signed_retraction_payload(
            target_id,
            group=group["id"],
            target_author=target_author or own_hash,
            target_sent_at=float(target_sent_at),
        )
        results: List[Dict[str, Any]] = []
        for member in members:
            # One deadline bounds each leg, exactly as in
            # send_group_message: the stages of a single delivery
            # share the leg's budget, but one member's leg must not
            # consume another's.
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            if budget <= 0.0:
                results.append(
                    {
                        "to": member,
                        "to_name": "",
                        "ok": False,
                        "error": "not attempted: group retract time limit reached",
                        "id": retract_id,
                    }
                )
                # This member was never tried, so the fan-out can never
                # complete: record the block now, while the loop is
                # still running — a concurrent sweep delivering an
                # earlier queued leg must not drop the sender's local
                # copies before the later members are attempted.
                self._block_retract_cleanup({"retract_id": retract_id})
                continue
            peer: Optional[Peer] = None
            try:
                peer = self.resolve_peer(
                    member,
                    timeout=min(
                        discover_timeout
                        if discover_timeout is not None
                        else min(timeout, 10.0),
                        budget,
                    ),
                )
                try:
                    response = self._request(
                        peer,
                        REQUEST_RETRACT,
                        payload_bytes,
                        _remaining(deadline) or 0.0,
                        deadline=deadline,
                    )
                except PeerRejectedError as exc:
                    if getattr(exc, "code", None) == "storage_failed":
                        # Transient: the peer could not read or persist
                        # its inbox this time, so the leg may be queued.
                        raise NodeError(str(exc)) from exc
                    raise
                if not response.get("group_retract"):
                    # An older member answers ok without understanding the
                    # group context: it kept its copy, so the leg is not
                    # delivered and the sender must keep its own copy.
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name,
                            "ok": False,
                            "error": "member runs a version without group retract",
                            "id": retract_id,
                        }
                    )
                    # Record the block now, not after the loop: a
                    # concurrent sweep delivering an earlier queued leg
                    # must not drop the sender's local copies before
                    # the later members are attempted.
                    self._block_retract_cleanup({"retract_id": retract_id})
                    continue
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name,
                        "delivered": True,
                        "deleted": bool(response.get("deleted")),
                        "id": retract_id,
                        "rtt": response.get("_rtt"),
                    }
                )
            except (PeerRefusedError, NotAMemberError, PeerRejectedError) as exc:
                # The member is online and explicitly refused or
                # rejected the retract; a refusal is final and is
                # never queued.
                if isinstance(exc, NotAllowedError):
                    error = "not_allowed"
                elif isinstance(exc, NotAMemberError):
                    error = "not_a_member"
                else:
                    error = str(exc)
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": error,
                        "id": retract_id,
                    }
                )
                # Record the block now, not after the loop: a concurrent
                # sweep delivering an earlier queued leg must not drop
                # the sender's local copies before the later members
                # are attempted.
                self._block_retract_cleanup({"retract_id": retract_id})
            except NodeError as exc:
                if queue and self.started:
                    # Unreachable, not refused: queue this leg so the
                    # sweep delivers the same signed retract when the
                    # member is heard from again — and deposits a
                    # sealed copy with a holder meanwhile.
                    try:
                        existing = next(
                            (
                                item
                                for item in self.mailbox.outbox_list()
                                if item.kind == "retract"
                                and isinstance(item.retract, dict)
                                and item.retract.get("target") == target_id
                                and item.to == bytes.fromhex(member)
                                and item.expires_at > time.time()
                            ),
                            None,
                        )
                    except TimeoutError:
                        # The mailbox lock is busy: the enqueue below
                        # either takes it or raises as it did before
                        # the dedupe check, so a busy lock never turns
                        # into a duplicate.
                        existing = None
                    if existing is not None:
                        # A retract for this message is already queued
                        # for this member: a second one would only
                        # re-delete the same message under a new id, so
                        # report the queued one instead of storing a
                        # duplicate leg.
                        results.append(
                            {
                                "to": member,
                                "to_name": peer.display_name
                                if peer is not None
                                else "",
                                "ok": False,
                                "queued": True,
                                "target": target_id,
                                "id": existing.retract["retract_id"],
                                "queued_id": existing.id,
                            }
                        )
                        continue
                    try:
                        entry = self.mailbox.enqueue(
                            to=bytes.fromhex(member),
                            text="retraction",
                            to_name=peer.display_name
                            if peer is not None
                            else "",
                            group={
                                "id": group["id"],
                                "name": group["name"],
                                "creator": group["creator"],
                                "members": group["members"],
                            },
                            sent_at=sent_at,
                            retract={
                                "target": target_id,
                                "retract_id": retract_id,
                                "sent_at": sent_at,
                                "target_author": target_author or own_hash,
                                "target_sent_at": float(target_sent_at),
                                "payload_b64": base64.b64encode(
                                    payload_bytes
                                ).decode("ascii"),
                            },
                        )
                    except MailboxError as qexc:
                        # A full outbox (or a failed write) fails only
                        # this leg: the remaining members are still
                        # tried and delivered legs still get recorded.
                        results.append(
                            {
                                "to": member,
                                "to_name": peer.display_name
                                if peer is not None
                                else "",
                                "ok": False,
                                "error": f"{exc}; could not queue: {qexc}",
                                "id": retract_id,
                            }
                        )
                        # The leg could not be queued, so the fan-out
                        # can never complete: record the block now, not
                        # after the loop (see the budget case above).
                        self._block_retract_cleanup(
                            {"retract_id": retract_id}
                        )
                        continue
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name
                            if peer is not None
                            else "",
                            "queued": True,
                            "queued_id": entry.id,
                            "id": retract_id,
                        }
                    )
                    continue
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": str(exc),
                        "id": retract_id,
                    }
                )
                # Queueing is disabled (or the node is not started), so
                # this leg was neither delivered nor queued: the
                # fan-out can never complete — record the block now,
                # not after the loop (see the budget case above).
                self._block_retract_cleanup({"retract_id": retract_id})
        all_ok = all(result.get("delivered") for result in results)
        if any(
            not result.get("delivered") and not result.get("queued")
            for result in results
        ):
            # A leg failed finally (refused, rejected, an older member
            # without group retract, or it could not be queued): the
            # fan-out can never complete, so the sweep must not drop
            # the sender's local copies when the queued legs land.
            # Each failure records the block as it happens, while the
            # loop is still running; this is the backstop for a write
            # that failed in the loop (see _deliver_queued_retract).
            self._block_retract_cleanup({"retract_id": retract_id})
        return {
            "ok": all_ok,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            "target": target_id,
            "id": retract_id,
            "cancelled_queued": cancelled,
            "results": results,
        }

    def send_group_edit(
        self,
        group: Union[str, Dict[str, Any]],
        message_id: str,
        text: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        target_sent_at: Optional[float] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Fan an edit of a group message out to every member.

        *group* is a group id, id prefix, name, or group record.
        The edit is built and signed once — one edit id — and the
        same bytes go to every member except this node, one leg per
        member with the same per-leg timeout a group send uses, so
        one slow member cannot starve the rest.  The payload carries
        the signed group context (group, author, shared send time),
        so each member resolves its own copy even though legs carry
        different wire ids (see :meth:`_handle_dm_edit`).

        A leg still queued in the outbox when the edit runs is
        cancelled and re-queued under the same leg id carrying the
        edited text, so an offline member still gets the message,
        already edited.  The live edit still goes out to every
        member, so a copy that reached them another way is
        rewritten — except a member whose still-scheduled leg was
        cancelled but could not be re-queued: they get no live edit,
        so the replacement text stays out of their hands until the
        message is sent (or re-scheduled), and the leg is reported
        as a re-queue failure.  Returns a per-member result list;
        ``ok`` is true only when every member received the edit and
        the local copies were updated (see ``local_errors``).  A
        failed leg reports an ``error`` instead of queueing when the
        member explicitly refused (allow-list, block-list, not a
        member) or when ``queue`` is disabled.  A leg that fails
        because the member cannot be reached is queued in the outbox
        instead — one entry per member, carrying the same pre-signed
        payload — and the mail sweep delivers it when the member is
        heard from again; the local copies then update when the last
        queued leg for the edit delivers.

        The sender's own copies update only on a full fan-out: the
        inbox record and every leg's sent record take the new text,
        guarded so an older edit never rewinds a newer one.  A
        partial fan-out keeps the local copy, so the user can retry
        the members still holding the old text — re-sending is
        idempotent, and a member who already applied a newer edit
        answers ``edited`` False.
        """
        cleaned = normalize_message(text)
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("edit target must be a message id of 1-64 characters")
        if (
            target_sent_at is None
            or isinstance(target_sent_at, bool)
            or not isinstance(target_sent_at, (int, float))
        ):
            raise NodeError(
                "group edit needs the message's shared send time; "
                "messages sent before group edits landed carry no "
                "leg send time, so this one cannot be edited"
            )
        if self.identity is None:
            raise NodeError("node has not been started")
        group = self._resolve_group_for_fanout(group)
        own_hash = self.destination_hexhash
        members = [m for m in group["members"] if m != own_hash]
        if not members:
            # A usage error, not a delivery failure: the console maps
            # it to a 400 and the CLI prints it plain, instead of a
            # 502 / a misleading "peer offline" suffix.
            raise ValueError("group has no other members to edit for")
        # The edit is built and signed once, before the re-queue below:
        # the re-queued leg carries the edit's signed send time, so a
        # recipient that first meets the message through the queue
        # stores it as the record's ``edited_at`` and a replayed older
        # edit cannot rewind it.
        edit_id = generate_message_id()
        payload = edit_dict(
            target_id,
            cleaned,
            message_id=edit_id,
            group=group["id"],
            target_author=own_hash,
            target_sent_at=float(target_sent_at),
        )
        canonical = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        signature = self.identity.sign(canonical)
        if signature is None:  # pragma: no cover - identity without private keys
            raise NodeError("could not sign edit")
        payload["sig"] = base64.b64encode(signature).decode("ascii")
        payload_bytes = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        cancelled: List[str] = []
        requeue_failed: List[Dict[str, Any]] = []
        requeued: List[str] = []
        # Members whose leg is still scheduled, by hex hash to the
        # display name on the leg: their re-queued leg already
        # carries the edited text, so they get no live edit (see the
        # fan-out below).
        scheduled_members: Dict[str, str] = {}
        # Members whose still-scheduled leg was cancelled but could
        # not be re-queued: they get no live edit below — the
        # replacement text must not reach them before the scheduled
        # time, and the leg is already reported in requeue_failed.
        requeue_failed_scheduled: Set[str] = set()
        for entry in self.mailbox.outbox_list():
            if (
                entry.group_id == group["id"]
                and entry.wire_sent_at == float(target_sent_at)
            ):
                if self.mailbox.remove_outbox(entry.id):
                    cancelled.append(entry.id)
                    # Re-queue the cancelled leg under its own id with the
                    # edited text, so an offline member still receives the
                    # message (edited) instead of losing it entirely.
                    # The edit's signed send time rides along: the
                    # recipient initializes its edit ordering state
                    # from it (see _deliver_entry).
                    try:
                        self.mailbox.enqueue(
                            to=entry.to,
                            text=cleaned,
                            to_name=entry.to_name,
                            kind=entry.kind,
                            message_id=entry.id,
                            expires_at=entry.message_expires_at,
                            group={
                                "id": entry.group_id,
                                "name": entry.group_name,
                                "creator": entry.group_creator,
                                "members": list(entry.group_members),
                            },
                            sent_at=entry.wire_sent_at,
                            send_after=entry.send_after,
                            in_reply_to=entry.in_reply_to,
                            location=entry.location,
                            beacon=entry.beacon,
                            contact=entry.contact,
                            edited_at=float(payload["sent_at"]),
                            poll_options=entry.poll_options,
                            poll_multiple=entry.poll_multiple,
                            poll_vote=entry.poll_vote,
                            poll_unvote=entry.poll_unvote,
                            poll_close=entry.poll_close,
                        )
                        requeued.append(entry.id)
                        if entry.is_scheduled():
                            scheduled_members[entry.to_hex] = entry.to_name
                    except MailboxError as queue_exc:
                        if entry.is_scheduled():
                            # Put the original scheduled leg back so it
                            # stays discoverable: a retry of this edit
                            # then finds it again instead of finding
                            # nothing and sending the member a live
                            # edit before the scheduled time.
                            try:
                                self.mailbox.enqueue(
                                    to=entry.to,
                                    text=entry.text,
                                    to_name=entry.to_name,
                                    kind=entry.kind,
                                    message_id=entry.id,
                                    expires_at=entry.message_expires_at,
                                    group={
                                        "id": entry.group_id,
                                        "name": entry.group_name,
                                        "creator": entry.group_creator,
                                        "members": list(entry.group_members),
                                    },
                                    sent_at=entry.wire_sent_at,
                                    send_after=entry.send_after,
                                    in_reply_to=entry.in_reply_to,
                                    location=entry.location,
                                    beacon=entry.beacon,
                                    contact=entry.contact,
                                    edited_at=entry.edited_at,
                                    poll_options=entry.poll_options,
                                    poll_multiple=entry.poll_multiple,
                                    poll_vote=entry.poll_vote,
                                    poll_unvote=entry.poll_unvote,
                                    poll_close=entry.poll_close,
                                )
                            except MailboxError:
                                # Restore failed too: the leg itself is
                                # gone as well as the re-queue.
                                pass
                            # Either way this call must not live-edit
                            # the member: the restored leg (when the
                            # restore worked) still carries the
                            # ORIGINAL text, so a live edit here would
                            # hand them the replacement before the
                            # scheduled time.  The failure is reported
                            # below and the edit stays retryable.
                            requeue_failed_scheduled.add(entry.to_hex)
                        requeue_failed.append(
                            {
                                "to": entry.to_hex,
                                "to_name": entry.to_name,
                                "ok": False,
                                "error": f"could not re-queue: {queue_exc}",
                                "id": entry.id,
                            }
                        )
        results: List[Dict[str, Any]] = list(requeue_failed)
        for member in members:
            if member in scheduled_members:
                # Still scheduled: the re-queued leg carries the edited
                # text and goes out at its time, so no live edit here —
                # sending one now would hand the member the replacement
                # text before the scheduled time (the receiver stores
                # it as a pending edit).  The member counts as covered:
                # the leg they will receive already carries the edited
                # text, so the sender's own copies still update — and
                # the deferred entry keeps them in the results, so the
                # report names every member.
                results.append(
                    {
                        "to": member,
                        "to_name": scheduled_members[member],
                        "delivered": True,
                        "deferred": True,
                        "edited": False,
                        "id": edit_id,
                    }
                )
                continue
            if member in requeue_failed_scheduled:
                # Their still-scheduled leg was cancelled and the
                # re-queue failed, so the live edit must not hand
                # them the replacement text before the scheduled
                # time: the restored leg (when the restore worked)
                # still carries the original text, and when the
                # restore failed too the message itself is gone.
                # The requeue_failed entry already in the results
                # reports the failure, so nothing more is added.
                continue
            # One deadline bounds each leg, exactly as in
            # send_group_message: the stages of a single delivery
            # share the leg's budget, but one member's leg must not
            # consume another's.
            deadline = time.monotonic() + timeout
            budget = _remaining(deadline) or 0.0
            if budget <= 0.0:
                results.append(
                    {
                        "to": member,
                        "to_name": "",
                        "ok": False,
                        "error": "not attempted: group edit time limit reached",
                        "id": edit_id,
                    }
                )
                continue
            peer: Optional[Peer] = None
            try:
                peer = self.resolve_peer(
                    member,
                    timeout=min(
                        discover_timeout
                        if discover_timeout is not None
                        else min(timeout, 10.0),
                        budget,
                    ),
                )
                response = self._request(
                    peer,
                    REQUEST_DM_EDIT,
                    payload_bytes,
                    _remaining(deadline) or 0.0,
                    deadline=deadline,
                )
                if not response.get("group_edit"):
                    # An older member answers ok without understanding the
                    # group context: it kept its copy, so the leg is not
                    # delivered and the sender must keep its own copy.
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name,
                            "ok": False,
                            "error": "member runs a version without group edit",
                            "id": edit_id,
                        }
                    )
                    continue
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name,
                        "delivered": True,
                        "edited": bool(response.get("edited")),
                        "id": edit_id,
                        "rtt": response.get("_rtt"),
                    }
                )
            except (
                NotAllowedError,
                NotAMemberError,
                PeerRefusedError,
                PeerRejectedError,
            ) as exc:
                # The member is online and explicitly refused or
                # rejected the edit; an edit has no outbox to queue
                # into for that, so the leg is reported as failed.
                if isinstance(exc, NotAllowedError):
                    refusal = "not_allowed"
                elif isinstance(exc, NotAMemberError):
                    refusal = "not_a_member"
                elif isinstance(exc, PeerRefusedError):
                    refusal = "refused"
                else:
                    refusal = "rejected"
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": refusal,
                        "id": edit_id,
                    }
                )
            except NodeError as exc:
                if queue and self.started:
                    # Unreachable, not refused: queue this leg so the
                    # sweep delivers the same signed edit when the
                    # member is heard from again.  A newer edit
                    # supersedes a still-queued one for this message.
                    # The new leg goes in first, so a full or failed
                    # outbox leaves the older queued legs in place.
                    try:
                        entry = self.mailbox.enqueue(
                            to=bytes.fromhex(member),
                            text=cleaned,
                            to_name=peer.display_name if peer is not None else "",
                            group={
                                "id": group["id"],
                                "name": group["name"],
                                "creator": group["creator"],
                                "members": group["members"],
                            },
                            sent_at=float(payload["sent_at"]),
                            edited_at=float(payload["sent_at"]),
                            edit={
                                "target": target_id,
                                "text": cleaned,
                                "edit_id": edit_id,
                                "sent_at": float(payload["sent_at"]),
                                "target_author": own_hash,
                                "target_sent_at": float(target_sent_at),
                                "payload_b64": base64.b64encode(
                                    payload_bytes
                                ).decode("ascii"),
                            },
                        )
                    except MailboxError as qexc:
                        results.append(
                            {
                                "to": member,
                                "to_name": peer.display_name
                                if peer is not None
                                else "",
                                "ok": False,
                                "error": f"{exc}; could not queue: {qexc}",
                                "id": edit_id,
                            }
                        )
                        continue
                    self._cancel_queued_edits(
                        target_id,
                        group_id=group["id"],
                        exclude_edit_id=edit_id,
                    )
                    results.append(
                        {
                            "to": member,
                            "to_name": peer.display_name
                            if peer is not None
                            else "",
                            "queued": True,
                            "queued_id": entry.id,
                            "id": edit_id,
                        }
                    )
                    continue
                results.append(
                    {
                        "to": member,
                        "to_name": peer.display_name if peer is not None else "",
                        "ok": False,
                        "error": str(exc),
                        "id": edit_id,
                    }
                )
        # A member the edit can no longer reach — refused, rejected,
        # running a version without group edits, unqueueable, or never
        # attempted — dooms the whole edit: legs already queued for
        # other members must not deliver later and rewrite the local
        # copies for a partial fan-out.  Drop them and report them as
        # failed instead of queued, so the user can retry the edit (a
        # retry is a new edit id; a member who already applied this
        # one answers ``edited`` False only when a newer edit landed).
        # A member counts as covered by a delivered, queued or
        # deferred leg; a re-queue failure alone does not cover them,
        # since they never receive the edit that way.
        covered = {
            result.get("to")
            for result in results
            if result.get("delivered")
            or result.get("queued")
            or result.get("deferred")
        }
        if any(member not in covered for member in members):
            # The sibling drops and the abort share one transaction:
            # a flush claiming a deferred apply must never observe
            # the legs gone while the record is still eligible —
            # that intermediate state would apply an edit that did
            # not reach every member.
            with self.mailbox.transaction():
                for sibling in self._queued_edit_siblings(edit_id):
                    self._drop_queued_edit(sibling)
                # The edit is aborted: a deferred local apply for it
                # must never land — and a record inserted afterwards for
                # the same edit is refused.
                self.mailbox.abort_pending_local_edit(edit_id)
            for result in results:
                if result.get("queued"):
                    result["queued"] = False
                    result["ok"] = False
                    result["error"] = (
                        "edit aborted: another member could not receive it"
                    )
        all_ok = all(result.get("delivered") for result in results)
        local_errors: List[str] = []
        if all_ok:
            # Every member received the edit: update this node's own
            # copies too, so the editor sees the new text under the
            # message in their own inbox and console.  The guard
            # keeps an overlapping older edit from rewinding a newer
            # one that already landed locally.  A missing local copy
            # (pruned since the send) is not a delivery failure.
            try:
                record = self.inbox.resolve(target_id)
            except ValueError:
                record = None
            leg_ids = []
            if record is not None:
                leg_ids = list(record.get("leg_ids") or [])
            if not leg_ids:
                leg_ids = [target_id]
            try:
                self.inbox.apply_edit(
                    target_id,
                    cleaned,
                    edited_at=float(payload["sent_at"]),
                    newer_than_existing=True,
                )
            except InboxError as exc:
                log.warning("Could not record sent group edit: %s", exc)
                local_errors.append(f"inbox copy not updated: {exc}")
            for leg_id in leg_ids:
                try:
                    self.mailbox.update_sent_text(
                        str(leg_id),
                        cleaned,
                        edited_at=float(payload["sent_at"]),
                    )
                except (MailboxError, OSError) as exc:
                    # A failed save surfaces as OSError (see
                    # Mailbox.update_sent_text): it is a local write
                    # failure like any other, not a crash.
                    log.warning("Could not update sent group edit: %s", exc)
                    local_errors.append(f"sent copy not updated: {exc}")
        return {
            "ok": all_ok and not local_errors,
            "local_errors": local_errors,
            "v": PROTOCOL_VERSION,
            "group": group["id"],
            "name": group["name"],
            "target": target_id,
            "id": edit_id,
            "sent_at": float(payload["sent_at"]),
            "cancelled_queued": cancelled,
            "requeued": requeued,
            "queued": sum(1 for result in results if result.get("queued")),
            "results": results,
        }

    def send_edit(
        self,
        target: Union[str, bytes, Peer],
        message_id: str,
        text: str,
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        queue: bool = True,
    ) -> Dict[str, Any]:
        """Send an edit for a DM this node sent and return the decoded response.

        ``message_id`` names the edited message, ``text`` is the
        replacement body.  Edits are their own signed message kind:
        the payload is signed with this node's Reticulum identity and
        verified by the receiver against the link identity, exactly like
        a reaction — and the receiver applies it only when the editor is
        the message's original sender.

        An unreachable peer queues the edit in the outbox instead of
        raising, unless ``queue`` is disabled: the sweep re-sends the
        same pre-signed bytes when the peer is heard from again, and
        the local copies update on delivery, exactly as the live path
        updates them on confirmation.  An explicit refusal (allow-list,
        block-list) is final and never queues.  A newer edit of the
        same message supersedes a still-queued one for it.  An edit
        of a message whose original send is still queued is refused:
        cancel the queued send first.
        """
        cleaned = normalize_message(text)
        target_id = message_id.strip() if isinstance(message_id, str) else ""
        if not target_id or len(target_id) > 64:
            raise NodeError("edit target must be a message id of 1-64 characters")
        if self.identity is None:
            raise NodeError("node has not been started")
        edit_id = generate_message_id()
        payload = edit_dict(target_id, cleaned, message_id=edit_id)
        canonical = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        signature = self.identity.sign(canonical)
        if signature is None:  # pragma: no cover - identity without private keys
            raise NodeError("could not sign edit")
        payload["sig"] = base64.b64encode(signature).decode("ascii")
        payload_bytes = encode(payload, max_bytes=MAX_REQUEST_BYTES)
        peer: Optional[Peer] = None
        try:
            peer = self.resolve_peer(
                target,
                timeout=discover_timeout
                if discover_timeout is not None
                else min(timeout, 10.0),
            )
            response = self._request(peer, REQUEST_DM_EDIT, payload_bytes, timeout)
        except (PeerRefusedError, NotAMemberError, PeerRejectedError):
            # An explicit refusal (allow-list, block-list, not a member)
            # or a peer rejection is final: queueing it would deliver
            # to a peer that already said no.
            raise
        except NodeError:
            if not queue or not self.started:
                raise
            if any(
                entry.id == target_id
                for entry in self.mailbox.outbox_list()
            ):
                # The original send is still queued: the peer has
                # never seen the message, so queueing the edit behind
                # it would deliver a rewrite of a message that does
                # not exist for them yet.  Refuse instead — cancel
                # the queued send first, then edit the sent copy.
                raise NodeError(
                    "cannot edit a message that has not been sent yet: "
                    "cancel the queued send first"
                )
            dest_hash = (
                peer.destination_hash
                if peer is not None
                else self._target_hash(target)
            )
            if dest_hash is None or self._is_self(dest_hash):
                raise
            # The new leg is queued first, so a full or failed outbox
            # leaves an older queued edit in place.  Once it is in,
            # the older leg is dropped so the sweep never spends a
            # send on text the editor has already replaced.
            try:
                entry = self.mailbox.enqueue(
                    to=dest_hash,
                    text=cleaned,
                    to_name=peer.display_name if peer is not None else "",
                    sent_at=float(payload["sent_at"]),
                    edited_at=float(payload["sent_at"]),
                    edit={
                        "target": target_id,
                        "text": cleaned,
                        "edit_id": edit_id,
                        "sent_at": float(payload["sent_at"]),
                        "payload_b64": base64.b64encode(payload_bytes).decode(
                            "ascii"
                        ),
                    },
                )
            except MailboxError as qexc:
                raise NodeError(f"could not queue edit: {qexc}") from qexc
            self._cancel_queued_edits(target_id, exclude_edit_id=edit_id)
            return {
                "ok": False,
                "queued": True,
                "target": target_id,
                "id": edit_id,
                "queued_id": entry.id,
                "sent_at": float(payload["sent_at"]),
            }
        if response.get("edited") is False:
            # The receiver answered ok without applying the edit — an
            # unknown id, or a stale edit that lost to a newer one — so
            # the local copy must not change either.
            return dict(response, id=edit_id)
        # Update the local sent copy, so the editor sees the new text
        # under the message in their own inbox and console.  A missing
        # local copy (pruned since the send) is not a delivery failure.
        # The guard keeps an overlapping older edit from rewinding a
        # newer one that already landed locally.
        try:
            self.inbox.apply_edit(
                target_id,
                cleaned,
                edited_at=float(payload["sent_at"]),
                newer_than_existing=True,
            )
        except InboxError as exc:
            log.warning("Could not record sent edit: %s", exc)
        # ``tau messages --sent`` reads the mailbox, not the inbox: the
        # sent record needs the new text too, or the editor's own history
        # keeps showing the original.
        try:
            self.mailbox.update_sent_text(
                target_id, cleaned, edited_at=float(payload["sent_at"])
            )
        except MailboxError as exc:
            log.warning("Could not update sent edit: %s", exc)
        # The signed edit time lets the console order this edit and tell
        # whether the inbox copy already holds it (or a newer one).
        return dict(response, id=edit_id, sent_at=float(payload["sent_at"]))

    def _target_hash(self, target: Union[str, bytes, Peer]) -> Optional[bytes]:
        """Best-effort destination hash for a target that failed to resolve."""
        if isinstance(target, Peer):
            return target.destination_hash
        if isinstance(target, bytes):
            return target if len(target) == 16 else None
        if isinstance(target, str):
            try:
                peer = self.registry.resolve(target)
            except PeerError:
                peer = None
            if peer is not None:
                return peer.destination_hash
            value = target.strip()
            if len(value) == 32:
                try:
                    return bytes.fromhex(value)
                except ValueError:
                    return None
        return None

    def ping(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        return self._request(peer, REQUEST_PING, b"{}", timeout)

    def _path_state(self, dest_hash: bytes) -> Tuple[bool, Optional[int]]:
        """Live path state for *dest_hash*: (known, hops).

        Hops come from Reticulum's path table, not the peer registry:
        the registry only records the hop count heard at announce time,
        which goes stale as the mesh shifts.  ``hops`` is ``None`` when
        no path is known — ``hops_to`` returns the ``PATHFINDER_M``
        sentinel (128) for unknown destinations, which is not a hop
        count.  A transport that is not up yet reads as "no path".
        """
        try:
            if not RNS.Transport.has_path(dest_hash):
                return False, None
            hops = RNS.Transport.hops_to(dest_hash)
        except Exception:  # pragma: no cover - transport not up yet
            log.debug("Path lookup failed", exc_info=True)
            return False, None
        if hops >= _PATHFINDER_MAX_HOPS:
            return False, None
        return True, hops

    def trace(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Trace the mesh path to *target* and probe it live.

        Returns the peer, whether Reticulum currently knows a path, the
        hop count from the live path table, and the round-trip of a ping
        probe over that path.  Reticulum exposes no per-leg timing, so
        the probe is one end-to-end round-trip, not a hop-by-hop
        breakdown — the hop count is the path shape, the RTT is the
        proof the whole path works.  A known path whose probe fails
        still reports the path: the peer may be up but not answering
        requests.  The result is a snapshot, not a promise — paths
        change as the mesh shifts.
        """
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        has_path, hops = self._path_state(peer.destination_hash)
        if not has_path:
            # One explicit path request before giving up: the peer may
            # have announced since the registry was last read, and a
            # fresh request can surface a path the table has not got.
            try:
                RNS.Transport.request_path(peer.destination_hash)
            except Exception:  # pragma: no cover - transport not up yet
                log.debug("Path request failed", exc_info=True)
            deadline = time.time() + min(3.0, max(0.0, timeout))
            while time.time() < deadline:
                has_path, hops = self._path_state(peer.destination_hash)
                if has_path:
                    break
                time.sleep(0.1)
        rtt_ms: Optional[float] = None
        probe_error: Optional[str] = None
        if has_path:
            try:
                response = self.ping(peer, timeout=timeout, discover_timeout=0.0)
                rtt = response.get("_rtt")
                if isinstance(rtt, (int, float)):
                    rtt_ms = round(float(rtt) * 1000.0, 1)
            except (NodeError, PeerRefusedError) as exc:
                probe_error = str(exc)
        return {
            "peer": peer.display_name,
            "destination": peer.hexhash,
            "has_path": has_path,
            "hops": hops,
            "rtt_ms": rtt_ms,
            "reachable": rtt_ms is not None,
            "last_seen": peer.last_seen,
            "probe_error": probe_error,
            "note": (
                "Reticulum reports no per-leg timing; rtt_ms is one "
                "end-to-end probe over the whole path."
                if has_path
                else "No path known; the peer may be offline or out of range."
            ),
        }

    def mesh_snapshot(self) -> List[Dict[str, Any]]:
        """One live reachability row per known peer.

        Unlike ``tau peers``, which reads the registry offline, this
        re-checks every peer against Reticulum's current path table,
        so ``hops`` is the path as it stands now and ``reachable``
        means a path is known — not merely that the peer announced
        once.  Rows are sorted by display name; a peer whose path
        vanished keeps its last-seen time so the owner can tell a
        peer that went quiet from one never heard.
        """
        rows = []
        for peer in self.registry.all():
            has_path, hops = self._path_state(peer.destination_hash)
            rows.append(
                {
                    "destination": peer.hexhash,
                    "name": peer.display_name,
                    "hops": hops,
                    "has_path": has_path,
                    "reachable": has_path,
                    "last_seen": peer.last_seen,
                    "verified": peer.is_verified,
                }
            )
        rows.sort(key=lambda row: row["name"].lower())
        return rows

    def request_info(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        return self._request(peer, REQUEST_INFO, b"{}", timeout)

    def request_peers(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        return self._request(peer, REQUEST_PEERS, b"{}", timeout)

    def request_profile(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch a peer's signed public profile over a link.

        The request names the newest version already held, so the peer
        answers with its profile only when it has a newer one.  A
        returned profile is verified before it is trusted: the
        signature must cover the document, the key must derive the
        author's destination hash, and that key must be the one the
        registry holds for this peer — a profile for anyone else is
        refused.  A newer verified profile is stored (and the store
        saved); anything else returns the stored copy's fate — ``None``
        when the peer has nothing newer for us.  Raises
        :class:`NodeError` when the peer cannot be reached or answers
        with a malformed or forged profile.
        """
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        stored = self.profile_store.get(peer.hexhash)
        known_version = stored["version"] if stored is not None else 0
        response = self._request(
            peer,
            REQUEST_PROFILE,
            encode_profile_request(known_version),
            timeout,
        )
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise NodeError("peer gave an invalid profile response")
        profile = response.get("profile")
        if profile is None:
            return None
        try:
            verified = verify_profile(profile)
        except ProfileError as exc:
            raise NodeError(f"peer gave an invalid profile: {exc}") from exc
        if verified["author"] != peer.hexhash:
            raise NodeError("profile author does not match the peer")
        if verified["key"] != peer.public_key.hex():
            raise NodeError("profile key does not match the peer")
        if self.profile_store.store(verified):
            self.profile_store.save()
        return verified

    def request_follows(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch a peer's signed follow list over a link.

        The request names the newest version already held, so the peer
        answers with its follow list only when it has a newer one.  A
        returned list is verified before it is trusted: the signature
        must cover the document, the key must derive the author's
        destination hash, and that key must be the one the registry
        holds for this peer — a list for anyone else is refused.  A
        newer verified list is stored (and the store saved); anything
        else returns the stored copy's fate — ``None`` when the peer
        has nothing newer for us.  Raises :class:`NodeError` when the
        peer cannot be reached or answers with a malformed or forged
        follow list.
        """
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        stored = self.follow_list_store.get(peer.hexhash)
        known_version = stored["version"] if stored is not None else 0
        response = self._request(
            peer,
            REQUEST_FOLLOWS,
            encode_follows_request(known_version),
            timeout,
        )
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise NodeError("peer gave an invalid follow list response")
        follow_list = response.get("follow_list")
        if follow_list is None:
            return None
        try:
            verified = verify_follow_list(follow_list)
        except FollowListError as exc:
            raise NodeError(f"peer gave an invalid follow list: {exc}") from exc
        if verified["author"] != peer.hexhash:
            raise NodeError("follow list author does not match the peer")
        if verified["key"] != peer.public_key.hex():
            raise NodeError("follow list key does not match the peer")
        if self.follow_list_store.store(verified):
            self.follow_list_store.save()
        return verified

    def request_page(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch a peer's signed personal page over a link.

        The request names the newest version already held, so the peer
        answers with its page only when it has a newer one.  A
        returned page is verified before it is trusted: the signature
        must cover the document, the key must derive the author's
        destination hash, and that key must be the one the registry
        holds for this peer — a page for anyone else is refused.  A
        newer verified page is stored (and the store saved); anything
        else returns the stored copy's fate — ``None`` when the peer
        has nothing newer for us.  Raises :class:`NodeError` when the
        peer cannot be reached, refuses the fetch, or answers with a
        malformed or forged page.
        """
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        stored = self.page_store.get(peer.hexhash)
        known_version = stored["version"] if stored is not None else 0
        response = self._request(
            peer,
            REQUEST_PAGE,
            encode_page_request(known_version),
            timeout,
        )
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise NodeError("peer gave an invalid page response")
        page = response.get("page")
        if page is None:
            return None
        try:
            verified = verify_page(page)
        except PageError as exc:
            raise NodeError(f"peer gave an invalid page: {exc}") from exc
        if verified["author"] != peer.hexhash:
            raise NodeError("page author does not match the peer")
        if verified["key"] != peer.public_key.hex():
            raise NodeError("page key does not match the peer")
        if self.page_store.store(verified):
            self.page_store.save()
        # A newer page may link files this node does not hold yet;
        # fetch each missing one.  A file that cannot be fetched
        # leaves the page stored without it — the page is the
        # record, its files are attachments — so a failure is logged
        # and the fetch of the other files continues.
        for entry in verified.get("files", []):
            if load_page_file(
                getattr(self.config, "page_files_dir", None),
                entry["sha256"],
            ) is not None:
                continue
            try:
                self.request_page_file(peer, entry, timeout=timeout)
            except NodeError as exc:
                log.warning(
                    "Could not fetch linked page file %s from %s: %s",
                    entry["name"],
                    peer.display_name,
                    exc,
                )
        return verified

    def request_page_file(
        self,
        target: Union[str, bytes, Peer],
        entry: Dict[str, Any],
        *,
        timeout: float = 15.0,
        discover_timeout: Optional[float] = None,
    ) -> bytes:
        """Fetch one linked page file from a peer, verifying its hash.

        *entry* is one file entry from the peer's signed page
        (name, SHA-256, size).  The returned bytes are checked
        against the entry's hash and size before they are stored, so
        a peer that answers with the wrong bytes cannot plant a file
        under a trusted name.  Raises :class:`NodeError` when the
        peer cannot be reached, refuses the fetch, or answers with
        bytes that do not match the entry.
        """
        try:
            clean = clean_page_file(entry)
        except PageError as exc:
            raise NodeError(f"invalid page file entry: {exc}") from exc
        peer = self.resolve_peer(
            target,
            timeout=discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0),
        )
        response = self._request(
            peer,
            REQUEST_PAGE_FILE,
            encode_page_file_request(clean["sha256"]),
            timeout,
        )
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise NodeError("peer gave an invalid page file response")
        payload = response.get("file")
        if not isinstance(payload, dict):
            raise NodeError("peer gave an invalid page file response")
        if payload.get("sha256") != clean["sha256"]:
            raise NodeError("page file hash does not match the page")
        if payload.get("size") != clean["size"]:
            raise NodeError("page file size does not match the page")
        try:
            data = base64.b64decode(payload.get("data"), validate=True)
        except (TypeError, ValueError, base64.binascii.Error) as exc:
            raise NodeError("peer gave an invalid page file encoding") from exc
        if len(data) != clean["size"] or len(data) > MAX_PAGE_FILE_BYTES:
            raise NodeError("page file bytes do not match the page")
        if hash_page_file(data) != clean["sha256"]:
            raise NodeError("page file bytes do not match the page")
        try:
            store_page_file(
                getattr(self.config, "page_files_dir", None),
                clean["sha256"],
                data,
            )
        except PageError as exc:
            raise NodeError(f"could not store page file: {exc}") from exc
        return data

    def exchange_peers(
        self,
        target: Union[str, bytes, Peer],
        *,
        timeout: float = _EXCHANGE_TIMEOUT,
        discover_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Ask a peer for the peers it knows and merge the new ones.

        Discovery is announce-only without this: a peer whose announce we
        never heard is invisible to us even though our neighbours know it.
        The answer is validated by :meth:`PeerRegistry.merge_exchanged`
        (keys must derive their destination hashes) and only new peers are
        added — a third party's claim never refreshes a known peer's
        liveness.  Returns a summary with ``source``, ``added``,
        ``updated`` and ``skipped``.  Raises :class:`NodeError` when the
        peer cannot be reached or answers with a malformed list.
        """
        response = self.request_peers(
            target, timeout=timeout, discover_timeout=discover_timeout
        )
        entries = response.get("peers") if isinstance(response, dict) else None
        if not isinstance(entries, list):
            raise NodeError("peer gave an invalid peers response")
        own_hash = self.destination.hash if self.destination is not None else None
        # Peers we still owe mail or acks are protected from eviction, so
        # gossip can never push out the record a delivery depends on.  The
        # mailbox lock is held across the read and the merge so a one-shot
        # process cannot queue mail for a peer between the two.
        with self.mailbox.transaction():
            owed = self._owed_hashes()
            summary = self.registry.merge_exchanged(
                entries[:100], now=None, self_hash=own_hash, keep=owed
            )
        if summary["added"] or summary["updated"]:
            self._save_peers(force=True)
        peer = self.resolve_peer(target)
        return {
            "source": peer.hexhash,
            "source_name": peer.display_name,
            **summary,
        }

    def request(
        self,
        target: Union[str, bytes, Peer],
        path: str,
        payload: bytes = b"{}",
        *,
        timeout: float = 20.0,
        discover_timeout: Optional[float] = None,
        deadline: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Send an arbitrary request to a peer and decode the response.

        ``deadline`` (a ``time.monotonic`` value) bounds the whole
        request: discovery gets only the time left before it, and
        the link setup and response wait are clipped the same way
        by ``_request`` — so a slow peer cannot run a bounded
        caller past its budget by stalling any single stage.
        """
        discover = (
            discover_timeout
            if discover_timeout is not None
            else min(timeout, 10.0)
        )
        if deadline is not None:
            discover = min(discover, _remaining(deadline))
        peer = self.resolve_peer(
            target,
            timeout=discover,
        )
        return self._request(peer, path, payload, timeout, deadline=deadline)

    # -- links and requests ------------------------------------------------

    def _destination_for(self, peer: Peer) -> RNS.Destination:
        identity = RNS.Identity(create_keys=False)
        if not load_public_key(identity, peer.public_key):
            raise NodeError(f"invalid public key for peer {peer.hexhash}")
        destination = RNS.Destination(
            identity,
            RNS.Destination.OUT,
            RNS.Destination.SINGLE,
            APP_NAME,
            ASPECT,
        )
        if destination.hash != peer.destination_hash:
            raise NodeError(
                f"peer {peer.hexhash} has an identity for a different destination"
            )
        return destination

    def _wait_for_path(self, dest_hash: bytes, timeout: float) -> None:
        if RNS.Transport.has_path(dest_hash):
            return
        RNS.Transport.request_path(dest_hash)
        # Monotonic, like wait_for_peer: a backward wall-clock step
        # must not stretch the wait past the caller's budget.
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if RNS.Transport.has_path(dest_hash):
                return
            time.sleep(0.1)
        raise NodeError(f"no path to {dest_hash.hex()} after {timeout:.1f}s")

    def _configure_link(self, link: RNS.Link) -> None:
        """Accept plain Resources on *link* only as file transfers.

        Request and response payloads travel as Reticulum request
        resources and never reach this callback — RNS dispatches
        them on the advertisement's request/response flags before
        consulting the app callback (verified against RNS 1.5.7:
        ``Link.request`` sets a request id, so ``is_request`` is
        true for over-MDU protocol requests).  It only ever sees an
        advertisement for a standalone Resource, which in tau means
        a file transfer.  An advertisement is accepted only when a
        signed ``/tau/file`` offer for (nearly) that many bytes is
        pending — the advertised size includes the transfer-id
        metadata, see ``_FILE_METADATA_OVERHEAD`` — and anything
        else is refused before a single part is requested, so a
        stranger cannot make this node buffer arbitrary data.
        """
        try:
            link.set_resource_strategy(RNS.Link.ACCEPT_APP)
            # Bind each callback to its link: an offer only matches a
            # Resource arriving from the same authenticated sender.
            link.set_resource_callback(
                lambda advertisement: self._on_resource_advertised(
                    advertisement, link
                )
            )
            link.set_resource_concluded_callback(
                lambda resource: self._on_resource_concluded(resource, link)
            )
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not configure link resources", exc_info=True)

    def _is_pending_media_fetch(
        self, sender_hash: str, offer: Dict[str, Any]
    ) -> bool:
        """True when *offer* answers a media fetch this node asked for.

        The offer must name the exact digest this node requested from
        this exact author, and its size must fit the Tan image cap —
        so a stranger cannot smuggle an arbitrary file through the
        media path by reusing a digest this node once wanted.
        """
        digest = str(offer.get("sha256") or "").lower()
        size = offer.get("size")
        if not isinstance(size, int) or size < 1 or size > MAX_IMAGE_BYTES:
            return False
        with self._media_fetches_lock:
            self._prune_media_fetches_locked()
            return (sender_hash, digest) in self._pending_media_fetches

    def _prune_file_offers(self) -> None:
        now = time.time()
        with self._file_offers_lock:
            expired = [
                transfer_id
                for transfer_id, offer in self._pending_file_offers.items()
                if offer["expires_at"] <= now
            ]
            for transfer_id in expired:
                del self._pending_file_offers[transfer_id]

    def _link_sender_hash(self, link: Any) -> Optional[str]:
        """Destination hash (hex) of the identity authenticated on *link*."""
        try:
            identity = link.get_remote_identity()
        except Exception:  # pragma: no cover - defensive
            return None
        if identity is None:
            return None
        return RNS.Destination.hash(identity, APP_NAME, ASPECT).hex()

    def _on_resource_advertised(self, advertisement: Any, link: Any = None) -> bool:
        """Accept a Resource only for a pending, matching file offer.

        The advertised data size is the offered file size plus the
        transfer-id metadata prepended to the Resource (see
        ``_FILE_METADATA_OVERHEAD``), so the match allows that much
        slack; the exact size and the SHA-256 are re-checked once
        the bytes are assembled.  Only offers made by the sender
        authenticated on *link* are considered.
        """
        sender = self._link_sender_hash(link)
        if sender is None:
            return False
        try:
            size = advertisement.get_data_size()
        except Exception:  # pragma: no cover - defensive
            log.debug("Resource advertisement without a size", exc_info=True)
            return False
        if (
            not isinstance(size, int)
            or size < 1
            or size > MAX_FILE_BYTES + _FILE_METADATA_OVERHEAD
        ):
            return False
        self._prune_file_offers()
        with self._file_offers_lock:
            return any(
                offer["from"] == sender
                and offer["size"] <= size <= offer["size"] + _FILE_METADATA_OVERHEAD
                for offer in self._pending_file_offers.values()
            )

    def _on_resource_concluded(self, resource: Any, link: Any = None) -> None:
        """Handle a fully transferred Resource: verify, save, record.

        The Resource's metadata is the transfer id from the signed
        offer; the bytes are checked against the offer's SHA-256
        before anything is written to disk, and a transfer nobody
        offered (or whose hash mismatches) is dropped silently.  The
        offer must have been made by the sender on *link*.
        """
        try:
            transfer_id = resource.metadata
            if isinstance(transfer_id, bytes):
                transfer_id = transfer_id.decode("utf-8", "ignore")
            if not isinstance(transfer_id, str):
                return
            sender = self._link_sender_hash(link)
            with self._file_offers_lock:
                offer = self._pending_file_offers.get(transfer_id)
                if offer is None or offer["from"] != sender:
                    offer = None
                else:
                    del self._pending_file_offers[transfer_id]
            if offer is None:
                log.info("Ignoring Resource for unknown transfer %r", transfer_id)
                return
            if getattr(resource, "status", None) != RNS.Resource.COMPLETE:
                log.info("File transfer %s did not complete", transfer_id[:8])
                return
            data = _read_resource_data(resource)
            if data is None:
                log.warning(
                    "File transfer %s has unreadable data", transfer_id[:8]
                )
                return
            if len(data) != offer["size"]:
                log.warning(
                    "File transfer %s size mismatch: got %d, offered %d",
                    transfer_id[:8],
                    len(data),
                    offer["size"],
                )
                return
            digest = hashlib.sha256(data).hexdigest()
            if digest != offer["sha256"]:
                log.warning(
                    "File transfer %s hash mismatch: discarding",
                    transfer_id[:8],
                )
                return
            if self._is_pending_media_fetch(offer["from"], offer):
                # Media fetch bytes go straight to the media store: they are
                # not inbox files, and a failed inbox write must not block them.
                self._complete_media_fetch(offer, data)
                return
            if offer.get("group") is not None:
                # The offer was accepted while the group was open; the
                # creator may have switched it to announcements-only
                # while the bytes were still in flight.  Re-check the
                # setting now, before the file is recorded — otherwise
                # a member's file lands after the restriction.  An
                # unknown group cannot be checked, so it is accepted,
                # exactly as at offer time.  Media fetches already
                # returned above: they answer an explicit request, not
                # a group post.
                try:
                    named_group = self.groups.find(offer["group"])
                except (ValueError, OSError):
                    named_group = None
                if (
                    named_group is not None
                    and named_group.get("announcements_only")
                    and offer["from"].lower()
                    != (named_group.get("creator") or "").lower()
                ):
                    log.info(
                        "File transfer %s refused: group %s is "
                        "announcements-only and the sender is not its creator",
                        transfer_id[:8],
                        named_group["id"][:8],
                    )
                    return
            peer = self.registry.get(offer["from"])
            if peer is not None:
                offer["from_name"] = peer.display_name
            record = self._save_received_file(offer, data)
            if record is None:
                return
            self._record_received(record)
            if self.on_file is not None:
                try:
                    self.on_file(record)
                except Exception:  # pragma: no cover - user callback
                    log.warning("on_file callback failed", exc_info=True)
        except Exception:  # pragma: no cover - defensive
            log.warning("Could not handle concluded Resource", exc_info=True)

    def _complete_media_fetch(self, offer: Dict[str, Any], data: bytes) -> None:
        """File the verified bytes of a transfer that answers a media fetch.

        Stores them in the media store under their digest and wakes the
        ``fetch_tan_media`` waiters with the store path (or the error).
        The caller has already matched the offer to a pending fetch.
        """
        digest = str(offer.get("sha256") or "").lower()
        key = (str(offer.get("from")), digest)
        with self._media_fetches_lock:
            pending = self._pending_media_fetches.get(key)
        if pending is None:
            return
        try:
            stored = store_media(self.config.data_dir, digest, data)
        except (OSError, TanError) as exc:
            with self._media_fetches_lock:
                pending["error"] = f"could not store fetched image: {exc}"
                pending["event"].set()
            return
        with self._media_fetches_lock:
            pending["path"] = stored
            pending["size"] = len(data)
            pending["event"].set()

    def _save_received_file(
        self, offer: Dict[str, Any], data: bytes
    ) -> Optional[Dict[str, Any]]:
        """Write *data* under ``files/<sender>/<name>`` and describe it.

        Never overwrites: a name that already exists gets a numeric
        suffix before the extension.  Returns the inbox record, or
        ``None`` when the write fails.
        """
        sender_dir = self.config.files_dir / offer["from"]
        try:
            sender_dir.mkdir(parents=True, exist_ok=True)
            if self.config.files_dir.is_symlink() or sender_dir.is_symlink():
                raise OSError("files directory must not be a symlink")
            target = _create_unique_file(sender_dir, offer["name"], data)
        except OSError as exc:
            log.warning("Could not save received file %s: %s", offer["name"], exc)
            return None
        log.info(
            "Received file %s (%d bytes) from %s",
            offer["name"],
            len(data),
            offer["from"][:8],
        )
        record: Dict[str, Any] = {
            "kind": "file",
            "from": offer.get("from_name") or offer["from"][:8],
            "destination": offer["from"],
            "name": target.name,
            "size": len(data),
            "sha256": offer["sha256"],
            "path": str(target),
            "sent_at": offer.get("sent_at") or 0.0,
            "received_at": time.time(),
            "id": offer["id"],
        }
        if isinstance(offer.get("forwarded_from"), dict):
            # The offer carried the file's original sender: keep the
            # attribution on the record so it renders wherever the
            # file does — and so a re-forward passes it on unchanged.
            record["forwarded_from"] = offer["forwarded_from"]
        if offer.get("voice") is True:
            # The offer marked the file as a voice note: keep the
            # marker on the record so it renders as an audio player
            # — and so a re-forward passes it on unchanged.
            record["voice"] = True
        return record

    def _on_incoming_link(self, link: RNS.Link) -> None:
        self._configure_link(link)
        with self._links_lock:
            self._active_links.add(link)
        link.set_link_closed_callback(self._on_link_closed)
        log.debug("Incoming link from %s", link)

    def _on_link_closed(self, link: RNS.Link) -> None:
        with self._links_lock:
            self._active_links.discard(link)

    def _open_link(
        self, peer: Peer, timeout: float, *, deadline: Optional[float] = None
    ) -> RNS.Link:
        # Each stage gets only the time left before the deadline, not
        # the full timeout again: path discovery first, then link
        # establishment, and the request itself after that.
        self._wait_for_path(peer.destination_hash, _budget(timeout, deadline))
        if _past(deadline):
            raise NodeError(
                f"deadline passed before a link to {peer.hexhash} was ready"
            )
        destination = self._destination_for(peer)

        established = threading.Event()
        state: Dict[str, Any] = {}

        def on_established(link: RNS.Link) -> None:
            self._configure_link(link)
            try:
                link.identify(self.identity)
            except Exception:  # pragma: no cover - defensive
                log.debug("Could not identify on link", exc_info=True)
            state["link"] = link
            established.set()

        def on_closed(link: RNS.Link) -> None:
            self._on_link_closed(link)
            state.setdefault("closed", True)
            established.set()

        link = RNS.Link(
            destination,
            established_callback=on_established,
            closed_callback=on_closed,
        )
        with self._links_lock:
            self._active_links.add(link)

        if not established.wait(_budget(timeout, deadline)):
            try:
                link.teardown()
            except Exception:  # pragma: no cover - defensive
                pass
            raise NodeError(f"link to {peer.hexhash} timed out after {timeout:.1f}s")
        if "link" not in state:
            raise NodeError(f"link to {peer.hexhash} closed before it was ready")
        return state["link"]

    def _request(
        self,
        peer: Peer,
        path: str,
        payload: bytes,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> Dict[str, Any]:
        timeout = _budget(timeout, deadline)
        link = self._open_link(peer, timeout, deadline=deadline)
        try:
            return self._request_on_link(
                link, path, payload, timeout, deadline=deadline
            )
        finally:
            try:
                link.teardown()
            except Exception:  # pragma: no cover - defensive
                pass

    def _request_on_link(
        self,
        link: RNS.Link,
        path: str,
        payload: bytes,
        timeout: float,
        *,
        deadline: Optional[float] = None,
    ) -> Dict[str, Any]:
        concluded = threading.Event()
        state: Dict[str, Any] = {}

        def on_response(receipt: RNS.RequestReceipt) -> None:
            state["response"] = receipt.get_response()
            state["rtt"] = receipt.get_response_time()
            concluded.set()

        def on_failed(receipt: RNS.RequestReceipt) -> None:
            state["error"] = "request failed or timed out"
            state["status"] = receipt.get_status()
            concluded.set()

        # Do not send a request the deadline no longer leaves time to
        # answer: re-check here, after the link stages consumed time.
        if _past(deadline):
            raise NodeError(f"deadline passed before sending {path}")
        timeout = _budget(timeout, deadline)
        receipt = link.request(
            path,
            payload,
            response_callback=on_response,
            failed_callback=on_failed,
            timeout=timeout,
            max_response_size=_RESPONSE_WIRE_LIMIT,
        )
        if receipt is False:
            raise NodeError("could not send request; link is not ready")

        # The response grace is capped by the caller's deadline, if any.
        wait_for = _budget(timeout + 5.0, deadline)
        if not concluded.wait(wait_for):
            raise NodeError(f"no response to {path} within {wait_for:.1f}s")
        if "error" in state:
            raise NodeError(f"{state['error']} (status={state.get('status')})")

        response = state.get("response")
        if response is None:
            raise NodeError("peer returned an empty response")
        try:
            decoded = decode(response)
        except ProtocolError as exc:
            raise NodeError(f"peer returned an invalid response: {exc}") from exc
        if decoded.get("ok") is not True:
            error = decoded.get("error") or {}
            message = error.get("message", "unknown error")
            if error.get("code") == "announcements_only":
                raise AnnouncementsOnlyError(
                    f"peer rejected the request: {message}"
                )
            if error.get("code") == "not_allowed":
                raise NotAllowedError(f"peer rejected the request: {message}")
            if error.get("code") == "unavailable":
                # The block-list drops silently with this generic code;
                # it is still the peer's explicit refusal, not transport.
                raise PeerRefusedError(f"peer rejected the request: {message}")
            if error.get("code") == "not_a_member":
                raise NotAMemberError(f"peer rejected the request: {message}")
            raise PeerRejectedError(
                f"peer rejected the request: {message}",
                code=error.get("code") if isinstance(error.get("code"), str) else None,
            )
        if isinstance(state.get("rtt"), (int, float)):
            decoded.setdefault("_rtt", round(float(state["rtt"]), 6))
        return decoded
