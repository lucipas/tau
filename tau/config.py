"""Configuration and Reticulum interface file generation."""

from __future__ import annotations

import logging
import math
import os
import re
import socket
import stat
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterator, List, NamedTuple, Optional, Tuple

from .protocol import APP_NAME, DEFAULT_TCP_PORT, sanitize_name
from .util import atomic_write_text, ensure_dir, read_json

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

APP_DIR_NAME = APP_NAME
NODE_FILE_NAME = "node.json"
IDENTITY_FILE_NAME = "identity"
PEERS_FILE_NAME = "peers.json"
MAILBOX_FILE_NAME = "mailbox.json"
INBOX_FILE_NAME = "inbox.json"
GROUPS_FILE_NAME = "groups.json"
BROADCASTS_FILE_NAME = "broadcasts.json"
MESSAGES_FILE_NAME = "messages.json"
SOCIAL_DB_FILE_NAME = "tan.sqlite3"
CHANNELS_DB_FILE_NAME = "channels.sqlite3"
TAN_RULES_FILE_NAME = "tan-rules.json"
ALLOWLIST_FILE_NAME = "allowlist.json"
FILES_DIR_NAME = "files"
BLOCKLIST_FILE_NAME = "blocklist.json"
DEVICES_FILE_NAME = "devices.json"
IGNORED_GROUPS_FILE_NAME = "ignored-groups.json"
ARCHIVED_FILE_NAME = "archived.json"
DISAPPEARING_FILE_NAME = "disappearing.json"
DRAFTS_FILE_NAME = "drafts.json"
MUTED_FILE_NAME = "muted.json"
PINNED_FILE_NAME = "pinned.json"
SAVED_MESSAGES_FILE_NAME = "saved_messages.json"
QUIET_HOURS_FILE_NAME = "quiet_hours.json"
AWAY_FILE_NAME = "away.json"
DM_REQUESTS_FILE_NAME = "dm-requests.json"
INVITES_FILE_NAME = "invites.json"
JOIN_REQUESTS_FILE_NAME = "join-requests.json"
SCHEDULED_POSTS_FILE_NAME = "scheduled-posts.json"
POLL_CLOSES_FILE_NAME = "poll-closes.json"
GROUP_POLL_CLOSES_FILE_NAME = "group-poll-closes.json"
DM_POLL_CLOSES_FILE_NAME = "dm-poll-closes.json"
CHANNEL_POLL_CLOSES_FILE_NAME = "channel-poll-closes.json"
SCHEDULED_CHANNEL_MESSAGES_FILE_NAME = "scheduled-channel-messages.json"
SCHEDULED_FILES_FILE_NAME = "scheduled-files.json"
AUTO_BACKUPS_FILE_NAME = "auto-backups.json"
REMINDERS_FILE_NAME = "reminders.json"
SCHEDULED_FILES_DIR_NAME = "scheduled-files"
PROFILE_FILE_NAME = "profile.json"
PROFILES_FILE_NAME = "profiles.json"
BEACONS_FILE_NAME = "beacons.json"
FOLLOW_LIST_FILE_NAME = "follow-list.json"
FOLLOW_LISTS_FILE_NAME = "follow-lists.json"
PAGE_FILE_NAME = "page.json"
PAGES_FILE_NAME = "pages.json"
PAGE_ALLOWLIST_FILE_NAME = "page-allowed.json"
PAGE_FILES_DIR_NAME = "page-files"
NODE_LOCK_FILE_NAME = "node.lock"
RNS_DIR_NAME = "reticulum"
RNS_CONFIG_FILE_NAME = "config"


def default_data_dir() -> Path:
    override = os.environ.get("TAU_HOME")
    if override:
        return Path(override).expanduser()
    return Path.home() / f".{APP_DIR_NAME}"


def default_node_name() -> str:
    hostname = socket.gethostname().split(".")[0]
    return sanitize_name(hostname, fallback="tau-node")


@dataclass(frozen=True)
class TauConfig:
    data_dir: Path
    rns_config_dir: Path
    identity_path: Path
    peers_path: Path
    mailbox_path: Path
    inbox_path: Path
    groups_path: Path
    broadcasts_path: Path
    node_file: Path
    social_db_path: Path
    channels_db_path: Path
    tan_rules_path: Path
    allowlist_path: Path
    blocklist_path: Path
    devices_path: Path
    ignored_groups_path: Path
    archived_path: Path
    disappearing_path: Path
    drafts_path: Path
    muted_path: Path
    pinned_path: Path
    saved_messages_path: Path
    quiet_hours_path: Path
    away_path: Path
    dm_requests_path: Path
    invites_path: Path
    join_requests_path: Path
    scheduled_posts_path: Path
    poll_closes_path: Path
    group_poll_closes_path: Path
    dm_poll_closes_path: Path
    channel_poll_closes_path: Path
    scheduled_channel_messages_path: Path
    scheduled_files_path: Path
    scheduled_files_dir: Path
    reminders_path: Path
    profile_path: Path
    profiles_path: Path
    beacons_path: Path
    follow_list_path: Path
    follow_lists_path: Path
    page_path: Path
    pages_path: Path
    page_allowlist_path: Path
    page_files_dir: Path
    name: str
    rns_loglevel: int = 2
    announce_interval: float = 300.0
    # True when `tau serve` was started without --announce-interval:
    # the announce loop then follows the saved setting live, so a
    # change made on the CLI or in the console takes effect at the
    # next cycle without a restart. An explicit flag pins the value
    # for the run instead.
    announce_interval_live: bool = False

    @classmethod
    def resolve(
        cls,
        data_dir: Optional[Path] = None,
        rns_config_dir: Optional[Path] = None,
        name: Optional[str] = None,
        rns_loglevel: int = 2,
        announce_interval: float = 300.0,
        announce_interval_live: bool = False,
    ) -> "TauConfig":
        base = (
            Path(data_dir).expanduser() if data_dir is not None else default_data_dir()
        )
        rns_dir = (
            Path(rns_config_dir).expanduser()
            if rns_config_dir is not None
            else base / RNS_DIR_NAME
        )
        node_name = sanitize_name(
            name if name is not None else load_node_name(base) or default_node_name()
        )
        return cls(
            data_dir=base,
            rns_config_dir=rns_dir,
            identity_path=base / IDENTITY_FILE_NAME,
            peers_path=base / PEERS_FILE_NAME,
            mailbox_path=base / MAILBOX_FILE_NAME,
            inbox_path=base / INBOX_FILE_NAME,
            groups_path=base / GROUPS_FILE_NAME,
            broadcasts_path=base / BROADCASTS_FILE_NAME,
            node_file=base / NODE_FILE_NAME,
            social_db_path=base / SOCIAL_DB_FILE_NAME,
            channels_db_path=base / CHANNELS_DB_FILE_NAME,
            tan_rules_path=base / TAN_RULES_FILE_NAME,
            allowlist_path=base / ALLOWLIST_FILE_NAME,
            blocklist_path=base / BLOCKLIST_FILE_NAME,
            devices_path=base / DEVICES_FILE_NAME,
            ignored_groups_path=base / IGNORED_GROUPS_FILE_NAME,
            archived_path=base / ARCHIVED_FILE_NAME,
            disappearing_path=base / DISAPPEARING_FILE_NAME,
            drafts_path=base / DRAFTS_FILE_NAME,
            muted_path=base / MUTED_FILE_NAME,
            pinned_path=base / PINNED_FILE_NAME,
            saved_messages_path=base / SAVED_MESSAGES_FILE_NAME,
            quiet_hours_path=base / QUIET_HOURS_FILE_NAME,
            away_path=base / AWAY_FILE_NAME,
            dm_requests_path=base / DM_REQUESTS_FILE_NAME,
            invites_path=base / INVITES_FILE_NAME,
            join_requests_path=base / JOIN_REQUESTS_FILE_NAME,
            scheduled_posts_path=base / SCHEDULED_POSTS_FILE_NAME,
            poll_closes_path=base / POLL_CLOSES_FILE_NAME,
            group_poll_closes_path=base / GROUP_POLL_CLOSES_FILE_NAME,
            dm_poll_closes_path=base / DM_POLL_CLOSES_FILE_NAME,
            channel_poll_closes_path=base / CHANNEL_POLL_CLOSES_FILE_NAME,
            scheduled_channel_messages_path=base
            / SCHEDULED_CHANNEL_MESSAGES_FILE_NAME,
            scheduled_files_path=base / SCHEDULED_FILES_FILE_NAME,
            scheduled_files_dir=base / SCHEDULED_FILES_DIR_NAME,
            reminders_path=base / REMINDERS_FILE_NAME,
            profile_path=base / PROFILE_FILE_NAME,
            profiles_path=base / PROFILES_FILE_NAME,
            beacons_path=base / BEACONS_FILE_NAME,
            follow_list_path=base / FOLLOW_LIST_FILE_NAME,
            follow_lists_path=base / FOLLOW_LISTS_FILE_NAME,
            page_path=base / PAGE_FILE_NAME,
            pages_path=base / PAGES_FILE_NAME,
            page_allowlist_path=base / PAGE_ALLOWLIST_FILE_NAME,
            page_files_dir=base / PAGE_FILES_DIR_NAME,
            name=node_name,
            rns_loglevel=rns_loglevel,
            announce_interval=announce_interval,
            announce_interval_live=announce_interval_live,
        )

    @property
    def rns_config_file(self) -> Path:
        return self.rns_config_dir / RNS_CONFIG_FILE_NAME

    @property
    def files_dir(self) -> Path:
        """Directory received files land in, grouped by sender hash."""
        return self.data_dir / FILES_DIR_NAME

    @property
    def instance_lock_path(self) -> Path:
        return self.data_dir / NODE_LOCK_FILE_NAME

    def prepare(self) -> "TauConfig":
        ensure_dir(self.data_dir)
        ensure_dir(self.rns_config_dir)
        return self


def load_node_name(data_dir: Path) -> Optional[str]:
    raw = read_json(Path(data_dir) / NODE_FILE_NAME)
    if isinstance(raw, dict):
        name = raw.get("name")
        if isinstance(name, str) and name.strip():
            return name
    return None


@contextmanager
def _node_file_lock(path: Path) -> Iterator[None]:
    """Serialize read-modify-write updates of ``node.json`` across processes."""
    if fcntl is None:  # pragma: no cover - non-POSIX
        yield
        return
    lock_path = path.with_name(f".{path.name}.lock")
    with open(lock_path, "a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def send_read_receipts_enabled(data_dir: Path) -> bool:
    """True unless this node opted out of sending read receipts.

    A node that never sends receipts simply never does; senders treat
    the absence of a receipt as unknown, not unread-forever.  Only an
    explicit ``false`` in ``node.json`` disables sending — any other
    value (including a corrupt one) keeps the default on.
    """
    return load_node_settings(data_dir).get("send_read_receipts", True) is not False


def tan_sync_depth(data_dir: Path) -> int:
    """How many hops of the follow graph Tan sync reaches (see #467).

    1 = followed authors only, 2 = plus the authors they follow.
    Default 2; any other value (including a corrupt one) falls back
    to the default, so a hand-edited node.json cannot wedge sync.
    """
    from .tangents.tan import (
        TAN_SYNC_DEPTH_DEFAULT,
        TAN_SYNC_DEPTH_MAX,
        TAN_SYNC_DEPTH_MIN,
    )

    value = load_node_settings(data_dir).get(
        "tan_sync_depth", TAN_SYNC_DEPTH_DEFAULT
    )
    if isinstance(value, bool) or not isinstance(value, int):
        return TAN_SYNC_DEPTH_DEFAULT
    if value < TAN_SYNC_DEPTH_MIN or value > TAN_SYNC_DEPTH_MAX:
        return TAN_SYNC_DEPTH_DEFAULT
    return value


ANNOUNCE_INTERVAL_DEFAULT = 300.0
# Largest accepted announce interval (one year). Kept far below
# threading.TIMEOUT_MAX so a stored value can never overflow a wait.
ANNOUNCE_INTERVAL_MAX = 365.0 * 24 * 3600

# Automatic backups (see tau.auto_backup): 0 disables them, so a node
# only backs itself up once its owner opts in. Same one-year cap as
# the announce interval, for the same wait-overflow reason.
BACKUP_INTERVAL_DEFAULT = 0.0
BACKUP_INTERVAL_MAX = 365.0 * 24 * 3600
# How many automatic backups to keep when the setting is absent or
# invalid, and the largest keep a stored value may ask for.
BACKUP_KEEP_DEFAULT = 7
BACKUP_KEEP_MAX = 1000
# Directory automatic backups land in when no backup-dir is set: next
# to the data directory, never inside it (create_backup refuses a
# target inside the data directory).
BACKUP_DIR_NAME = "tau-backups"


def announce_interval(data_dir: Path) -> float:
    """How often `tau serve` re-announces, in seconds (see #619).

    0 disables automatic announces. Default 300; any other value
    (including a corrupt, non-finite, oversized, or out-of-range one)
    falls back to the default, so a hand-edited node.json cannot wedge
    the announce loop.
    """
    value = load_node_settings(data_dir).get(
        "announce_interval", ANNOUNCE_INTERVAL_DEFAULT
    )
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return ANNOUNCE_INTERVAL_DEFAULT
    try:
        seconds = float(value)
    except OverflowError:
        return ANNOUNCE_INTERVAL_DEFAULT
    if (
        not math.isfinite(seconds)
        or seconds < 0
        or seconds > ANNOUNCE_INTERVAL_MAX
    ):
        return ANNOUNCE_INTERVAL_DEFAULT
    return seconds


def backup_interval(data_dir: Path) -> float:
    """How often a serving node backs itself up, in seconds (see #750).

    0 disables automatic backups (the default: a node only backs
    itself up once its owner opts in). Any other value (including a
    corrupt, non-finite, oversized, or out-of-range one) falls back
    to the default, so a hand-edited node.json cannot wedge the
    backup loop.
    """
    value = load_node_settings(data_dir).get(
        "backup_interval", BACKUP_INTERVAL_DEFAULT
    )
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return BACKUP_INTERVAL_DEFAULT
    try:
        seconds = float(value)
    except OverflowError:
        return BACKUP_INTERVAL_DEFAULT
    if (
        not math.isfinite(seconds)
        or seconds < 0
        or seconds > BACKUP_INTERVAL_MAX
    ):
        return BACKUP_INTERVAL_DEFAULT
    return seconds


def backup_dir(data_dir: Path) -> Path:
    """Where automatic backups land (see #750).

    The ``backup_dir`` setting when it names a usable absolute path
    outside the data directory; otherwise the default — a
    ``tau-backups`` directory next to the data directory. A relative
    setting resolves against the data directory's parent, and a
    setting pointing inside the data directory is ignored (a backup
    target there would be refused anyway), so a hand-edited node.json
    cannot aim automatic backups at the directory being backed up.
    """
    base = Path(data_dir)
    default = base.parent / BACKUP_DIR_NAME
    value = load_node_settings(data_dir).get("backup_dir")
    if not isinstance(value, str) or not value.strip():
        return default
    path = Path(value.strip()).expanduser()
    if not path.is_absolute():
        path = base.parent / path
    try:
        resolved = path.resolve()
        if resolved == base.resolve() or _is_within_path(resolved, base):
            return default
    except OSError:
        return default
    return resolved


def _is_within_path(path: Path, directory: Path) -> bool:
    try:
        path.relative_to(directory.resolve())
    except (OSError, ValueError):
        return False
    return True


def backup_keep(data_dir: Path) -> int:
    """How many automatic backups to retain (see #750).

    0 keeps all; the default is 7. A corrupt, non-integer, negative,
    or oversized stored value falls back to the default, so a
    hand-edited node.json cannot prune everything or nothing by
    accident.
    """
    value = load_node_settings(data_dir).get("backup_keep", BACKUP_KEEP_DEFAULT)
    if isinstance(value, bool) or not isinstance(value, int):
        return BACKUP_KEEP_DEFAULT
    if value < 0 or value > BACKUP_KEEP_MAX:
        return BACKUP_KEEP_DEFAULT
    return value


def backup_passphrase_file(data_dir: Path) -> Optional[Path]:
    """Passphrase file automatic backups are encrypted with (see #750).

    None when unset: automatic backups are then plaintext, like a
    manual backup with no passphrase flags. A non-string or empty
    stored value also means None, so a hand-edited node.json cannot
    point the worker at a nonsense path. A relative stored value
    resolves against the data directory's parent, so it means the
    same file no matter which directory the serving node started in.
    """
    value = load_node_settings(data_dir).get("backup_passphrase_file")
    if not isinstance(value, str) or not value.strip():
        return None
    path = Path(value.strip()).expanduser()
    if not path.is_absolute():
        path = Path(data_dir).parent / path
    return path


def write_node_metadata(data_dir: Path, name: str) -> Path:
    from .util import atomic_write_json

    path = ensure_dir(Path(data_dir)) / NODE_FILE_NAME
    with _node_file_lock(path):
        # Preserve settings written since init (e.g. the file-acceptance
        # policy and the read-receipt opt-out): re-running `tau init`
        # must not silently reset them.
        raw = read_json(path, default=None)
        metadata = dict(raw) if isinstance(raw, dict) else {}
        metadata.update({"name": sanitize_name(name), "protocol": APP_NAME})
        atomic_write_json(
            path,
            metadata,
            mode=0o600,
        )
    return path


def load_node_settings(data_dir: Path) -> Dict[str, object]:
    """Read this node's own settings out of ``node.json``.

    Only keys the code knows how to interpret are returned, so a
    hand-edited file cannot smuggle an unknown setting into a lookup.
    """
    raw = read_json(Path(data_dir) / NODE_FILE_NAME, default=None)
    if not isinstance(raw, dict):
        return {}
    return {
        key: raw[key]
        for key in (
            "accept_files",
            "send_read_receipts",
            "tan_sync_depth",
            "announce_interval",
            "backup_interval",
            "backup_dir",
            "backup_keep",
            "backup_passphrase_file",
        )
        if key in raw
    }


def accept_files_enabled(data_dir: Path) -> bool:
    """True only when this node opted in to receiving files.

    Off by default: an unsolicited file is never written to disk
    unless the owner turned acceptance on, or the sender is on the
    DM allow-list (see :meth:`TauNode._handle_file`).  Only an
    explicit ``true`` in ``node.json`` enables it — any other value
    (including a corrupt one) keeps the default off.
    """
    return load_node_settings(data_dir).get("accept_files", False) is True


def set_node_setting(data_dir: Path, key: str, value: object) -> Dict[str, object]:
    """Persist one node setting in ``node.json``, keeping the others."""
    from .util import atomic_write_json

    path = ensure_dir(Path(data_dir)) / NODE_FILE_NAME
    with _node_file_lock(path):
        raw = read_json(path, default=None)
        settings = dict(raw) if isinstance(raw, dict) else {}
        settings[key] = value
        atomic_write_json(path, settings, mode=0o600)
    return settings


def parse_host_port(value: str, *, default_host: str = "127.0.0.1") -> Tuple[str, int]:
    """Parse ``host:port``, ``[v6]:port`` or a bare port."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("interface address must not be empty")
    text = value.strip()

    if text.startswith("["):
        host, _, remainder = text.partition("]")
        host = host[1:]
        if not remainder.startswith(":"):
            raise ValueError("expected [address]:port")
        port_text = remainder[1:]
    elif text.isdigit():
        host, port_text = default_host, text
    else:
        host, separator, port_text = text.rpartition(":")
        if not separator:
            raise ValueError("expected host:port")
        if not host:
            host = default_host

    try:
        port = int(port_text)
    except ValueError as exc:
        raise ValueError(f"invalid port: {port_text!r}") from exc
    if not 1 <= port <= 65535:
        raise ValueError(f"port out of range: {port}")
    if not host:
        raise ValueError("host must not be empty")
    return host, port


# Reticulum 1.6.1 stamp policy (issue #642). RNS 1.6.1 enables
# proof-of-work stamps for destination announces by default (target value
# 25.0). Generating one stamp hashes a 768 KiB workblock per attempt, so a
# single stamp costs minutes of CPU on ordinary hardware — and a fresh
# node's first announce is withheld until its stamp is ready, which breaks
# discovery and sends. Tau links are private direct links between tau
# nodes, not a public mesh, so tau opts out of proof-of-work: stamps are
# still emitted (the wire format is unchanged), but at zero cost, and tau
# nodes require zero cost from peers. Revisit if Reticulum ever enforces
# stamps network-wide.
RNS_STAMPS_POLICY = {
    "destination_value": "0",
    "destination_cost": "0",
    "pr_value": "0",
    "pr_cost": "0",
    "lr_cost": "0",
}


def render_rns_config(
    *,
    tcp_listen: Optional[str] = None,
    tcp_connect: Optional[str] = None,
    auto_interface: bool = True,
    loglevel: int = 2,
) -> str:
    """Render a standalone Reticulum configuration file.

    ``share_instance`` is disabled so every tau node is fully independent.
    This keeps two nodes on one host (and in tests) deterministic, at the cost
    of not sharing a local Reticulum instance between processes.
    """
    lines = [
        "# Reticulum configuration generated by tau.",
        "# Edit freely, or regenerate with `tau init --init`.",
        "",
        "[reticulum]",
        "  enable_transport = No",
        "  share_instance = No",
        "  panic_on_interface_error = No",
        "",
        "[logging]",
        f"  loglevel = {int(loglevel)}",
        "",
        "[stamps]",
        "  # Zero-cost stamps (issue #642): Reticulum 1.6.1 generates",
        "  # proof-of-work destination stamps by default, which stalls a",
        "  # fresh node's first announce for minutes. Tau links are",
        "  # private direct links, so no proof-of-work is required.",
        "  destination_value = 0",
        "  destination_cost = 0",
        "  pr_value = 0",
        "  pr_cost = 0",
        "  lr_cost = 0",
        "",
        "[interfaces]",
    ]

    written_interface = False

    if auto_interface:
        lines.extend(
            [
                "  [[AutoInterface]]",
                "    type = AutoInterface",
                "    interface_enabled = True",
                "",
            ]
        )
        written_interface = True

    if tcp_listen is not None:
        host, port = parse_host_port(tcp_listen, default_host="0.0.0.0")
        lines.extend(
            [
                "  [[TCP Server]]",
                "    type = TCPServerInterface",
                "    interface_enabled = True",
                f"    listen_ip = {host}",
                f"    listen_port = {port}",
                "",
            ]
        )
        written_interface = True

    if tcp_connect is not None:
        host, port = parse_host_port(tcp_connect)
        lines.extend(
            [
                "  [[TCP Client]]",
                "    type = TCPClientInterface",
                "    interface_enabled = True",
                f"    target_host = {host}",
                f"    target_port = {port}",
                "",
            ]
        )
        written_interface = True

    if not written_interface:
        lines.extend(
            [
                "  # No interfaces are enabled.  Uncomment one of the examples",
                "  # below, or re-run `tau init --init` with --tcp-listen or",
                "  # --tcp-connect.",
                "  #",
                "  # [[AutoInterface]]",
                "  #   type = AutoInterface",
                "  #   interface_enabled = True",
                "  #",
                "  # [[TCP Server]]",
                "  #   type = TCPServerInterface",
                "  #   interface_enabled = True",
                "  #   listen_ip = 0.0.0.0",
                f"  #   listen_port = {DEFAULT_TCP_PORT}",
                "  #",
                "  # [[TCP Client]]",
                "  #   type = TCPClientInterface",
                "  #   interface_enabled = True",
                "  #   target_host = 127.0.0.1",
                f"  #   target_port = {DEFAULT_TCP_PORT}",
            ]
        )

    return "\n".join(lines).rstrip() + "\n"


def write_rns_config(
    path: Path,
    *,
    tcp_listen: Optional[str] = None,
    tcp_connect: Optional[str] = None,
    auto_interface: bool = True,
    loglevel: int = 2,
    force: bool = False,
) -> bool:
    """Write a Reticulum config, returning ``True`` when the file changed."""
    target = Path(path).expanduser()
    if target.exists() and not force:
        log.debug("Keeping existing Reticulum config at %s", target)
        return False
    text = render_rns_config(
        tcp_listen=tcp_listen,
        tcp_connect=tcp_connect,
        auto_interface=auto_interface,
        loglevel=loglevel,
    )
    atomic_write_text(target, text, mode=0o600)
    return True


def ensure_rns_stamps_policy(path: Path) -> bool:
    """Merge tau's zero-cost stamp policy into an existing RNS config.

    New configs already render the policy (see render_rns_config); configs
    written before it existed need it added on the next node start, or the
    node stalls on Reticulum 1.6.1 stamp generation (issue #642). A missing
    ``[stamps]`` section is appended; an existing one gains only the keys
    it lacks — a value the user set by hand is never overridden. Returns
    ``True`` when the file changed. Never raises: a config that cannot be
    read or written is left untouched (the node still starts, just without
    the policy).
    """
    target = Path(path).expanduser()
    try:
        text = target.read_text(encoding="utf-8")
    except OSError as exc:
        log.debug("Could not read Reticulum config at %s: %s", target, exc)
        return False
    # Write through symlinks so an externally managed config keeps tracking
    # its source file instead of being replaced by a regular file.
    try:
        write_target = target.resolve()
    except OSError:
        write_target = target
    lines = text.splitlines()
    section_at: Optional[int] = None
    present: set = set()
    for index, raw in enumerate(lines):
        stripped = raw.strip()
        if section_at is None:
            # Accept whitespace inside brackets and trailing inline comments,
            # e.g. "[ stamps ]  # zero-cost", as Reticulum does.
            header = re.split(r"\s[#;]", stripped, maxsplit=1)[0].strip()
            if re.fullmatch(r"\[\s*stamps\s*\]", header):
                section_at = index
            continue
        if stripped.startswith("["):
            break
        if "=" in stripped and not stripped.startswith(("#", ";")):
            present.add(stripped.partition("=")[0].strip().lower())
    missing = [key for key in RNS_STAMPS_POLICY if key not in present]
    if section_at is None:
        block = [
            "",
            "[stamps]",
            "  # Zero-cost stamps (issue #642): see render_rns_config.",
        ] + [f"  {key} = {RNS_STAMPS_POLICY[key]}" for key in RNS_STAMPS_POLICY]
        new_lines = lines + block
    elif not missing:
        return False
    else:
        insert_at = section_at + 1
        additions = [
            f"  {key} = {RNS_STAMPS_POLICY[key]}" for key in missing
        ]
        new_lines = lines[:insert_at] + additions + lines[insert_at:]
    # Write through the resolved path, but never tighten permissions the
    # user (or another tool) chose: the real file may live in a directory
    # tau does not manage, so its parent keeps its mode and the file keeps
    # its own. (Qodo re-review on #670: restrict_parent defaults to True
    # in atomic_write_bytes, which would chmod that directory to 0700.)
    try:
        mode = stat.S_IMODE(write_target.stat().st_mode)
    except OSError:
        mode = 0o600
    try:
        atomic_write_text(
            write_target,
            "\n".join(new_lines).rstrip() + "\n",
            mode=mode,
            restrict_parent=False,
        )
    except OSError as exc:
        log.warning("Could not update Reticulum config at %s: %s", target, exc)
        return False
    return True


def _parse_rns_config_sections(path: Path) -> List[Dict[str, str]]:
    """Parse a Reticulum config file into its ``[[subsection]]`` maps.

    Reticulum configs are INI-like with ``[section]`` headers and
    ``[[subsection]]`` interface blocks; each map carries its keys
    lower-cased plus ``__name__`` with the subsection heading.  Only
    subsection content is collected — top-level sections reset the
    current block.  Returns an empty list when the file cannot be read.
    """
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    sections: List[Dict[str, str]] = []
    current: Optional[Dict[str, str]] = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith(";"):
            continue
        if line.startswith("[[") and line.endswith("]]"):
            current = {"__name__": line[2:-2].strip()}
            sections.append(current)
            continue
        if line.startswith("[") and line.endswith("]"):
            current = None
            continue
        if current is None or "=" not in line:
            continue
        key, _, value = line.partition("=")
        # Strip a trailing " # comment" / " ; comment" from the value.
        for marker in (" #", " ;"):
            cut = value.find(marker)
            if cut != -1:
                value = value[:cut]
        value = value.strip()
        # Reticulum's ConfigObj strips matching surrounding quotes.
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        current[key.strip().lower()] = value
    return sections


def _config_bool(value: Optional[str], *, default: bool = True) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "yes", "true", "on"}


class TcpListenEndpoint(NamedTuple):
    """A TCP server interface a Reticulum config enables.

    ``host`` is the configured ``listen_ip`` (``0.0.0.0`` when absent);
    ``device`` is the kernel interface name when the section binds by
    device instead — Reticulum then ignores ``listen_ip`` and binds an
    address on that device.
    """

    host: str
    port: int
    prefer_ipv6: bool = False
    device: Optional[str] = None


def tcp_listen_endpoints(config_path: Path) -> List[TcpListenEndpoint]:
    """Return the TCP server interfaces a Reticulum config enables.

    Reads the config file directly, so the result reflects hand-edited
    configs as well as generated ones.  Returns an empty list when the
    file does not exist or configures no TCP server interface.

    Enabledness mirrors Reticulum itself: an interface is attached when
    either ``interface_enabled`` or ``enabled`` is true — a section with
    neither key is not started.  ``port`` overrides ``listen_port`` in a
    section, the way Reticulum resolves them; a section without a usable
    port is skipped.
    """
    endpoints: List[TcpListenEndpoint] = []
    for section in _parse_rns_config_sections(config_path):
        if section.get("type", "").lower() != "tcpserverinterface":
            continue
        enabled = _config_bool(
            section.get("interface_enabled"), default=False
        ) or _config_bool(section.get("enabled"), default=False)
        if not enabled:
            continue
        port_text = section.get("port") or section.get("listen_port")
        if port_text is None:
            continue
        try:
            port = int(port_text)
        except ValueError:
            continue
        if not 1 <= port <= 65535:
            continue
        host = section.get("listen_ip") or "0.0.0.0"
        prefer_ipv6 = _config_bool(section.get("prefer_ipv6"), default=False)
        endpoints.append(
            TcpListenEndpoint(
                host=host,
                port=port,
                prefer_ipv6=prefer_ipv6,
                device=section.get("device") or None,
            )
        )
    return endpoints
