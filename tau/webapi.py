"""Local HTTP bridge and web console for a running tau node.

The bridge exposes a small JSON API over loopback so the browser (or any local
script) can read what arrives from the mesh and send messages back:

    GET  /api/status       node identity, interfaces and counters
    GET  /api/peers        peers from the local registry
    GET  /api/mesh         peers with live path-table reachability
    GET  /api/heard        non-tau announces heard since this node started
    POST /api/peers/forget  forget a peer ``{"target": "<name or hash>"}``
                           (optional ``"force": true`` strands queued mail)
    POST /api/peers/verify mark a peer verified ``{"target": "alice"}`` —
    call only after comparing the safety number out of band
    POST /api/peers/safety-number show a peer's safety number
    ``{"target": "alice"}`` without recording anything
    POST /api/peers/block   block ``{"target": "<name, hash or prefix>"}``
    POST /api/peers/unblock unblock ``{"target": "<name, hash or prefix>"}``
    POST /api/peers/alias   set a peer's local alias
    POST /api/peers/note    set a peer's private note — loopback only,
    a blank note clears it
    GET  /api/conversations/archived archived DM conversations
    POST /api/conversations/archive archive ``{"target": "<name, hash or prefix>"}``
    POST /api/conversations/unarchive unarchive ``{"target": "<name, hash or prefix>"}``
    GET  /api/conversations/pinned pinned conversations, newest pin first
    POST /api/conversations/pin pin/unpin ``{"peer"|"group"|"channel": "...", "pinned": true}``
    GET  /api/groups       known group DMs with their member lists
    POST /api/groups       create ``{"name": "...", "members": ["<hash>", ...]}`` (optional ``"secret": true`` for a secret group)
    POST /api/groups/delete delete ``{"group": "<id | prefix | name>"}``
    POST /api/groups/add-member add ``{"group": "...", "members": ["<hash>", ...]}``
    POST /api/groups/remove-member remove ``{"group": "...", "members": ["<hash>", ...]}``
    POST /api/groups/ban ban ``{"group": "...", "peer": "<hash>"}``
    POST /api/groups/unban unban ``{"group": "...", "peer": "<hash>"}``
    GET  /api/groups/banned banned peers for a group (``?group=...``)
    POST /api/groups/rename rename ``{"group": "<id | prefix | name>", "name": "<new name>"}``
    POST /api/groups/topic set or clear the topic ``{"group": "...", "topic": "..."}`` / ``{"group": "...", "clear": true}``
    POST /api/groups/announcements switch announcements-only ``{"group": "...", "announcements_only": true|false}``
    GET  /api/groups/join-requests pending join requests for groups this node created
    POST /api/groups/approve-join approve ``{"group": "<name>", "peer": "<hash>"}``
    POST /api/groups/deny-join deny ``{"group": "<name>", "peer": "<hash>"}``
    GET  /api/groups/invite the stored invite state for a group this node created (mode, generation, last minted link)
    POST /api/groups/invite mint an invite link ``{"group": "...", "mode": "open"|"closed"}`` (mode optional; defaults to the stored mode, or "open")
    POST /api/groups/invite/revoke invalidate every invite minted for a group ``{"group": "..."}``
    POST /api/groups/join join a group with an invite link ``{"link": "tau://invite/..."}``
    POST /api/groups/vote vote on a group poll ``{"group": "...", "poll": "<wire id>", "option": <1-based number or exact text>}``
    POST /api/groups/close-poll close a group poll you created ``{"group": "...", "poll": "<wire id>"}``
    POST /api/dm/vote vote on a DM poll ``{"to": "...", "poll": "<wire id>", "option": <1-based number or exact text>}`` (a list of them on a multiple-choice poll)
    POST /api/dm/unvote withdraw your vote on a DM poll ``{"to": "...", "poll": "<wire id>"}``
    POST /api/dm/close-poll close a DM poll you created ``{"to": "...", "poll": "<wire id>"}``
    POST /api/groups/leave leave ``{"group": "..."}`` — members only;
                           a group this node created uses delete instead
    POST /api/groups/rejoin rejoin a left group ``{"group": "<32-char id>"}``
    POST /api/groups/ignore ignore ``{"group": "..."}``
    POST /api/groups/unignore unignore ``{"group": "..."}``
    GET  /api/groups/left   groups this node has left, plus ignored groups
    GET  /api/broadcasts   saved broadcast lists with their member lists
    POST /api/broadcasts   create ``{"name": "...", "members": ["<hash>", ...]}``
    POST /api/broadcasts/delete delete ``{"broadcast": "<name>"}``
    POST /api/broadcasts/rename rename ``{"broadcast": "<name>", "new_name": "<name>"}``
    POST /api/broadcasts/send send ``{"broadcast": "<name>", "text": "..."}`` —
                           one DM per member, per-member results in reply
    POST /api/broadcasts/send-file send a file to a broadcast list
                           ``{"broadcast": "<name>", "name": "...", "data": "<base64>"}``
                           (optional ``"timeout"`` seconds, default 300;
                           one outbound entry per member)
    GET  /api/messages     recent inbound/outbound messages
                           (``?pinned=1`` lists pinned messages only,
                           across the whole console log)
    GET  /api/messages/search search stored messages by keyword
    POST /api/messages     send ``{"to": "...", "text": "..."}`` (optional ``"reply_to"`` wire id,
                           ``"expires_in"`` seconds for a disappearing message,
                           ``"send_in"`` seconds to schedule it for later)
                           or to a group with ``{"group": "<id | prefix | name>", "text": "..."}``
                           (one outbound entry per member; ``"reply_to"``,
                           ``"expires_in"`` and ``"send_in"`` work for DM and group sends;
                           ``"poll_options"`` posts the text as a poll question;
                           ``"poll_multiple": true`` makes that poll
                           multiple-choice;
                           ``"location": {"lat": .., "lon": .., "name": ..}`` pins a place —
                           a pin without text reads as the place name or the coordinates;
                           ``"contact": {"name": .., "destination_hash": ..}`` shares a peer's
                           contact card — a card without text reads as the card line)
    GET  /api/messages/export export stored DMs as the CLI's JSON document (loopback only)
    POST /api/messages/import import a DM export document (loopback only)
    GET  /api/files/<sender>/<name>
                           download a file received from ``<sender>``
                           (sender destination hash, sanitised file name)
    POST /api/send-file    send a file ``{"to": "...", "name": "...", "data": "<base64>"}``
                           (optional ``"timeout"`` seconds, default 300;
                           optional ``"voice": true`` marks a voice note)
    POST /api/groups/send-file send a file to a group ``{"group": "<id | prefix | name>",
                           "name": "...", "data": "<base64>"}`` (optional ``"timeout"``
                           seconds, default 300; optional ``"voice": true``;
                           one outbound entry per member)
    POST /api/react        react ``{"target": "<wire id>", "reaction": "👍"}``
                           or retract ``{"target": "<wire id>", "clear": true}``
    POST /api/typing       typing ``{"peer": "<hash>", "state": "start"|"stop"}``
                           or ``{"group": "<id>", "state": "start"|"stop"}``
    GET  /api/beacons      live beacons this node is sharing, active first
    POST /api/beacons/start start a live beacon ``{"peer": "<name or hash>", "lat": ..,
                           "lon": .., "name": "..", "duration_seconds": 3600,
                           "coarse": false}`` (or ``"group"`` for a group,
                           ``"broadcast"`` for a broadcast list,
                           ``"channel"`` for a channel);
                           the browser feeds fresh positions afterwards
    POST /api/beacons/stop stop a live beacon ``{"id": "<beacon id>"}``
    POST /api/beacons/position feed a beacon a fresh position
                           ``{"id": "<beacon id>", "lat": .., "lon": .., "name": ".."}``
    POST /api/messages/delete delete ``{"id": <console message id>}`` from
                           the console history (and the node inbox, when the
                           message carries a wire id)
    POST /api/messages/retract retract ``{"id": <console message id>}``: ask
                           the peer to delete your sent DM, or fan a
                           retract out to every member of your sent group
                           message, then drop the local copies too
                           (``tau retract`` from the console)
    POST /api/messages/forward forward ``{"id": <console message id>, "to": "<peer>"}``
                           (or ``"group": "<name>"`` to fan it out to a group):
                           send the message on as a new DM prefixed with
                           ``Forwarded from <name>:`` (``tau forward`` from
                           the console); a file entry forwards its stored
                           bytes with the original sender named in the
                           file offer instead
    POST /api/messages/pin pin ``{"id": <console message id>}`` in the node
                           inbox, so it shows in the console and in
                           ``tau pinned`` (local only, never sent)
    POST /api/messages/unpin unpin ``{"id": <console message id>}``
    GET  /api/drafts       saved message drafts (``tau draft save``)
    POST /api/drafts       save a message draft ``{"kind": "peer"|"group"|"channel",
                           "target": "<hash | id | name>", "text": "..."}``
    POST /api/drafts/delete discard a message draft ``{"kind", "target"}``
    GET  /api/reminders    pending message reminders, soonest first
                           (``tau remind list``)
    POST /api/reminders    snooze a stored message ``{"id": <console message id>,
                           "in_seconds": 3600}`` or ``{"id": ..., "at":
                           "2026-11-21T09:00"}`` (``tau remind add`` from the
                           console)
    POST /api/reminders/cancel drop a pending reminder ``{"id": "<reminder id |
                           prefix>"}``
    GET  /api/messages/muted muted DM conversations, groups and channels
    POST /api/messages/mute mute ``{"peer": "<name or hash>"}``,
                           ``{"group": "<id | prefix | name>"}`` or
                           ``{"channel": "<name>"}``
                           (``"muted": false`` unmutes)
    GET  /api/settings/away-message away auto-reply (``enabled``,
                           ``message``, ``since``) plus how many peers
                           have received a reply this period
    POST /api/settings/away-message set the reply ``{"enabled": true,
                           "message": "..."}``; omitted fields keep
                           their stored value
    GET  /api/settings/quiet-hours quiet-hours window (``enabled``,
                           ``start``/``end`` HH:MM) plus whether it is
                           quiet now and minutes until the window ends
    POST /api/settings/quiet-hours set the window ``{"enabled": true,
                           "start": "22:00", "end": "07:00"}``;
                           omitted fields keep their stored value
    GET  /api/messages/requests list DMs held for review from peers
                           outside the allow-list
    POST /api/messages/requests/accept accept ``{"id": "<request id>"}``:
                           allow-list the sender and deliver the held
                           message into the inbox
    POST /api/messages/requests/decline decline ``{"id": "<request id>"}``:
                           drop the held request without allow-listing;
                           ``"block": true`` also adds the sender to
                           the block-list
    GET  /api/outbox       queued mail waiting on offline peers
    POST /api/outbox/cancel cancel ``{"target": "<message id or prefix>"}``
    POST /api/outbox/edit   edit a scheduled message before it sends
                           ``{"target": "<message id or prefix>", "text": ...,
                           "send_in": <seconds from now>}`` — at least one
                           of "text" / "send_in" is required
    GET  /api/backup       download a backup archive of the data directory
    POST /api/backup/verify verify the newest automatic backup would
                           restore, without restoring it (loopback only;
                           503 when no automatic backup exists yet)
    GET  /api/devices      this device and the pairing offers it issued
                           (loopback only — a bundle holds the identity)
    POST /api/devices/pair mint a pairing bundle for a second device
                           (``{"history": true}`` by default, optional
                           ``"ttl_seconds"``) and return its download URL
    GET  /api/devices/bundle/<token> download a minted bundle, once
                           (loopback only; the staged file is deleted
                           after the download)
    POST /api/devices/revoke cancel an outstanding pairing offer
                           ``{"token": "<token or unique prefix>"}``
    GET  /api/doctor       health verdicts for the data directory (``tau doctor``)
    POST /api/bundle/export build a signed sneakernet bundle
                           ``{"include_tan": true}`` for Tan posts too
    POST /api/bundle/import merge a bundle document (the signed JSON
                           itself) into this node's mailbox and Tan store
    POST /api/outbox/retry  retry queued mail now, ignoring backoff
                           (``{"target": "<message id or prefix>"}`` for one
                           entry; omit it to retry everything queued)
    GET  /api/outbox/held   sealed mail held for other peers
    POST /api/outbox/drop-held drop ``{"target": "<message id or prefix>"}``
    POST /api/ping         measure reachability of a peer
    POST /api/info         show a peer's reported info (version, uptime, peers)
    GET  /api/allowlist    DM allow-list: whether enforced, and who is on it
    POST /api/allowlist/add add ``{"target": "<name, hash or prefix>"}``
    POST /api/allowlist/remove remove ``{"target": "<name, hash or prefix>"}``
    POST /api/allowlist/set-enabled turn enforcement ``{"enabled": true}`` on/off
    POST /api/announce     announce this node immediately
    POST /api/id/rename    rename this node (live name + re-announce)
    GET  /api/profile      this node's published public profile
                           (display name, bio, avatar, links, version)
    POST /api/profile      publish a new version of it
                           (``{"name": ..., "bio": ..., "avatar": ...,
                           "links": [...]}``; omitted fields keep their
                           stored value)
    GET  /api/events       server-sent events for live messages, peers and posts
    GET  /api/tan/timeline followee timeline (or all cached posts)
    GET  /api/tan/lists    named author lists with member counts
    GET  /api/tan/lists/members members of one list (``?name=<list>``)
    GET  /api/tan/tags     tags in stored posts, most-used first
    GET  /api/tan/top      most-liked stored posts (``?limit=10``, ``?author=<name or hash>``)
    GET  /api/tan/search   search stored posts by keyword
    GET  /api/tan/mentions replies to your own posts
    GET  /api/tan/thread    thread rooted at a post (``?ref=<hash-or-prefix>``)
    GET  /api/tan/following followed authors
    GET  /api/tan/followers authors who follow this node
    GET  /api/tan/likes    who liked a Tan post (?target=<post hash>)
    GET  /api/tan/reposts  who reposted a Tan post (?target=<post hash>)
    GET  /api/tan/quotes   standing quotes of a Tan post (?target=<post hash>)
    POST /api/tan/posts    publish a Tan post (optional "image" base64 data URL or {sha256, name} descriptor — a descriptor only from a local client, optional "image_alt" describing the image, optional "location" pin, optional "contact" card)
    POST /api/tan/schedule schedule a Tan post, repost or quote — or a poll, with ``"poll_options"`` — for later (optional "image" base64 data URL or {sha256, name} descriptor — a descriptor only from a local client, optional "image_alt" describing the image, optional "location" pin, optional "contact" card; a poll may carry a "close_after" deadline in seconds)
    GET  /api/tan/scheduled queued Tan posts, reposts, quotes and polls, soonest first
    POST /api/tan/cancel-scheduled cancel a queued Tan post
    POST /api/tan/edit-scheduled edit a queued Tan post's text/time
    GET  /api/tan/drafts   saved Tan post drafts, newest first
    POST /api/tan/drafts   save a Tan post draft (optional "image" base64 data URL or {sha256, name} descriptor, optional "image_alt" describing the image, optional "location" pin, optional "contact" card)
    POST /api/tan/drafts/delete discard a saved Tan post draft
    POST /api/tan/quote    quote a post with your own comment (optional "image" base64 data URL, optional "image_alt" describing the image)
    POST /api/tan/like     like a post (signed reaction on your chain)
    POST /api/tan/unlike   remove your like from a post
    POST /api/tan/vote     vote on a Tan poll (signed vote entry on your chain)
    POST /api/tan/unvote   withdraw your vote on a Tan poll (signed unvote entry on your chain)
    POST /api/tan/poll     ask a Tan poll question (signed poll entry on your chain; optional "close_after" seconds until it closes itself)
    POST /api/tan/repost   repost a post (signed repost entry on your chain)
    POST /api/tan/share    share a post with a peer, a group, a broadcast list, or a channel (sends it as a message)
    POST /api/tan/delete   delete one of your own posts
    POST /api/tan/edit     edit one of your own posts
    POST /api/tan/follow   follow an author
    POST /api/tan/unfollow stop following an author
    POST /api/tan/lists    create a named author list
    POST /api/tan/lists/delete delete a named author list
    POST /api/tan/lists/add add an author to a list
    POST /api/tan/lists/remove remove an author from a list
    GET  /api/tan/muted    muted authors
    POST /api/tan/mute     mute an author
    POST /api/tan/unmute   unmute an author
    GET  /api/tan/muted-keywords muted keywords
    POST /api/tan/mute-keyword mute a keyword
    POST /api/tan/unmute-keyword unmute a keyword
    GET  /api/tan/followed-tags followed tags
    POST /api/tan/follow-tag follow a tag
    POST /api/tan/unfollow-tag unfollow a tag
    GET  /api/tan/muted-tags muted tags
    POST /api/tan/mute-tag mute a tag
    POST /api/tan/unmute-tag unmute a tag
    POST /api/tan/sync     pull missing posts from peers
    GET  /api/tan/export   export stored posts (``?scope=mine|all``)
    GET  /api/tan/media/<sha256> bytes of a cached Tan image
    POST /api/tan/media/<sha256>/fetch fetch a Tan image from its author
    POST /api/tan/import   import an export document (every entry verified)
    GET  /api/channels     joined channels, most recently joined first, with unread counts
    GET  /api/channels/messages  stored messages for a channel (``?channel=<name>&limit=20``)
    GET  /api/channels/topic  current topic for a channel (``?channel=<name>``)
    GET  /api/channels/pins  pinned messages for a channel (``?channel=<name>``)
    POST /api/channels/join  join a channel (``{"channel": "<name>"}``)
    POST /api/channels/leave leave a channel (``{"channel": "<name>"}``)
    POST /api/channels/send  send a message to a joined channel (``{"channel", "text", "reply_to"?, "expires_in"?, "location"?, "contact"?}``; ``expires_in`` seconds, at most 30d; ``location`` is ``{"lat", "lon", "name"?}`` and is refused on a reply; ``contact`` is ``{"name", "destination_hash"}`` and is refused on a reply)
    POST /api/channels/schedule  schedule a channel message — or a poll, with ``"poll_options"`` — for later (optional ``"expires_in"`` seconds from publish until it expires; optional ``"reply_to"`` parent message hash or prefix, refused on a poll)
    GET  /api/channels/scheduled  queued channel messages and polls, soonest first
    POST /api/channels/cancel-scheduled  cancel a queued channel message or poll
    POST /api/channels/edit-scheduled  edit a queued channel message's text/time
    POST /api/channels/poll  post a poll (``{"channel", "question", "options": [...]}``)
    POST /api/channels/vote  vote on a poll (``{"channel", "poll", "option"}``)
    POST /api/channels/close-poll  close a poll you created (``{"channel", "poll"}``)
    POST /api/channels/topic  set a channel topic (``{"channel": "<name>", "topic": "<text>"}``; empty clears)
    POST /api/channels/pin  pin a stored message (``{"channel": "<name>", "hash": "<64 hex>"}``)
    POST /api/channels/unpin  drop a pin (``{"channel": "<name>", "hash": "<64 hex>"}``)
    GET  /api/channels/search  stored messages in a channel matching a keyword (``?channel=<name>&q=<text>&limit=20``)
    POST /api/channels/react  react to a stored channel message (``{"channel", "target", "reaction"}``; an empty ``reaction`` clears yours)
    POST /api/channels/edit  edit your own message (``{"channel", "target", "text"}``)
    POST /api/channels/sync  pull missing history (``{"channel": "<name>"}`` optional)
    GET  /api/pages       cached personal mesh pages, plus this node's own
    POST /api/pages/fetch fetch a peer's page over RNS (``{"peer": "<name or hash>"}``)
    GET  /api/pages/<author>/files/<sha256> bytes of a stored linked page file
    GET  /api/tan/saved    saved posts, newest save first
    POST /api/tan/save     save a post to read later
    POST /api/tan/unsave   remove a post from the saved list
    GET  /api/tan/hidden   hidden posts, newest hide first
    POST /api/tan/hide     hide a post from local views
    POST /api/tan/unhide   remove a post from the hidden list
    GET  /api/tan/pinned   pinned posts, newest pin first
    POST /api/tan/pin      pin one of your own posts
    POST /api/tan/unpin    remove a post from the pinned list

If a static build of the Next.js console exists (``web/out``), it is served
from the same origin.  Everything binds to loopback by default because anyone
who can reach this API can send messages as this node.
"""

from __future__ import annotations

import base64
import errno
import hashlib
import ipaddress
import json
import logging
import math
import mimetypes
import os
import queue
import shutil
import socket
import sys
import tempfile
import threading
import time
from collections import OrderedDict, deque
from contextlib import nullcontext
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Collection, Deque, Dict, FrozenSet, List, Optional, Set, Tuple, Union
from urllib.parse import parse_qs, quote, unquote, urlsplit

from . import __version__
from .allowlist import AllowList, AllowListError, clean_destination
from .archive import (
    ArchiveError,
    archive_lock,
    load_archive,
    load_archived_set,
    save_archive,
)
from .devices import (
    DEFAULT_PAIRING_TTL_SECONDS,
    DeviceRegistry,
    DevicesError,
    build_pairing_bundle,
    snapshot_pairing_history,
)
from .disappearing import (
    DisappearingError,
    disappearing_lock,
    load_disappearing_defaults,
    save_disappearing_defaults,
)
from .drafts import DRAFT_KINDS, DraftStore
from .reminders import (
    MAX_REMINDER_DELAY,
    ReminderError,
    ReminderStore,
    _inbox_transaction,
    parse_remind_at,
)
from .muted import (
    MutedError,
    expand_muted_groups,
    group_lineage,
    load_muted,
    muted_channels_for,
    muted_groups_for,
    muted_lock,
    muted_peers_for,
    save_muted,
)
from .pinned import (
    PinnedError,
    load_pinned,
    load_pinned_set,
    pinned_lock,
    save_pinned,
)
from .quiet_hours import (
    QuietHours,
    QuietHoursError,
    load_quiet_hours,
    quiet_hours_active,
    quiet_hours_lock,
    save_quiet_hours,
)
from .dm_requests import (
    DmRequestsError,
    accept_dm_request as accept_held_dm_request,
    blocklist_edit_lock,
    decline_dm_request as decline_held_dm_request,
    list_dm_requests,
)
from .away import AwayError, AwayState, away_lock, load_away, save_away
from .auto_backup import list_auto_backups, load_auto_backup_registry
from .backup import (
    BackupError,
    create_backup,
    is_encrypted_backup,
    read_passphrase_file,
    verify_backup,
)
from .beacons import (
    BEACON_DEFAULT_DURATION,
    BEACON_MAX_DURATION,
    Beacon,
    BeaconsError,
    beacons_lock,
    load_beacons,
    repoint_broadcast_beacons,
    save_beacons,
    stop_broadcast_beacons,
)
from .blocklist import BlockList, BlockListError, load_blocked_set, load_blocklist, save_blocklist
from .bundle import BundleError, DEFAULT_MAX_BUNDLE_BYTES
from .config import (
    ANNOUNCE_INTERVAL_MAX,
    ARCHIVED_FILE_NAME,
    AWAY_FILE_NAME,
    DISAPPEARING_FILE_NAME,
    DRAFTS_FILE_NAME,
    MESSAGES_FILE_NAME,
    MUTED_FILE_NAME,
    PINNED_FILE_NAME,
    PROFILE_FILE_NAME,
    QUIET_HOURS_FILE_NAME,
    REMINDERS_FILE_NAME,
    accept_files_enabled,
    announce_interval,
    backup_dir,
    backup_passphrase_file,
    send_read_receipts_enabled,
    set_node_setting,
    tan_sync_depth,
    write_node_metadata,
)
from .channel_polls import (
    attach_channel_poll_tallies,
    channel_poll_tally,
    clean_poll_options as clean_channel_poll_options,
    is_channel_poll,
    is_channel_poll_close,
    is_channel_poll_vote,
    poll_identity as channel_poll_identity,
    resolve_channel_poll,
)
from .group_invites import (
    JOIN_REQUEST_KIND,
    InviteError,
    invite_status,
    invite_token_group_label,
    list_join_requests,
    mint_invite,
    parse_invite_link,
    revoke_invites,
)
from .groups import GroupStore, pinned_rosters, visible_reactions
from .group_polls import (
    PostError,
    attach_dm_poll_tallies,
    attach_group_poll_tallies,
    clean_poll_options,
    dm_poll_tally,
    group_poll_tally,
    is_dm_poll,
    is_group_poll,
    poll_identity,
    record_imported_group_poll_identities,
)
from .ignored_groups import (
    IgnoredGroupsError,
    ignored_groups_lock,
    load_ignored_group_ids,
    load_ignored_groups,
    save_ignored_groups,
)
from .inbox import MAX_REACTIONS, InboxError, merge_reaction
from .mailbox import MailboxError
from .node import NodeError, TauNode, resolve_received_file
from .peers import Peer, PeerError, safety_number
from .profile import (
    ProfileError,
    build_profile,
    clean_bio,
    clean_links,
    load_local_profile,
    public_profile,
    resolve_avatar,
    save_local_profile,
)
from .protocol import (
    MAX_FILE_BYTES,
    MAX_MAIL_TTL,
    MAX_MESSAGE_CHARS,
    ProtocolError,
    _clean_group_poll_options_or_none,
    _clean_group_poll_target_or_none,
    _clean_group_poll_unvote_or_none,
    _clean_group_poll_vote_or_none,
    clean_in_reply_to,
    clean_beacon,
    clean_contact,
    clean_forwarded_from_or_none,
    clean_location,
    clean_reaction,
    contact_default_text,
    excerpt_hash,
    location_default_text,
    normalize_message,
    sanitize_file_name,
    sanitize_name,
    short_hash,
)
from .util import atomic_write_json, ensure_dir, read_json

log = logging.getLogger(__name__)

# (author, sha256) background media fetches already running, so repeated
# POSTs for the same image do not each start another waiting thread.
_MEDIA_FETCHES_INFLIGHT: Set[Tuple[str, str]] = set()
_MEDIA_FETCHES_INFLIGHT_LOCK = threading.Lock()

DEFAULT_WEB_PORT = 8787
DEFAULT_WEB_HOST = "127.0.0.1"

MAX_BODY_BYTES = 32 * 1024
# A file send carries the bytes as base64 inside one JSON body: a 10 MiB
# file is ~13.4 MB once encoded, so this endpoint gets its own cap.  The
# bridge still enforces the 10 MiB file limit after decoding.
MAX_FILE_BODY_BYTES = 15 * 1024 * 1024
# An import carries a whole message history or a whole signed chain, so
# the 32 KiB action cap would reject any real backup. The bridge binds
# to loopback only and the document is validated entry by entry, so a
# 16 MiB cap is the bound — and the export is held to the same cap, so
# the console never hands out a backup it cannot import back (larger
# histories and caches back up with the CLI, which has no cap).
MAX_IMPORT_BYTES = 16 * 1024 * 1024
MAX_MESSAGE_LOG = 500
# Delivery reports buffered while their console record does not exist
# yet (the flush can deliver before send_message records the send).
MAX_EARLY_DELIVERIES = 128
# Previous excerpt hashes kept per history entry, so a reply that quoted
# a message before it was edited still resolves after the edit.
MAX_EXCERPT_HASHES = 8
# Wire ids removed from console history (by retraction or a console
# delete), remembered so a delivery callback already in flight when
# the removal landed cannot append the message back afterwards.
MAX_REMOVED_WIRE_IDS = 512
# Retracted outbound sends, remembered so a send whose append is
# still in flight when the retraction lands cannot resurrect the
# message afterwards.  Separate from the inbound removal set above:
# that set suppresses inbound appends, and a peer reusing a retracted
# sent id must not hide a later inbound message.  DM and file sends
# key by wire id; group legs key by (group id, shared send time),
# since legs carry different wire ids.
MAX_RETRACTED_OUTBOUND = 512
MAX_EVENT_LOG = 500

# Most likers one /api/tan/likes response carries. The full count is
# reported as ``total`` so the console can say when a list is truncated.
MAX_LIKERS = 100
# Most reposters one /api/tan/reposts response carries, same shape as likers.
MAX_REPOSTERS = 100
# Most quotes one /api/tan/quotes response carries, same shape as likers.
MAX_QUOTERS = 100
MAX_SUBSCRIBERS = 32
# Backup archives in flight at once (being built or still streaming).  Each
# one is a full copy of the data directory in temporary storage.
MAX_CONCURRENT_BACKUPS = 2
# Pairing bundles staged for download at once.  Each holds a private
# identity in temporary storage until it is downloaded or expires.
MAX_STAGED_DEVICE_BUNDLES = 4
# How long shutdown waits for an archive build to finish before cleanup.
_BACKUP_SHUTDOWN_WAIT = 3.0
SUBSCRIBER_QUEUE_SIZE = 256
SSE_HEARTBEAT_SECONDS = 15.0

# WebSocket (RFC 6455) framing for the /ws live stream. The console
# speaks stdlib-only HTTP, so the upgrade and the frames are implemented
# here instead of adding a dependency.
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_WS_MAX_FRAME_BYTES = 1 << 20  # 1 MiB: a client frame is a control message
_WS_OPCODE_CONTINUATION = 0x0
_WS_OPCODE_TEXT = 0x1
_WS_OPCODE_BINARY = 0x2
_WS_OPCODE_CLOSE = 0x8
_WS_OPCODE_PING = 0x9
_WS_OPCODE_PONG = 0xA
# Initial reconnect delay is the console's; the server only needs its
# ping heartbeat, which reuses the SSE interval.

_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
_LOCAL_ORIGIN_HOSTS = {"localhost", "127.0.0.1", "::1"}


class WebBridgeError(RuntimeError):
    """Raised when the web bridge cannot start or process a request."""


class PeerForgetBlocked(ValueError):
    """Forgetting a peer was refused for a reason the caller can act on.

    Carries a machine-readable ``code`` so the console can offer the
    matching next step (``queued_mail`` means the peer still has queued
    mail and the user may forget anyway) instead of parsing the message.
    """

    def __init__(self, message: str, *, code: str, queued: int = 0) -> None:
        super().__init__(message)
        self.code = code
        self.queued = queued


class RequestError(WebBridgeError):
    """Raised for malformed or oversized HTTP requests."""


def is_loopback_host(host: str) -> bool:
    return host.strip().lower() in _LOOPBACK_HOSTS


def parse_bind(value: str) -> Tuple[str, int]:
    """Parse ``host:port`` or a bare port into an address tuple."""
    from .config import parse_host_port

    return parse_host_port(value, default_host=DEFAULT_WEB_HOST)


def _web_console_bind_error(host: str, port: int, exc: OSError) -> WebBridgeError:
    """Name a web console bind failure instead of surfacing a bare errno."""
    if exc.errno == errno.EADDRINUSE:
        return WebBridgeError(
            f"web console port {port} on {host} is already in use; "
            "another tau node (or another process) is already "
            "listening there. Stop it, or choose a different "
            "console port with --http"
        )
    return WebBridgeError(f"cannot listen for the web console on {host}:{port}: {exc}")


def check_web_console_bind(host: str, port: int) -> None:
    """Fail fast when the web console address cannot be bound.

    Mirrors what :meth:`WebBridge.start` does when it builds its
    ``ThreadingHTTPServer`` — an ``AF_INET`` socket with ``SO_REUSEADDR``
    (the server sets ``allow_reuse_address``), so a socket merely in
    TIME_WAIT does not trip the check — and raises :class:`WebBridgeError`
    naming the console address instead of a bare errno.

    Only ``tau serve`` calls this.  Transient commands never start a
    bridge, so they skip the check.

    The probe mirrors the TCP listen probe (``check_tcp_listen_ports``)
    on POSIX: an ``AF_INET`` socket with ``SO_REUSEADDR``, so a socket
    merely in TIME_WAIT does not trip the check.  Windows gets a
    different probe (see :func:`_check_web_console_bind_windows`):
    ``SO_REUSEADDR`` there lets a socket bind a port that a live
    listener already holds, so a bind probe cannot tell a live
    listener from a recently closed connection in TIME_WAIT.
    """
    if sys.platform == "win32":
        _check_web_console_bind_windows(host, port)
        return
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        # SO_REUSEADDR here means "TIME_WAIT is fine" (POSIX). Windows
        # never reaches this branch (see above).
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, port))
    except OSError as exc:
        raise _web_console_bind_error(host, port, exc) from exc
    finally:
        sock.close()


def _check_web_console_bind_windows(host: str, port: int) -> None:
    """Windows console probe: connect, do not bind.

    A bind probe cannot work on Windows: ``SO_REUSEADDR`` there lets a
    socket bind a port that a live listener already holds, and omitting
    it makes the probe trip on a recently closed connection in
    TIME_WAIT — while the server itself binds with ``SO_REUSEADDR``
    (``_WebServer.allow_reuse_address``), so the late-bind path cannot
    catch the collision either.  Connecting instead distinguishes the
    two cases: a live listener completes the handshake, while a port
    left in TIME_WAIT refuses the connection.
    """
    try:
        with socket.create_connection((host, port), timeout=1.0):
            pass
    except ConnectionRefusedError:
        return
    except OSError as exc:
        raise _web_console_bind_error(host, port, exc) from exc
    raise WebBridgeError(
        f"web console port {port} on {host} is already in use; "
        "another tau node (or another process) is already "
        "listening there. Stop it, or choose a different "
        "console port with --http"
    )


def _unlink_quietly(path: Path) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def _is_local_origin(origin: str) -> bool:
    try:
        parsed = urlsplit(origin)
    except ValueError:
        return False
    if parsed.scheme not in ("http", "https"):
        return False
    host = (parsed.hostname or "").lower()
    return host in _LOCAL_ORIGIN_HOSTS or host.endswith(".localhost")


def _is_loopback_client(client: str) -> bool:
    """True when the connected client is the local machine.

    Bulk imports are accepted only from loopback, even when the bridge
    is bound to a remote interface: an import writes many entries in
    one request, so it stays a local-operator action.
    """
    try:
        return ipaddress.ip_address(client).is_loopback
    except ValueError:
        return False


def _parse_trusted_proxies(
    values: Optional[Collection[str]],
) -> FrozenSet[Union[ipaddress.IPv4Address, ipaddress.IPv6Address]]:
    """Normalize configured trusted-proxy addresses.

    Each entry is an IP literal, or ``localhost`` for both loopback
    addresses. Anything else raises :class:`WebBridgeError` naming the
    value, so a typo fails at startup instead of silently trusting
    nothing — or, worse, silently leaving the loopback gate open to a
    proxy that was meant to be trusted.
    """
    proxies: Set[Union[ipaddress.IPv4Address, ipaddress.IPv6Address]] = set()
    for value in values or ():
        text = str(value).strip()
        if not text:
            raise WebBridgeError("a trusted proxy address must not be blank")
        if text.lower() == "localhost":
            proxies.add(ipaddress.ip_address("127.0.0.1"))
            proxies.add(ipaddress.ip_address("::1"))
            continue
        try:
            proxies.add(ipaddress.ip_address(text))
        except ValueError:
            raise WebBridgeError(
                f"trusted proxy {text!r} is not an IP address "
                "(use an IP literal, or 'localhost')"
            ) from None
    return frozenset(proxies)


class EventBus:
    """Fan out events to server-sent-event subscribers with replay."""

    def __init__(self, limit: int = MAX_EVENT_LOG) -> None:
        self._lock = threading.Lock()
        self._events: Deque[Dict[str, Any]] = deque(maxlen=limit)
        self._subscribers: Set[queue.Queue] = set()
        self._next_id = 1
        self._closed = False

    def publish(self, event: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            if self._closed:
                return event
            payload = dict(event)
            payload["id"] = self._next_id
            self._next_id += 1
            self._events.append(payload)
            subscribers = list(self._subscribers)
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(payload)
            except queue.Full:
                log.debug("Dropping event for a slow subscriber")
        return payload

    def publish_live(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Fan out an ephemeral event to current subscribers, without replay.

        The id is assigned as in :meth:`publish`, so ids stay monotonic,
        but the event is not kept in the bounded replay history: frequent
        ephemeral events (typing refreshes) must not evict durable events
        a reconnecting client still needs.
        """
        with self._lock:
            if self._closed:
                return event
            payload = dict(event)
            payload["id"] = self._next_id
            self._next_id += 1
            subscribers = list(self._subscribers)
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(payload)
            except queue.Full:
                log.debug("Dropping event for a slow subscriber")
        return payload

    def replay(self, since: int = 0) -> List[Dict[str, Any]]:
        with self._lock:
            return [event for event in self._events if event["id"] > since]

    def subscribe(self) -> queue.Queue:
        subscriber: queue.Queue = queue.Queue(maxsize=SUBSCRIBER_QUEUE_SIZE)
        with self._lock:
            if len(self._subscribers) >= MAX_SUBSCRIBERS:
                raise WebBridgeError("too many event subscribers")
            self._subscribers.add(subscriber)
        return subscriber

    def subscriber_count(self) -> int:
        """Live SSE subscribers — whether anyone is watching the console."""
        with self._lock:
            return len(self._subscribers)

    def unsubscribe(self, subscriber: queue.Queue) -> None:
        with self._lock:
            self._subscribers.discard(subscriber)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            subscribers = list(self._subscribers)
            self._subscribers.clear()
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(None)
            except queue.Full:
                pass


def _ws_accept_key(key: str) -> str:
    """The Sec-WebSocket-Accept value for a client's Sec-WebSocket-Key."""
    digest = hashlib.sha1((key + _WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _ws_key_is_valid(key: str) -> bool:
    """A Sec-WebSocket-Key is ASCII base64 of exactly 16 bytes (RFC 6455)."""
    if not key.isascii():
        return False
    try:
        return len(base64.b64decode(key, validate=True)) == 16
    except ValueError:
        return False


def _ws_encode_frame(payload: bytes, *, opcode: int = _WS_OPCODE_TEXT) -> bytes:
    """Encode one server-to-client frame (servers never mask)."""
    header = bytearray([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(length.to_bytes(2, "big"))
    else:
        header.append(127)
        header.extend(length.to_bytes(8, "big"))
    return bytes(header) + payload


class _WebSocketFrameError(ValueError):
    """A client frame the server cannot or will not honour."""


class _WebSocketReader:
    """Read RFC 6455 frames from a buffered stream, one message at a time.

    Client frames must be masked; fragmented messages are reassembled
    before they are returned. Ping frames are answered in-line, pong
    frames are ignored, and a close frame ends the stream (``None``).
    Partial reads survive a socket timeout: bytes already read stay
    buffered, so the next call resumes the same frame.
    """

    def __init__(self, stream: Any, *, send_frame: Any) -> None:
        self._stream = stream
        self._send_frame = send_frame
        self._buffer = bytearray()

    def _read_exact(self, count: int) -> bytes:
        while len(self._buffer) < count:
            chunk = self._stream.read(count - len(self._buffer))
            if not chunk:
                raise ConnectionResetError("websocket closed")
            self._buffer.extend(chunk)
        data = bytes(self._buffer[:count])
        del self._buffer[:count]
        return data

    def read_message(self) -> Optional[bytes]:
        """Return one complete text/binary message, or ``None`` on close."""
        message = bytearray()
        first = True
        while True:
            header = self._read_exact(2)
            fin = bool(header[0] & 0x80)
            opcode = header[0] & 0x0F
            masked = bool(header[1] & 0x80)
            length = header[1] & 0x7F
            if length == 126:
                length = int.from_bytes(self._read_exact(2), "big")
            elif length == 127:
                length = int.from_bytes(self._read_exact(8), "big")
            if not masked:
                raise _WebSocketFrameError("client frames must be masked")
            if length > _WS_MAX_FRAME_BYTES:
                raise _WebSocketFrameError("websocket frame too large")
            mask = self._read_exact(4)
            payload = bytearray(self._read_exact(length))
            for index, byte in enumerate(payload):
                payload[index] = byte ^ mask[index % 4]
            if opcode & 0x08 and (not fin or length > 125):
                # Control frames (close/ping/pong) must not be fragmented
                # and carry at most 125 bytes (RFC 6455 section 5.5).
                raise _WebSocketFrameError("invalid control frame")
            if opcode == _WS_OPCODE_CLOSE:
                return None
            if opcode == _WS_OPCODE_PING:
                self._send_frame(bytes(payload), opcode=_WS_OPCODE_PONG)
                continue
            if opcode == _WS_OPCODE_PONG:
                continue
            if len(message) + len(payload) > _WS_MAX_FRAME_BYTES:
                # Bound the reassembled message, not just each frame.
                raise _WebSocketFrameError("websocket message too large")
            if opcode == _WS_OPCODE_CONTINUATION:
                if first:
                    raise _WebSocketFrameError(
                        "unexpected continuation frame"
                    )
                message.extend(payload)
            elif opcode in (_WS_OPCODE_TEXT, _WS_OPCODE_BINARY):
                if not first:
                    raise _WebSocketFrameError(
                        "new message before previous finished"
                    )
                message.extend(payload)
            else:
                raise _WebSocketFrameError(f"unknown opcode {opcode}")
            first = False
            if fin:
                return bytes(message)


def _clean_stored_reaction(entry: Any) -> Optional[Dict[str, Any]]:
    """Validate one reaction stored on a console history entry.

    Returns a normalised copy, or ``None`` when the entry is not a
    recognisable reaction (corrupt or hand-edited history never blocks
    startup; the bad entry is simply dropped).
    """
    if not isinstance(entry, dict):
        return None
    reactor = entry.get("reactor")
    name = entry.get("name")
    reaction = entry.get("reaction")
    if (
        not isinstance(reactor, str)
        or not reactor
        or not isinstance(name, str)
        or not isinstance(reaction, str)
        or not reaction
    ):
        return None
    return {"reactor": reactor, "name": name, "reaction": reaction}


def _clean_stored_file(value: Any) -> Optional[Dict[str, Any]]:
    """Validate stored file metadata for a message, or ``None``.

    A file entry names the file that arrived with a message — or the
    file that was sent (``{"name", "size", "sha256"}``).  The name must
    already be sanitised — anything else is a smuggled path, not a file
    name — and the size must fit the transfer budget, so a hand-edited
    history file cannot point the console at an arbitrary path.
    Anything else — a wrong shape, an impossible size, a hash that is
    not a SHA-256 hex digest — is dropped rather than trusted, like
    every other stored field.
    """
    if not isinstance(value, dict):
        return None
    name = value.get("name")
    if not isinstance(name, str) or sanitize_file_name(name) != name:
        return None
    size = value.get("size")
    if (
        not isinstance(size, int)
        or isinstance(size, bool)
        or size < 1
        or size > MAX_FILE_BYTES
    ):
        return None
    sha256 = value.get("sha256")
    if (
        not isinstance(sha256, str)
        or len(sha256) != 64
        or any(char not in "0123456789abcdef" for char in sha256.lower())
    ):
        return None
    cleaned: Dict[str, Any] = {"name": name, "size": size, "sha256": sha256.lower()}
    forwarded_from = clean_forwarded_from_or_none(value.get("forwarded_from"))
    if forwarded_from is not None:
        cleaned["forwarded_from"] = forwarded_from
    if value.get("voice") is True:
        # Only the literal True counts: a hand-edited history file
        # carrying any other value must not gain a marker it never had.
        cleaned["voice"] = True
    return cleaned


def _clean_stored_message(entry: Any) -> Optional[Dict[str, Any]]:
    """Validate one message record loaded from ``messages.json``.

    Returns a normalised copy, or ``None`` when the entry is not a
    recognisable message (corrupt or hand-edited history never blocks
    startup; the bad entry is simply dropped).
    """
    if not isinstance(entry, dict):
        return None
    if entry.get("direction") not in ("in", "out"):
        return None
    message_id = entry.get("id")
    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
        or message_id < 1
    ):
        return None
    peer = entry.get("peer")
    if peer is not None and not isinstance(peer, str):
        return None
    peer_name = entry.get("peer_name")
    text = entry.get("text")
    status = entry.get("status")
    if (
        not isinstance(peer_name, str)
        or not isinstance(text, str)
        or not isinstance(status, str)
    ):
        return None
    sent_at = entry.get("sent_at")
    received_at = entry.get("received_at")
    if (
        not isinstance(sent_at, (int, float))
        or isinstance(sent_at, bool)
        or not isinstance(received_at, (int, float))
        or isinstance(received_at, bool)
    ):
        return None
    try:
        sent_at = float(sent_at)
        received_at = float(received_at)
    except (OverflowError, ValueError):
        # A huge JSON integer timestamp overflows float(); drop the entry
        # instead of failing bridge startup.
        return None
    message: Dict[str, Any] = {
        "id": message_id,
        "direction": entry["direction"],
        "peer": peer,
        "peer_name": peer_name,
        "text": text,
        "sent_at": sent_at,
        "received_at": received_at,
        "status": status,
    }
    expires_at = entry.get("expires_at")
    if expires_at is not None:
        if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
            return None
        try:
            expires_at = float(expires_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(expires_at):
            return None
        message["expires_at"] = expires_at
    send_after = entry.get("send_after")
    if send_after is not None:
        # A scheduled DM still queued across a restart keeps its
        # "sends in ..." label; the outbox retains the real deadline.
        if isinstance(send_after, bool) or not isinstance(send_after, (int, float)):
            return None
        try:
            send_after = float(send_after)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(send_after):
            return None
        message["send_after"] = send_after
    rtt_ms = entry.get("rtt_ms")
    if isinstance(rtt_ms, (int, float)) and not isinstance(rtt_ms, bool):
        message["rtt_ms"] = rtt_ms
    read_at = entry.get("read_at")
    if read_at is not None:
        if not isinstance(read_at, (int, float)) or isinstance(read_at, bool):
            return None
        message["read_at"] = float(read_at)
    edited_at = entry.get("edited_at")
    if edited_at is not None:
        if not isinstance(edited_at, (int, float)) or isinstance(edited_at, bool):
            return None
        try:
            edited_at = float(edited_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(edited_at):
            return None
        message["edited_at"] = edited_at
    mail_id = entry.get("mail_id")
    if isinstance(mail_id, str):
        # Kept so a message still queued across a restart can be matched
        # when its delivery is reported.
        message["mail_id"] = mail_id
    group = entry.get("group")
    if isinstance(group, str):
        message["group"] = group
        group_name = entry.get("group_name")
        if isinstance(group_name, str):
            message["group_name"] = group_name
    wire_id = entry.get("wire_id")
    if isinstance(wire_id, str) and wire_id:
        # The Reticulum message id: how replies name this message, and
        # how reactions (which name their target by wire id) attach to
        # the right history entry.
        message["wire_id"] = wire_id
    delivered_via = entry.get("delivered_via")
    if delivered_via in ("direct", "lxmf"):
        # Which transport confirmed the delivery: kept so a retract
        # can still tell an LXMF-delivered copy from a direct one
        # after the mailbox sent record is evicted. Entries written
        # before the route was tracked carry no such key.
        message["delivered_via"] = delivered_via
    reactions = entry.get("reactions")
    if isinstance(reactions, list):
        cleaned = [_clean_stored_reaction(item) for item in reactions]
        message["reactions"] = [item for item in cleaned if item is not None]
    try:
        in_reply_to = clean_in_reply_to(entry.get("in_reply_to"))
    except ValueError:
        in_reply_to = None
    if in_reply_to is not None:
        message["in_reply_to"] = in_reply_to
    # A location pin rides on the console entry so the feed can
    # render it with an open-in-maps link; a malformed pin drops
    # instead of the entry, and a hand-edited entry keeps its text.
    location = clean_location(entry.get("location"))
    if location is not None:
        message["location"] = location
    # A shared contact card rides the same way, so the feed can
    # render it with an Add-peer action; a malformed card drops
    # instead of the entry, and a hand-edited entry keeps its text.
    contact = clean_contact(entry.get("contact"))
    if contact is not None:
        message["contact"] = contact
    # A live-beacon marker rides the same way, so the console can
    # tell a live update from a one-off pin; a malformed marker
    # drops instead of the entry.
    beacon = clean_beacon(entry.get("beacon"))
    if beacon is not None:
        message["beacon"] = beacon
    # Group-poll fields ride on the console entry so a restarted
    # console still renders its polls; a malformed field drops
    # instead of the entry, and a hand-edited entry carrying several
    # keeps none of them.
    poll_options = _clean_group_poll_options_or_none(entry.get("poll_options"))
    poll_vote = _clean_group_poll_vote_or_none(entry.get("poll_vote"))
    poll_unvote = _clean_group_poll_unvote_or_none(entry.get("poll_unvote"))
    poll_close = _clean_group_poll_target_or_none(entry.get("poll_close"))
    if sum(
        field is not None
        for field in (poll_options, poll_vote, poll_unvote, poll_close)
    ) > 1:
        poll_options = poll_vote = poll_unvote = poll_close = None
    if poll_options is not None:
        message["poll_options"] = poll_options
    if poll_options is not None and entry.get("poll_multiple") is True:
        message["poll_multiple"] = True
    if poll_vote is not None:
        message["poll_vote"] = poll_vote
    if poll_unvote is not None:
        message["poll_unvote"] = poll_unvote
    if poll_close is not None:
        message["poll_close"] = poll_close
    stored_file = _clean_stored_file(entry.get("file"))
    if stored_file is not None:
        message["file"] = stored_file
    try:
        # The writer serialises with ensure_ascii=False, so a stored
        # string that is not UTF-8 encodable (e.g. a lone surrogate from a
        # hand-edited file) would poison every later save; drop it here.
        json.dumps(message, ensure_ascii=False).encode("utf-8")
    except (UnicodeEncodeError, ValueError):
        return None
    # The hash is derived from the validated text, never trusted from
    # the file: a hand-edited messages.json that changes the text but
    # keeps the old hash must not make a changed quote look verified.
    # Records written before hashes existed get one here. It is computed
    # after the UTF-8 check above, because hashing a lone surrogate
    # would raise instead of dropping the entry.
    message["excerpt_hash"] = excerpt_hash(text)
    # Previous hashes, kept by edits so replies that quoted the message
    # before an edit still resolve; only strings survive, capped.
    hashes = entry.get("excerpt_hashes")
    if isinstance(hashes, list):
        kept = [item for item in hashes if isinstance(item, str) and item]
        if kept:
            message["excerpt_hashes"] = kept[-MAX_EXCERPT_HASHES:]
    return message


def _public_peer_info(response: Dict[str, Any]) -> Dict[str, Any]:
    """Keep only the peer-reported fields the console shows.

    The response comes from a remote node, so a field with an unexpected
    type is dropped instead of trusted.
    """
    info: Dict[str, Any] = {}
    for key in ("name", "version", "rns_version"):
        value = response.get(key)
        if isinstance(value, str):
            info[key] = value
    for key in ("protocol", "uptime", "peers"):
        value = response.get(key)
        if isinstance(value, bool):
            continue
        # NaN and infinity are not valid JSON; drop them with other bad types.
        if isinstance(value, int) or (
            isinstance(value, float) and math.isfinite(value)
        ):
            info[key] = value
    lxmf = response.get("lxmf")
    if isinstance(lxmf, dict) and isinstance(lxmf.get("enabled"), bool):
        info["lxmf_enabled"] = lxmf["enabled"]
    return info


def _apply_edit(message: Dict[str, Any], text: str, edited_at: float) -> bool:
    """Apply an edit to one history entry unless it is not newer.

    Returns ``False`` (leaving the entry alone) when the entry already
    carries an edit at or after ``edited_at``.  The previous excerpt
    hash is kept (capped) so replies that quoted the message before
    the edit still resolve.
    """
    previous = message.get("edited_at")
    if (
        isinstance(previous, (int, float))
        and not isinstance(previous, bool)
        and edited_at <= float(previous)
    ):
        return False
    previous_hash = message.get("excerpt_hash")
    if isinstance(previous_hash, str) and previous_hash:
        hashes = message.get("excerpt_hashes")
        kept = (
            [item for item in hashes if isinstance(item, str)]
            if isinstance(hashes, list)
            else []
        )
        if previous_hash not in kept:
            kept.append(previous_hash)
        message["excerpt_hashes"] = kept[-MAX_EXCERPT_HASHES:]
    message["text"] = text
    message["edited_at"] = edited_at
    message["excerpt_hash"] = excerpt_hash(text)
    return True


def _stored_group_matches(groups: GroupStore, query: str) -> bool:
    """True when any stored group matches *query* by id, id prefix, or name.

    Mirrors :meth:`tau.groups.GroupStore.find`: a full id matches by
    lookup, a shorter query by exact (case-insensitive) name or by an
    id prefix of at least four characters.  Used to tell an ambiguous
    lookup apart from one that found nothing at all.  Mirrors
    :func:`tau.cli._stored_group_matches`.
    """
    needle = query.strip()
    if len(needle) == 32:
        return groups.get(needle) is not None
    lowered = needle.lower()
    for group in groups.list_groups():
        if group["name"].casefold() == needle.casefold():
            return True
        if len(needle) >= 4 and group["id"].startswith(lowered):
            return True
    return False


def _ignored_id_for_query(
    ignored_ids: FrozenSet[str], query: str
) -> Optional[str]:
    """The ignored id *query* names when no stored group record does.

    Accepts a full 32-character id or a unique id prefix of at least
    four characters, as :meth:`tau.groups.GroupStore.find` does.
    Returns ``None`` when nothing matches; raises :class:`ValueError`
    when a prefix matches several ignored ids.  Mirrors
    :func:`tau.cli._ignored_id_for_query`.
    """
    needle = query.strip().lower()
    if len(needle) == 32:
        return needle if needle in ignored_ids else None
    if len(needle) < 4:
        return None
    matches = sorted(
        group_id for group_id in ignored_ids if group_id.startswith(needle)
    )
    if len(matches) > 1:
        raise ValueError(
            f"{len(matches)} ignored groups match the id prefix {query!r}"
        )
    return matches[0] if matches else None


class WebBridge:
    """Expose a :class:`TauNode` over a loopback HTTP API.

    Inbound and outbound messages shown by the console are persisted to
    ``messages.json`` in the node data directory (when the node has one),
    so history survives a restart; without a data directory the bridge
    keeps messages in memory only.
    """

    def __init__(
        self,
        node: TauNode,
        *,
        host: str = DEFAULT_WEB_HOST,
        port: int = DEFAULT_WEB_PORT,
        web_dir: Optional[Path] = None,
        allow_remote: bool = False,
        trusted_proxies: Optional[Collection[str]] = None,
    ) -> None:
        if not allow_remote and not is_loopback_host(host):
            raise WebBridgeError(
                "refusing to expose the tau console on a non-loopback address "
                "without --http-allow-remote"
            )
        self.node = node
        self.host = host
        self.port = int(port)
        self.web_dir = Path(web_dir).expanduser().resolve() if web_dir else None
        self.allow_remote = bool(allow_remote)
        # Reverse proxies that forward to this bridge: only their
        # X-Forwarded-For is honoured (see
        # _WebHandler._is_local_client), and only when the proxy is
        # listed here. Without this, every visitor through a loopback
        # proxy looks like a loopback client to the owner-only gates
        # (#821), so a proxy address is trusted only when the operator
        # names it.
        self.trusted_proxies = _parse_trusted_proxies(trusted_proxies)

        # The bridge owns the console message log, so it observes queued
        # deliveries itself; chain any delivery callback the node already
        # has instead of replacing it.
        previous_on_delivered = getattr(node, "on_delivered", None)

        def _on_delivered(message_id: str) -> None:
            try:
                if callable(previous_on_delivered):
                    previous_on_delivered(message_id)
            finally:
                # A failing previous callback must not lose the status
                # update; the exception propagates to the node's callback
                # guard, which logs it like any other user-callback failure.
                self.record_delivery(message_id)

        node.on_delivered = _on_delivered

        # Same chaining for read receipts: the bridge flips the console
        # record to "read" when the sender's node reports one.
        previous_on_read = getattr(node, "on_read", None)

        def _on_read(receipt: Dict[str, Any]) -> None:
            try:
                if callable(previous_on_read):
                    previous_on_read(receipt)
            finally:
                self.record_read(
                    receipt.get("reader", ""),
                    receipt.get("ids", []),
                    receipt.get("read_at", time.time()),
                )

        node.on_read = _on_read
        # Reactions arrive on the same node callback pattern: chain any
        # reaction callback the node already has, then annotate the
        # console history entry the reaction targets.
        previous_on_reaction = getattr(node, "on_reaction", None)

        def _on_reaction(record: Dict[str, Any]) -> None:
            try:
                if callable(previous_on_reaction):
                    previous_on_reaction(record)
            finally:
                self.record_reaction(record)

        node.on_reaction = _on_reaction

        # Typing events are ephemeral: nothing is recorded, and they are
        # not kept in the replay history either, so refreshes cannot push
        # durable events out of it. They reach only the live console.
        previous_on_typing = getattr(node, "on_typing", None)

        def _on_typing(event: Dict[str, Any]) -> None:
            try:
                if callable(previous_on_typing):
                    previous_on_typing(event)
            finally:
                self.bus.publish_live({"type": "typing", **event})

        node.on_typing = _on_typing

        # Beacon updates arrive on the same node callback pattern:
        # chain any callback the node already has, then record the
        # update in the console history like any other sent message
        # (see :meth:`record_beacon_update`).  The callback runs in
        # the mail loop for later updates as well as for the first
        # one, so the sender's thread shows every update, not just
        # the one the start call sent.
        previous_on_beacon_update = getattr(node, "on_beacon_update", None)

        def _on_beacon_update(
            beacon: Beacon, result: Dict[str, Any]
        ) -> None:
            try:
                if callable(previous_on_beacon_update):
                    previous_on_beacon_update(beacon, result)
            finally:
                self.record_beacon_update(beacon, result)

        node.on_beacon_update = _on_beacon_update

        # Edits arrive on the same node callback pattern: chain any edit
        # callback the node already has, then update the console history
        # entry the edit targets.
        previous_on_edit = getattr(node, "on_edit", None)

        def _on_edit(record: Dict[str, Any]) -> None:
            try:
                if callable(previous_on_edit):
                    previous_on_edit(record)
            finally:
                self.record_edit(record)

        node.on_edit = _on_edit

        self.bus = EventBus()
        self._lock = threading.Lock()
        # A full-store audit verifies every signature, so only one runs
        # at a time; a second caller is told the audit is busy instead
        # of queuing behind it and stalling the console's worker threads.
        self._verify_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._save_lock = threading.Lock()
        # Serialises concurrent renames so a second rename cannot read
        # the old name, persist it, and leave disk and the live node split.
        self._rename_lock = threading.Lock()
        # One health check at a time: run_checks reads whole store files
        # and runs a SQLite integrity check, so concurrent scans would
        # contend with the serving node for threads, disk and CPU.
        self._doctor_lock = threading.Lock()
        # Serializes block/unblock read-modify-write cycles so concurrent
        # console requests cannot overwrite each other's changes.
        self._blocklist_lock = threading.Lock()
        self._archive_lock = threading.Lock()
        # Serializes disappearing-default read-modify-write cycles the
        # same way, so concurrent console requests cannot overwrite each
        # other's conversation.
        self._disappearing_lock = threading.Lock()
        # Serializes mute/unmute read-modify-write cycles the same way.
        self._muted_lock = threading.Lock()
        # Serializes profile read-modify-write cycles the same way, so
        # concurrent console saves cannot publish two versions at once.
        self._profile_lock = threading.Lock()
        # Serializes away-message read-modify-write cycles the same way.
        self._away_lock = threading.Lock()
        # Serializes pin/unpin read-modify-write cycles the same way.
        self._pinned_lock = threading.Lock()
        # Serializes quiet-hours read-modify-write cycles the same way.
        self._quiet_hours_lock = threading.Lock()
        # Latest reaction per (target, reactor), kept even when the target
        # is not in history yet: a reaction can beat the console append of
        # its target, and the append seeds the message from this state.
        self._reaction_state: List[Dict[str, Any]] = []
        # Unread counts are stamped with an ever-increasing revision so
        # the console can drop a queued or delayed count older than one
        # it already applied.
        self._unread_lock = threading.Lock()
        self._unread_revision = 0
        # Outbox ids reported delivered before their send was recorded;
        # send_message reconciles them when it appends the record. An
        # OrderedDict used as a bounded set (its popitem(last=False)
        # evicts the oldest report; a plain dict has no such call).
        self._early_deliveries: OrderedDict[str, None] = OrderedDict()
        # Wire ids removed from console history (by retraction or a
        # console delete).  A delivery callback already in flight when
        # the removal landed must not append the message back
        # afterwards; record_inbound drops those ids.  An OrderedDict
        # used as a bounded set, like _early_deliveries.
        self._removed_wire_ids: OrderedDict[str, None] = OrderedDict()
        # Retracted outbound sends (see MAX_RETRACTED_OUTBOUND): a
        # CLI retract that lands between the node's inbox store and
        # the bridge's append drops nothing yet, so the id (DM/file)
        # or the (group, send time) key is remembered here and the
        # later append skips it instead of resurrecting the message.
        # OrderedDicts used as bounded sets, like _removed_wire_ids.
        self._retracted_outbound_ids: OrderedDict[str, None] = OrderedDict()
        self._retracted_outbound_groups: OrderedDict[
            Tuple[str, float], None
        ] = OrderedDict()
        # Verified read receipts whose console record was not appended yet,
        # keyed by (reader, wire id); send_message reconciles them on append.
        self._early_reads: OrderedDict[Tuple[str, str], float] = OrderedDict()
        # Inbound edits whose target entry was not appended yet, keyed by
        # (sender, wire id) -> (text, edited_at); record_inbound applies
        # them when the entry arrives instead of dropping the edit.
        self._early_edits: OrderedDict[Tuple[str, str], Tuple[str, float]] = (
            OrderedDict()
        )
        # Receipt ids currently being dispatched, so overlapping triggers
        # (SSE reconnects, re-lists) do not send the same receipt twice.
        self._receipts_in_flight: Set[str] = set()
        self._messages: Deque[Dict[str, Any]] = deque(maxlen=MAX_MESSAGE_LOG)
        self._tan_posts: Deque[Dict[str, Any]] = deque(maxlen=MAX_MESSAGE_LOG)
        self._next_message_id = 1
        self._messages_path = self._resolve_messages_path()
        self._load_messages()
        self._server: Optional[_WebServer] = None
        self._thread: Optional[threading.Thread] = None
        self._closing = threading.Event()
        # Live /ws connections, guarded by _ws_lock: each handler
        # registers its per-connection stop callable here so bridge
        # shutdown can close a connection whose sender is blocked in
        # wfile.flush() for a client that stopped reading (see #425).
        self._ws_lock = threading.Lock()
        self._ws_stops: Set[Callable[[], None]] = set()
        # Backup bookkeeping, guarded by _backup_lock: archives being built,
        # archives awaiting download, and the temp paths to clean up on stop.
        self._backup_lock = threading.Lock()
        self._backup_idle = threading.Condition(self._backup_lock)
        self._backups_building = 0
        self._backup_artifacts: Set[Path] = set()
        # Pairing bundles minted for download, guarded by _backup_lock
        # like the archives: each holds the private identity, keyed by
        # token, with its download filename and expiry, and deleted on
        # download, revoke, expiry, or stop.
        self._device_bundles: Dict[str, Tuple[Path, str, float]] = {}
        # Bundles claimed for download, guarded by _backup_lock like
        # the staged map: a claimed file is still the only copy of the
        # private identity, so stop() deletes these too.
        self._device_bundles_in_flight: Set[Path] = set()
        self._started_at = time.time()

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> str:
        if self._server is not None:
            raise WebBridgeError("web bridge is already running")
        self._closing.clear()
        # A one-shot CLI retract can write its marker after the
        # load-time check but before the node takes the data-directory
        # lock; reconcile again here, once the node owns the directory
        # and no one-shot retract can be mid-flight (later retracts
        # route through the serving node and drop the entry live).
        # See the Qodo review on PR #331.
        self._reconcile_sent_retracted()
        try:
            server = _WebServer((self.host, self.port), _WebHandler)
        except OSError as exc:
            raise _web_console_bind_error(self.host, self.port, exc) from exc
        server.bridge = self
        server.daemon_threads = True
        self._server = server
        self.port = int(server.server_address[1])
        self._thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.25},
            name="tau-web",
            daemon=True,
        )
        self._thread.start()
        log.info("tau web console listening on %s", self.url)
        return self.url

    def _register_ws_connection(self, stop: Callable[[], None]) -> None:
        """Track one live /ws connection so :meth:`stop` can close it."""
        with self._ws_lock:
            self._ws_stops.add(stop)

    def _unregister_ws_connection(self, stop: Callable[[], None]) -> None:
        with self._ws_lock:
            self._ws_stops.discard(stop)

    def _close_ws_connections(self) -> None:
        """Shut down every live /ws connection.

        A sender blocked in ``wfile.flush()`` for a client that stopped
        reading reaches neither the pump's own stop path nor the
        ``closing`` flag; shutting the socket down fails the blocked
        write (and wakes the reader parked in ``read_message``) so the
        handler unwinds instead of outliving bridge shutdown.
        """
        with self._ws_lock:
            stops = list(self._ws_stops)
        for stop in stops:
            try:
                stop()
            except OSError:
                pass

    def stop(self) -> None:
        with self._backup_lock:
            self._closing.set()
        self.bus.close()
        self._close_ws_connections()
        server = self._server
        self._server = None
        if server is not None:
            server.shutdown()
            server.server_close()
        thread = self._thread
        self._thread = None
        if thread is not None:
            thread.join(timeout=3.0)
        # Request threads are daemons and may outlive this call.  Let any
        # archive build finish (so its staging file is renamed or removed),
        # then delete every archive still on disk: each holds the identity.
        with self._backup_lock:
            self._backup_idle.wait_for(
                lambda: self._backups_building == 0,
                timeout=_BACKUP_SHUTDOWN_WAIT,
            )
            leftovers = list(self._backup_artifacts)
            self._backup_artifacts.clear()
            device_leftovers = [
                path for path, _name, _expires in self._device_bundles.values()
            ]
            self._device_bundles.clear()
            device_leftovers.extend(self._device_bundles_in_flight)
            self._device_bundles_in_flight.clear()
        for path in leftovers:
            _unlink_quietly(path)
        for path in device_leftovers:
            _unlink_quietly(path)

    def finish_backup(self, path: Path) -> None:
        """Release an archive returned by :meth:`backup` and delete it."""
        with self._backup_lock:
            self._backup_artifacts.discard(path)
        _unlink_quietly(path)

    def finish_device_bundle(self, token: str) -> None:
        """Release a bundle staged by :meth:`pair_device` and delete it."""
        with self._backup_lock:
            staged = self._device_bundles.pop(token, None)
        if staged is not None:
            _unlink_quietly(staged[0])

    def finish_claimed_device_bundle(self, path: Path) -> None:
        """Remove a bundle claimed by :meth:`claim_device_bundle` and delete it."""
        with self._backup_lock:
            self._device_bundles_in_flight.discard(path)
        _unlink_quietly(path)

    def _prune_device_bundles_locked(self) -> None:
        """Delete staged bundles past expiry; caller holds ``_backup_lock``.

        A bundle whose offer expired is no longer redeemable, so its
        staged file must not linger in the temp directory waiting for
        a download that can never succeed.
        """
        now = time.time()
        expired = [
            token
            for token, (_path, _name, expires) in self._device_bundles.items()
            if expires <= now
        ]
        for token in expired:
            path, _name, _expires = self._device_bundles.pop(token)
            _unlink_quietly(path)

    # -- linked devices ----------------------------------------------------

    def _devices_registry(self) -> DeviceRegistry:
        """This node's device registry, or raise when there is none."""
        config = getattr(self.node, "config", None)
        if config is None or getattr(config, "devices_path", None) is None:
            raise WebBridgeError(
                "this node has no data directory for linked devices"
            )
        return DeviceRegistry(config.devices_path)

    def devices(self) -> Dict[str, Any]:
        """This device and the pairing offers it issued (#759).

        Mirrors ``tau devices list``: the identity hash, the
        destination, the pairing this node itself redeemed (when it
        is a second device), and every unexpired offer it minted.
        """
        from .identity import destination_hash

        identity = getattr(self.node, "identity", None)
        registry = self._devices_registry()
        return {
            "identity": identity.hexhash if identity is not None else None,
            "destination": (
                destination_hash(identity).hex()
                if identity is not None
                else None
            ),
            "paired_from": registry.paired_from,
            "issued_offers": registry.issued_offers(),
        }

    def pair_device(
        self,
        *,
        history: bool = True,
        ttl_seconds: float = DEFAULT_PAIRING_TTL_SECONDS,
    ) -> Dict[str, Any]:
        """Mint a pairing bundle for a second device, staged for download.

        The same bundle ``tau devices pair`` writes to a file
        (identity + bounded history snapshot by default, 1-hour TTL),
        recorded as an issued offer first — so a failed mint never
        leaves a redeemable bundle the console cannot see, and a
        recorded offer never points at a bundle that was never
        staged.  The bridge runs inside the serving node, so the
        instance lock is skipped: this process already holds it,
        exactly like :meth:`backup`.  Returns the token, expiry,
        history size, download URL and filename; the caller claims
        the staged file with :meth:`claim_device_bundle` and deletes
        it after the transfer attempt.
        """
        identity = getattr(self.node, "identity", None)
        if identity is None:
            raise WebBridgeError(
                "no identity yet; run `tau init` first"
            )
        registry = self._devices_registry()
        history_doc = None
        if history:
            inbox = getattr(self.node, "inbox", None)
            if inbox is not None:
                history_doc = snapshot_pairing_history(
                    inbox.export_document()
                )
        # A bad TTL or an unsignable identity raises DevicesError, a
        # ValueError, so the route reports it as a 400 like the other
        # bridge calls.
        bundle = build_pairing_bundle(
            identity, ttl_seconds=float(ttl_seconds), history=history_doc
        )
        # Stage the bundle beside nothing: the temp file is the only
        # copy, owner-only, and it is removed on any failure below so
        # a mint that never completes leaves no redeemable bundle
        # behind — the same discipline `tau devices pair` applies to
        # its staging file (see #717).
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        filename = f"tau-pairing-{bundle['token'][:8]}-{stamp}.json"
        fd, tmp_name = tempfile.mkstemp(prefix="tau-pairing-", suffix=".json")
        staging = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(
                    json.dumps(bundle, indent=2, sort_keys=True, ensure_ascii=False)
                    + "\n"
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(staging, 0o600)
        except BaseException:
            staging.unlink(missing_ok=True)
            raise
        # The shutdown check, the staged-bundle cap, the offer record and
        # the staging registration all happen under one lock section, so
        # stop() either sees this bundle to delete or the mint is refused
        # with no offer recorded.  Nothing after record_issued can fail,
        # so a recorded offer always has its staged bundle.
        with self._backup_lock:
            if self._closing.is_set():
                staging.unlink(missing_ok=True)
                raise WebBridgeError("the web console is shutting down")
            self._prune_device_bundles_locked()
            if len(self._device_bundles) >= MAX_STAGED_DEVICE_BUNDLES:
                staging.unlink(missing_ok=True)
                raise WebBridgeError(
                    "too many pairing bundles waiting for download; "
                    "try again after one expires or is downloaded"
                )
            try:
                registry.record_issued(
                    bundle["token"],
                    bundle["created_at"],
                    bundle["expires_at"],
                    owner=bundle["primary"],
                )
            except BaseException:
                staging.unlink(missing_ok=True)
                raise
            self._device_bundles[bundle["token"]] = (
                staging,
                filename,
                float(bundle["expires_at"]),
            )
        history_doc = bundle.get("history") or {}
        return {
            "token": bundle["token"],
            "expires_at": bundle["expires_at"],
            "history_messages": len(history_doc.get("messages", [])),
            "download": f"/api/devices/bundle/{bundle['token']}",
            "filename": filename,
        }

    def device_bundle(self, token: str) -> Tuple[Path, str, float]:
        """Staged bundle file, filename and expiry for *token*, or raise.

        A read-only peek for HEAD requests: it does not consume the
        bundle, so a HEAD never destroys the only copy.
        """
        with self._backup_lock:
            staged = self._device_bundles.get(token)
        if staged is None:
            raise WebBridgeError(
                "no pairing bundle staged for that token; mint a new one"
            )
        return staged

    def claim_device_bundle(self, token: str) -> Tuple[Path, str]:
        """Atomically take the staged bundle for *token* for download.

        The entry is popped under the lock before streaming, so a
        second concurrent GET for the same token gets a missing-bundle
        response instead of streaming the same single-use bundle twice.
        The claimed file is tracked in flight until the caller deletes
        it after the transfer attempt, so stop() can still clean it up
        if shutdown overlaps a stalled download.
        """
        with self._backup_lock:
            staged = self._device_bundles.pop(token, None)
            if staged is not None:
                self._device_bundles_in_flight.add(staged[0])
        if staged is None:
            raise WebBridgeError(
                "no pairing bundle staged for that token; mint a new one"
            )
        return staged[0], staged[1]

    def revoke_device_offer(self, token: str) -> Dict[str, Any]:
        """Cancel an outstanding pairing offer, like ``tau devices revoke``.

        The staged bundle for the offer is deleted with it: a revoked
        offer must not leave a downloadable copy behind.  A bundle
        file already downloaded still redeems until it expires — the
        caller must say so, like ``tau devices revoke`` does.
        """
        registry = self._devices_registry()
        revoked = registry.revoke_offer(token)
        self.finish_device_bundle(revoked["token"])
        return revoked

    # -- message history ---------------------------------------------------

    def _data_dir(self) -> Optional[Path]:
        """This node's data directory, or ``None`` for a dataless node.

        A node without a data directory (tests, embeds) has no
        ``node.json`` to read settings from or persist them to.
        """
        data_dir = getattr(self.node, "data_dir", None)
        if data_dir is None:
            config = getattr(self.node, "config", None)
            data_dir = getattr(config, "data_dir", None)
        if data_dir is None:
            return None
        return Path(data_dir)

    def settings(self) -> Dict[str, Any]:
        """This node's own settings, as ``tau config`` manages them.

        Read live from ``node.json`` on every call, so a change made on
        the CLI is reflected by the next console read without a restart
        — and a change made here is picked up by the running node the
        same way, since it re-reads these keys on every use.
        """
        data_dir = self._data_dir()
        if data_dir is None:
            raise WebBridgeError("this node has no data directory")
        return {
            "accept_files": accept_files_enabled(data_dir),
            "send_read_receipts": send_read_receipts_enabled(data_dir),
            "tan_sync_depth": tan_sync_depth(data_dir),
            "announce_interval": announce_interval(data_dir),
        }

    def update_setting(
        self, setting: str, value: Union[bool, int, float]
    ) -> Dict[str, Any]:
        """Change one node setting and return the fresh settings.

        Only the keys ``tau config`` manages are accepted.  Boolean
        settings take a real boolean — anything else is a client
        error, not a value to coerce — and ``tan_sync_depth`` takes
        the integer 1 or 2 (a boolean is not an integer here, even
        though Python subclasses it). ``announce_interval`` takes a
        number of seconds, 0 or more (0 disables automatic
        announces). The write keeps the other settings (and the
        node's name) in place.
        """
        if setting == "tan_sync_depth":
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value not in (1, 2)
            ):
                raise ValueError("setting 'tan_sync_depth' must be 1 or 2")
        elif setting == "announce_interval":
            error = ValueError(
                "setting 'announce_interval' must be 0 or more seconds"
            )
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise error
            try:
                value = float(value)
            except OverflowError:
                # An oversized JSON integer cannot be a valid interval.
                raise error from None
            if (
                not math.isfinite(value)
                or value < 0
                or value > ANNOUNCE_INTERVAL_MAX
            ):
                raise error
        elif setting in ("accept_files", "send_read_receipts"):
            if not isinstance(value, bool):
                raise ValueError(f"setting {setting!r} must be true or false")
        else:
            raise ValueError(f"unknown setting {setting!r}")
        data_dir = self._data_dir()
        if data_dir is None:
            raise WebBridgeError("this node has no data directory")
        set_node_setting(data_dir, setting, value)
        return self.settings()

    def _resolve_messages_path(self) -> Optional[Path]:
        """Data-dir path for persisted message history, or ``None``.

        A node without a data directory (tests, embeds) keeps messages in
        memory only.
        """
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / MESSAGES_FILE_NAME

    def _load_messages(self) -> None:
        """Load persisted message history into the in-memory log."""
        path = self._messages_path
        if path is None:
            return
        raw = read_json(path, default=None)
        if not isinstance(raw, dict):
            return
        entries = raw.get("messages")
        if not isinstance(entries, list):
            return
        loaded = []
        for entry in entries:
            message = _clean_stored_message(entry)
            if message is not None:
                loaded.append(message)
        loaded = loaded[-MAX_MESSAGE_LOG:]
        # Disappearing messages whose deadline passed are gone for good:
        # drop them here (and persist the purge below) so a restarted
        # console never resurrects them.
        now = time.time()
        kept = [
            message
            for message in loaded
            if message.get("expires_at") is None
            or float(message["expires_at"]) > now
        ]
        purged = len(loaded) - len(kept)
        loaded = kept
        # Own sent messages retracted while `tau serve` was down carry
        # a durable marker in the mailbox (see
        # Mailbox.record_sent_retraction): the CLI could not reach the
        # console log then, so drop those outbound entries here, or a
        # restarted console resurrects a message the inbox no longer
        # has.  Inbound entries never match — a sent marker names this
        # node's own message — and the ids are deliberately not added
        # to the inbound removal set, so a peer reusing a retracted
        # sent id cannot hide a later inbound message.
        mailbox = getattr(self.node, "mailbox", None)
        dropped_retracted = 0
        if mailbox is not None:
            # Read under the mailbox transaction so a marker written
            # by a one-shot `tau retract` after this process started
            # is visible instead of a stale snapshot.
            with mailbox.transaction():
                kept = [
                    message
                    for message in loaded
                    if not self._is_sent_retracted_entry(message, mailbox)
                ]
            dropped_retracted = len(loaded) - len(kept)
            loaded = kept
        self._messages.extend(loaded)
        saved_next = raw.get("next_message_id")
        max_id = max((message["id"] for message in loaded), default=0)
        if isinstance(saved_next, int) and not isinstance(saved_next, bool):
            self._next_message_id = max(saved_next, max_id + 1, 1)
        else:
            self._next_message_id = max(max_id + 1, 1)
        if purged or dropped_retracted:
            self._save_messages()

    def _is_sent_retracted_entry(self, message: Dict[str, Any], mailbox: Any) -> bool:
        """True when a loaded outbound entry carries a sent-retraction marker.

        A DM entry matches by wire id; a group entry matches by group
        and shared send time, since legs carry different wire ids.
        Anything else — inbound entries, entries without an id — never
        matches.
        """
        if message.get("direction") != "out":
            return False
        group = message.get("group")
        if isinstance(group, str) and group:
            sent_at = message.get("sent_at")
            if isinstance(sent_at, (int, float)) and not isinstance(
                sent_at, bool
            ):
                return bool(
                    mailbox.is_sent_group_retracted(group, float(sent_at))
                )
            return False
        wire_id = message.get("wire_id")
        if isinstance(wire_id, str) and wire_id:
            return bool(mailbox.is_sent_retracted(wire_id))
        return False

    def _reconcile_sent_retracted(self) -> None:
        """Drop outbound entries covered by sent-retraction markers.

        Second-chance pass for the startup race (see :meth:`start`):
        the load-time check runs before the node takes the
        data-directory lock, so a marker written by a one-shot CLI
        retract in between would otherwise stay visible for the whole
        session.  Best-effort per entry — a console that cannot drop
        its copy only logs — so a disk error never fails startup.
        """
        mailbox = getattr(self.node, "mailbox", None)
        if mailbox is None:
            return
        with mailbox.transaction():
            with self._lock:
                dropped = [
                    message
                    for message in self._messages
                    if self._is_sent_retracted_entry(message, mailbox)
                ]
        for entry in dropped:
            try:
                self._remove_history_entry(
                    entry["id"],
                    entry,
                    publish_unread=True,
                    remember_wire_id=False,
                )
            except Exception:  # pragma: no cover - console callback
                log.warning(
                    "could not drop retracted message from console",
                    exc_info=True,
                )

    def _save_messages(self, *, strict: bool = False) -> None:
        """Persist the current message log to ``messages.json``.

        Saves are serialised through ``_save_lock`` and the snapshot is
        taken inside it, so a slow write can never let an older snapshot
        overwrite a newer one: the last save to finish always holds the
        newest log. A failed write only logs a warning: the messages are
        already in memory, and a full disk (or an unencodable record) must
        never break sending or receiving. ``strict`` callers (deletion)
        need the write to have landed, so they get the error instead.
        """
        path = self._messages_path
        if path is None:
            return
        with self._save_lock:
            self._save_messages_locked(strict=strict)

    def _save_messages_locked(self, *, strict: bool = False) -> None:
        """Write the current log; the caller holds ``_save_lock``.

        Split out so a deletion can hold the save lock across removal,
        strict persistence and failure rollback: no other save can
        persist the transiently deleted deque in between.
        """
        path = self._messages_path
        if path is None:
            return
        with self._lock:
            messages = list(self._messages)
            next_id = self._next_message_id
        try:
            atomic_write_json(
                path,
                {"messages": messages, "next_message_id": next_id},
                mode=0o600,
            )
        except (OSError, ValueError) as exc:
            if strict:
                raise
            log.warning(
                "Could not persist message history to %s: %s", path, exc
            )

    @property
    def url(self) -> str:
        host = self.host
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        return f"http://{host}:{self.port}/"

    @property
    def closing(self) -> bool:
        return self._closing.is_set()

    # -- node callbacks ----------------------------------------------------

    def _local_peer_payload(
        self, peer: Peer, *, include_note: bool = False
    ) -> Dict[str, Any]:
        # local_dict: the console replaces its record with this payload, so
        # it must carry the same trust fields — a public_dict payload would
        # silently drop the verified badge and any key-change warning.
        # The private note is included only on request: peer events go to
        # every connected console, including remote ones, so they never
        # carry notes — only a loopback-only reply (the note endpoint) or
        # a loopback-gated listing does.
        payload = peer.local_dict(include_note=include_note)
        # Annotate like the snapshot does, so a live update or alias
        # response does not erase the frontend's blocked badge or the
        # lookalike warning.  The collision uses the same note boundary
        # as the snapshot, so a live event never reveals a note-only contact.
        collided = self.node.registry.lookalike_for(peer, include_notes=include_note)
        payload["lookalike_of"] = (
            collided.display_name if collided is not None else None
        )
        blocklist = getattr(self.node, "blocklist", None)
        payload["blocked"] = bool(
            blocklist is not None and blocklist.is_blocked(payload.get("destination"))
        )
        payload["profile"] = self._peer_profile(peer)
        return payload

    def _peer_profile(self, peer: Peer) -> Optional[Dict[str, Any]]:
        """The stored public profile for *peer*, display-ready or None.

        A node-like without a profile store (e.g. in tests) simply has
        no profiles, mirroring :meth:`peers` returning [] when the
        registry cannot be read.
        """
        store = getattr(self.node, "profile_store", None)
        if store is None:
            return None
        try:
            doc = store.get(peer.hexhash)
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read profile for %s", peer.hexhash, exc_info=True)
            return None
        return public_profile(doc)

    def record_peer(self, peer: Peer) -> None:
        self.bus.publish({"type": "peer", "peer": self._local_peer_payload(peer)})

    def _refresh_lookalike_neighbours(
        self, changed: Peer, *previous_names: Optional[str]
    ) -> None:
        """Re-publish peers whose lookalike state *changed* may have affected.

        A lookalike warning depends on other peers' aliases and
        verification, so editing one contact changes the rows of peers
        announcing the same name.  Those rows are republished here, using
        the names *changed* carries now or carried before (*previous_names*).
        """
        names = {
            name.casefold()
            for name in (changed.name, changed.alias, *previous_names)
            if name and name.casefold() != "unknown"
        }
        if not names:
            return
        for other in self.node.registry.all():
            if other.destination_hash == changed.destination_hash:
                continue
            if other.name.casefold() in names:
                self.record_peer(other)

    def _remember_removed_wire_id(self, wire_id: str) -> None:
        """Remember a wire id whose console entry is gone (caller holds the lock).

        A delivery callback already in flight when the entry was
        removed must not append the message back afterwards; see
        :meth:`record_inbound`.  Bounded: the oldest ids evict first.
        """
        self._removed_wire_ids[wire_id] = None
        while len(self._removed_wire_ids) > MAX_REMOVED_WIRE_IDS:
            self._removed_wire_ids.popitem(last=False)

    def _remember_retracted_outbound_id(self, wire_id: str) -> None:
        """Remember a retracted outbound DM/file id (caller holds the lock).

        A send whose console append is still in flight when the
        retraction lands must not append the message afterwards; see
        :meth:`_append_message`.  Bounded: the oldest ids evict
        first.  Kept apart from the inbound removal set on purpose:
        this set only ever suppresses outbound appends, so a peer
        reusing a retracted sent id cannot hide a later inbound
        message.
        """
        self._retracted_outbound_ids[wire_id] = None
        while len(self._retracted_outbound_ids) > MAX_RETRACTED_OUTBOUND:
            self._retracted_outbound_ids.popitem(last=False)

    def _remember_retracted_outbound_group(
        self, group: str, sent_at: float
    ) -> None:
        """Remember a retracted outbound group send (caller holds the lock).

        Keyed by the group id and the send's shared wire time, the
        same key :meth:`delete_sent_group` matches legs by — legs
        carry different wire ids, so no single id names the send.
        Bounded: the oldest keys evict first.
        """
        self._retracted_outbound_groups[(group, float(sent_at))] = None
        while len(self._retracted_outbound_groups) > MAX_RETRACTED_OUTBOUND:
            self._retracted_outbound_groups.popitem(last=False)

    def record_inbound(
        self, record: Dict[str, Any], *, publish: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Record an inbound message in the console history.

        With ``publish`` the entry is also fanned out live on the bus
        (and a read receipt is sent when a console is subscribed);
        with ``publish=False`` only the history write happens.  The
        node uses the record-only form when a delivery's live event
        is withheld — the copy is in the inbox and marked seen, and
        ``messages()`` reads only this history, so skipping the
        write would leave it invisible in the console.
        """
        peer_hash = str(record.get("destination") or "")
        peer_name = str(record.get("from") or "")
        if not peer_name or peer_name == "unknown":
            peer_name = short_hash(peer_hash) if peer_hash else "unknown"
        group = record.get("group") if record.get("kind") == "group" else None
        expires_at = record.get("expires_at")
        if not isinstance(expires_at, (int, float)) or isinstance(expires_at, bool):
            expires_at = None
        wire_id = record.get("id")
        message = self._append_message(
            direction="in",
            peer=peer_hash or None,
            peer_name=sanitize_name(peer_name, fallback="unknown"),
            text=str(record.get("text") or ""),
            sent_at=_as_float(record.get("sent_at")),
            received_at=_as_float(record.get("received_at"), default=time.time()),
            status="received",
            group=group if isinstance(group, str) else None,
            group_name=(
                str(record.get("group_name") or "")
                if isinstance(record.get("group_name"), str)
                else None
            ),
            expires_at=float(expires_at) if expires_at is not None else None,
            wire_id=wire_id if isinstance(wire_id, str) else None,
            in_reply_to=record.get("in_reply_to"),
            file=record.get("file"),
            poll_options=record.get("poll_options"),
            poll_multiple=record.get("poll_multiple"),
            poll_vote=record.get("poll_vote"),
            poll_unvote=record.get("poll_unvote"),
            poll_close=record.get("poll_close"),
            location=record.get("location"),
            reject_removed_wire_id=True,
        )
        if message is None:
            # A retraction (or console delete) already removed this
            # message; the delivery callback was in flight when it
            # landed, and appending now would resurrect it after a
            # successful retraction.
            return None
        # A location pin and a live-beacon marker ride on the entry
        # so the feed can render the pin with its map link and tell
        # a live update from a one-off pin; a malformed value drops
        # instead of the entry (the message is still readable).
        # The append itself carries neither (see
        # :meth:`_append_message`), so they are attached here and
        # saved, like the reaction overlay below.
        attached = False
        location = clean_location(record.get("location"))
        if location is not None and message.get("location") != location:
            message["location"] = location
            attached = True
        contact = clean_contact(record.get("contact"))
        if contact is not None and message.get("contact") != contact:
            message["contact"] = contact
            attached = True
        marker = clean_beacon(record.get("beacon"))
        if marker is not None and message.get("beacon") != marker:
            message["beacon"] = marker
            attached = True
        if attached:
            self._save_messages()
        # An edit that overtook this callback was buffered by record_edit;
        # apply it now so the appended entry shows the current text.
        if isinstance(wire_id, str) and peer_hash:
            with self._lock:
                pending = self._early_edits.pop((peer_hash, wire_id), None)
                applied = pending is not None and _apply_edit(
                    message, pending[0], pending[1]
                )
            if applied:
                self._save_messages()
        # A group reaction can arrive before its target copy: the inbox
        # retargets it onto this copy when it lands (see
        # Inbox.append_group_message), but the bridge's own cache still
        # names the foreign wire id, so _append_message seeds nothing
        # from it.  Overlay the inbox's reactions for this wire id as
        # well — the inbox is the durable authority, as in the snapshot
        # read — so the live event carries them.  The roster filter
        # below still runs over the merged set.  Read through the same
        # helper the snapshot read uses, so a reaction another process
        # wrote to inbox.json is visible here too.
        group_id = message.get("group")
        reactions_before = list(message.get("reactions") or [])
        if isinstance(group_id, str) and group_id:
            wire_id = message.get("wire_id")
            if isinstance(wire_id, str) and wire_id:
                stored = self._inbox_reactions_by_target().get(wire_id) or []
                if stored:
                    message = self._with_inbox_reactions(
                        message, {wire_id: stored}
                    )
        # A voided reaction the bridge never heard about can still be
        # seeded from the cache into a fresh entry; the roster filters
        # it here, as the snapshot read and the import publish do, so
        # the stored entry and (when published) the live event are
        # both clean.
        if isinstance(group_id, str) and group_id and message.get("reactions"):
            groups = getattr(self.node, "groups", None)
            if groups is not None:
                rosters = pinned_rosters(groups, [group_id])
                message["reactions"] = visible_reactions(
                    message["reactions"], rosters.get(group_id)
                )
        if message.get("reactions") != reactions_before:
            # The overlay and filter above ran after _append_message
            # saved, so persist the entry as published; otherwise a
            # restart reloads it without the reactions until a later
            # save.
            self._save_messages()
        # A group poll's tally derives from the inbox's group history,
        # like the reactions above: attach it so the live event and
        # the stored entry both carry the current count.  A vote or
        # close arriving here also refreshes the poll it names — the
        # feed re-reads the tally on its next snapshot, and the live
        # event for the vote itself is hidden by the console.
        if isinstance(group_id, str) and group_id:
            overlay = self._group_poll_records({group_id})
            wire_id = message.get("wire_id")
            if isinstance(wire_id, str) and wire_id:
                matched = overlay.get((group_id, wire_id))
                if matched is not None and "poll" in matched:
                    message["poll"] = matched["poll"]
                    self._save_messages()
        if not publish:
            return message
        # The node appends to its inbox before this callback runs, so
        # the unread total already includes the new message.
        self.bus.publish(
            {"type": "message", "message": message, "unread": self.unread()}
        )
        # A live console is showing the thread view, so this message
        # counts as displayed: send its read receipt.  With nobody
        # subscribed the receipt waits for a snapshot serve instead.
        if self.bus.subscriber_count():
            self.mark_displayed_read()
        return message

    def _delivery_route(self, message_id: str) -> Optional[str]:
        """Which transport confirmed a delivery, if it is known.

        Read from the mailbox sent record: ``"direct"`` or ``"lxmf"``.
        ``None`` when the record is gone (evicted) or was written
        before the route was tracked — the caller keeps the previous
        behavior in that case.
        """
        mailbox = getattr(self.node, "mailbox", None)
        if mailbox is None:
            return None
        record = mailbox.sent_record(message_id)
        if record is None:
            return None
        via = record.get("delivered_via")
        return via if via in ("direct", "lxmf") else None

    def record_delivery(self, mail_id: str) -> Optional[Dict[str, Any]]:
        """Mark a queued outbound message delivered.

        Called when the node reports that an outbox entry reached its
        recipient. The matching console record (by the outbox id stored
        at send time) flips from ``queued`` to ``delivered`` and the
        console is told live, so the feed updates in place. A report
        that arrives before the send is recorded (queueing starts a
        flush that can deliver first) is buffered and reconciled when
        the record is appended, so it is never lost; reports for mail
        this bridge never recorded — queued from the CLI, or from
        before this was tracked — simply age out of that buffer.
        """
        updated: Optional[Dict[str, Any]] = None
        # The route read takes the mailbox lock, so fetch it before
        # any bridge lock: an inbound retraction takes the locks in
        # the opposite order (mailbox transaction, then the bridge
        # lock through on_retract), and the two paths would deadlock
        # if they overlapped.
        route = self._delivery_route(mail_id)
        with self._send_lock:
            with self._lock:
                for message in self._messages:
                    if (
                        message.get("direction") == "out"
                        and message.get("status") == "queued"
                        and message.get("mail_id") == mail_id
                    ):
                        message["status"] = "delivered"
                        # Stamp the route on the entry itself: the
                        # mailbox sent record can be evicted while
                        # this entry remains retractable, and only the
                        # entry outlives that eviction.
                        if route is not None:
                            message["delivered_via"] = route
                        updated = dict(message)
                        break
                if updated is None:
                    # A second confirmation (LXMF after a direct
                    # delivery) finds the entry already delivered:
                    # keep the route honest — "lxmf" is sticky, or a
                    # later retract would read the stale "direct"
                    # route and miss the recipient's lxmf: copy.
                    for message in self._messages:
                        if (
                            message.get("direction") == "out"
                            and message.get("status")
                            in ("delivered", "read")
                            and message.get("mail_id") == mail_id
                        ):
                            if (
                                route == "lxmf"
                                and message.get("delivered_via")
                                != "lxmf"
                            ):
                                message["delivered_via"] = "lxmf"
                                updated = dict(message)
                            break
                if updated is None:
                    self._early_deliveries[mail_id] = None
                    while len(self._early_deliveries) > MAX_EARLY_DELIVERIES:
                        self._early_deliveries.popitem(last=False)
                else:
                    self._early_deliveries.pop(mail_id, None)
        if updated is None:
            return None
        # Persist the flip like any other log change, so a restart does
        # not resurrect the message as queued.
        self._save_messages()
        return self._publish_message_updated(updated)

    def record_read(
        self,
        reader_hash: str,
        message_ids: List[str],
        read_at: float,
    ) -> List[Dict[str, Any]]:
        """Mark outbound messages read from a verified receipt.

        Only records for this reader, still showing ``queued`` or
        ``delivered``, flip to ``read``; a record already read keeps
        the earliest read time.  Returns the updated records.
        """
        wanted = set(message_ids)
        matched: Set[str] = set()
        updated: List[Dict[str, Any]] = []
        with self._send_lock:
            with self._lock:
                for message in self._messages:
                    if message.get("direction") != "out" or (
                        message.get("peer") != reader_hash
                    ):
                        continue
                    # Queued records are named by their outbox id and
                    # every record by its wire id; a receipt names the
                    # wire id, which for queued mail is the outbox id.
                    record_id = message.get("wire_id") or message.get("mail_id")
                    if record_id not in wanted:
                        continue
                    matched.add(record_id)
                    if message.get("status") == "read":
                        continue
                    message["status"] = "read"
                    message["read_at"] = float(read_at)
                    updated.append(dict(message))
                # A receipt can beat the console record: send_message
                # registers the send before the record is appended.  Keep
                # the read so the record picks it up when it is appended.
                for mail_id in wanted - matched:
                    self._early_reads[(reader_hash, mail_id)] = float(read_at)
                    while len(self._early_reads) > MAX_EARLY_DELIVERIES:
                        self._early_reads.popitem(last=False)
        if not updated:
            return updated
        self._save_messages()
        return [self._publish_message_updated(message) for message in updated]

    def mark_displayed_read(self) -> None:
        """Send read receipts for inbound messages shown in the thread view.

        Best-effort and asynchronous: receipt delivery must never
        block the console.  Only messages the inbox has not already
        stamped as receipted are covered, so a reconnect or a re-list
        never re-sends a receipt.  A node that opted out sends none.
        """
        node = self.node
        if node is None or not getattr(node, "read_receipts_enabled", True):
            return
        inbox = getattr(node, "inbox", None)
        if inbox is None:
            return
        with self._lock:
            pending = [
                dict(message)
                for message in self._messages
                if message.get("direction") == "in"
                and (message.get("wire_id") or message.get("mail_id"))
            ]
        if not pending:
            return
        try:
            # A one-shot `tau messages` may have stamped receipts on
            # disk since this node's copy was loaded.
            inbox.reload()
            wanted = {entry["id"] for entry in inbox.unreceipted()}
        except Exception:
            log.debug("Could not list unreceipted messages", exc_info=True)
            return
        by_peer: Dict[str, List[str]] = {}
        for message in pending:
            mail_id = message.get("wire_id") or message["mail_id"]
            if mail_id not in wanted:
                continue
            peer = message.get("peer")
            if not isinstance(peer, str) or not peer:
                continue
            ids = by_peer.setdefault(peer, [])
            if mail_id not in ids:
                ids.append(mail_id)
        if not by_peer:
            return
        # Stamp the displayed messages read before dispatch: a send that
        # fails then stays owed, so the serving node's sweep retries it.
        try:
            inbox.mark_read([mid for ids in by_peer.values() for mid in ids])
        except Exception:
            log.debug("Could not stamp displayed messages read", exc_info=True)
        # Claim the ids before the thread starts, so a second trigger that
        # runs while this one is still sending does not dispatch them again.
        claimed: Dict[str, List[str]] = {}
        with self._lock:
            for peer_hash, ids in by_peer.items():
                fresh = [mid for mid in ids if mid not in self._receipts_in_flight]
                if fresh:
                    self._receipts_in_flight.update(fresh)
                    claimed[peer_hash] = fresh
        if not claimed:
            return
        claimed_ids = [mid for ids in claimed.values() for mid in ids]

        def _send() -> None:
            try:
                for peer_hash, ids in claimed.items():
                    try:
                        result = node.send_read_receipts(peer_hash, ids)
                    except Exception:
                        log.debug(
                            "Could not send read receipt to %s",
                            peer_hash,
                            exc_info=True,
                        )
                        continue
                    handled = result.get("ids") or []
                    if handled:
                        try:
                            inbox.mark_receipt_sent(handled)
                        except Exception:
                            log.debug("Could not stamp read receipts", exc_info=True)
            finally:
                with self._lock:
                    self._receipts_in_flight.difference_update(claimed_ids)

        threading.Thread(
            target=_send, name="tau-read-receipts", daemon=True
        ).start()

    def _publish_message_updated(
        self, message: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Annotate one history entry like :meth:`messages` does, then publish it.

        The entry is copied, overlaid with the node inbox's reaction
        and pin state (which holds CLI-made reactions the bridge never
        heard live), and group-filtered like the listing — so a live tab
        never loses reactions when a ``message_updated`` event replaces
        its bubble, and a pinned bubble never reads as unpinned.
        Returns the annotated copy.
        """
        annotated = self._inbox_annotated(message)
        self.bus.publish({"type": "message_updated", "message": annotated})
        return annotated

    def record_reaction(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Attach a reaction to the console history entry it targets.

        Reactions name their target by wire id, which history entries
        now carry.  Per (message, reactor) the latest reaction wins —
        the same resolution as the inbox — and an empty token retracts.
        A reaction whose target is not in this console's history (sent
        from the CLI, or predating wire ids) is dropped: the node inbox
        still keeps it, so ``tau messages`` shows it.  The updated
        entry is re-sent as ``message_updated``, which the console
        already renders in place.
        """
        target = record.get("target")
        token = record.get("reaction")
        reactor = record.get("destination")
        name = record.get("from")
        if (
            not isinstance(target, str)
            or not target
            or not isinstance(reactor, str)
            or not reactor
            or not isinstance(token, str)
        ):
            return None
        entry = {
            "target": target,
            "destination": reactor,
            "reaction": token,
            "from": name if isinstance(name, str) else "unknown",
            "sent_at": _as_float(record.get("sent_at")),
            "id": record.get("id") if isinstance(record.get("id"), str) else None,
        }
        updated: Optional[Dict[str, Any]] = None
        with self._lock:
            if not merge_reaction(self._reaction_state, entry):
                return None
            self._reaction_state = self._reaction_state[-MAX_REACTIONS:]
            for message in self._messages:
                if message.get("wire_id") != target:
                    continue
                message["reactions"] = _with_reaction(
                    message.get("reactions") or [], reactor, entry
                )
                # A reaction can reach this callback after its target
                # was appended — it passed the handler's final lookup
                # before the copy arrived — and the merge above does
                # not check the roster.  Filter the live entry here,
                # as the snapshot read and the import publish already
                # do, so the message_updated event never carries a
                # non-member's reaction to the live console.
                group_id = message.get("group")
                if (
                    isinstance(group_id, str)
                    and group_id
                    and message.get("reactions")
                ):
                    groups = getattr(self.node, "groups", None)
                    if groups is not None:
                        rosters = pinned_rosters(groups, [group_id])
                        message["reactions"] = visible_reactions(
                            message["reactions"], rosters.get(group_id)
                        )
                updated = dict(message)
                break
        if updated is None:
            return None
        self._save_messages()
        return self._publish_message_updated(updated)

    def record_edit(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Apply an edit to the console history entry it targets.

        Edits name their target by wire id, like reactions — and, like
        reactions, by conversation side: an inbound edit (the default)
        names the sender as ``destination`` and may only rewrite their
        inbound entry; a local edit passes ``direction="out"`` and the
        recipient, and rewrites only our own sent entry.  Matching by
        wire id alone would let a peer reuse one of our ids and
        overwrite a different message.  The entry's text is replaced
        and ``edited_at`` stamped, so the console shows the new text
        with an edited marker; the excerpt hash is recomputed from the
        new text, and the previous hash is kept so replies that quoted
        it before the edit still resolve.  A stale edit — one whose
        ``edited_at`` does not beat the entry's — is dropped, so a
        replayed older edit cannot rewind a newer one.  An edit whose
        target is not in this console's history yet is buffered: the
        edit can overtake the callback that appends its target, and
        record_inbound applies the newest buffered edit when the entry
        arrives instead of dropping it.  (An edit for a message this
        console never shows — sent from the CLI, or predating wire ids
        — still drops: the node inbox keeps it, so ``tau messages``
        shows it.)  The updated entry is re-sent as ``message_updated``,
        which the console already renders in place; the published copy
        carries the inbox reaction overlay, like :meth:`messages` does,
        so a CLI-made reaction is not lost when the bubble is replaced.
        An inbound edit whose sender is blocked by the time it is
        applied is stored — unblocking restores the updated history —
        but its text is not fanned out live while the block stands.
        """
        target = record.get("target")
        text = record.get("text")
        raw_edited_at = record.get("edited_at")
        if (
            not isinstance(target, str)
            or not target
            or not isinstance(text, str)
            or not text
            or not isinstance(raw_edited_at, (int, float))
            or isinstance(raw_edited_at, bool)
        ):
            return None
        try:
            edited_at = float(raw_edited_at)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(edited_at):
            return None
        # The edit is scoped to one conversation side: an inbound edit
        # (the default) names the sender as ``destination`` and may only
        # rewrite their inbound entry; a local edit passes
        # ``direction="out"`` and the recipient, and rewrites only our
        # own sent entry.
        direction = record.get("direction", "in")
        peer = record.get("destination")
        if direction not in ("in", "out") or not isinstance(peer, str) or not peer:
            return None
        updated: Optional[Dict[str, Any]] = None
        with self._lock:
            for message in self._messages:
                if (
                    message.get("wire_id") != target
                    or message.get("direction") != direction
                    or message.get("peer") != peer
                ):
                    continue
                if not _apply_edit(message, text, edited_at):
                    return None
                updated = dict(message)
                break
            if updated is None and direction == "in":
                # The edit can overtake the callback that appends its
                # target (the node stores the DM before calling back).
                # Keep the newest such edit so record_inbound applies it
                # when the entry arrives instead of dropping it.
                key = (peer, target)
                pending = self._early_edits.get(key)
                if pending is None or edited_at > pending[1]:
                    self._early_edits[key] = (text, edited_at)
                    self._early_edits.move_to_end(key)
                    while len(self._early_edits) > MAX_EARLY_DELIVERIES:
                        self._early_edits.popitem(last=False)
        if updated is None:
            return None
        self._save_messages()
        if direction == "in":
            # The edit was accepted before the block landed; the stored
            # copy keeps it, but the replacement text must not reach
            # live subscribers while the sender is blocked.
            blocklist = getattr(self.node, "blocklist", None)
            if blocklist is not None and blocklist.is_blocked(peer):
                return updated
        return self._publish_message_updated(updated)

    def record_tan_post(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Record a Tan post and fan it out to SSE subscribers."""
        with self._lock:
            self._tan_posts.append(dict(record))
        self.bus.publish({"type": "post", "post": dict(record)})
        return record

    def record_channel_message(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Fan a channel message out to SSE subscribers.

        A message from someone else can light a channel badge, so the
        fresh unread counts go out on the same beat; own messages
        never count, so the counts are unchanged for those.
        """
        self.bus.publish({"type": "channel-message", "message": dict(record)})
        try:
            self.bus.publish({"type": "unread", "unread": self.unread()})
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not re-publish unread counts", exc_info=True)
        return record

    # -- Tan social feed ---------------------------------------------------

    def _tan_app(self) -> Optional[Any]:
        app = getattr(self.node, "app", None)
        return app if getattr(app, "db_path", None) is not None else None

    def _tan_db_path(self) -> Path:
        app = self._tan_app()
        if app is not None:
            return Path(app.db_path)
        return Path(self.node.config.social_db_path)

    def _tan_conn(self) -> Any:
        from .tangents.tan import init_db

        return init_db(self._tan_db_path())

    def tan_timeline(
        self,
        *,
        limit: int = 30,
        include_all: bool = False,
        author: Optional[str] = None,
        tag: Optional[str] = None,
        list_name: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            annotate_pinned,
            annotate_quote_counts,
            annotate_quotes,
            annotate_reactions,
            annotate_replies,
            annotate_saved,
            apply_display_rules,
            author_timeline,
            following,
            list_timeline,
            resolve_author,
            timeline,
        )

        # One snapshot for every console surface: the node's cached
        # block-list, the same list the DM gate enforces.  A list that
        # failed closed (block_all) hides every post here, matching
        # the gate, which drops every DM on the same condition.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if list_name:
                posts = list_timeline(
                    conn,
                    list_name,
                    limit=limit,
                    viewer=viewer,
                    exclude_authors=blocked,
                    exclude_all=exclude_all,
                    tag=tag,
                )
            elif author:
                target, _ = resolve_author(conn, author, registry=self.node.registry)
                posts = author_timeline(
                    conn,
                    target,
                    limit=limit,
                    viewer=viewer,
                    exclude_authors=blocked,
                    exclude_all=exclude_all,
                    tag=tag,
                )
            elif include_all:
                posts = timeline(
                    conn,
                    include_all=True,
                    limit=limit,
                    viewer=viewer,
                    exclude_authors=blocked,
                    exclude_all=exclude_all,
                    tag=tag,
                )
            else:
                authors = [record["author"] for record in following(conn)]
                if viewer is not None:
                    authors.append(viewer)
                posts = timeline(
                    conn,
                    authors,
                    limit=limit,
                    viewer=viewer,
                    exclude_authors=blocked,
                    exclude_all=exclude_all,
                    tag=tag,
                )
            annotate_saved(conn, posts)
            annotate_pinned(conn, posts)
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            return apply_display_rules(posts, ruleset)
        finally:
            conn.close()

    def tan_thread(self, ref: str) -> List[Dict[str, Any]]:
        """Return the thread rooted at the post *ref* names, oldest first.

        Mirrors :func:`tau.cli.cmd_tan_thread`: the same resolution and
        visibility rules, so the console shows exactly what the CLI
        shows for the same reference.  A reference that names no post,
        or a deleted or unlinked one, raises :class:`TanError` (via
        :func:`tau.tangents.tan.thread`) and the HTTP layer reports it
        as a 400.
        """
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import apply_display_rules, thread

        if not isinstance(ref, str) or not ref.strip():
            raise ValueError("field 'ref' is required")
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            posts = thread(conn, ref.strip(), viewer=viewer)
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            return apply_display_rules(posts, ruleset)
        finally:
            conn.close()

    def tan_mentions(self, *, limit: int = 30) -> List[Dict[str, Any]]:
        """Return replies to this node's own posts, newest first.

        Mirrors :func:`tau.cli.cmd_tan_mentions`: the same selection
        and visibility rules, so the console shows exactly what the
        CLI shows for the same store, plus the console's display rules
        (the thread view applies the same).  The node's block-list is
        applied as in :meth:`tan_timeline`.  Without an identity there
        is nothing of yours to be replied to, so this raises
        :class:`RequestError`, which the HTTP layer reports as a 400.
        """
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import apply_display_rules, mentions

        # One snapshot for every console surface, as in tan_timeline.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if viewer is None:
                raise RequestError(
                    "this node has no identity, so there are no replies to show; "
                    "run `tau init` to create one"
                )
            posts = mentions(
                conn,
                viewer,
                limit=limit,
                exclude_authors=blocked,
                exclude_all=exclude_all,
            )
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            return apply_display_rules(posts, ruleset)
        finally:
            conn.close()

    def tan_search(
        self,
        *,
        query: str,
        author: Optional[str] = None,
        limit: int = 30,
    ) -> List[Dict[str, Any]]:
        """Return stored posts matching a keyword, newest first.

        Mirrors :func:`tau.cli.cmd_tan_search`: the same case-insensitive
        substring match and visibility rules, so the console shows exactly
        what the CLI shows for the same store.  The node's block-list is
        applied as in :meth:`tan_timeline`, and display rules are applied
        on top.  An empty query or an author that cannot be resolved
        raises :class:`RequestError`, which the HTTP layer reports as a
        400; anything unexpected stays an exception and becomes a 500.
        """
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            TanError,
            annotate_pinned,
            apply_display_rules,
            resolve_author,
            search_posts,
        )

        if not isinstance(query, str) or not query.strip():
            raise RequestError("search text must not be empty")
        # One snapshot for every console surface, as in tan_timeline.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            target = None
            if author:
                try:
                    target, _ = resolve_author(
                        conn, author, registry=self.node.registry
                    )
                except TanError as exc:
                    raise RequestError(str(exc)) from exc
            try:
                posts = search_posts(
                    conn,
                    query,
                    author=target,
                    limit=limit,
                    viewer=viewer,
                    exclude_authors=blocked,
                    exclude_all=exclude_all,
                )
            except TanError as exc:
                raise RequestError(str(exc)) from exc
            annotate_pinned(conn, posts)
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            return apply_display_rules(posts, ruleset)
        finally:
            conn.close()

    def tan_top(
        self,
        *,
        limit: int = 10,
        author: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            annotate_pinned,
            apply_display_rules,
            resolve_author,
            top_posts,
        )

        # Same block-list snapshot as the timeline: the console hides
        # posts by blocked authors, and a failed-closed list hides all.
        # The block-list is applied inside top_posts, before the limit,
        # so blocked posts never take up result slots.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            target = None
            if author:
                target, _ = resolve_author(conn, author, registry=self.node.registry)
            if exclude_all:
                return []
            posts = top_posts(
                conn,
                author=target,
                limit=limit,
                viewer=viewer,
                ruleset=ruleset,
                exclude_authors=blocked,
            )
            annotate_pinned(conn, posts)
            return apply_display_rules(posts, ruleset)
        finally:
            conn.close()

    def tan_tags(self, *, limit: int = 30) -> List[Dict[str, Any]]:
        """Tags in stored posts, most-used first, with post counts.

        Mirrors :func:`tau.cli.cmd_tan_tags`: the same counts and
        visibility rules, so the console shows exactly what the CLI
        shows for the same store. The node's block-list is applied as
        in :meth:`tan_timeline`, and muted authors and hidden posts
        never count. Muted keywords are ignored, as in search — this
        is an explicit lookup.
        """
        from .tangents.tan import tags

        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            return tags(
                conn,
                limit=limit,
                exclude_authors=blocked,
                exclude_all=exclude_all,
            )
        finally:
            conn.close()

    def tan_following(self) -> List[Dict[str, Any]]:
        from .tangents.tan import author_stats, following

        conn = self._tan_conn()
        try:
            records = following(conn)
            for record in records:
                record.update(author_stats(conn, record["author"]))
            return records
        finally:
            conn.close()

    def tan_followers(self) -> List[Dict[str, Any]]:
        """Authors who follow this node, from stored follow lists.

        Uses the attached Tan app when the feed is enabled, so the
        console sees the same lists the running node holds; otherwise
        a throwaway app over the same stores, which never touches the
        network.
        """
        from .tangents.tan import TanApp

        app = self._tan_app()
        throwaway = app is None
        if throwaway:
            from .identity import load_identity

            identity = load_identity(self.node.config.identity_path)
            if identity is None:
                raise WebBridgeError("no identity; run `tau init` first")
            app = TanApp(
                self.node.config,
                identity,
                name=getattr(self.node.config, "name", None),
            )
            # Let the throwaway read the running node's live follow-list
            # store, like the attached app does; detach it again after.
            app.node = self.node
        try:
            return app.followers()
        finally:
            if throwaway:
                app.node = None

    def tan_authors(
        self, *, sort: str = "recent", limit: int = 50, offset: int = 0
    ) -> Dict[str, Any]:
        """One page of authors with a visible post in the local Tan store.

        Mirrors :func:`tau.cli.cmd_tan_authors`: the same records and
        sort orders, so the console shows exactly what the CLI shows
        for the same store.  A read-only listing must not create the
        store on a fresh data directory, so a missing database file
        yields an empty page.  An unknown *sort* raises TanError (a
        ValueError), which the HTTP layer reports as a 400.  The
        returned ``total`` is how many authors the directory holds
        behind the page, so the console can offer the next one.
        """
        from .tangents.tan import count_authors, list_authors, open_readonly_db

        # Validate before the missing-file short-circuit so an unknown
        # sort is a 400 on a fresh data directory too.
        if sort not in ("recent", "posts", "name"):
            raise ValueError(f"unknown author sort: {sort!r}")
        db_path = self._tan_db_path()
        if not db_path.exists():
            return {"authors": [], "total": 0}
        # One snapshot of the node's block-list, as in tan_timeline: a
        # blocked author is hidden here too, and a fail-closed list hides
        # every author.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        # Existing stores are read-only here, as in the CLI authors command.
        conn = open_readonly_db(db_path)
        try:
            return {
                "authors": list_authors(
                    conn,
                    sort=sort,
                    limit=limit,
                    offset=offset,
                    exclude_authors=sorted(blocked),
                    exclude_all=exclude_all,
                ),
                "total": count_authors(
                    conn,
                    exclude_authors=sorted(blocked),
                    exclude_all=exclude_all,
                ),
            }
        finally:
            conn.close()


    def tan_suggest(self, limit: int = 5) -> List[Dict[str, Any]]:
        from .identity import destination_hash, load_identity
        from .tangents.tan import suggest_authors

        # Same block-list snapshot as the timeline: a blocked author is
        # never suggested, and a failed-closed list suggests nobody.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        if blocklist is not None and blocklist.block_all:
            return []
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            return suggest_authors(
                conn, viewer=viewer, limit=limit, exclude=blocked
            )
        finally:
            conn.close()

    def tan_likers(self, target: Any) -> Dict[str, Any]:
        """List who liked one Tan post, newest like first.

        Visibility matches the timeline: only a linked timeline-kind
        post whose author is neither muted nor blocked discloses
        anything, and when the owner's ruleset hides both reaction kinds
        no likers are disclosed at all. A post its author deleted is
        reported as deleted, not unknown, matching the like endpoint.
        Names resolve from the peer registry first, then from the name on
        the liker's latest stored post; an author with no known name keeps
        an empty name and the console falls back to the short hash. Only
        author identities are exposed, never reaction contents. At most
        ``MAX_LIKERS`` entries are returned; ``total`` is the full count
        before that cap.
        """
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            _NOT_DELETED,
            _delete_entry_exists,
            KIND_LIKE,
            KIND_UNLIKE,
            TIMELINE_KINDS_SQL,
            TanError,
            muted_author_set,
            post_likers,
        )

        if not isinstance(target, str) or not target.strip():
            raise ValueError("target is required")
        # Hashes are stored lowercase; normalize before any lookup.
        clean = target.strip().lower()
        # Same author exclusions as tan_timeline, including fail-closed
        # block-all, so a liker list never shows hidden identities.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = set(blocklist.blocked) if blocklist is not None else set()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            # A target is visible only when the timeline would show it:
            # linked, a timeline kind, not deleted by its author, and by
            # an author who is neither muted nor blocked.
            row = conn.execute(
                "SELECT author FROM posts WHERE hash = ? AND linked = 1 "
                f"AND kind IN ({TIMELINE_KINDS_SQL}) AND {_NOT_DELETED}",
                (clean,),
            ).fetchone()
            hidden = muted_author_set(conn) | blocked
            if row is None:
                # The row is gone when its author deleted it: deleting
                # purges the post, so the tombstone is the only trace
                # left.  The row query already excludes a retained post
                # its author deleted, and a delete from anyone else
                # leaves the row visible — so a missing row with a
                # linked delete entry still reports deleted, not
                # unknown, matching the like endpoint.
                if _delete_entry_exists(conn, clean):
                    raise TanError(f"post has been deleted: {clean!r}")
                raise TanError(f"unknown post: {clean!r}")
            if exclude_all or str(row["author"]) in hidden:
                raise TanError(f"unknown post: {clean!r}")
            app = self._tan_app()
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            if not (ruleset.displays(KIND_LIKE) or ruleset.displays(KIND_UNLIKE)):
                # Reactions are hidden for this viewer, so the timeline
                # shows no like annotations; disclose no likers either.
                return {"target": clean, "likers": [], "count": 0, "total": 0}
            entries = [
                entry
                for entry in post_likers(conn, clean)
                if entry["author"] not in hidden
            ]
            total = len(entries)
            shown = entries[:MAX_LIKERS]
            names = self._tan_author_names(
                conn, [entry["author"] for entry in shown]
            )
            likers = []
            for entry in shown:
                author = entry["author"]
                name = ""
                peer = self.node.registry.get(author)
                if peer is not None:
                    name = peer.display_name
                if not name:
                    name = names.get(author, "")
                likers.append(
                    {
                        "author": author,
                        "name": name,
                        "liked_at": entry["liked_at"],
                    }
                )
            return {
                "target": clean,
                "likers": likers,
                "count": len(likers),
                "total": total,
            }
        finally:
            conn.close()

    def tan_reposters(self, target: Any) -> Dict[str, Any]:
        """List who reposted one Tan post, newest repost first.

        Visibility matches the timeline: only a linked timeline-kind
        post whose author is neither muted nor blocked discloses
        anything, and when the owner's ruleset hides the repost kind
        no reposters are disclosed at all. A post its author deleted is
        reported as deleted, not unknown, matching the like endpoint.
        Names resolve from the peer registry first, then from the name
        on the reposter's latest stored post; an author with no known
        name keeps an empty name and the console falls back to the
        short hash. Only author identities are exposed, never repost
        contents — a repost carries none. At most ``MAX_REPOSTERS``
        entries are returned; ``total`` is the full count before that
        cap.
        """
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            _NOT_DELETED,
            _delete_entry_exists,
            KIND_REPOST,
            TIMELINE_KINDS_SQL,
            TanError,
            muted_author_set,
            post_reposters,
        )

        if not isinstance(target, str) or not target.strip():
            raise ValueError("target is required")
        # Hashes are stored lowercase; normalize before any lookup.
        clean = target.strip().lower()
        # Same author exclusions as tan_timeline, including fail-closed
        # block-all, so a reposter list never shows hidden identities.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = set(blocklist.blocked) if blocklist is not None else set()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            # A target is visible only when the timeline would show it:
            # linked, a timeline kind, not deleted by its author, and by
            # an author who is neither muted nor blocked.
            row = conn.execute(
                "SELECT author FROM posts WHERE hash = ? AND linked = 1 "
                f"AND kind IN ({TIMELINE_KINDS_SQL}) AND {_NOT_DELETED}",
                (clean,),
            ).fetchone()
            hidden = muted_author_set(conn) | blocked
            if row is None:
                # The row is gone when its author deleted it: deleting
                # purges the post, so the tombstone is the only trace
                # left.  The row query already excludes a retained post
                # its author deleted, and a delete from anyone else
                # leaves the row visible — so a missing row with a
                # linked delete entry still reports deleted, not
                # unknown, matching the like endpoint.
                if _delete_entry_exists(conn, clean):
                    raise TanError(f"post has been deleted: {clean!r}")
                raise TanError(f"unknown post: {clean!r}")
            if exclude_all or str(row["author"]) in hidden:
                raise TanError(f"unknown post: {clean!r}")
            app = self._tan_app()
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            if not ruleset.displays(KIND_REPOST):
                # Reposts are hidden for this viewer, so the timeline
                # shows no repost annotations; disclose no reposters
                # either.
                return {"target": clean, "reposters": [], "count": 0, "total": 0}
            entries = [
                entry
                for entry in post_reposters(conn, clean)
                if entry["author"] not in hidden
            ]
            total = len(entries)
            shown = entries[:MAX_REPOSTERS]
            names = self._tan_author_names(
                conn, [entry["author"] for entry in shown]
            )
            reposters = []
            for entry in shown:
                author = entry["author"]
                name = ""
                peer = self.node.registry.get(author)
                if peer is not None:
                    name = peer.display_name
                if not name:
                    name = names.get(author, "")
                reposters.append(
                    {
                        "author": author,
                        "name": name,
                        "reposted_at": entry["reposted_at"],
                    }
                )
            return {
                "target": clean,
                "reposters": reposters,
                "count": len(reposters),
                "total": total,
            }
        finally:
            conn.close()

    def tan_quoters(self, target: Any) -> Dict[str, Any]:
        """List the standing quotes of one Tan post, newest first.

        Visibility matches the timeline: only a linked timeline-kind
        post whose author is neither muted nor blocked discloses
        anything, and when the owner's ruleset hides the quote kind
        no quoters are disclosed at all. A post its author deleted is
        reported as deleted, not unknown, matching the like endpoint.
        Names resolve from the peer registry first, then from the name
        on the quoter's latest stored post, then from the name on the
        quote itself; an author with no known name keeps an empty name
        and the console falls back to the short hash. Each quote's own
        hash and comment text are exposed — a quote is a post in its
        own right — so the console can show what was said about the
        original. At most ``MAX_QUOTERS`` entries are returned;
        ``total`` is the full count before that cap.
        """
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import (
            _NOT_DELETED,
            _delete_entry_exists,
            KIND_QUOTE,
            TIMELINE_KINDS_SQL,
            TanError,
            ancestry_hidden,
            get_post,
            muted_author_set,
            post_quoters,
            without_hidden_quotes,
        )

        if not isinstance(target, str) or not target.strip():
            raise ValueError("target is required")
        # Hashes are stored lowercase; normalize before any lookup.
        clean = target.strip().lower()
        # Same author exclusions as tan_timeline, including fail-closed
        # block-all, so a quoter list never shows hidden identities.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = set(blocklist.blocked) if blocklist is not None else set()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            # A target is visible only when the timeline would show it:
            # linked, a timeline kind, not deleted by its author, and by
            # an author who is neither muted nor blocked.
            row = conn.execute(
                "SELECT author FROM posts WHERE hash = ? AND linked = 1 "
                f"AND kind IN ({TIMELINE_KINDS_SQL}) AND {_NOT_DELETED}",
                (clean,),
            ).fetchone()
            hidden = muted_author_set(conn) | blocked
            if row is None:
                # The row is gone when its author deleted it: deleting
                # purges the post, so the tombstone is the only trace
                # left.  The row query already excludes a retained post
                # its author deleted, and a delete from anyone else
                # leaves the row visible — so a missing row with a
                # linked delete entry still reports deleted, not
                # unknown, matching the like endpoint.
                if _delete_entry_exists(conn, clean):
                    raise TanError(f"post has been deleted: {clean!r}")
                raise TanError(f"unknown post: {clean!r}")
            if exclude_all or str(row["author"]) in hidden:
                raise TanError(f"unknown post: {clean!r}")
            app = self._tan_app()
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            if not ruleset.displays(KIND_QUOTE):
                # Quotes are hidden for this viewer, so the timeline
                # shows no quote annotations; disclose no quoters
                # either.
                return {"target": clean, "quoters": [], "count": 0, "total": 0}
            post = get_post(conn, clean)
            if post is None or ancestry_hidden(conn, post, blocked):
                # A reply beneath a deleted or blocked ancestor is refused,
                # as the thread view refuses it.
                raise TanError(f"unknown post: {clean!r}")
            entries = without_hidden_quotes(
                conn,
                [
                    entry
                    for entry in post_quoters(conn, clean)
                    if entry["author"] not in hidden
                ],
            )
            total = len(entries)
            shown = entries[:MAX_QUOTERS]
            names = self._tan_author_names(
                conn, [entry["author"] for entry in shown]
            )
            quoters = []
            for entry in shown:
                author = entry["author"]
                name = ""
                peer = self.node.registry.get(author)
                if peer is not None:
                    name = peer.display_name
                if not name:
                    name = names.get(author, "")
                if not name:
                    name = entry.get("name", "")
                quoters.append(
                    {
                        "author": author,
                        "name": name,
                        "hash": entry["hash"],
                        "text": entry["text"],
                        "quoted_at": entry["quoted_at"],
                    }
                )
            return {
                "target": clean,
                "quoters": quoters,
                "count": len(quoters),
                "total": total,
            }
        finally:
            conn.close()

    def _tan_author_names(
        self, conn: Any, authors: List[str]
    ) -> Dict[str, str]:
        """Latest stored display name per author, in one query.

        Rows arrive newest first, so the first name seen for an author
        is their latest. Registry names take precedence and are resolved
        by the caller.
        """
        if not authors:
            return {}
        placeholders = ", ".join("?" for _ in authors)
        rows = conn.execute(
            "SELECT author, name FROM posts WHERE author IN "
            f"({placeholders}) AND name != '' ORDER BY created_at DESC",
            list(authors),
        ).fetchall()
        names: Dict[str, str] = {}
        for row in rows:
            names.setdefault(str(row["author"]), str(row["name"]))
        return names


    def tan_follow(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import follow, resolve_author

        conn = self._tan_conn()
        try:
            author, name = resolve_author(conn, target, registry=self.node.registry)
            return follow(conn, author, name=name)
        finally:
            conn.close()

    def tan_unfollow(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import resolve_author, unfollow

        conn = self._tan_conn()
        try:
            author, name = resolve_author(conn, target, registry=self.node.registry)
            return {"author": author, "name": name, "unfollowed": unfollow(conn, author)}
        finally:
            conn.close()

    def tan_post_count(self) -> int:
        """Number of readable posts in the local Tan store.

        Counts linked timeline-kind entries their author has not
        deleted — the same set the timeline shows — instead of the
        session-scoped post-event buffer, which misses posts already
        on disk when the bridge starts, posts pulled in by sync, and
        posts this node created itself.  Falls back to the buffer
        when the store cannot be read.
        """
        if self._tan_app() is None:
            return 0
        try:
            from .tangents.tan import TIMELINE_KINDS_SQL, _NOT_DELETED

            conn = self._tan_conn()
            try:
                row = conn.execute(
                    f"SELECT COUNT(*) AS n FROM posts "
                    f"WHERE kind IN ({TIMELINE_KINDS_SQL}) AND linked = 1 "
                    f"AND {_NOT_DELETED}"
                ).fetchone()
                return int(row["n"])
            finally:
                conn.close()
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not count Tan posts", exc_info=True)
            return len(self.tan_posts(limit=0))

    def _resolve_mute_target(self, conn, target: str):
        """Resolve a mute/unmute target the way the CLI does.

        The peer registry does not know authors whose posts are only
        cached, and a muted author may have no cached posts at all — so
        after the registry/hash/prefix lookup fails, try the name stored
        with the mute, then the name on the author's cached posts.
        """
        from .tangents.tan import (
            TanError,
            resolve_author,
            resolve_cached_author,
            resolve_muted_name,
        )

        try:
            return resolve_author(conn, target, registry=self.node.registry)
        except TanError as exc:
            match = resolve_muted_name(conn, target)
            if match is not None:
                return match
            try:
                return resolve_cached_author(conn, target)
            except TanError:
                raise exc from None

    def _tan_viewer(self) -> Optional[str]:
        """This node's author hash, or None when no identity is loaded."""
        from .identity import destination_hash, load_identity

        app = self._tan_app()
        if app is not None:
            return app.author
        identity = load_identity(self.node.config.identity_path)
        return destination_hash(identity).hex() if identity is not None else None

    def tan_mute(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import TanError, mute

        conn = self._tan_conn()
        try:
            author, name = self._resolve_mute_target(conn, target)
            viewer = self._tan_viewer()
            if viewer is not None and author == viewer:
                raise TanError("cannot mute yourself")
            return mute(conn, author, name=name)
        finally:
            conn.close()

    def tan_unmute(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import unmute

        conn = self._tan_conn()
        try:
            author, name = self._resolve_mute_target(conn, target)
            return {"author": author, "name": name, "unmuted": unmute(conn, author)}
        finally:
            conn.close()

    def tan_muted(self) -> List[Dict[str, Any]]:
        from .tangents.tan import author_stats_many, muted

        conn = self._tan_conn()
        try:
            records = muted(conn)
            stats = author_stats_many(conn, [record["author"] for record in records])
            for record in records:
                record.update(stats[record["author"]])
            return records
        finally:
            conn.close()

    def tan_lists(self) -> List[Dict[str, Any]]:
        from .tangents.tan import tan_lists

        conn = self._tan_conn()
        try:
            return tan_lists(conn)
        finally:
            conn.close()

    def tan_list_members(self, name: str) -> Dict[str, Any]:
        from .tangents.tan import author_stats_many, list_members, tan_lists

        conn = self._tan_conn()
        try:
            records = list_members(conn, name)
            stats = author_stats_many(conn, [record["author"] for record in records])
            for record in records:
                record.update(stats[record["author"]])
            display = next(
                (
                    entry["name"]
                    for entry in tan_lists(conn)
                    if entry["name"].casefold() == str(name).strip().casefold()
                ),
                str(name).strip(),
            )
            return {"name": display, "members": records, "count": len(records)}
        finally:
            conn.close()

    def tan_create_list(self, name: str) -> Dict[str, Any]:
        from .tangents.tan import create_list

        conn = self._tan_conn()
        try:
            return create_list(conn, name)
        finally:
            conn.close()

    def tan_delete_list(self, name: str) -> Dict[str, Any]:
        from .tangents.tan import delete_list, tan_lists

        conn = self._tan_conn()
        try:
            display = next(
                (
                    entry["name"]
                    for entry in tan_lists(conn)
                    if entry["name"].casefold() == str(name).strip().casefold()
                ),
                str(name).strip(),
            )
            return {"name": display, "deleted": delete_list(conn, name)}
        finally:
            conn.close()

    def _resolve_list_target(self, conn, target: str):
        """Resolve a list add/remove target the way the CLI does.

        The registry lookup first, then the name on the author's cached
        posts — a list member need not be followed or known to the
        registry.
        """
        from .tangents.tan import TanError, resolve_author, resolve_cached_author

        try:
            return resolve_author(conn, target, registry=self.node.registry)
        except TanError as exc:
            try:
                return resolve_cached_author(conn, target)
            except TanError:
                raise exc from None

    def tan_list_add(self, name: str, target: str) -> Dict[str, Any]:
        from .tangents.tan import add_to_list, following

        conn = self._tan_conn()
        try:
            author, author_name = self._resolve_list_target(conn, target)
            record = add_to_list(conn, name, author, author_name=author_name)
            record["followed"] = author in {
                entry["author"] for entry in following(conn)
            }
            return record
        finally:
            conn.close()

    def tan_list_remove(self, name: str, target: str) -> Dict[str, Any]:
        from .tangents.tan import remove_from_list

        conn = self._tan_conn()
        try:
            author, author_name = self._resolve_list_target(conn, target)
            return {
                "list": str(name).strip(),
                "author": author,
                "name": author_name,
                "removed": remove_from_list(conn, name, author),
            }
        finally:
            conn.close()

    def tan_mute_keyword(self, keyword: str) -> Dict[str, Any]:
        from .tangents.tan import mute_keyword

        conn = self._tan_conn()
        try:
            return mute_keyword(conn, keyword)
        finally:
            conn.close()

    def tan_unmute_keyword(self, keyword: str) -> Dict[str, Any]:
        from .tangents.tan import unmute_keyword

        conn = self._tan_conn()
        try:
            removed = unmute_keyword(conn, keyword)
            return {
                "keyword": " ".join(str(keyword).split()).casefold(),
                "unmuted": removed,
            }
        finally:
            conn.close()

    def tan_muted_keywords(self) -> List[Dict[str, Any]]:
        from .tangents.tan import muted_keywords

        conn = self._tan_conn()
        try:
            return muted_keywords(conn)
        finally:
            conn.close()

    def tan_follow_tag(self, tag: str) -> Dict[str, Any]:
        from .tangents.tan import follow_tag

        conn = self._tan_conn()
        try:
            return follow_tag(conn, tag)
        finally:
            conn.close()

    def tan_unfollow_tag(self, tag: str) -> Dict[str, Any]:
        from .tangents.tan import clean_tag, unfollow_tag

        conn = self._tan_conn()
        try:
            clean = clean_tag(tag)
            removed = unfollow_tag(conn, tag)
            return {
                "tag": clean,
                "unfollowed": removed,
            }
        finally:
            conn.close()

    def tan_followed_tags(self) -> List[Dict[str, Any]]:
        from .tangents.tan import followed_tags

        conn = self._tan_conn()
        try:
            return followed_tags(conn)
        finally:
            conn.close()

    def tan_mute_tag(self, tag: str) -> Dict[str, Any]:
        from .tangents.tan import mute_tag

        conn = self._tan_conn()
        try:
            return mute_tag(conn, tag)
        finally:
            conn.close()

    def tan_unmute_tag(self, tag: str) -> Dict[str, Any]:
        from .tangents.tan import clean_tag, unmute_tag

        conn = self._tan_conn()
        try:
            clean = clean_tag(tag)
            removed = unmute_tag(conn, tag)
            return {
                "tag": clean,
                "unmuted": removed,
            }
        finally:
            conn.close()

    def tan_muted_tags(self) -> List[Dict[str, Any]]:
        from .tangents.tan import muted_tags

        conn = self._tan_conn()
        try:
            return muted_tags(conn)
        finally:
            conn.close()

    def tan_posts(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._tan_posts)
        return items[-limit:] if limit >= 0 else items

    def tan_post(
        self,
        text: str,
        *,
        reply_to: Optional[str] = None,
        expires_in: Optional[float] = None,
        image: Optional[Any] = None,
        image_alt: Optional[str] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        allow_descriptor: bool = True,
    ) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        if image is not None and reply_to is not None:
            raise ValueError(
                "an image can only be attached to a top-level post, not a reply"
            )
        if location is not None and reply_to is not None:
            raise ValueError(
                "a location can only be attached to a top-level post, not a reply"
            )
        if contact is not None and reply_to is not None:
            raise ValueError(
                "a contact card can only be attached to a top-level post, not a reply"
            )
        image_attachment: Optional[Dict[str, Any]] = None
        if image is not None:
            # A data URL carries fresh bytes; a {sha256, name}
            # descriptor re-attaches bytes already pinned in the
            # local media store — a draft image the console could
            # not fetch over a non-loopback address, kept by
            # reference instead of dropped.  A descriptor proves
            # only that the caller read the digest (the drafts
            # listing hands it to any remote client), so the route
            # passes allow_descriptor=false for a non-local client:
            # only the owner's own console may publish a draft-only
            # image by reference.  Anyone else must send the bytes.
            from .tangents.tan import image_attachment_from_upload

            image_attachment = image_attachment_from_upload(
                image, Path(self._tan_db_path()).parent,
                allow_descriptor=allow_descriptor,
                alt=image_alt,
            )
        cleaned_location = (
            clean_location(location) if location is not None else None
        )
        if location is not None and cleaned_location is None:
            raise ValueError(
                "field 'location' must be an object with latitude "
                "-90..90 and longitude -180..180"
            )
        # Same refusals as the channel, DM and group sends: a card for
        # your own hash or a blocked peer is refused, and an unreadable
        # block-list fails closed — the shape check in the route handler
        # only proves the card is well formed.
        cleaned_contact = self._vet_channel_contact(contact)
        if reply_to is not None:
            conn = self._tan_conn()
            try:
                from .tangents.tan import resolve_post

                reply_to = resolve_post(conn, reply_to)["hash"]
            finally:
                conn.close()
        expires_at = None
        if expires_in is not None:
            expires_at = time.time() + float(expires_in)
        return app.create_post(
            text,
            reply_to=reply_to,
            publish=True,
            expires_at=expires_at,
            image=image_attachment,
            location=cleaned_location,
            contact=cleaned_contact,
        )

    def tan_schedule_post(
        self, text: str, *, reply_to: Optional[str] = None, send_in: float,
        expires_in: float = 0.0,
        close_after: float = 0.0,
        kind: Optional[str] = None,
        target_post: Optional[str] = None,
        poll_options: Optional[List[str]] = None,
        image: Optional[Any] = None,
        image_alt: Optional[str] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        allow_descriptor: bool = True,
    ) -> Dict[str, Any]:
        """Queue a Tan post for later, like ``tau tan post --delay``.

        Scheduling needs no attached Tan app — the queue file is the
        same one the CLI writes, and the serving node publishes due
        entries when it has an app. Only the reply target needs the
        store, resolved the same way :meth:`tan_post` resolves it.  An
        *image* data URL is decoded the same way :meth:`tan_post`
        decodes one — the bytes are stored pinned in the local media
        store at schedule time — and rides the queue entry until the
        publish pass attaches it; a ``{sha256, name}`` descriptor
        re-attaches bytes already pinned there instead (a draft image
        the console could not fetch).  As in :meth:`tan_post`, a
        descriptor is only accepted from a local client (see
        *allow_descriptor*): a digest read from the drafts listing
        is no proof the caller may schedule those bytes.  A *location*
        pin rides the queue entry itself the same way, and the publish
        pass attaches it.  A *contact* card rides the queue entry
        itself the same way, and the publish pass attaches it.

        With *kind* ``"repost"`` / ``"quote"`` the entry amplifies
        *target_post* instead: a repost carries no text, a quote
        carries its comment as the text, and the target is resolved
        the same way as a reply target.  A repost carries neither an
        image nor a location nor poll options, and a quote carries
        neither a location nor poll options — a quote is a top-level
        entry, so it may carry an image, exactly like a post — so any
        of those fields with one of those kinds is refused here,
        before the image bytes are decoded or pinned, rather than
        scheduled and silently dropped at publish time.  Neither kind
        carries a contact card either, for the same reason as a
        location.

        With *poll_options* the entry is a poll instead: the text is
        its question, the options ride alongside it, and a reply
        target is refused — polls are top-level entries.  A poll
        cannot carry an image or a location or a contact card.  A
        poll may carry a *close_after* deadline instead: the publish
        pass registers the close when the poll is signed, so the
        deadline counts from publication (see
        :func:`tau.poll_closes.schedule_poll_close`); any other kind
        with a close deadline is refused here.
        """
        from .scheduled_posts import (
            schedule_poll,
            schedule_post,
            schedule_quote,
            schedule_repost,
        )
        from .tangents.tan import MAX_GOSSIP_TTL, resolve_post

        if image is not None and reply_to is not None:
            raise ValueError(
                "an image can only be attached to a top-level post, not a reply"
            )
        if image is not None and poll_options is not None:
            raise ValueError("a scheduled poll cannot carry an image")
        if location is not None and reply_to is not None:
            raise ValueError(
                "a location can only be attached to a top-level post, not a reply"
            )
        if location is not None and poll_options is not None:
            raise ValueError("a scheduled poll cannot carry a location")
        if contact is not None and reply_to is not None:
            raise ValueError(
                "a contact card can only be attached to a top-level post, not a reply"
            )
        if contact is not None and poll_options is not None:
            raise ValueError("a scheduled poll cannot carry a contact card")
        if kind in ("repost", "quote"):
            if kind == "repost" and image is not None:
                raise ValueError("a scheduled repost cannot carry an image")
            if location is not None:
                raise ValueError(f"a scheduled {kind} cannot carry a location")
            if contact is not None:
                raise ValueError(f"a scheduled {kind} cannot carry a contact card")
            if poll_options is not None:
                raise ValueError(
                    f"a scheduled {kind} cannot carry poll options"
                )
        if close_after and poll_options is None:
            raise ValueError(
                "only a scheduled poll can carry a close deadline"
            )
        # Validate the pin's contents before decoding or pinning the
        # image: a malformed pin fails later in schedule_post, after
        # the image bytes are already pinned with nothing referencing
        # them. Cleaned once here, the same value rides on.
        cleaned_location = (
            clean_location(location) if location is not None else None
        )
        if location is not None and cleaned_location is None:
            raise ValueError(
                "field 'location' must be an object with latitude "
                "-90..90 and longitude -180..180"
            )
        # Validate the card the same way, before anything is pinned:
        # a refused card fails later in schedule_post, after the
        # image bytes are already pinned with nothing referencing
        # them. Cleaned once here, the same value rides on.  The
        # check applies the same refusals as the channel, DM and
        # group sends: never your own card, never a blocked peer,
        # failing closed when the block-list cannot be read.
        cleaned_contact = self._vet_channel_contact(contact)
        # Resolve the reply and quote targets before decoding or
        # pinning the image: a refused schedule must not leave
        # unreferenced bytes in the pinned media store, which is
        # never pruned.  The pin itself was already validated above.
        if reply_to is not None:
            conn = self._tan_conn()
            try:
                reply_to = resolve_post(conn, reply_to)["hash"]
            finally:
                conn.close()
        if target_post is not None:
            conn = self._tan_conn()
            try:
                target_post = resolve_post(conn, target_post)["hash"]
            finally:
                conn.close()
        image_attachment: Optional[Dict[str, Any]] = None
        if image is not None:
            from .tangents.tan import image_attachment_from_upload

            image_attachment = image_attachment_from_upload(
                image, Path(self._tan_db_path()).parent,
                allow_descriptor=allow_descriptor,
                alt=image_alt,
            )
        config = self.node.config
        if kind == "repost":
            post = schedule_repost(
                config.scheduled_posts_path,
                target_post=target_post,
                publish_at=time.time() + float(send_in),
                ttl=MAX_GOSSIP_TTL,
                name=getattr(self.node, "name", None),
            )
            return post.to_dict()
        if kind == "quote":
            post = schedule_quote(
                config.scheduled_posts_path,
                target_post=target_post,
                text=text,
                publish_at=time.time() + float(send_in),
                ttl=MAX_GOSSIP_TTL,
                name=getattr(self.node, "name", None),
                image=image_attachment,
            )
            return post.to_dict()
        if poll_options is not None:
            post = schedule_poll(
                config.scheduled_posts_path,
                question=text,
                options=poll_options,
                publish_at=time.time() + float(send_in),
                ttl=MAX_GOSSIP_TTL,
                # Validate against the name the serving app publishes with
                # (node.name, refreshed at startup), not the configured name.
                name=getattr(self.node, "name", None),
                expires_in=float(expires_in),
                close_after=float(close_after),
            )
            return post.to_dict()
        post = schedule_post(
            config.scheduled_posts_path,
            text=text,
            publish_at=time.time() + float(send_in),
            reply_to=reply_to,
            ttl=MAX_GOSSIP_TTL,
            # Validate against the name the serving app publishes with
            # (node.name, refreshed at startup), not the configured name.
            name=getattr(self.node, "name", None),
            expires_in=float(expires_in),
            image=image_attachment,
            location=cleaned_location,
            contact=cleaned_contact,
        )
        return post.to_dict()

    def tan_scheduled_posts(self) -> List[Dict[str, Any]]:
        """Queued Tan posts, soonest first (the CLI's ``tan scheduled``)."""
        from .scheduled_posts import load_scheduled_posts

        queue = load_scheduled_posts(self.node.config.scheduled_posts_path)
        return [post.to_dict() for post in queue.posts]

    def tan_cancel_scheduled_post(self, prefix: str) -> Dict[str, Any]:
        """Drop one queued Tan post, like ``tau tan cancel-scheduled``.

        When a publish attempt already stored the signed post locally,
        the stored copy is removed too — dropping only the queue entry
        would leave it in the local timeline. Returns the cancelled
        entry and whether a stored post was removed.
        """
        from .scheduled_posts import cancel_scheduled_post

        deleted_local = False

        def _delete_stored(post: Any) -> None:
            nonlocal deleted_local
            if post.post_hash is None:
                return
            from .tangents.tan import TanApp, TanError

            app = self._tan_app()
            if app is None:
                # No serving app (serve without --social): build the
                # same throwaway app the CLI's cancel uses, so the
                # stored copy can still be removed.
                from .identity import load_identity

                identity = load_identity(self.node.config.identity_path)
                if identity is None:
                    raise WebBridgeError("no identity; run `tau init` first")
                app = TanApp(
                    self.node.config,
                    identity,
                    name=getattr(self.node.config, "name", None),
                )

            try:
                app.delete(post.post_hash)
            except TanError as exc:
                if "has been deleted" not in str(exc):
                    raise
            else:
                deleted_local = True

        post = cancel_scheduled_post(
            self.node.config.scheduled_posts_path,
            prefix,
            on_cancel=_delete_stored,
        )
        return {"cancelled": post.to_dict(), "deleted_local": deleted_local}

    def tan_edit_scheduled_post(
        self,
        target: str,
        *,
        text: Optional[str] = None,
        send_in: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Change the text and/or publish time of a queued Tan post.

        Like :meth:`tan_schedule_post`: only the queue entry is
        touched, so no attached Tan app is needed.  A *send_in* counts
        from now, the same way the console's Send-later picker does.
        """
        from .scheduled_posts import edit_scheduled_post

        publish_at = None
        if send_in is not None:
            publish_at = time.time() + float(send_in)
        post = edit_scheduled_post(
            self.node.config.scheduled_posts_path,
            target,
            text=text,
            publish_at=publish_at,
            # Validate against the name the serving app publishes with
            # (node.name, refreshed at startup), not the configured name.
            name=getattr(self.node, "name", None),
        )
        return post.to_dict()

    def tan_drafts(self) -> List[Dict[str, Any]]:
        """Saved Tan post drafts, newest first (the CLI's ``tan drafts``).

        Drafts need no attached Tan app — they live in the social DB,
        so a draft saved from the CLI shows up in the console too.
        """
        from .tangents.tan import list_drafts

        conn = self._tan_conn()
        try:
            return list_drafts(conn)
        finally:
            conn.close()

    def tan_save_draft(
        self,
        text: str,
        *,
        reply_to: Optional[str] = None,
        expires_in: Optional[float] = None,
        image: Optional[Any] = None,
        image_alt: Optional[str] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Save a Tan post draft, like ``tau tan draft``.

        The reply target is resolved to its full hash, like
        :meth:`tan_post` resolves it; the expiry clock starts when
        the draft is published, not when it is saved.  An *image*
        data URL is decoded the same way :meth:`tan_post` decodes
        one — the bytes are pinned in the local media store at save
        time — and a ``{sha256, name}`` descriptor re-attaches bytes
        already pinned there, so a draft whose image the console
        could not fetch (loopback-gated media over a remote address)
        re-saves with its image kept by reference instead of losing
        it.  A *location* pin and a *contact* card ride the draft the
        same way they ride a post.  All three are refused on a reply
        draft, like on a post, and the card is vetted against the
        sharing policy now, like :meth:`tan_post` vets it; the publish
        path re-checks the policy again.
        """
        from .tangents.tan import resolve_post, save_draft

        if image is not None and reply_to is not None:
            raise ValueError(
                "an image can only be attached to a top-level post, not a reply"
            )
        if location is not None and reply_to is not None:
            raise ValueError(
                "a location can only be attached to a top-level post, not a reply"
            )
        if contact is not None and reply_to is not None:
            raise ValueError(
                "a contact card can only be attached to a top-level post, "
                "not a reply"
            )
        cleaned_location = (
            clean_location(location) if location is not None else None
        )
        if location is not None and cleaned_location is None:
            raise ValueError(
                "field 'location' must be an object with latitude "
                "-90..90 and longitude -180..180"
            )
        cleaned_contact = self._vet_channel_contact(contact)

        conn = self._tan_conn()
        try:
            if reply_to is not None:
                reply_to = resolve_post(conn, reply_to)["hash"]
            # Decode the image after the reply resolves: a refused
            # save must not leave unreferenced bytes in the pinned
            # media store, which is never pruned.
            image_attachment: Optional[Dict[str, Any]] = None
            if image is not None:
                from .tangents.tan import image_attachment_from_upload

                image_attachment = image_attachment_from_upload(
                    image, Path(self._tan_db_path()).parent,
                    alt=image_alt,
                )
            return save_draft(
                conn,
                text,
                reply_to=reply_to or "",
                expires_in=expires_in,
                image=image_attachment,
                location=cleaned_location,
                contact=cleaned_contact,
            )
        finally:
            conn.close()

    def tan_delete_draft(self, ref: Any) -> Dict[str, Any]:
        """Delete a saved Tan post draft, like ``tau tan discard-draft``."""
        from .tangents.tan import delete_draft

        conn = self._tan_conn()
        try:
            return delete_draft(conn, ref)
        finally:
            conn.close()

    def tan_react(self, target: str, *, liked: bool) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_post

            post_hash = resolve_post(conn, target)["hash"]
        finally:
            conn.close()
        return app.react(post_hash, liked=liked, publish=True)

    def tan_vote(self, target: str, option: int) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_post

            post_hash = resolve_post(conn, target)["hash"]
        finally:
            conn.close()
        return app.vote(post_hash, option, publish=True)

    def tan_unvote(self, target: str) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_post

            post_hash = resolve_post(conn, target)["hash"]
        finally:
            conn.close()
        return app.unvote(post_hash, publish=True)

    def tan_poll(
        self,
        question: str,
        options: List[str],
        *,
        expires_in: Optional[float] = None,
        close_after: Optional[float] = None,
    ) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        if (
            close_after is not None
            and expires_in is not None
            and close_after >= expires_in
        ):
            raise ValueError(
                "field 'close_after' must be shorter than 'expires_in' — "
                "the poll would expire before it is closed"
            )
        expires_at = None
        if expires_in is not None:
            expires_at = time.time() + float(expires_in)
        record = app.create_poll(
            question, options, publish=False, expires_at=expires_at
        )
        # The close deadline and any schedule error are local state
        # for the API caller: peers get the signed record as created,
        # never the annotated copy (Qodo review of #847).
        signed = record
        if close_after is not None:
            # The close deadline counts from the poll's signed creation
            # time, not from when publication returns, and it registers
            # before the publish runs, so a publishing failure cannot
            # lose the close for a poll that was stored.  A schedule
            # that cannot be recorded is reported on the poll instead
            # of failing the call: the poll is already created, and
            # dropping it would lose the question, not just the
            # deadline — but a client that asked for a close must be
            # able to tell it will not run.
            from .poll_closes import PollClosesError, schedule_poll_close

            created_at = record.get("created_at") or time.time()
            close_at = float(created_at) + float(close_after)
            expires = record.get("expires_at")
            if expires is not None and close_at >= float(expires):
                record = {
                    **record,
                    "close_schedule_error": (
                        "the poll expires before its close"
                    ),
                }
            else:
                try:
                    # allow_due: a deadline that passed while the poll was
                    # being stored is kept for the close sweep to close.
                    close_at = schedule_poll_close(
                        self.node.config.poll_closes_path,
                        record["hash"],
                        close_at,
                        allow_due=True,
                    )
                except PollClosesError as exc:
                    log.warning("Could not schedule the poll close: %s", exc)
                    record = {**record, "close_schedule_error": str(exc)}
                else:
                    record = {**record, "close_at": close_at}
        if app.node is not None:
            app.publish(signed)
        return record

    def tan_repost(self, target: str) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_post

            post_hash = resolve_post(conn, target)["hash"]
        finally:
            conn.close()
        return app.repost(post_hash, publish=True)

    def tan_quote(
        self,
        target: str,
        text: str,
        *,
        image: Optional[str] = None,
        image_alt: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Quote a Tan post with *text* as the comment, from the console.

        When *image* is given — a base64 data URL, like :meth:`tan_post`
        takes — the bytes are decoded and pinned in the local media
        store first and the quote carries the descriptor, exactly like
        a post's image.  A quote is a top-level entry, so the
        top-level-only image rule bars replies, not quotes.
        """
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        # Resolve the target — and check it can be quoted — before
        # decoding or pinning the image: a refused quote must not
        # leave unreferenced bytes in the pinned media store, which
        # is never pruned.  resolve_post already refuses unknown,
        # deleted and expired targets.
        conn = self._tan_conn()
        try:
            from .tangents.tan import QUOTABLE_KINDS, resolve_post

            target_post = resolve_post(conn, target)
            if target_post.get("kind", "post") not in QUOTABLE_KINDS:
                raise ValueError("only posts and replies can be quoted")
            if not target_post.get("linked"):
                raise ValueError(
                    "post has not linked yet; sync its chain before quoting"
                )
            post_hash = target_post["hash"]
        finally:
            conn.close()
        image_attachment: Optional[Dict[str, Any]] = None
        if image is not None:
            from .tangents.tan import image_attachment_from_data_url

            image_attachment = image_attachment_from_data_url(
                image, Path(self._tan_db_path()).parent, alt=image_alt
            )
        return app.quote(post_hash, text, publish=True, image=image_attachment)

    def tan_share(
        self,
        target: str,
        *,
        to: Optional[str] = None,
        group: Optional[str] = None,
        broadcast: Optional[str] = None,
        channel: Optional[str] = None,
        timeout: float = 20.0,
    ) -> Dict[str, Any]:
        """Share a Tan post with a peer, into a group, with a broadcast
        list, or into a channel, from the console.

        Mirrors :meth:`forward_message`: the shared text is the post
        rendered by :func:`tau.tangents.tan.share_text` — author, text,
        and full hash, plus a poll's options — so the recipient reads it
        inline on any transport with no protocol change.  Delivery
        reuses :meth:`send_message` wholesale for a peer target — or
        :meth:`send_group_message` for a group target, fanning out one
        leg per member, or :meth:`send_broadcast` for a broadcast
        target, one DM per member, or :meth:`channel_send` for a
        channel target.
        Either way the share is a new message, so it carries no expiry,
        kind, or reply chain from the post, and the new outbound entry
        appears in the feed like any other send.  A repost shares its
        original; a post by a blocked author is refused, matching the
        CLI.  Exactly one of ``to``, ``group``, ``broadcast``, and
        ``channel`` is required.
        """
        if to is not None and (not isinstance(to, str) or not to.strip()):
            raise ValueError("target peer is required")
        if group is not None and (
            not isinstance(group, str) or not group.strip()
        ):
            raise ValueError("target group is required")
        if broadcast is not None and (
            not isinstance(broadcast, str) or not broadcast.strip()
        ):
            raise ValueError("target broadcast list is required")
        if channel is not None and (
            not isinstance(channel, str) or not channel.strip()
        ):
            raise ValueError("target channel is required")
        if (
            sum(
                target is not None
                for target in (to, group, broadcast, channel)
            )
            != 1
        ):
            raise ValueError(
                "exactly one of 'to', 'group', 'broadcast', and "
                "'channel' is required"
            )
        app = self._tan_app()
        if app is None:
            raise WebBridgeError(
                "the Tan social feed is not enabled; run serve --social"
            )
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_share_post, share_text

            post = resolve_share_post(conn, target)
        finally:
            conn.close()
        from .tangents.rules import RulesError, load_ruleset
        from .tangents.tan import apply_display_rules

        # Use the running Tan app's ruleset, like the timeline and
        # thread: the share guard must agree with what the console
        # shows as hidden. A rules file changed by another process
        # without reloading the app must not let a share send a post
        # the console still hides. The file is still read once to
        # prove it parses: a malformed rules file fails the share
        # instead of silently becoming "display everything".
        try:
            load_ruleset(getattr(self.node.config, "tan_rules_path", None))
        except RulesError as exc:
            raise ValueError(
                f"cannot share: the Tan rules could not be read: {exc}"
            ) from exc
        if not apply_display_rules([post], app.ruleset):
            # Like the CLI: a post the owner's display rules hide is
            # not amplified, even by hash.
            raise ValueError("cannot share a post hidden by your Tan display rules")
        author = str(post.get("author") or "")
        viewer = self._tan_viewer()
        if author and viewer is not None and author != viewer:
            # A post by a blocked peer must not be amplified.  An
            # unreadable block-list fails closed, matching the CLI.
            blocklist = getattr(self.node, "blocklist", None)
            if blocklist is None:
                raise ValueError("cannot share: the block-list could not be read")
            if blocklist.is_blocked(author):
                raise ValueError("cannot share a post by a blocked peer")
        if viewer is not None and author == viewer:
            label = "you"
        else:
            # Re-resolve the author so a newer alias wins, falling back
            # to the name recorded when the post arrived (or the short
            # hash) — the same order `forward_message` uses.
            label = None
            if author:
                registry = getattr(self.node, "registry", None)
                if registry is not None:
                    try:
                        found = registry.get(author)
                    except Exception:  # pragma: no cover - defensive
                        found = None
                    if found is not None:
                        label = found.display_name
            if not label:
                label = str(post.get("name") or "") or None
            if not label:
                label = short_hash(author) if author else "unknown"
        shared = share_text(post, label)
        if channel is not None:
            record = self.channel_send(channel.strip(), shared)
            return {"ok": True, "message": record}
        if group is not None:
            messages, response = self.send_group_message(
                group.strip(), shared, timeout=timeout
            )
            # The aggregate ok mirrors the group-send endpoint: a
            # refused or unqueueable leg reports False so the console
            # can name the members who missed the message instead of
            # closing the picker on a success flag.
            return {
                "ok": bool(response.get("ok", True)),
                "messages": messages,
                "response": response,
            }
        if broadcast is not None:
            result = self.send_broadcast(
                broadcast.strip(), shared, timeout=timeout
            )
            # The aggregate ok mirrors the group-send branch: a failed
            # leg reports False so the console can name the members
            # who missed the message instead of closing the picker on
            # a success flag.
            return {
                "ok": result.get("failed", 0) == 0,
                "response": result,
            }
        message, response = self.send_message(
            to.strip(), shared, timeout=timeout
        )
        return {"ok": True, "message": message, "response": response}

    def tan_delete(self, target: str) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_delete_target

            post_hash = resolve_delete_target(conn, target)
        finally:
            conn.close()
        return app.delete(post_hash, publish=True)

    def tan_edit(self, target: str, text: str) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            from .tangents.tan import resolve_post

            post_hash = resolve_post(conn, target)["hash"]
        finally:
            conn.close()
        return app.edit(post_hash, text, publish=True)

    def tan_save(self, target: str) -> Dict[str, Any]:
        # Saves are local-only: no signed entry and no gossip, so the
        # social app is not needed — the same as `tau tan save`.
        from .tangents.tan import save_post

        conn = self._tan_conn()
        try:
            return save_post(conn, target)
        finally:
            conn.close()

    def tan_unsave(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import unsave_post

        conn = self._tan_conn()
        try:
            return unsave_post(conn, target)
        finally:
            conn.close()

    def tan_hide(self, target: str) -> Dict[str, Any]:
        # Hides are local-only: no signed entry and no gossip, so the
        # social app is not needed — the same as `tau tan hide`.
        from .tangents.tan import hide_post

        conn = self._tan_conn()
        try:
            return hide_post(conn, target)
        finally:
            conn.close()

    def tan_unhide(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import unhide_post

        conn = self._tan_conn()
        try:
            return unhide_post(conn, target)
        finally:
            conn.close()

    def tan_pin(self, target: str) -> Dict[str, Any]:
        # Pins are local-only: no signed entry and no gossip, so the
        # social app is not needed — the same as `tau tan pin`.
        from .identity import destination_hash, load_identity
        from .tangents.tan import pin_post

        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                owner = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                owner = (
                    destination_hash(identity).hex()
                    if identity is not None
                    else None
                )
            if owner is None:
                raise RequestError(
                    "this node has no identity, so nothing of yours can be "
                    "pinned; run `tau init` to create one"
                )
            return pin_post(conn, target, owner=owner)
        finally:
            conn.close()

    def tan_unpin(self, target: str) -> Dict[str, Any]:
        from .tangents.tan import unpin_post

        conn = self._tan_conn()
        try:
            return unpin_post(conn, target)
        finally:
            conn.close()

    def tan_saved(
        self, *, limit: int = 30, offset: int = 0
    ) -> Dict[str, Any]:
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import annotate_pinned, annotated_saved_posts

        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            posts, next_offset = annotated_saved_posts(
                conn, limit=limit, offset=offset, viewer=viewer, ruleset=ruleset
            )
            annotate_pinned(conn, posts)
            return {"posts": posts, "next_offset": next_offset}
        finally:
            conn.close()

    def tan_hidden(
        self, *, limit: int = 30, offset: int = 0
    ) -> Dict[str, Any]:
        """Hidden posts, newest hide first, with the timeline's annotations.

        Mirrors :func:`tau.cli.cmd_tan_hidden`: the same list the CLI
        shows — your own hidden posts, including ones deleted after the
        hide (text blanked) — so the console shows exactly what the CLI
        shows for the same store.  Muted authors, muted keywords and
        the display ruleset filter the view the way they filter the
        saved and pinned views, and pages fill to *limit* visible
        posts, the way the pinned view does.
        """
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import annotate_pinned, annotate_saved, annotated_hidden_posts

        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            posts, next_offset = annotated_hidden_posts(
                conn,
                limit=limit,
                offset=offset,
                viewer=viewer,
                ruleset=ruleset,
                exclude_authors=blocked,
                exclude_all=exclude_all,
            )
            annotate_saved(conn, posts)
            annotate_pinned(conn, posts)
            return {"posts": posts, "next_offset": next_offset}
        finally:
            conn.close()

    def tan_pinned(
        self, *, limit: int = 30, offset: int = 0
    ) -> Dict[str, Any]:
        """Pinned posts, newest pin first, with the timeline's annotations.

        Mirrors :func:`tau.cli.cmd_tan_pinned`: the same selection and
        visibility rules, so the console shows exactly what the CLI
        shows for the same store — including the node's block-list,
        which hides blocked authors' posts here the same way the
        timeline hides them.
        """
        from .identity import destination_hash, load_identity
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import annotate_saved, annotated_pinned_posts

        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._tan_conn()
        try:
            app = self._tan_app()
            if app is not None:
                viewer = app.author
            else:
                identity = load_identity(self.node.config.identity_path)
                viewer = (
                    destination_hash(identity).hex() if identity is not None else None
                )
            if app is not None:
                ruleset = app.ruleset
            else:
                try:
                    ruleset = load_ruleset(
                        getattr(self.node.config, "tan_rules_path", None)
                    )
                except RulesError:
                    ruleset = Ruleset()
            posts, next_offset = annotated_pinned_posts(
                conn,
                limit=limit,
                offset=offset,
                viewer=viewer,
                ruleset=ruleset,
                exclude_authors=blocked,
                exclude_all=exclude_all,
            )
            annotate_saved(conn, posts)
            return {"posts": posts, "next_offset": next_offset}
        finally:
            conn.close()

    def tan_sync(self, *, explore: bool = True) -> Dict[str, Any]:
        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        return app.sync(self.node, explore=explore)

    # -- Public channels ---------------------------------------------------

    def _channel_app(self) -> Optional[Any]:
        app = getattr(self.node, "channel_app", None)
        return app if getattr(app, "db_path", None) is not None else None

    def _channel_db_path(self) -> Path:
        app = self._channel_app()
        if app is not None:
            return Path(app.db_path)
        return Path(self.node.config.channels_db_path)

    def _channel_conn(self) -> Any:
        from .channels import init_db

        return init_db(self._channel_db_path())

    def _local_channel_app(self) -> Any:
        """A ChannelApp for local-only ops (join/leave/list/read).

        The attached app when channels are enabled, so the console
        sees exactly what the running node serves; otherwise a fresh
        app over the same store, which never touches the network.
        """
        from .channels import ChannelApp
        from .identity import load_identity

        app = self._channel_app()
        if app is not None:
            return app
        identity = load_identity(self.node.config.identity_path)
        if identity is None:
            raise WebBridgeError("no identity; run `tau init` first")
        return ChannelApp(
            self.node.config, identity, name=getattr(self.node, "name", None)
        )

    def channel_list(self) -> List[Dict[str, Any]]:
        """Joined channels, most recently joined first, pinned first, with unread counts.

        A muted channel carries ``muted: True`` and an unread count
        of 0 — the count path already excludes it — so the console
        can show the quiet state without a second round-trip.
        """
        app = self._local_channel_app()
        memberships = app.memberships()
        pinned = load_pinned_set(self._pinned_path(), "channel")
        unread = app.unread_counts()
        muted = self._muted_channels()
        for membership in memberships:
            membership["pinned"] = membership.get("channel") in pinned
            membership["unread"] = unread.get(membership["channel"], 0)
            membership["muted"] = membership["channel"] in muted
        memberships.sort(key=lambda item: not item["pinned"])
        return memberships

    def channel_messages(
        self, channel: str, *, limit: int = 20
    ) -> List[Dict[str, Any]]:
        """Stored messages for *channel*, newest first, minus blocked authors.

        Vote and close records are hidden — they render on the poll
        itself — and each poll carries its derived ``poll`` tally,
        counted from the channel's full history so votes a page left
        out still count.

        Each message carries a ``reactions`` summary — ``[{reaction,
        count, reactors}]`` grouped by token — so the console renders
        counts without re-fetching.
        """
        from .channels import (
            channel_history,
            channel_messages_all,
            clean_channel_name,
            reactions_for_messages,
            summarize_reactions,
        )

        name = clean_channel_name(channel)
        # One snapshot for every console surface: the node's cached
        # block-list, the same list the DM gate enforces.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._channel_conn()
        try:
            messages = channel_history(conn, name, limit=limit)
            full = channel_messages_all(conn, name)
            grouped = reactions_for_messages(
                conn,
                name,
                [str(item.get("hash", "")) for item in messages],
                exclude_authors=sorted(blocked),
            )
        finally:
            conn.close()
        if exclude_all:
            return []
        full = [
            record
            for record in full
            if str(record.get("author", "")) not in blocked
        ]
        attach_channel_poll_tallies(
            full,
            own_hash=getattr(self.node, "destination_hexhash", None),
        )
        by_hash = {str(record.get("hash")): record for record in full}
        visible = []
        for message in messages:
            if str(message.get("author", "")) in blocked:
                continue
            if is_channel_poll_vote(message) or is_channel_poll_close(message):
                continue
            match = by_hash.get(str(message.get("hash")))
            if match is not None and "poll" in match:
                message["poll"] = match["poll"]
            visible.append(message)
        for message in visible:
            message["reactions"] = summarize_reactions(
                grouped.get(str(message.get("hash", "")), [])
            )
        return visible

    def channel_search(
        self, channel: str, query: str, *, limit: int = 20
    ) -> List[Dict[str, Any]]:
        """Stored messages in *channel* matching *query*, newest first, minus blocked authors."""
        from .channels import clean_channel_name, search_channel_messages

        name = clean_channel_name(channel)
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query 'q' is required")
        # One snapshot for every console surface: the node's cached
        # block-list, the same list the DM gate enforces.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        if exclude_all:
            return []
        conn = self._channel_conn()
        try:
            return search_channel_messages(
                conn, name, query, limit=limit, exclude_authors=blocked
            )
        finally:
            conn.close()

    def channel_join(self, channel: str) -> Dict[str, Any]:
        """Join *channel*, recording membership locally."""
        return self._local_channel_app().join(channel)

    def channel_topic(self, channel: str) -> Dict[str, Any]:
        """Current topic for *channel*, or ``None`` when unset."""
        from .channels import clean_channel_name

        return {
            "channel": clean_channel_name(channel),
            "topic": self._local_channel_app().topic(channel),
        }

    def channel_set_topic(self, channel: str, topic: str) -> Dict[str, Any]:
        """Set (or clear, with ``""``) the topic of a joined channel."""
        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        return app.set_topic(channel, topic, publish=True)

    def channel_pin(self, channel: str, digest: str) -> Dict[str, Any]:
        """Pin a stored message in *channel*; pins survive pruning."""
        return self._local_channel_app().pin(channel, digest)

    def channel_unpin(self, channel: str, digest: str) -> Dict[str, Any]:
        """Drop the pin on a message in *channel*."""
        from .channels import clean_channel_name

        unpinned = self._local_channel_app().unpin(channel, digest)
        return {
            "channel": clean_channel_name(channel),
            "hash": digest,
            "unpinned": unpinned,
        }

    def channel_pins(self, channel: str) -> List[Dict[str, Any]]:
        """Pinned messages for *channel*, newest pin first, minus blocked authors."""
        from .channels import clean_channel_name, list_pins

        name = clean_channel_name(channel)
        # One snapshot for every console surface: the node's cached
        # block-list, the same list the DM gate enforces.
        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        conn = self._channel_conn()
        try:
            pins = list_pins(conn, name, exclude_authors=sorted(blocked))
        finally:
            conn.close()
        if exclude_all:
            return []
        return pins

    def channel_leave(self, channel: str) -> Dict[str, Any]:
        """Leave *channel*; cached messages are kept."""
        from .channels import clean_channel_name

        left = self._local_channel_app().leave(channel)
        return {"channel": clean_channel_name(channel), "left": left}

    def _vet_channel_contact(
        self, contact: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Clean a channel contact card and apply the sharing policy.

        Shared by immediate and scheduled channel sends so both refuse
        the same cards.  Returns ``None`` when no card was given.
        """
        from .scheduled_channel import channel_contact_refusal

        if contact is None:
            return None
        cleaned = clean_contact(contact)
        if cleaned is None:
            raise ValueError(
                "contact must have a name and a 32 character hex "
                "destination hash"
            )
        # Same refusals as direct and group sends: never publish
        # your own card, and never amplify a blocked peer to a
        # channel, failing closed if the block-list is unreadable.
        refusal = channel_contact_refusal(
            cleaned,
            own_hash=getattr(self.node, "destination_hexhash", ""),
            blocklist=getattr(self.node, "blocklist", None),
        )
        if refusal is not None:
            raise ValueError(refusal)
        return cleaned

    def channel_send(
        self,
        channel: str,
        text: str,
        *,
        reply_to: Optional[str] = None,
        expires_in: Optional[float] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Send *text* to a joined channel, gossiping it to peers.

        ``reply_to`` is a parent message's hash or unique hex prefix
        in the same channel.

        *expires_in* is an optional disappearing lifetime in seconds;
        without one, a per-channel disappearing default fills the
        expiry in, exactly like the CLI's ``tau channel send``.

        ``location`` pins a place on a top-level message
        (``{"lat": .., "lon": .., "name": ..}``); it is refused on a
        reply, exactly like the CLI's ``--location``.

        ``contact`` shares a peer's card on a top-level message
        (``{"name": .., "destination_hash": <32 hex>}``); it is
        refused on a reply, exactly like the CLI's ``--contact``.
        """
        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        cleaned_contact = self._vet_channel_contact(contact)
        expires_at = None
        if expires_in is not None:
            expires_at = time.time() + float(expires_in)
        return app.send(
            channel,
            text,
            publish=True,
            reply_to=reply_to,
            expires_at=expires_at,
            location=location,
            contact=cleaned_contact if cleaned_contact is not None else contact,
        )

    def channel_edit(
        self, channel: str, target: str, text: str
    ) -> Dict[str, Any]:
        """Edit your own message in a joined channel, gossiping it to peers."""
        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        return app.edit(channel, target, text, publish=True)

    def channel_react(
        self, channel: str, target: str, reaction: str
    ) -> Dict[str, Any]:
        """React to a stored channel message, gossiping it to peers.

        An empty *reaction* clears this node's reaction to the
        message.
        """
        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        return app.react(channel, target, reaction, publish=True)

    def channel_poll(
        self, channel: str, question: str, options: Any
    ) -> Dict[str, Any]:
        """Post a poll in a joined channel, gossiping it to peers."""
        from .channels import clean_channel_name

        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        name = clean_channel_name(channel)
        if not isinstance(question, str) or not question.strip():
            raise ValueError("field 'question' is required")
        cleaned = clean_channel_poll_options(options)
        return app.send(name, question, publish=True, poll_options=cleaned)

    def channel_vote(
        self, channel: str, poll: str, option: Any
    ) -> Dict[str, Any]:
        """Vote on a channel poll: *option* is a 1-based number or exact text."""
        from .channels import clean_channel_name

        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        name = clean_channel_name(channel)
        if not isinstance(poll, str) or not poll.strip():
            raise ValueError("field 'poll' is required")
        history = app.all_history(name)
        record = resolve_channel_poll(history, poll)
        own_hash = getattr(self.node, "destination_hexhash", None)
        tally = channel_poll_tally(history, record, own_hash=own_hash)
        if tally["closed"]:
            raise ValueError("this poll is closed")
        options = tally["options"]
        choice = str(option).strip() if option is not None else ""
        index: Optional[int] = None
        if choice.isdigit():
            index = int(choice) - 1
        else:
            for position, text in enumerate(options):
                if text == choice:
                    index = position
                    break
        if index is None or not 0 <= index < len(options):
            raise ValueError(
                "option must be a number 1-"
                f"{len(options)} or one of: {', '.join(options)}"
            )
        identity = channel_poll_identity(record)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        return app.send(
            name,
            f"voted: {options[index]}",
            publish=True,
            poll_vote={
                "target": {"author": identity[0], "sent_at": identity[1]},
                "option": index,
            },
        )

    def channel_close_poll(self, channel: str, poll: str) -> Dict[str, Any]:
        """Close a channel poll this node created, freezing the tally."""
        from .channels import clean_channel_name

        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        name = clean_channel_name(channel)
        if not isinstance(poll, str) or not poll.strip():
            raise ValueError("field 'poll' is required")
        history = app.all_history(name)
        record = resolve_channel_poll(history, poll)
        own_hash = getattr(self.node, "destination_hexhash", None)
        identity = channel_poll_identity(record)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        if own_hash is None or identity[0] != own_hash.lower():
            raise ValueError("only the poll's creator can close it")
        tally = channel_poll_tally(history, record, own_hash=own_hash)
        if tally["closed"]:
            raise ValueError("this poll is already closed")
        return app.send(
            name,
            "closed the poll",
            publish=True,
            poll_close={"author": identity[0], "sent_at": identity[1]},
        )

    def channel_schedule(
        self, channel: str, text: str, *, send_in: float,
        poll_options: Optional[List[str]] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        expires_in: Optional[float] = None,
        reply_to: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Queue a channel message for later, like ``tau channel send --delay``.

        Scheduling needs no attached channel app — the queue file is
        the same one the CLI writes, and the serving node publishes due
        entries when it has an app.  Membership is checked up front so
        a message for a channel never joined is refused here, not on
        every publish pass.

        With *poll_options* the entry is a poll instead: the text is
        its question and the options ride alongside it.  A *location*
        pins a place on the queued message, like an immediate send;
        a poll cannot carry one.  A *contact* shares a peer's card on
        the queued message, like an immediate send; a poll cannot
        carry one either.  An *expires_in* makes the queued message a
        disappearing one, seconds from publish until it expires, like
        an immediate send's ``expires_in`` — and a poll can carry one.
        A *reply_to* makes the queued message a reply, like an
        immediate send's ``reply_to``: a hash or unique prefix of the
        parent message, resolved here against the channel store, so
        an unknown or ambiguous parent is refused up front; a poll
        cannot carry one.
        """
        from .channels import clean_channel_name, is_member, resolve_message_digest
        from .scheduled_channel import schedule_channel_message, schedule_channel_poll

        name = clean_channel_name(channel)
        conn = self._channel_conn()
        try:
            member = is_member(conn, name)
            resolved_reply_to: Optional[str] = None
            if member and reply_to is not None:
                if not isinstance(reply_to, str):
                    raise ValueError("field 'reply_to' must be a message hash")
                resolved_reply_to = resolve_message_digest(conn, name, reply_to)
        finally:
            conn.close()
        if not member:
            raise ValueError(f"not a member of channel {name!r}; join it first")
        config = self.node.config
        if poll_options is not None:
            if location is not None:
                raise ValueError("a scheduled poll cannot carry a location")
            if contact is not None:
                raise ValueError("a scheduled poll cannot carry a contact card")
            if resolved_reply_to is not None:
                raise ValueError("a scheduled poll cannot carry a reply")
            entry = schedule_channel_poll(
                config.scheduled_channel_messages_path,
                channel=name,
                question=text,
                options=poll_options,
                publish_at=time.time() + float(send_in),
                name=getattr(self.node, "name", None),
                expires_in=expires_in,
                disappearing_path=config.disappearing_path,
            )
            return entry.to_dict()
        if resolved_reply_to is not None:
            if location is not None:
                raise ValueError("a scheduled reply cannot carry a location")
            if contact is not None:
                raise ValueError("a scheduled reply cannot carry a contact card")
        entry = schedule_channel_message(
            config.scheduled_channel_messages_path,
            channel=name,
            text=text,
            publish_at=time.time() + float(send_in),
            name=getattr(self.node, "name", None),
            location=location,
            contact=self._vet_channel_contact(contact),
            expires_in=expires_in,
            reply_to=resolved_reply_to,
            disappearing_path=config.disappearing_path,
        )
        return entry.to_dict()

    def channel_scheduled_messages(
        self, channel: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Queued channel messages, soonest first (the CLI's ``channel scheduled``)."""
        from .channels import clean_channel_name
        from .scheduled_channel import load_scheduled_channel_messages

        queue = load_scheduled_channel_messages(
            self.node.config.scheduled_channel_messages_path
        )
        entries = queue.messages
        if channel is not None:
            name = clean_channel_name(channel)
            entries = tuple(entry for entry in entries if entry.channel == name)
        return [entry.to_dict() for entry in entries]

    def channel_cancel_scheduled_message(self, prefix: str) -> Dict[str, Any]:
        """Drop one queued channel message, like ``tau channel cancel-scheduled``.

        When a publish attempt already stored the signed message locally,
        the stored copy is removed too — dropping only the queue entry
        would leave it in the local channel history.  Returns the
        cancelled entry and whether a stored message was removed.
        """
        from .scheduled_channel import cancel_scheduled_channel_message

        deleted_local = False

        def _delete_stored(entry: Any) -> None:
            nonlocal deleted_local
            if entry.message_hash is None:
                return
            app = self._local_channel_app()
            if app.delete_message(entry.message_hash):
                deleted_local = True

        entry = cancel_scheduled_channel_message(
            self.node.config.scheduled_channel_messages_path,
            prefix,
            on_cancel=_delete_stored,
        )
        return {"cancelled": entry.to_dict(), "deleted_local": deleted_local}

    def channel_edit_scheduled_message(
        self,
        target: str,
        *,
        text: Optional[str] = None,
        send_in: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Change the text and/or publish time of a queued channel message.

        Like :meth:`channel_schedule_message`: only the queue entry is
        touched, so no attached channel app is needed.  A *send_in*
        counts from now, the same way the console's Send-later picker
        does.
        """
        from .scheduled_channel import edit_scheduled_channel_message

        publish_at = None
        if send_in is not None:
            publish_at = time.time() + float(send_in)
        entry = edit_scheduled_channel_message(
            self.node.config.scheduled_channel_messages_path,
            target,
            text=text,
            publish_at=publish_at,
            # Validate against the name the serving app publishes with
            # (node.name, refreshed at startup), not the configured name.
            name=getattr(self.node, "name", None),
        )
        return entry.to_dict()

    def channel_sync(
        self, channel: Optional[str] = None, *, limit: int = 20
    ) -> Dict[str, Any]:
        """Pull missing history for *channel*, or every joined channel."""
        app = self._channel_app()
        if app is None:
            raise WebBridgeError(
                "public channels are not enabled; run serve --channels"
            )
        if channel:
            return app.sync(self.node, channel, limit=limit)
        return app.sync_all(self.node, limit=limit)

    # -- Personal mesh pages -------------------------------------------------

    def page_list(self) -> Dict[str, Any]:
        """Cached peer pages plus this node's own page, display-ready.

        A node-like without a page store (e.g. in tests) simply has
        no cached pages, mirroring :meth:`_peer_profile` returning
        None without a profile store.  Blocked authors never reach
        this view, the same as channel history.
        """
        from .pages import public_page

        blocklist = getattr(self.node, "blocklist", None)
        blocked = blocklist.blocked if blocklist is not None else frozenset()
        exclude_all = bool(blocklist is not None and blocklist.block_all)
        pages: List[Dict[str, Any]] = []
        store = getattr(self.node, "page_store", None)
        if store is not None and not exclude_all:
            pages = [
                public_page(doc)
                for doc in store.all()
                if str(doc.get("author", "")) not in blocked
            ]
        refresh = getattr(self.node, "refresh_local_page", None)
        if callable(refresh):
            refresh()
        local = getattr(self.node, "local_page", None)
        mine = public_page(local) if local is not None else None
        return {"pages": pages, "mine": mine, "count": len(pages)}

    def page_fetch(self, peer: str) -> Dict[str, Any]:
        """Fetch *peer*'s page over RNS and return its display view.

        The peer is resolved first, so a bad name is a client error
        (``ValueError``) while a peer that cannot be reached raises
        ``NodeError``.  When the peer has nothing newer than the
        stored copy, the stored copy is returned; ``page`` is None
        when the peer publishes no page at all.
        """
        from .pages import public_page

        if not isinstance(peer, str) or not peer.strip():
            raise ValueError("field 'peer' is required")
        resolve = getattr(self.node, "resolve_peer", None)
        if resolve is None or not callable(resolve):
            raise WebBridgeError("this node cannot fetch pages")
        try:
            peer_obj = resolve(peer.strip())
        except (NodeError, PeerError) as exc:
            raise ValueError(str(exc)) from exc
        doc = self.node.request_page(peer_obj)
        if doc is None:
            store = getattr(self.node, "page_store", None)
            doc = store.get(peer_obj.hexhash) if store is not None else None
        return {"page": public_page(doc) if doc is not None else None}

    def page_file(self, author: str, sha256: str) -> Optional[Tuple[bytes, str]]:
        """Return ``(bytes, name)`` for a stored linked page file, or None.

        The digest is the address: only a blob this node actually
        holds under that digest is ever served, and only when the
        author's stored page still links it — a file from another
        page cannot be pulled under this author's name.  The bytes
        are re-checked against the digest before serving.
        """
        from .pages import load_page_file

        author_hex = str(author).strip().lower()
        digest = str(sha256).strip().lower()
        if len(author_hex) != 32 or len(digest) != 64:
            return None
        try:
            bytes.fromhex(author_hex)
            bytes.fromhex(digest)
        except ValueError:
            return None
        store = getattr(self.node, "page_store", None)
        if store is None:
            return None
        doc = store.get(author_hex)
        if doc is None:
            return None
        entry = next(
            (
                item
                for item in doc.get("files", [])
                if item.get("sha256") == digest
            ),
            None,
        )
        if entry is None:
            return None
        data = load_page_file(
            getattr(self.node.config, "page_files_dir", None), digest
        )
        if data is None:
            return None
        return data, str(entry["name"])

    def tan_rules(self) -> Dict[str, Any]:
        """This node's Tan admission ruleset, as ``tau tan rules`` reports it.

        The live Tan app's ruleset when the feed is enabled, so the
        console shows exactly what the running node enforces; otherwise
        the rules file in the data directory. A rules file that cannot
        be parsed fails closed here exactly as it does for admission.
        """
        from .tangents.rules import RulesError, Ruleset, load_ruleset

        app = self._tan_app()
        if app is not None:
            return app.ruleset.to_dict()
        config = getattr(self.node, "config", None)
        path = getattr(config, "tan_rules_path", None)
        if path is None:
            raise WebBridgeError("this node has no data directory")
        try:
            return load_ruleset(path).to_dict()
        except RulesError:
            return Ruleset(default_allow=False).to_dict()

    def update_tan_rules(self, payload: Any) -> Dict[str, Any]:
        """Replace the Tan admission ruleset and apply it to the running node.

        *payload* is the full ruleset as ``Ruleset.to_dict`` reports it.
        Author entries accept a peer name or author hash, resolved like
        ``tau tan rules`` resolves them; anything unresolvable, or a
        malformed ruleset, is a ``ValueError``. The saved ruleset is
        reloaded into the live Tan app, so the change applies at once
        instead of on the next restart — a CLI edit still needs a
        restart, since the CLI cannot reach the running process.
        """
        from .tangents.rules import Ruleset, save_ruleset
        from .tangents.tan import resolve_author

        if not isinstance(payload, dict):
            raise ValueError("ruleset must be a JSON object")
        config = getattr(self.node, "config", None)
        path = getattr(config, "tan_rules_path", None)
        if path is None:
            raise WebBridgeError("this node has no data directory")
        data = dict(payload)
        conn = self._tan_conn()
        try:
            for field in ("allow_authors", "block_authors"):
                values = data.get(field)
                if values is None:
                    continue
                if not isinstance(values, list):
                    raise ValueError(f"{field} must be a list of authors")
                resolved = []
                for value in values:
                    author, _ = resolve_author(
                        conn, value, registry=self.node.registry
                    )
                    resolved.append(author)
                data[field] = resolved
        finally:
            conn.close()
        ruleset = Ruleset.from_dict(data)
        save_ruleset(path, ruleset)
        app = self._tan_app()
        if app is not None:
            app.reload_ruleset()
        return ruleset.to_dict()

    def tan_verify(self) -> Dict[str, Any]:
        """Audit the local Tan store, re-verifying every entry and its chain.

        Opens the store read-only, like ``tau tan verify``: verifying
        must never create a missing store or write to an existing one.
        Only one audit runs at a time; a second caller gets a
        ``WebBridgeError`` (answered 429) instead of queuing behind a
        full-store signature check.
        """
        import sqlite3

        from .tangents.tan import verify_store

        path = self._tan_db_path()
        if not path.is_file():
            raise FileNotFoundError(f"no Tan store at {path}")
        if not self._verify_lock.acquire(blocking=False):
            raise WebBridgeError("a store audit is already running")
        try:
            conn = sqlite3.connect(
                f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=10.0
            )
            conn.row_factory = sqlite3.Row
            try:
                return verify_store(conn)
            finally:
                conn.close()
        finally:
            self._verify_lock.release()


    def messages_export(self) -> Dict[str, Any]:
        """Return the portable backup document the CLI writes.

        The same document ``tau messages export`` produces, so a
        console backup restores with the CLI and vice versa.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise WebBridgeError("this node has no message inbox")
        document = inbox.export_document()
        # The console must never hand out a backup it cannot import
        # back: the import route rejects bodies over MAX_IMPORT_BYTES,
        # so an export past that size is refused here, with the CLI as
        # the route for larger histories.
        size = len(json.dumps(document, ensure_ascii=False).encode("utf-8"))
        if size > MAX_IMPORT_BYTES:
            raise ValueError(
                "this export is larger than the console can import back "
                f"({MAX_IMPORT_BYTES // (1024 * 1024)} MiB); back up with "
                "`tau messages export` from the command line instead"
            )
        return document

    def messages_import(self, document: Any) -> Dict[str, Any]:
        """Merge an export document into the node inbox.

        Returns the same ``{"imported", "present", "skipped",
        "errors"}`` counts as the CLI import; a bad entry is skipped
        with its error recorded and never aborts the rest. Newly
        imported entries are also mirrored into the console feed, so
        restored messages show up right away instead of landing in
        the inbox only. A message its sender retracted is skipped
        like on the command line, so an old export cannot resurrect
        it — or mirror it into the feed.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise WebBridgeError("this node has no message inbox")
        # The inbox reports the records this call stored, so a concurrent
        # import or live arrival can never make the same entry mirror twice.
        inserted: List[Dict[str, Any]] = []
        mailbox = getattr(self.node, "mailbox", None)
        if mailbox is not None:
            # Like the CLI import: hold the mailbox transaction across
            # the import so a retract persisted by a running node is
            # seen, and it cannot land between the check and the insert.
            with mailbox.transaction():
                result = inbox.import_messages(
                    document,
                    inserted=inserted,
                    is_retracted=mailbox.is_retracted,
                    is_group_retracted=mailbox.is_group_retracted,
                    pending_group_edit=mailbox.pending_group_edit,
                )
        else:
            result = inbox.import_messages(document, inserted=inserted)
        if mailbox is not None:
            # A group poll imported from history never passed the wire
            # handler, so record its durable identity now — the same
            # recording the CLI import performs.  A genuine
            # retired-group close for it must still validate after the
            # poll record itself is evicted (see #854).
            record_imported_group_poll_identities(mailbox, inserted)
        # A group export carries verifiable rename-lineage evidence
        # (see #801): restore the predecessor link on this node so
        # the imported older messages join the group's history, the
        # same restore the CLI import performs.  A failed group
        # write leaves the messages in place; a re-import retries
        # the lineage.
        groups = getattr(self.node, "groups", None)
        if groups is not None and isinstance(document, dict):
            entries = document.get("group_lineage")
            group_id = document.get("group_id")
            if (
                isinstance(entries, list)
                and entries
                and isinstance(group_id, str)
            ):
                try:
                    recorded = groups.record_imported_lineage(
                        group_id, entries
                    )
                except OSError:
                    log.exception("could not record imported group lineage")
                    recorded = 0
                    result["group_lineage_error"] = (
                        "messages were imported, but group lineage could not "
                        "be recorded; retry the import to restore it"
                    )
                if recorded:
                    result["group_lineage_recorded"] = recorded
        # An invalid entry's id comes from untrusted JSON and may hold
        # a lone surrogate, which the UTF-8 response encoder cannot
        # write. Replace unencodable characters so the counts still
        # reach the console.
        for error in result["errors"]:
            for key in ("id", "error"):
                value = error.get(key)
                if isinstance(value, str):
                    error[key] = value.encode("utf-8", "replace").decode("utf-8")
        if inserted:
            self._mirror_imported_messages(inserted)
            # Other open consoles learn the new unread counts from SSE;
            # the importing tab also gets them in the response.
            unread = self.unread()
            self.bus.publish({"type": "unread", "unread": unread})
            result["unread"] = unread
        return result

    def _mirror_imported_messages(
        self,
        records: List[Dict[str, Any]],
        *,
        reject_removed_wire_id: bool = False,
    ) -> None:
        """Append newly imported inbox records to the console feed.

        The feed is the console's own log, not a view of the inbox,
        so without this a restore would land in ``inbox.json`` only
        and the user would see nothing change. Records are mirrored
        in stored (oldest-first) order with the same field mapping
        live traffic uses in :meth:`record_inbound`; a disappearing
        message whose deadline already passed is skipped — the feed
        purges it on read anyway — and the log is saved once, not
        once per entry.  With *reject_removed_wire_id* a record whose
        wire id was removed since it was stored (a retraction that
        landed after the store) is not mirrored back, like the live
        inbound path in :meth:`record_inbound`.
        """
        names = {
            item["destination"]: item["name"]
            for item in self.peers()
            if isinstance(item.get("destination"), str)
            and isinstance(item.get("name"), str)
            and item.get("name")
        }
        now = time.time()
        appended: List[Dict[str, Any]] = []
        for record in records:
            expires_at = record.get("expires_at")
            if (
                isinstance(expires_at, (int, float))
                and not isinstance(expires_at, bool)
                and float(expires_at) <= now
            ):
                continue
            direction = (
                record.get("direction")
                if record.get("direction") in ("in", "out")
                else "in"
            )
            peer_hash = str(record.get("destination") or "")
            if direction == "in":
                peer_name = str(record.get("from") or "")
                if not peer_name or peer_name == "unknown":
                    peer_name = short_hash(peer_hash) if peer_hash else "unknown"
            else:
                peer_name = names.get(peer_hash) or (
                    short_hash(peer_hash) if peer_hash else "unknown"
                )
            group = record.get("group") if record.get("kind") == "group" else None
            wire_id = record.get("id")
            # A file record has no text: describe it the way the live
            # file arrival does, so the feed shows the same line.  The
            # metadata rides along like the live path passes it, so the
            # restored entry is a file entry everywhere — the download
            # link, the forward guard, and the feed's forward button
            # all see it, instead of forwarding a fake "Received file"
            # line as a DM.
            file_meta = None
            if record.get("kind") == "file":
                text = file_arrival_text(record)
                file_meta = {
                    "name": record.get("name"),
                    "size": record.get("size"),
                    "sha256": record.get("sha256"),
                }
                # The attribution rides on the file entry so a
                # re-forward passes the original sender on instead of
                # re-attributing to the intermediate forwarder.
                forwarded_from = clean_forwarded_from_or_none(
                    record.get("forwarded_from")
                )
                if forwarded_from is not None:
                    file_meta["forwarded_from"] = forwarded_from
                # The voice marker rides on the entry so restored voice
                # notes render as players and forward as voice notes.
                if record.get("voice") is True:
                    file_meta["voice"] = True
            else:
                text = str(record.get("text") or "")
            message = self._append_message(
                direction=direction,
                peer=peer_hash or None,
                peer_name=sanitize_name(peer_name, fallback="unknown"),
                text=text,
                # A group send's legs share the fan-out's wire time
                # (``leg_sent_at``); the record's ``sent_at`` is the
                # later write time, which members cannot match.
                sent_at=(
                    _as_float(record.get("leg_sent_at"))
                    if direction == "out" and isinstance(group, str)
                    and record.get("leg_sent_at") is not None
                    else _as_float(record.get("sent_at"))
                ),
                received_at=_as_float(record.get("received_at"), default=time.time()),
                status="received" if direction == "in" else "delivered",
                group=group if isinstance(group, str) else None,
                group_name=(
                    str(record.get("group_name") or "")
                    if isinstance(record.get("group_name"), str)
                    else None
                ),
                expires_at=(
                    float(expires_at)
                    if isinstance(expires_at, (int, float))
                    and not isinstance(expires_at, bool)
                    else None
                ),
                wire_id=wire_id if isinstance(wire_id, str) else None,
                in_reply_to=record.get("in_reply_to"),
                file=file_meta,
                save=False,
                reject_removed_wire_id=reject_removed_wire_id,
            )
            if message is None:
                # A retracted outbound send the import would otherwise
                # resurrect: the record stays out of the restored feed.
                continue
            appended.append(message)
        self._save_messages()
        # Live consoles show arrivals from their message events; publish
        # the restored entries the same way, in feed order. Blocked
        # senders stay hidden like the messages API hides them: the
        # record is kept for unblocking, but no event shows it.
        # A reaction cached before its target arrived — stored when
        # both lookups missed — is seeded into the entry by
        # _append_message; on a group message it may name a reactor
        # who is not on the pinned roster, so the roster filters it
        # here, before the event is published.  (The snapshot read in
        # messages() filters the same way; the live event bypasses
        # that read, so it needs its own filter.)
        blocklist = getattr(self.node, "blocklist", None)
        groups = getattr(self.node, "groups", None)
        rosters: Dict[str, Optional[Set[str]]] = {}
        if groups is not None:
            rosters = pinned_rosters(
                groups,
                {
                    str(message.get("group"))
                    for message in appended
                    if isinstance(message.get("group"), str)
                    and message.get("group")
                },
            )
        for message in appended:
            if (
                message.get("direction") == "in"
                and blocklist is not None
                and blocklist.is_blocked(
                    message.get("destination") or message.get("peer")
                )
            ):
                continue
            group_id = message.get("group")
            if (
                isinstance(group_id, str)
                and group_id
                and message.get("reactions")
            ):
                message["reactions"] = visible_reactions(
                    message["reactions"], rosters.get(group_id)
                )
            self.bus.publish({"type": "message", "message": message})

    def dm_requests(self) -> List[Dict[str, Any]]:
        """Held DM requests, oldest first, with the sender's display name.

        The same list ``tau messages requests`` prints, so the console
        reviews exactly what the CLI reviews.  Names come from the
        node's live registry, like the rest of the console.  Requests
        from blocked senders are hidden, like the rest of the console
        hides blocked senders' content: the owner declines those from
        the CLI.  An unreadable block-list hides everything (fail
        closed), matching the node.
        """
        config = self.node.config
        registry = getattr(self.node, "registry", None)
        blocked = load_blocked_set(config.blocklist_path)
        if blocked is None:
            return []
        requests = []
        for request in list_dm_requests(config.dm_requests_path):
            if request.sender in blocked:
                continue
            peer = registry.get(request.sender) if registry is not None else None
            sender_name = (
                peer.display_name
                if peer is not None
                else short_hash(request.sender)
            )
            requests.append({**request.to_dict(), "sender_name": sender_name})
        return requests

    def join_requests(self) -> List[Dict[str, Any]]:
        """Pending group join requests, oldest first, with display names.

        The same list ``tau group requests`` prints, so the console
        reviews exactly what the CLI reviews.  Requests from blocked
        senders are hidden, like the rest of the console hides
        blocked senders' content: the owner declines those from the
        CLI.  An unreadable block-list hides everything (fail
        closed), matching the node.
        """
        config = self.node.config
        registry = getattr(self.node, "registry", None)
        blocked = load_blocked_set(config.blocklist_path)
        if blocked is None:
            return []
        requests = []
        for request in list_join_requests(config.join_requests_path):
            if request.peer in blocked:
                continue
            peer = registry.get(request.peer) if registry is not None else None
            peer_name = (
                peer.display_name
                if peer is not None
                else short_hash(request.peer)
            )
            try:
                group = self.node.groups.find(request.group)
            except ValueError:
                group = None
            requests.append(
                {
                    **request.to_dict(),
                    "peer_name": peer_name,
                    "group_id": group["id"] if group is not None else "",
                }
            )
        return requests

    def approve_join_request(self, group: str, peer: str) -> Dict[str, Any]:
        """Admit a pending join request from the console.

        Mirrors ``tau group approve``: only the group's creator can
        admit, the roster change is a successor group, and a welcome
        group message pins the roster for the new member.  Raises
        ``ValueError`` for an unknown group, a non-creator caller, or
        a peer with no pending request.
        """
        return self.node.approve_join_request(group, peer)

    def deny_join_request(self, group: str, peer: str) -> Dict[str, Any]:
        """Refuse a pending join request from the console.

        Mirrors ``tau group deny``.  Raises ``ValueError`` for an
        unknown group, a non-creator caller, or a peer with no
        pending request.
        """
        return self.node.deny_join_request(group, peer)

    def _resolve_invite_group(self, group: str) -> Tuple[Dict[str, Any], str]:
        """Find a group and check this node created it.

        Returns the group record and this node's destination hash.
        Raises ``ValueError`` for an unknown group or a non-creator
        caller — the same rule the CLI enforces for minting invites.
        """
        if not isinstance(group, str) or not group.strip():
            raise ValueError("field 'group' is required")
        found = self.node.groups.find(group.strip())
        own_hash = self.node.destination_hexhash
        if not found.get("local") or found.get("creator") != own_hash:
            raise ValueError(
                "only the creator can manage invite links for a group"
            )
        return found, own_hash

    def group_invite_status(self, group: str) -> Dict[str, Any]:
        """The invite state for a group this node created.

        Returns the described group plus the stored mode, the
        generation, and the last minted link (``None`` when nothing
        was minted yet).  Creator-only: the link is a shareable
        secret the creator hands out.  Raises ``ValueError`` for an
        unknown group or a non-creator caller.
        """
        found, _own_hash = self._resolve_invite_group(group)
        status = invite_status(
            self.node.config.invites_path, group_name=found["name"]
        )
        return {
            "group": self._describe_group(found),
            "mode": status["mode"] if status is not None else "open",
            "generation": status["generation"] if status is not None else 0,
            "link": status["link"] if status is not None else None,
        }

    def mint_group_invite(
        self, group: str, mode: Optional[str] = None
    ) -> Dict[str, Any]:
        """Mint (or re-mint) an invite link for a group this node created.

        Mirrors ``tau group invite``: *mode* is ``"open"`` or
        ``"closed"`` and defaults to the stored mode, or ``"open"``
        when nothing was minted yet.  Minting never invalidates
        older tokens; only :meth:`revoke_group_invites` does.
        Raises ``ValueError`` for an unknown group, a non-creator
        caller, a bad mode, or a missing local identity.
        """
        from .identity import destination_hash, load_identity

        found, own_hash = self._resolve_invite_group(group)
        config = self.node.config
        if mode is not None and (not isinstance(mode, str) or not mode.strip()):
            raise ValueError("field 'mode' must be 'open' or 'closed'")
        identity = load_identity(config.identity_path)
        if identity is None:
            raise ValueError(
                f"no identity at {config.identity_path}; run `tau init` first"
            )
        if destination_hash(identity).hex() != own_hash:
            raise ValueError("local identity does not match this node")
        stored = invite_status(config.invites_path, group_name=found["name"])
        try:
            link = mint_invite(
                config.invites_path,
                identity,
                group_name=found["name"],
                creator_hash=own_hash,
                mode=(
                    mode.strip()
                    if mode is not None
                    else (stored["mode"] if stored is not None else "open")
                ),
                # A secret group's link names the group by its
                # opaque id, never by name.
                group_id=found["id"] if found.get("secret") else None,
                group_created_at=(
                    found.get("created_at") if found.get("secret") else None
                ),
            )
        except InviteError as exc:
            raise ValueError(str(exc)) from exc
        status = invite_status(config.invites_path, group_name=found["name"])
        return {
            "group": self._describe_group(found),
            "link": link,
            "mode": status["mode"] if status is not None else "open",
            "generation": status["generation"] if status is not None else 0,
        }

    def revoke_group_invites(self, group: str) -> Dict[str, Any]:
        """Invalidate every invite minted for a group this node created.

        Mirrors ``tau group invite --revoke``: bumps the stored
        generation, so every token minted so far stops verifying,
        and drops the stored link.  Raises ``ValueError`` for an
        unknown group or a non-creator caller.
        """
        found, _own_hash = self._resolve_invite_group(group)
        generation = revoke_invites(
            self.node.config.invites_path, group_name=found["name"]
        )
        return {"group": self._describe_group(found), "generation": generation}

    def join_group_via_link(
        self, link: str, *, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Join a group with an invite link, from the console.

        Mirrors ``tau group join``: the link is sent as a
        ``group-join-request`` DM to the creator named in the token.
        An open group adds this node at once (the roster is pinned
        locally from the reply), a closed group leaves the request
        pending, and an unreachable creator leaves the request queued
        for the store-and-forward path to decide when it arrives.
        Returns ``{"status": ..., "group": ...}`` where status is
        ``added``, ``already_member``, ``pending`` or ``queued``.
        Raises ``ValueError`` for a malformed link, a failed request,
        or an unexpected reply; send failures surface as
        ``NodeError``/``MailboxError`` for the route handler.
        """
        if not isinstance(link, str) or not link.strip():
            raise ValueError("field 'link' is required")
        try:
            token = parse_invite_link(link.strip())
        except InviteError as exc:
            raise ValueError(str(exc)) from exc
        mailbox = getattr(self.node, "mailbox", None)
        queued_before = (
            {entry.id for entry in mailbox.outbox_list()}
            if mailbox is not None
            else set()
        )
        response = self.node.send_message(
            token["creator"],
            link.strip(),
            timeout=timeout,
            kind=JOIN_REQUEST_KIND,
        )
        if not isinstance(response, dict):
            raise ValueError(f"unexpected join reply: {response!r}")
        # A "queued" claim only counts with a fresh local outbox id —
        # the same guard ``tau send`` applies, so a peer cannot fake
        # a queued delivery with an arbitrary id.
        if response.get("queued") and (
            isinstance(response.get("id"), str)
            and response["id"] not in queued_before
        ):
            return {
                "status": "queued",
                "group": invite_token_group_label(token),
            }
        if not response.get("ok"):
            error = response.get("error") or {}
            message = (
                error.get("message")
                if isinstance(error, dict) and error.get("message")
                else "join request failed"
            )
            raise ValueError(f"join request failed: {message}")
        status = response.get("status")
        group = (
            response.get("group")
            if isinstance(response.get("group"), dict)
            else {}
        )
        if status in ("added", "already_member") and group.get("id"):
            pinned = self.node.groups.record(
                group["id"],
                group.get("name", ""),
                list(group.get("members", [])),
                creator=group.get("creator", ""),
                sender=group.get("creator", ""),
                sent_at=time.time(),
                roster_attestation=group.get("roster_attestation"),
            )
            described = (
                self._describe_group(pinned) if pinned is not None else group
            )
            return {"status": status, "group": described}
        if status == "pending" and group.get("id"):
            return {"status": "pending", "group": group}
        raise ValueError(f"unexpected join reply: {response!r}")

    def accept_dm_request(self, ref: str) -> Dict[str, Any]:
        """Accept one held DM request: allow-list the sender, deliver the message.

        The acceptance itself is
        :func:`tau.dm_requests.accept_dm_request`, shared with the
        CLI — this method only resolves the sender's display name,
        mirrors a delivered message into the console feed, and tells
        other consoles the unread counts changed.  Raises
        ``ValueError`` for an unknown request, a blocked sender, an
        unreadable block-list, or a delivery that could not be
        persisted.
        """
        config = self.node.config
        registry = getattr(self.node, "registry", None)
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise WebBridgeError("this node has no message inbox")
        mailbox = getattr(self.node, "mailbox", None)
        if mailbox is None:
            raise WebBridgeError("this node has no mailbox")

        def sender_name(sender: str) -> str:
            # Resolved under the request-store lock, from the request
            # actually accepted.
            peer = registry.get(sender) if registry is not None else None
            return peer.display_name if peer is not None else short_hash(sender)

        def allow_sender(sender: str) -> bool:
            # Changes the running node's allow-list, so the sender is
            # admitted at once and the console's view and the saved
            # file stay in step.  Returns whether the sender was added.
            added = False

            def add(current: AllowList) -> AllowList:
                nonlocal added
                if sender in current.allow:
                    return current
                added = True
                return current.with_added(sender)

            self.node.update_allowlist(add)
            return added

        try:
            acceptance = accept_held_dm_request(
                dm_requests_path=config.dm_requests_path,
                allowlist_path=config.allowlist_path,
                blocklist_path=config.blocklist_path,
                inbox=inbox,
                mailbox=mailbox,
                sender_name=sender_name,
                ref=ref,
                allow_sender=allow_sender,
            )
        except DmRequestsError as exc:
            raise ValueError(str(exc)) from exc
        result = acceptance.to_dict()
        # A copy already in the feed (an import, or a console accept
        # that crashed after the mirror) must not be mirrored again:
        # the feed would show the same wire id twice.
        with self._lock:
            in_feed = acceptance.record is not None and any(
                message.get("wire_id") == acceptance.record.get("id")
                for message in self._messages
            )
        if (
            acceptance.delivered
            and acceptance.record is not None
            and not in_feed
        ):
            # The message landed in the inbox directly, bypassing the
            # node, so mirror it into the console feed like an import
            # — otherwise the user accepts and sees nothing change.  A
            # retraction that landed after the helper's check must not
            # be mirrored back: the removal guard is checked under the
            # append lock, like the live inbound path.
            self._mirror_imported_messages(
                [acceptance.record], reject_removed_wire_id=True
            )
            unread = self.unread()
            self.bus.publish({"type": "unread", "unread": unread})
            result["unread"] = unread
        return result

    def decline_dm_request(self, ref: str, *, block: bool = False) -> Dict[str, Any]:
        """Drop one held DM request without allow-listing its sender.

        The same drop ``tau messages decline-request`` performs; with
        *block* the sender is added to the block-list too.
        Raises ``ValueError`` for an unknown request.
        """
        config = self.node.config
        path = config.blocklist_path
        setter = getattr(self.node, "set_blocklist", None)

        def block_sender(sender: str) -> bool:
            # Same synchronised path as the console's block toggle: the
            # file is re-read under the lock, the running node's cache is
            # refreshed even when the sender is already listed, and a peer
            # event tells every console.  The request is already dropped,
            # so failures are reported as a partial success.
            added = False
            with self._blocklist_lock, blocklist_edit_lock(path):
                try:
                    current = load_blocklist(path)
                except BlockListError as exc:
                    if callable(setter):
                        # Fail closed until the owner repairs the file.
                        setter(BlockList(block_all=True))
                    raise WebBridgeError(
                        "declined the request but the block-list on disk is "
                        f"unusable, so the sender was not blocked; fix or "
                        f"remove it ({exc})"
                    ) from exc
                updated = current.with_added(sender)
                added = updated.blocked != current.blocked
                if added:
                    if path is None:
                        raise WebBridgeError(
                            "declined the request but this node has no "
                            "block-list path, so the sender was not blocked"
                        )
                    try:
                        save_blocklist(path, updated)
                    except OSError as exc:
                        raise WebBridgeError(
                            "declined the request but could not save the "
                            f"block-list, so the sender was not blocked ({exc})"
                        ) from exc
                if callable(setter):
                    setter(updated)
                if added:
                    peer = self.node.registry.get(sender)
                    if peer is not None:
                        self.record_peer(peer)
            return added

        try:
            decline = decline_held_dm_request(
                dm_requests_path=config.dm_requests_path,
                blocklist_path=path,
                ref=ref,
                block=block,
                block_sender=block_sender,
            )
        except DmRequestsError as exc:
            raise ValueError(str(exc)) from exc
        return decline.to_dict()

    def tan_export(self, *, all_authors: bool = False) -> Dict[str, Any]:
        """Return the portable backup document the CLI writes.

        The node's own chain by default, every cached author with
        *all_authors* — the same document :func:`tau tan export`
        produces, so a console backup restores with the CLI and
        vice versa.
        """
        from .tangents.tan import export_entries

        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            if all_authors:
                document = export_entries(conn, all_authors=True)
            else:
                document = export_entries(conn, author=app.author)
        finally:
            conn.close()
        # The console must never hand out a backup it cannot import
        # back: the import route rejects bodies over MAX_IMPORT_BYTES,
        # so an export past that size is refused here, with the CLI as
        # the route for larger caches.
        size = len(json.dumps(document, ensure_ascii=False).encode("utf-8"))
        if size > MAX_IMPORT_BYTES:
            raise ValueError(
                "this export is larger than the console can import back "
                f"({MAX_IMPORT_BYTES // (1024 * 1024)} MiB); back up with "
                "`tau tan export` from the command line instead"
            )
        return document

    def tan_import(self, document: Any) -> Dict[str, Any]:
        """Store every entry in an export document, verifying each one.

        Returns the same ``{\"imported\", \"present\", \"skipped\",
        \"errors\"}`` counts as the CLI import; a bad entry is skipped
        with its error recorded and never aborts the rest.
        """
        from .tangents.tan import import_entries

        app = self._tan_app()
        if app is None:
            raise WebBridgeError("the Tan social feed is not enabled; run serve --social")
        conn = self._tan_conn()
        try:
            result = import_entries(conn, document)
        finally:
            conn.close()
        # An invalid entry's hash comes from untrusted JSON and may hold a
        # lone surrogate, which the UTF-8 response encoder cannot write.
        # Replace unencodable characters so the counts still reach the console.
        for error in result["errors"]:
            error["hash"] = error["hash"].encode("utf-8", "replace").decode("utf-8")
            error["error"] = error["error"].encode("utf-8", "replace").decode("utf-8")
        return result

    def _resolve_console_reply(
        self, peer_hash: str, reply_to: Optional[str]
    ) -> Optional[Dict[str, Any]]:
        """Resolve a console ``reply_to`` wire id to an ``in_reply_to``.

        The quoted message must be in this conversation — same peer in
        the console history, matched by full id or unique prefix — so a
        reply never dangles at a message from another peer or one the
        console never saw.
        """
        if reply_to is None:
            return None
        if not isinstance(reply_to, str) or not reply_to.strip():
            raise ValueError("field 'reply_to' must be a message id")
        ref = reply_to.strip().lower()
        with self._lock:
            matches = [
                message
                for message in self._messages
                if message.get("peer") == peer_hash
                and isinstance(message.get("wire_id"), str)
                and str(message["wire_id"]).lower().startswith(ref)
            ]
        if not matches:
            raise ValueError(
                f"no message {reply_to.strip()!r} in this conversation to reply to"
            )
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} messages in this conversation match"
                f" {reply_to.strip()!r}; use a longer id"
            )
        quoted = matches[0]
        return {
            "id": str(quoted["wire_id"]),
            "excerpt": excerpt_hash(str(quoted.get("text") or "")),
        }

    def _resolve_console_group_reply(
        self, group_id: str, reply_to: Optional[str]
    ) -> Optional[Dict[str, Any]]:
        """Resolve a console ``reply_to`` wire id to an ``in_reply_to``.

        Same rules as :meth:`_resolve_console_reply`, scoped to the
        group instead of a peer: the quoted message must be in this
        group's history in the console — matched by full id or unique
        prefix — so a reply never dangles at a message from another
        group or one the console never saw.
        """
        if reply_to is None:
            return None
        if not isinstance(reply_to, str) or not reply_to.strip():
            raise ValueError("field 'reply_to' must be a message id")
        ref = reply_to.strip().lower()
        with self._lock:
            matches = [
                message
                for message in self._messages
                if message.get("group") == group_id
                and not message.get("file")
                and isinstance(message.get("wire_id"), str)
                and str(message["wire_id"]).lower().startswith(ref)
            ]
        if not matches:
            raise ValueError(
                f"no message {reply_to.strip()!r} in this group to reply to"
            )
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} messages in this group match"
                f" {reply_to.strip()!r}; use a longer id"
            )
        quoted = matches[0]
        return {
            "id": str(quoted["wire_id"]),
            "excerpt": excerpt_hash(str(quoted.get("text") or "")),
        }

    def send_message(
        self,
        target: str,
        text: str,
        *,
        timeout: float = 20.0,
        expires_at: Optional[float] = None,
        send_after: Optional[float] = None,
        reply_to: Optional[str] = None,
        poll_options: Optional[List[str]] = None,
        poll_multiple: Optional[bool] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
        """Send a DM from the console.

        Returns the console record and the node's send response.  The
        record is ``None`` when the send was retracted while its
        console append was still in flight: the wire send already
        succeeded, so the response still reports that, but there is no
        record to show — the message no longer exists anywhere.

        ``poll_options`` makes this send a poll, exactly like a group
        poll: the text is the question and the options ride alongside
        it.  ``poll_multiple`` marks that poll multiple-choice.
        ``poll_vote`` and ``poll_close`` are the same send for a
        vote and a close (used by :meth:`send_dm_poll_vote` and
        :meth:`close_dm_poll`); ``poll_unvote`` withdraws a vote (used
        by :meth:`send_dm_poll_unvote`); at most one of the four may
        be set.

        ``location`` pins a place on the message (``{"lat": ..,
        "lon": .., "name": ..}``); a pin sent without its own text
        reads as the place name (or the coordinates), exactly like
        the CLI's ``--location``.

        ``contact`` shares a peer's contact card on the message
        (``{"name": .., "destination_hash": ..}``); a card sent
        without its own text reads as the card line, exactly like
        the CLI's ``--contact``.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        cleaned_location: Optional[Dict[str, Any]] = None
        if location is not None:
            cleaned_location = clean_location(location)
            if cleaned_location is None:
                raise ValueError(
                    "location must have a latitude -90..90 and a "
                    "longitude -180..180"
                )
        cleaned_contact: Optional[Dict[str, Any]] = None
        if contact is not None:
            cleaned_contact = clean_contact(contact)
            if cleaned_contact is None:
                raise ValueError(
                    "contact must have a name and a 32 character hex "
                    "destination hash"
                )
            # Sharing yourself is pointless — the recipient already has
            # your hash — and a blocked peer must not be amplified to
            # a third party, mirroring the CLI's --contact refusals.
            if cleaned_contact["destination_hash"] == getattr(
                self.node, "destination_hexhash", ""
            ):
                raise ValueError(
                    "cannot share your own contact: the recipient "
                    "already has your hash"
                )
            blocklist = getattr(self.node, "blocklist", None)
            if blocklist is None:
                raise ValueError(
                    "cannot share a contact: the block-list could not "
                    "be read"
                )
            if blocklist.is_blocked(cleaned_contact["destination_hash"]):
                raise ValueError("cannot share a contact for a blocked peer")
        if not isinstance(text, str) or not text.strip():
            if cleaned_contact is not None:
                text = contact_default_text(cleaned_contact)
            elif cleaned_location is not None:
                text = location_default_text(cleaned_location)
            else:
                raise ValueError("message text is required")
        if len(text) > MAX_MESSAGE_CHARS:
            raise ValueError(f"message is longer than {MAX_MESSAGE_CHARS} characters")
        if expires_at is not None:
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
                raise ValueError("expires_at must be a number")
            expires_at = float(expires_at)
            if not math.isfinite(expires_at):
                raise ValueError("expires_at must be a finite number")
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise ValueError("send_after must be a number")
            send_after = float(send_after)
            if not math.isfinite(send_after):
                raise ValueError("send_after must be a finite number")
            now = time.time()
            if send_after <= now:
                # A short relative delay (send_in) can elapse between the
                # handler computing its deadline and this check. It is due
                # now, so it takes the immediate-delivery path.
                send_after = None
        if send_after is not None:
            if send_after > now + MAX_MAIL_TTL - 3600.0:
                raise ValueError(
                    "send_after must be at most 29d23h from now (the 30d "
                    "mail TTL less an hour of delivery slack)"
                )
            if expires_at is not None and send_after >= expires_at:
                raise ValueError(
                    "send_after must be before the message expiry — the "
                    "message would expire before it is sent"
                )
        # Normalise up front so the recorded text is exactly what gets sent
        # (and is always UTF-8 encodable for the history file): the node
        # normalises again before sending, so this cannot change delivery.
        text = normalize_message(text)

        cleaned_options: Optional[List[str]] = None
        if poll_options is not None:
            if not isinstance(poll_options, list):
                raise ValueError("poll_options must be a list of options")
            try:
                cleaned_options = clean_poll_options(list(poll_options))
            except PostError as exc:
                raise ValueError(str(exc)) from exc
        if poll_multiple and poll_options is None:
            raise ValueError(
                "poll_multiple needs poll_options: only a poll can be "
                "multiple-choice"
            )
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_close, poll_unvote)
        ) > 1:
            raise ValueError(
                "a message can carry only one of poll_options, "
                "poll_vote, poll_close, poll_unvote"
            )
        peer = self.node.resolve_peer(target.strip(), timeout=min(timeout, 10.0))
        in_reply_to = self._resolve_console_reply(peer.hexhash, reply_to)
        # The send lock is NOT held across the network send: queueing
        # starts a flush thread that can deliver the entry (and report
        # it via record_delivery) before the record below exists, and
        # holding the lock across network I/O would stall every other
        # delivery report behind this send. Instead, record_delivery
        # buffers a report that beats the record, and the append below
        # reconciles it.
        response = self.node.send_message(
            peer,
            text,
            timeout=timeout,
            in_reply_to=in_reply_to,
            expires_at=expires_at,
            send_after=send_after,
            poll_options=cleaned_options,
            poll_multiple=poll_multiple,
            poll_vote=poll_vote,
            poll_close=poll_close,
            poll_unvote=poll_unvote,
            location=cleaned_location,
            contact=cleaned_contact,
        )
        queued = bool(response.get("queued"))
        # Record the effective expiry (explicit or per-conversation
        # default), so the console purges this outgoing copy on time.
        effective_expires = _effective_expires_at(response, expires_at)
        # The outbox id links this record to a later delivery; only
        # present while the message is queued.
        mail_id = response.get("id") if queued else None
        wire_id = response.get("id") if isinstance(response.get("id"), str) else None
        flipped = False
        early_read: Optional[float] = None
        with self._send_lock:
            message = self._append_message(
                direction="out",
                peer=peer.hexhash,
                peer_name=peer.display_name,
                text=text,
                sent_at=time.time(),
                received_at=time.time(),
                status="queued" if queued else "delivered",
                rtt=_as_float(response.get("_rtt")),
                mail_id=mail_id,
                expires_at=effective_expires,
                send_after=send_after,
                wire_id=wire_id,
                # A live send went out over the direct link by
                # construction: a failed direct send queues instead.
                delivered_via="direct" if not queued else None,
                in_reply_to=in_reply_to,
                poll_options=cleaned_options,
                poll_multiple=poll_multiple,
                poll_vote=poll_vote,
                poll_close=poll_close,
                poll_unvote=poll_unvote,
                location=cleaned_location,
                contact=cleaned_contact,
            )
            if message is None:
                # The send was retracted while its console record was
                # still in flight: the wire send already succeeded, so
                # report that and no record — there is nothing to
                # reconcile, publish, or show.  Drop any delivery
                # report or read receipt that beat the record, as
                # nothing will consume them (same eviction the group
                # legs do on a skipped append).
                with self._lock:
                    if mail_id is not None:
                        self._early_deliveries.pop(mail_id, None)
                    read_key = wire_id or mail_id
                    if read_key is not None:
                        self._early_reads.pop((peer.hexhash, read_key), None)
                return None, response
            # The route read takes the mailbox lock, so fetch it
            # before the bridge lock (same deadlock as record_delivery).
            route = (
                self._delivery_route(mail_id)
                if mail_id is not None
                else None
            )
            with self._lock:
                if mail_id is not None and mail_id in self._early_deliveries:
                    del self._early_deliveries[mail_id]
                    message["status"] = "delivered"
                    if route is not None:
                        message["delivered_via"] = route
                    flipped = True
                read_key = wire_id or mail_id
                if read_key is not None:
                    early_read = self._early_reads.pop(
                        (peer.hexhash, read_key), None
                    )
            if early_read is not None:
                # A read receipt beat the record; it is the later state.
                message["status"] = "read"
                message["read_at"] = early_read
                flipped = True
            if flipped:
                self._save_messages()
        self.bus.publish({"type": "message", "message": message})
        if flipped:
            self._publish_message_updated(message)
        return message, response

    def send_group_message(
        self,
        group: str,
        text: str,
        *,
        timeout: float = 20.0,
        expires_at: Optional[float] = None,
        send_after: Optional[float] = None,
        reply_to: Optional[str] = None,
        poll_options: Optional[List[str]] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Send a message to every member of a group from the console.

        ``expires_at`` is an optional sender-set expiry (epoch seconds),
        exactly like a direct message: it travels in every leg's
        payload, a queued leg expires at the same deadline, and the
        receiver purges the message once it passes.  The outbound feed
        entry carries it too, so the console can show the deadline.

        ``send_after`` schedules the message (epoch seconds), exactly
        like a direct message: instead of attempting delivery now,
        every leg is queued with the not-before time and the outbox
        delivers it once that time arrives.

        ``reply_to`` is a console wire id (full id or unique prefix)
        of a message in this group's history; it is resolved to the
        ``in_reply_to`` reference the node carries on every leg.

        ``poll_options`` makes this send a poll: the text is the
        question and the options ride on every leg (validated with
        the Tan poll rules — 2-8 distinct, short, normalised
        choices).  The outbound feed entries carry the options too,
        so the console renders the poll as soon as it is sent.
        ``poll_vote`` and ``poll_close`` are the same fan-out for a
        vote and a close (used by :meth:`send_group_poll_vote` and
        :meth:`close_group_poll`); at most one of the three may be
        set.

        ``location`` pins a place on every leg (``{"lat": ..,
        "lon": .., "name": ..}``); a pin sent without its own text
        reads as the place name (or the coordinates), exactly like
        the CLI's ``--location``.

        ``contact`` shares a peer's contact card on every leg
        (``{"name": .., "destination_hash": ..}``); a card sent
        without its own text reads as the card line, exactly like
        the CLI's ``--contact``.

        The group is resolved by id, id prefix, or exact name through
        ``GroupStore.find`` (unknown or ambiguous queries raise
        ``ValueError``).  One outbound feed entry is recorded per leg,
        each carrying the group id/name badge, its own delivery status,
        and its outbox id while queued — the same shape as an inbound
        group message, so the feed renders both directions alike and
        queued legs flip to delivered through the same delivery-report
        machinery as a peer DM.  A leg the member explicitly refused,
        or that could not be queued, is recorded as ``failed`` rather
        than silently dropped, so the sender sees which members did
        not get the message.  A leg retracted while its console
        record was still in flight is omitted instead: the leg went
        out (or queued) on the wire, so the response still reports
        it, but there is no record to show.
        """
        if not isinstance(group, str) or not group.strip():
            raise ValueError("target group is required")
        cleaned_location: Optional[Dict[str, Any]] = None
        if location is not None:
            cleaned_location = clean_location(location)
            if cleaned_location is None:
                raise ValueError(
                    "location must have a latitude -90..90 and a "
                    "longitude -180..180"
                )
        cleaned_contact: Optional[Dict[str, Any]] = None
        if contact is not None:
            cleaned_contact = clean_contact(contact)
            if cleaned_contact is None:
                raise ValueError(
                    "contact must have a name and a 32 character hex "
                    "destination hash"
                )
            # Sharing yourself is pointless — the recipient already has
            # your hash — and a blocked peer must not be amplified to
            # a third party, mirroring the CLI's --contact refusals.
            if cleaned_contact["destination_hash"] == getattr(
                self.node, "destination_hexhash", ""
            ):
                raise ValueError(
                    "cannot share your own contact: the recipient "
                    "already has your hash"
                )
            blocklist = getattr(self.node, "blocklist", None)
            if blocklist is None:
                raise ValueError(
                    "cannot share a contact: the block-list could not "
                    "be read"
                )
            if blocklist.is_blocked(cleaned_contact["destination_hash"]):
                raise ValueError("cannot share a contact for a blocked peer")
        if not isinstance(text, str) or not text.strip():
            if cleaned_contact is not None:
                text = contact_default_text(cleaned_contact)
            elif cleaned_location is not None:
                text = location_default_text(cleaned_location)
            else:
                raise ValueError("message text is required")
        if len(text) > MAX_MESSAGE_CHARS:
            raise ValueError(f"message is longer than {MAX_MESSAGE_CHARS} characters")
        if expires_at is not None:
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
                raise ValueError("expires_at must be a number")
            expires_at = float(expires_at)
            if not math.isfinite(expires_at):
                raise ValueError("expires_at must be a finite number")
        if send_after is not None:
            if isinstance(send_after, bool) or not isinstance(
                send_after, (int, float)
            ):
                raise ValueError("send_after must be a number")
            send_after = float(send_after)
            if not math.isfinite(send_after):
                raise ValueError("send_after must be a finite number")
            now = time.time()
            if send_after <= now:
                # A short relative delay can elapse between the
                # handler computing its deadline and this check. It is
                # due now, so it takes the immediate-delivery path.
                send_after = None
        if send_after is not None:
            if send_after > now + MAX_MAIL_TTL - 3600.0:
                raise ValueError(
                    "send_after must be at most 29d23h from now (the 30d "
                    "mail TTL less an hour of delivery slack)"
                )
            if expires_at is not None and send_after >= expires_at:
                raise ValueError(
                    "send_after must be before the message expiry — the "
                    "message would expire before it is sent"
                )
        # Normalise up front so the recorded text is exactly what gets
        # sent: the node normalises again before sending, so this cannot
        # change delivery.
        text = normalize_message(text)

        # Reload the persisted store first: a group created or deleted by
        # another process (``tau group``) must be seen by this send.
        self.node.groups.list_groups()
        group_record = self.node.groups.find(group.strip())
        in_reply_to = self._resolve_console_group_reply(
            group_record["id"], reply_to
        )
        cleaned_options: Optional[List[str]] = None
        if poll_options is not None:
            if not isinstance(poll_options, list):
                raise ValueError("poll_options must be a list of options")
            try:
                cleaned_options = clean_poll_options(list(poll_options))
            except PostError as exc:
                raise ValueError(str(exc)) from exc
        if sum(
            field is not None
            for field in (poll_options, poll_vote, poll_close)
        ) > 1:
            raise ValueError(
                "a group message can carry only one of poll_options, "
                "poll_vote, poll_close"
            )
        response = self.node.send_group_message(
            group_record,
            text,
            timeout=timeout,
            expires_at=expires_at,
            send_after=send_after,
            in_reply_to=in_reply_to,
            poll_options=cleaned_options,
            poll_vote=poll_vote,
            poll_close=poll_close,
            location=cleaned_location,
            contact=cleaned_contact,
        )
        # Every leg shares one wire send time (the node's send_group_
        # message returns it): record that on each outbound entry, not
        # a post-delivery timestamp, so reacting to a leg from the
        # console names the logical message every member holds.
        effective_expires = _effective_expires_at(response, expires_at)
        wire_sent_at = response.get("sent_at")
        if not isinstance(wire_sent_at, (int, float)) or isinstance(
            wire_sent_at, bool
        ):
            wire_sent_at = None
        messages: List[Dict[str, Any]] = []
        for result in response.get("results") or []:
            member = str(result.get("to") or "")
            peer_name = result.get("to_name") or (
                short_hash(member) if member else "unknown"
            )
            queued = bool(result.get("queued"))
            delivered = bool(result.get("delivered"))
            status = "queued" if queued else "delivered" if delivered else "failed"
            # The outbox id links a queued leg to a later delivery; only
            # present while the leg is queued. A failed leg carries no
            # wire id: the recipient never saw that message, so no reply
            # may be quoted against it.
            mail_id = result.get("id") if queued else None
            wire_id = (
                result.get("id")
                if (delivered or queued) and isinstance(result.get("id"), str)
                else None
            )
            flipped = False
            early_read: Optional[float] = None
            with self._send_lock:
                message = self._append_message(
                    direction="out",
                    peer=member or None,
                    peer_name=peer_name,
                    text=text,
                    sent_at=(
                        wire_sent_at if wire_sent_at is not None else time.time()
                    ),
                    received_at=time.time(),
                    status=status,
                    rtt=_as_float(result.get("rtt")),
                    mail_id=mail_id,
                    group=group_record["id"],
                    group_name=group_record.get("name") or "",
                    expires_at=effective_expires,
                    send_after=send_after,
                    in_reply_to=in_reply_to,
                    wire_id=wire_id,
                    poll_options=cleaned_options,
                    poll_vote=poll_vote,
                    poll_close=poll_close,
                    location=cleaned_location,
                    contact=cleaned_contact,
                )
                if message is None:
                    # This leg was retracted while its console record
                    # was still in flight: the leg went out (or
                    # queued) on the wire, so the response still
                    # reports it, but there is no record to show.
                    # Drop any delivery report or read receipt that
                    # beat the record, as nothing will consume them.
                    with self._lock:
                        if mail_id is not None:
                            self._early_deliveries.pop(mail_id, None)
                        read_key = wire_id or mail_id
                        if read_key is not None:
                            self._early_reads.pop((member, read_key), None)
                    continue
                with self._lock:
                    if mail_id is not None and mail_id in self._early_deliveries:
                        del self._early_deliveries[mail_id]
                        message["status"] = "delivered"
                        flipped = True
                    read_key = wire_id or mail_id
                    if read_key is not None:
                        early_read = self._early_reads.pop(
                            (member, read_key), None
                        )
                if early_read is not None:
                    # A read receipt beat the record; it is the later state.
                    message["status"] = "read"
                    message["read_at"] = early_read
                    flipped = True
                if flipped:
                    self._save_messages()
            self.bus.publish({"type": "message", "message": message})
            if flipped:
                self._publish_message_updated(message)
            messages.append(message)
        return messages, response

    # -- live location beacons ------------------------------------------

    def _beacons_path(self) -> Optional[Path]:
        """This node's beacons path, or ``None`` for a dataless node."""
        path = getattr(self.node.config, "beacons_path", None)
        return Path(path) if path is not None else None

    def _beacon_position_path(self, beacon_id: str) -> Optional[Path]:
        """Where this beacon's browser-fed position file lives.

        One file per beacon under ``beacon-positions/`` next to
        ``beacons.json``: the serving node's mail loop re-reads it
        on every tick, so the browser's geolocation moves the beacon
        without the bridge touching the beacon store each time.  A
        beacon the CLI started with its own ``--location-file`` keeps
        that file instead — the console never writes into a file
        another writer owns (see :meth:`update_beacon_position`).
        """
        base = self._beacons_path()
        if base is None:
            return None
        return base.parent / "beacon-positions" / f"{beacon_id}.json"

    @staticmethod
    def _beacon_summary(
        beacon: Beacon, now: Optional[float] = None
    ) -> Dict[str, Any]:
        """A beacon as JSON: its schedule, position and live state."""
        now = time.time() if now is None else now
        summary = beacon.to_dict()
        summary["active"] = beacon.is_active(now)
        summary["expires_in_seconds"] = max(0.0, beacon.expires_at - now)
        return summary

    def list_beacons(self) -> Dict[str, Any]:
        """Every beacon this node owns, active first, with live state."""
        path = self._beacons_path()
        if path is None:
            return {"beacons": [], "count": 0}
        with beacons_lock(path):
            stored = load_beacons(path)
            now = time.time()
            summaries = [
                self._beacon_summary(beacon, now)
                for beacon in sorted(
                    stored.beacons.values(),
                    key=lambda b: (not b.is_active(now), b.started_at),
                )
            ]
        return {"beacons": summaries, "count": len(summaries)}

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
    ) -> Dict[str, Any]:
        """Start a live beacon from the console and send its first update.

        Mirrors ``tau beacon start`` (see :func:`tau.cli._beacon_start_local`):
        the beacon is stored, its first update goes out at once, and
        later updates go out from the mail loop.  The browser feeds
        fresh positions afterwards through :meth:`update_beacon_position`,
        which writes the position file the tick re-reads — so the
        beacon follows the sender instead of repeating its start
        position.  ``duration`` is seconds (60s..8h, default 1h).
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError(
                "target peer, group, broadcast list, or channel is required"
            )
        cleaned = clean_location(location)
        if cleaned is None:
            raise ValueError(
                "location must have a latitude -90..90 and a longitude -180..180"
            )
        if (
            isinstance(duration, bool)
            or not isinstance(duration, (int, float))
            or not math.isfinite(duration)
        ):
            raise ValueError("duration_seconds must be a number")
        duration = float(duration)
        if not 60.0 <= duration <= BEACON_MAX_DURATION:
            raise ValueError(
                "duration_seconds must be between 60 and "
                f"{int(BEACON_MAX_DURATION)}"
            )
        beacon = self.node.start_beacon(
            target.strip(),
            cleaned,
            group=bool(group),
            broadcast=bool(broadcast),
            channel=bool(channel),
            coarse=bool(coarse),
            duration=duration,
        )
        # The position file is written before the first update, so
        # the update already reads through it; a failure here only
        # logs — the beacon still runs from its start position, and
        # the next position feed attaches the file then.
        position_path = self._beacon_position_path(beacon.id)
        if position_path is not None:
            try:
                ensure_dir(position_path.parent)
                atomic_write_json(position_path, cleaned, mode=0o600)
                beacon.location_file = str(position_path)
                path = self._beacons_path()
                if path is not None:
                    with beacons_lock(path):
                        stored = load_beacons(path)
                        current = stored.get(beacon.id)
                        if current is not None:
                            current.location_file = str(position_path)
                            save_beacons(path, stored)
            except (OSError, BeaconsError) as exc:
                log.warning(
                    "Could not attach a position file to beacon %s: %s",
                    beacon.id,
                    exc,
                )
        update = self.node.send_beacon_update(beacon)
        return {"beacon": self._beacon_summary(beacon), "update": update}

    def stop_beacon(self, beacon_id: str) -> Dict[str, Any]:
        """Stop a live beacon by id.

        An unknown id, or a beacon already stopped or expired,
        raises ``ValueError``: a stop the caller cannot see taking
        effect must not read as a success.
        """
        if not isinstance(beacon_id, str) or not beacon_id.strip():
            raise ValueError("field 'id' is required")
        path = self._beacons_path()
        if path is None:
            raise ValueError(f"unknown beacon: {beacon_id.strip()!r}")
        beacon_id = beacon_id.strip()
        with beacons_lock(path):
            stored = load_beacons(path)
            stopped = stored.stop_by_id(beacon_id)
            if stopped is None:
                raise ValueError(f"unknown beacon: {beacon_id!r}")
            save_beacons(path, stored)
        # A console-fed position file is stale once the beacon stops;
        # drop it.  A CLI beacon's own --location-file is never
        # under beacon-positions/, so it is left alone.
        position_path = self._beacon_position_path(beacon_id)
        if position_path is not None and position_path.is_file():
            try:
                position_path.unlink()
            except OSError:
                pass
        return {"beacon": self._beacon_summary(stopped)}

    def update_beacon_position(
        self, beacon_id: str, location: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Feed a running beacon a fresh position from the browser.

        Writes the beacon's position file (creating the console's
        own one when the beacon has none yet), so the next mail-loop
        tick sends the new position.  A beacon whose position comes
        from another writer's file is refused: the console must not
        clobber a GPS writer it does not own.
        """
        if not isinstance(beacon_id, str) or not beacon_id.strip():
            raise ValueError("field 'id' is required")
        cleaned = clean_location(location)
        if cleaned is None:
            raise ValueError(
                "location must have a latitude -90..90 and a longitude -180..180"
            )
        path = self._beacons_path()
        if path is None:
            raise ValueError(f"unknown beacon: {beacon_id.strip()!r}")
        beacon_id = beacon_id.strip()
        position_path = self._beacon_position_path(beacon_id)
        if position_path is None:
            raise ValueError("this node has no beacons store")
        with beacons_lock(path):
            stored = load_beacons(path)
            beacon = stored.get(beacon_id)
            if beacon is None:
                raise ValueError(f"unknown beacon: {beacon_id!r}")
            if not beacon.is_active():
                raise ValueError("beacon is not running")
            owned = (
                beacon.location_file is None
                or Path(beacon.location_file) == position_path
            )
            if not owned:
                raise ValueError(
                    "this beacon's position comes from another writer"
                )
            ensure_dir(position_path.parent)
            atomic_write_json(position_path, cleaned, mode=0o600)
            beacon.location = cleaned
            beacon.location_file = str(position_path)
            save_beacons(path, stored)
        return {"beacon": self._beacon_summary(beacon)}

    def record_beacon_update(
        self, beacon: Beacon, result: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """Record one beacon update in the console history.

        Called from the node's ``on_beacon_update`` callback, so the
        first update and every mail-loop tick alike land in the
        sender's thread as a live location entry — one entry per
        update, not one per leg, so a group beacon does not spam the
        thread once per member.  A broadcast beacon instead records
        one entry per member, in that member's DM thread: the update
        was one DM per member, and there is no broadcast thread to
        put a single entry in.  A channel beacon records nothing
        here: the update is stored in the channel's own history,
        which the Channels section reads from the channel store.
        The entry carries the pin and the beacon marker, so the feed
        renders it with its map link and live countdown, exactly
        like a received update.
        """
        try:
            location = beacon.current_location()
        except BeaconsError as exc:
            log.warning("Beacon update has no valid position: %s", exc)
            return None
        marker = beacon.wire_marker(beacon.updates_sent)
        text = location_default_text(location)
        if beacon.target_kind == "channel":
            # A channel update lives in the channel's own history —
            # the Channels section reads it from the channel store —
            # so there is no DM or group thread to record it in.
            return None
        is_group = beacon.target_kind == "group"
        is_broadcast = beacon.target_kind == "broadcast"
        legs = result.get("results") if isinstance(result, dict) else None
        if is_broadcast and isinstance(legs, list):
            # A broadcast update fans out as one DM per member, so
            # the console records it the same way: one entry in each
            # member's thread, never one entry for the whole list
            # (there is no broadcast thread to put it in).  A failed
            # leg sent nothing, so it leaves no entry.
            sent_at = result.get("sent_at")
            if not isinstance(sent_at, (int, float)) or isinstance(
                sent_at, bool
            ):
                sent_at = time.time()
            messages = []
            for leg in legs:
                if not leg.get("delivered") and not leg.get("queued"):
                    continue
                member = leg.get("to")
                if not isinstance(member, str) or not member:
                    continue
                with self._send_lock:
                    message = self._append_message(
                        direction="out",
                        peer=member,
                        peer_name=leg.get("to_name") or short_hash(member),
                        text=text,
                        sent_at=float(sent_at),
                        received_at=time.time(),
                        status="queued" if leg.get("queued") else "delivered",
                        wire_id=leg.get("id")
                        if isinstance(leg.get("id"), str)
                        else None,
                    )
                    if message is None:
                        continue
                    # The append carries no pin or marker (see
                    # :meth:`_append_message`), so they are attached
                    # here and saved, like the reaction overlay in
                    # :meth:`record_inbound`.
                    message["location"] = location
                    message["beacon"] = marker
                    self._save_messages()
                self.bus.publish({"type": "message", "message": message})
                messages.append(message)
            return messages[0] if messages else None
        if is_group and isinstance(legs, list):
            queued = all(bool(leg.get("queued")) for leg in legs) if legs else False
            delivered = any(bool(leg.get("delivered")) for leg in legs)
            status = "queued" if queued else "delivered" if delivered else "failed"
            sent_at = result.get("sent_at")
            if not isinstance(sent_at, (int, float)) or isinstance(
                sent_at, bool
            ):
                sent_at = time.time()
        else:
            # A refused update is terminally failed, not delivered:
            # the peer said no, so the console must not show it as
            # sent.  (A group update already computes "failed" from
            # its legs; the DM branch had no failure case until
            # refusals stopped being queued.)
            if result.get("ok") is False:
                status = "failed"
            else:
                status = "queued" if result.get("queued") else "delivered"
            sent_at = time.time()
        wire_id = result.get("id") if isinstance(result.get("id"), str) else None
        with self._send_lock:
            message = self._append_message(
                direction="out",
                peer=None if is_group else beacon.target,
                peer_name=beacon.target_name
                or short_hash(beacon.target),
                text=text,
                sent_at=float(sent_at),
                received_at=time.time(),
                status=status,
                group=beacon.target if is_group else None,
                group_name=beacon.target_name if is_group else None,
                wire_id=wire_id if not is_group else None,
            )
            if message is None:
                return None
            # The append carries no pin or marker (see
            # :meth:`_append_message`), so they are attached here
            # and saved, like the reaction overlay in
            # :meth:`record_inbound`.
            message["location"] = location
            message["beacon"] = marker
            self._save_messages()
        self.bus.publish({"type": "message", "message": message})
        return message

    def _resolve_group_poll_record(
        self, group_id: Union[str, List[str]], ref: Any
    ) -> Dict[str, Any]:
        """Resolve a console poll reference to its inbox poll record.

        *ref* is a wire id or unique prefix, as shown by
        ``tau messages --group`` or carried on the console entry.
        Only a poll resolves — a vote or close record never does.
        ``group_id`` may be a rename lineage (current id plus
        verified predecessors), so a poll posted before a rename
        still resolves.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise ValueError("no inbox available")
        ref = str(ref or "").strip()
        if not ref:
            raise ValueError("poll reference is required")
        matches = [
            item
            for item in inbox.find_prefix(ref, group=group_id)
            if is_group_poll(item)
        ]
        exact = [m for m in matches if str(m["id"]) == ref]
        if not exact:
            folded = ref.lower()
            exact = [m for m in matches if str(m["id"]).lower() == folded]
        if exact:
            matches = exact
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} polls in this group match {ref!r};"
                " use a longer prefix"
            )
        if not matches:
            raise ValueError(f"no poll {ref!r} in this group")
        return matches[0]

    def send_group_poll_vote(
        self,
        group: str,
        poll_ref: Any,
        option: Any,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Vote on a group poll from the console.

        ``poll_ref`` is a wire id or unique prefix of the poll;
        ``option`` is a 1-based option number or the exact option
        text.  The vote fans out like any group message, so an
        offline member still gets it from the outbox; the tally
        refreshes on the next snapshot read.  A closed poll refuses
        the vote, like the CLI does.
        """
        if not isinstance(group, str) or not group.strip():
            raise ValueError("target group is required")
        self.node.groups.list_groups()
        group_record = self.node.groups.find(group.strip())
        # A poll posted before a rename lives under a predecessor id:
        # resolve it and tally it across the group's verified lineage,
        # or a close recorded under the successor id never blocks the vote.
        group_ids = self.node.groups.lineage(group_record["id"])
        poll = self._resolve_group_poll_record(group_ids, poll_ref)
        inbox = getattr(self.node, "inbox", None)
        history = (
            inbox.list_messages(limit=None, group=group_ids, direction=None)
            if inbox is not None
            else []
        )
        own_hash = getattr(self.node, "destination_hexhash", None)
        # The tally spans the lineage too: a close recorded under the
        # successor id still counts toward a poll posted under a
        # predecessor id, or a vote on a closed poll is allowed.
        tally = group_poll_tally(
            history, poll, own_hash=own_hash, conversation_ids=group_ids
        )
        if tally["closed"]:
            raise ValueError("this poll is closed")
        options = tally["options"]
        multiple = bool(tally.get("multiple"))
        if isinstance(option, list) and not option:
            # Withdrawing a group vote has no console path yet.
            raise ValueError("withdrawing a group poll vote is not supported")
        choices = option if isinstance(option, list) else [option]
        indices: List[int] = []
        for raw_choice in choices:
            choice = str(raw_choice).strip() if raw_choice is not None else ""
            index: Optional[int] = None
            if choice.isdigit():
                index = int(choice) - 1
            else:
                for position, text in enumerate(options):
                    if text == choice:
                        index = position
                        break
            if index is None or not 0 <= index < len(options):
                raise ValueError(
                    "option must be a number 1-"
                    f"{len(options)} or one of: {', '.join(options)}"
                )
            if index not in indices:
                indices.append(index)
        if not multiple and len(indices) > 1:
            raise ValueError(
                "this poll takes one option — it was not posted "
                "multiple-choice"
            )
        indices.sort()
        identity = poll_identity(poll, own_hash)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        vote: Dict[str, Any] = {
            "target": {"author": identity[0], "sent_at": identity[1]},
            "option": indices[0],
        }
        if multiple:
            vote["options"] = indices
        return self.send_group_message(
            group_record["id"],
            "voted: " + ", ".join(options[index] for index in indices),
            poll_vote=vote,
        )

    def close_group_poll(
        self, group: str, poll_ref: Any
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Close a group poll this node created, from the console.

        Only the poll's creator may close it; closing freezes the
        tally, like the CLI does.
        """
        if not isinstance(group, str) or not group.strip():
            raise ValueError("target group is required")
        self.node.groups.list_groups()
        group_record = self.node.groups.find(group.strip())
        # A poll posted before a rename lives under a predecessor id:
        # resolve it and tally it across the group's verified lineage,
        # or a close recorded under the successor id never blocks a
        # second close.
        group_ids = self.node.groups.lineage(group_record["id"])
        poll = self._resolve_group_poll_record(group_ids, poll_ref)
        own_hash = getattr(self.node, "destination_hexhash", None)
        identity = poll_identity(poll, own_hash)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        if own_hash is None or identity[0] != own_hash.lower():
            raise ValueError("only the poll's creator can close it")
        inbox = getattr(self.node, "inbox", None)
        history = (
            inbox.list_messages(limit=None, group=group_ids, direction=None)
            if inbox is not None
            else []
        )
        # The tally spans the lineage too: a close recorded under the
        # successor id still counts toward a poll posted under a
        # predecessor id, or closing an already-closed poll is allowed.
        tally = group_poll_tally(
            history, poll, own_hash=own_hash, conversation_ids=group_ids
        )
        if tally["closed"]:
            raise ValueError("this poll is already closed")
        return self.send_group_message(
            group_record["id"],
            "closed the poll",
            poll_close={"author": identity[0], "sent_at": identity[1]},
        )

    def _resolve_dm_poll_record(
        self, peer_hash: str, ref: Any
    ) -> Dict[str, Any]:
        """Resolve a console poll reference to its inbox poll record.

        *ref* is a wire id or unique prefix, as shown by
        ``tau messages`` or carried on the console entry.
        Only a poll resolves — a vote or close record never does.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise ValueError("no inbox available")
        ref = str(ref or "").strip()
        if not ref:
            raise ValueError("poll reference is required")
        matches = [
            item
            for item in inbox.find_prefix(ref, peer=peer_hash)
            if is_dm_poll(item)
        ]
        exact = [m for m in matches if str(m["id"]) == ref]
        if not exact:
            folded = ref.lower()
            exact = [m for m in matches if str(m["id"]).lower() == folded]
        if exact:
            matches = exact
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} polls with this peer match {ref!r};"
                " use a longer prefix"
            )
        if not matches:
            raise ValueError(f"no poll {ref!r} with this peer")
        return matches[0]

    def send_dm_poll_vote(
        self,
        target: str,
        poll_ref: Any,
        option: Any,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Vote on a DM poll from the console.

        ``poll_ref`` is a wire id or unique prefix of the poll;
        ``option`` is a 1-based option number or the exact option
        text — or a list of them on a multiple-choice poll, where
        the set replaces the voter's standing vote (an empty list
        withdraws it).  The vote is a DM like any other, so an
        offline peer still gets it from the outbox; the tally
        refreshes on the next snapshot read.  A closed poll refuses
        the vote, like the CLI does.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        peer = self.node.resolve_peer(target.strip(), timeout=10.0)
        poll = self._resolve_dm_poll_record(peer.hexhash, poll_ref)
        inbox = getattr(self.node, "inbox", None)
        history = (
            inbox.list_messages(
                limit=None, peer=peer.hexhash, direction=None
            )
            if inbox is not None
            else []
        )
        own_hash = getattr(self.node, "destination_hexhash", None)
        tally = dm_poll_tally(history, poll, own_hash=own_hash)
        if tally["closed"]:
            raise ValueError("this poll is closed")
        if isinstance(option, list) and not option:
            # An empty set is a withdrawal: the console sends it when
            # the voter toggles off their last option on a
            # multiple-choice poll.
            return self.send_dm_poll_unvote(target, poll_ref)
        options = tally["options"]
        multiple = bool(tally.get("multiple"))
        choices = option if isinstance(option, list) else [option]
        indices: List[int] = []
        for raw_choice in choices:
            choice = str(raw_choice).strip() if raw_choice is not None else ""
            index: Optional[int] = None
            if choice.isdigit():
                index = int(choice) - 1
            else:
                for position, text in enumerate(options):
                    if text == choice:
                        index = position
                        break
            if index is None or not 0 <= index < len(options):
                raise ValueError(
                    "option must be a number 1-"
                    f"{len(options)} or one of: {', '.join(options)}"
                )
            if index not in indices:
                indices.append(index)
        if not multiple and len(indices) > 1:
            raise ValueError(
                "this poll takes one option — it was not posted "
                "multiple-choice"
            )
        indices.sort()
        identity = poll_identity(poll, own_hash)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        vote: Dict[str, Any] = {
            "target": {"author": identity[0], "sent_at": identity[1]},
            "option": indices[0],
        }
        if multiple:
            vote["options"] = indices
        message, response = self.send_message(
            peer.hexhash,
            "voted: " + ", ".join(options[index] for index in indices),
            poll_vote=vote,
        )
        return ([message] if message is not None else []), response

    def send_dm_poll_unvote(
        self,
        target: str,
        poll_ref: Any,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Withdraw this node's vote on a DM poll from the console.

        ``poll_ref`` is a wire id or unique prefix of the poll.  The
        unvote is a DM like any other, so an offline peer still gets
        it from the outbox; the tally refreshes on the next snapshot
        read.  A closed poll refuses the unvote, and a poll this node
        never voted on refuses it too, like the CLI does.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        peer = self.node.resolve_peer(target.strip(), timeout=10.0)
        poll = self._resolve_dm_poll_record(peer.hexhash, poll_ref)
        inbox = getattr(self.node, "inbox", None)
        history = (
            inbox.list_messages(
                limit=None, peer=peer.hexhash, direction=None
            )
            if inbox is not None
            else []
        )
        own_hash = getattr(self.node, "destination_hexhash", None)
        tally = dm_poll_tally(history, poll, own_hash=own_hash)
        if tally["closed"]:
            raise ValueError("this poll is closed")
        if tally["my_vote"] is None:
            raise ValueError("you have no vote on this poll to withdraw")
        identity = poll_identity(poll, own_hash)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        message, response = self.send_message(
            peer.hexhash,
            "withdrew vote",
            poll_unvote={
                "author": identity[0],
                "sent_at": identity[1],
            },
        )
        return ([message] if message is not None else []), response

    def close_dm_poll(
        self, target: str, poll_ref: Any
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Close a DM poll this node created, from the console.

        Only the poll's creator may close it; closing freezes the
        tally, like the CLI does.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        peer = self.node.resolve_peer(target.strip(), timeout=10.0)
        poll = self._resolve_dm_poll_record(peer.hexhash, poll_ref)
        own_hash = getattr(self.node, "destination_hexhash", None)
        identity = poll_identity(poll, own_hash)
        if identity is None:
            raise ValueError("this poll has no usable identity")
        if own_hash is None or identity[0] != own_hash.lower():
            raise ValueError("only the poll's creator can close it")
        inbox = getattr(self.node, "inbox", None)
        history = (
            inbox.list_messages(
                limit=None, peer=peer.hexhash, direction=None
            )
            if inbox is not None
            else []
        )
        tally = dm_poll_tally(history, poll, own_hash=own_hash)
        if tally["closed"]:
            raise ValueError("this poll is already closed")
        message, response = self.send_message(
            peer.hexhash,
            "closed the poll",
            poll_close={"author": identity[0], "sent_at": identity[1]},
        )
        return ([message] if message is not None else []), response

    def send_file(
        self,
        target: str,
        name: str,
        data: bytes,
        *,
        timeout: float = 300.0,
        forwarded_from: Optional[Dict[str, Any]] = None,
        voice: bool = False,
    ) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
        """Send a file to a peer from the console.

        The bytes are staged in a temporary directory under the
        sanitised file name — ``TauNode.send_file`` takes a path — and
        the staging directory is removed once the transfer finishes or
        fails.  The sent file is recorded in the console feed as a file
        entry (name, size, SHA-256) with status ``delivered``; a failed
        transfer raises instead of recording anything, like a failed
        text send.  Files are direct links only in v1, so a refused or
        unreachable peer fails fast instead of queueing.  The record is
        ``None`` when the file send was retracted while its console
        append was still in flight: the transfer already succeeded, so
        the response still reports that, but there is no record to show.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        clean_name = sanitize_file_name(name)
        if not clean_name:
            raise ValueError(f"file name {name!r} is not usable")
        if len(clean_name.encode("utf-8")) > 255:
            raise ValueError("file name is too long (more than 255 bytes)")
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError("file data must be bytes")
        data = bytes(data)
        if len(data) < 1 or len(data) > MAX_FILE_BYTES:
            raise ValueError(
                f"file of {len(data)} bytes is outside the "
                f"1..{MAX_FILE_BYTES} byte limit"
            )
        try:
            peer = self.node.resolve_peer(target.strip(), timeout=min(timeout, 10.0))
        except NodeError as exc:
            # An unknown peer is a bad `to`, not a failed request.
            raise ValueError(str(exc)) from exc
        digest = hashlib.sha256(data).hexdigest()
        sent_at = time.time()
        with tempfile.TemporaryDirectory(prefix="tau-send-file-") as staging:
            staged = Path(staging) / clean_name
            staged.write_bytes(data)
            response = self.node.send_file(
                peer,
                staged,
                timeout=timeout,
                forwarded_from=forwarded_from,
                voice=voice,
            )
        wire_id = response.get("id") if isinstance(response.get("id"), str) else None
        shown_from = clean_forwarded_from_or_none(forwarded_from)
        file_meta: Dict[str, Any] = {
            "name": clean_name,
            "size": len(data),
            "sha256": digest,
        }
        if shown_from is not None:
            file_meta["forwarded_from"] = shown_from
        if voice is True:
            # The sender's own feed entry carries the marker too, so
            # the note renders as a player on both sides.
            file_meta["voice"] = True
        with self._send_lock:
            message = self._append_message(
                direction="out",
                peer=peer.hexhash,
                peer_name=peer.display_name,
                text=_sent_file_text(clean_name, len(data), shown_from),
                sent_at=sent_at,
                received_at=time.time(),
                status="delivered",
                wire_id=wire_id,
                file=file_meta,
            )
        if message is None:
            # The file send was retracted while its console record was
            # still in flight: the transfer already succeeded, so
            # report that and no record — there is nothing to publish
            # or show.
            return None, response
        self.bus.publish({"type": "message", "message": message})
        return message, response

    def _record_file_legs(
        self,
        *,
        response: Dict[str, Any],
        clean_name: str,
        data: bytes,
        digest: str,
        sent_at: float,
        group: Optional[str] = None,
        group_name: Optional[str] = None,
        forwarded_from: Optional[Dict[str, Any]] = None,
        voice: bool = False,
    ) -> List[Dict[str, Any]]:
        """Record one outbound feed entry per file fan-out leg.

        The shared recording loop for :meth:`send_group_file` and
        :meth:`send_broadcast_file`: each leg becomes an outbound file
        entry to that member, carrying its own delivery status and the
        file metadata (name, size, SHA-256) — the same shape as a peer
        file send, so the feed renders both alike.  A failed leg
        carries no wire id: the recipient never saw that file, so no
        reply may be quoted against it.  A leg retracted while its
        console record was still in flight is omitted instead: the leg
        went out on the wire, so the response still reports it, but
        there is no record to show.  Group legs additionally carry
        the group id/name badge; broadcast legs carry none, because
        no list metadata ever reaches a recipient.
        """
        messages: List[Dict[str, Any]] = []
        shown_from = clean_forwarded_from_or_none(forwarded_from)
        for result in response.get("results") or []:
            member = str(result.get("to") or "")
            peer_name = result.get("to_name") or (
                short_hash(member) if member else "unknown"
            )
            delivered = bool(result.get("delivered"))
            status = "delivered" if delivered else "failed"
            # A failed leg carries no wire id: the recipient never saw
            # that file, so no reply may be quoted against it.
            wire_id = (
                result.get("id")
                if delivered and isinstance(result.get("id"), str)
                else None
            )
            file_meta: Dict[str, Any] = {
                "name": clean_name,
                "size": len(data),
                "sha256": digest,
            }
            if shown_from is not None:
                file_meta["forwarded_from"] = shown_from
            if voice is True:
                # The sender's own feed entries carry the marker too,
                # so the note renders as a player on both sides.
                file_meta["voice"] = True
            with self._send_lock:
                message = self._append_message(
                    direction="out",
                    peer=member or None,
                    peer_name=peer_name,
                    text=_sent_file_text(clean_name, len(data), shown_from),
                    sent_at=sent_at,
                    received_at=time.time(),
                    status=status,
                    group=group,
                    group_name=group_name,
                    wire_id=wire_id,
                    file=file_meta,
                )
                if message is None:
                    # This leg was retracted while its console record
                    # was still in flight: the leg went out on the
                    # wire, so the response still reports it, but
                    # there is no record to show.
                    continue
            self.bus.publish({"type": "message", "message": message})
            messages.append(message)
        return messages

    def send_group_file(
        self,
        group: str,
        name: str,
        data: bytes,
        *,
        timeout: float = 300.0,
        forwarded_from: Optional[Dict[str, Any]] = None,
        voice: bool = False,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Send a file to every member of a group from the console.

        Mirrors :meth:`send_file` on the peer path and
        :meth:`send_group_message` on the group path: the bytes are
        staged in a temporary directory under the sanitised file name
        — ``TauNode.send_group_file`` takes a path — and the staging
        directory is removed once the fan-out finishes or fails.  One
        outbound feed entry is recorded per leg, each carrying the
        group id/name badge, its own delivery status, and the file
        metadata (name, size, SHA-256) — the same shape as a peer
        file send, so the feed renders both alike.  A leg the member
        explicitly refused, or that could not be reached, is recorded
        as ``failed`` rather than silently dropped, so the sender sees
        which members did not get the file.  A leg retracted while its
        console record was still in flight is omitted instead: the
        leg went out on the wire, so the response still reports it,
        but there is no record to show.

        The group is resolved by id, id prefix, or exact name through
        ``GroupStore.find`` (unknown or ambiguous queries raise
        ``ValueError``).  Files are direct links only in v1, so a
        refused or unreachable member fails fast instead of queueing,
        and there is no outbox id on any leg.
        """
        if not isinstance(group, str) or not group.strip():
            raise ValueError("target group is required")
        clean_name = sanitize_file_name(name)
        if not clean_name:
            raise ValueError(f"file name {name!r} is not usable")
        if len(clean_name.encode("utf-8")) > 255:
            raise ValueError("file name is too long (more than 255 bytes)")
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError("file data must be bytes")
        data = bytes(data)
        if len(data) < 1 or len(data) > MAX_FILE_BYTES:
            raise ValueError(
                f"file of {len(data)} bytes is outside the "
                f"1..{MAX_FILE_BYTES} byte limit"
            )
        # Reload the persisted store first: a group created or deleted by
        # another process (``tau group``) must be seen by this send.
        self.node.groups.list_groups()
        group_record = self.node.groups.find(group.strip())
        digest = hashlib.sha256(data).hexdigest()
        sent_at = time.time()
        with tempfile.TemporaryDirectory(prefix="tau-send-file-") as staging:
            staged = Path(staging) / clean_name
            staged.write_bytes(data)
            response = self.node.send_group_file(
                group_record,
                staged,
                timeout=timeout,
                forwarded_from=forwarded_from,
                voice=voice,
            )
        messages = self._record_file_legs(
            response=response,
            clean_name=clean_name,
            data=data,
            digest=digest,
            sent_at=sent_at,
            group=group_record["id"],
            group_name=group_record.get("name") or "",
            forwarded_from=forwarded_from,
            voice=voice,
        )
        return messages, response

    def send_broadcast_file(
        self,
        broadcast: str,
        name: str,
        data: bytes,
        *,
        timeout: float = 300.0,
        voice: bool = False,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Send a file to every member of a broadcast list from the console.

        Mirrors :meth:`send_group_file`: the bytes are staged in a
        temporary directory under the sanitised file name —
        ``TauNode.send_broadcast_file`` takes a path — and the staging
        directory is removed once the fan-out finishes or fails.  One
        outbound feed entry is recorded per leg, each an ordinary
        one-to-one file entry to that member (no list metadata is
        stored on the entry, because none ever reaches a recipient),
        carrying its own delivery status and the file metadata (name,
        size, SHA-256) — the same shape as a peer file send, so the
        feed renders both alike.  A leg the member explicitly refused,
        or that could not be reached, is recorded as ``failed`` rather
        than silently dropped, so the sender sees which members did
        not get the file.  A leg retracted while its console record
        was still in flight is omitted instead: the leg went out on
        the wire, so the response still reports it, but there is no
        record to show.

        The list is resolved by exact name (case-insensitive) through
        ``BroadcastStore.find`` (an unknown list raises
        ``ValueError``).  Files are direct links only in v1, so a
        refused or unreachable member fails fast instead of queueing,
        and there is no outbox id on any leg.
        """
        if not isinstance(broadcast, str) or not broadcast.strip():
            raise ValueError("target broadcast list is required")
        clean_name = sanitize_file_name(name)
        if not clean_name:
            raise ValueError(f"file name {name!r} is not usable")
        if len(clean_name.encode("utf-8")) > 255:
            raise ValueError("file name is too long (more than 255 bytes)")
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError("file data must be bytes")
        data = bytes(data)
        if len(data) < 1 or len(data) > MAX_FILE_BYTES:
            raise ValueError(
                f"file of {len(data)} bytes is outside the "
                f"1..{MAX_FILE_BYTES} byte limit"
            )
        # Reload the persisted store first: a list created or deleted
        # by another process (``tau broadcast``) must be seen by this
        # send.
        self.node.broadcasts.list_broadcasts()
        broadcast_record = self.node.broadcasts.find(broadcast.strip())
        digest = hashlib.sha256(data).hexdigest()
        sent_at = time.time()
        with tempfile.TemporaryDirectory(prefix="tau-send-file-") as staging:
            staged = Path(staging) / clean_name
            staged.write_bytes(data)
            response = self.node.send_broadcast_file(
                broadcast_record, staged, timeout=timeout, voice=voice
            )
        messages = self._record_file_legs(
            response=response,
            clean_name=clean_name,
            data=data,
            digest=digest,
            sent_at=sent_at,
            voice=voice,
        )
        return messages, response

    def react(
        self,
        target: str,
        reaction: Optional[str] = None,
        *,
        clear: bool = False,
        timeout: float = 20.0,
    ) -> Dict[str, Any]:
        """React to a DM from the console, by its wire id.

        The target is resolved from this console's history first (it
        covers both directions: an inbound message reacts to its author,
        an outbound one to its recipient) and then from the node inbox,
        which keeps received messages past the console's window.  The
        outgoing reaction is recorded locally by the node, so the
        console annotates the entry through the same ``message_updated``
        event as an inbound reaction.

        A group message fans out instead: the same signed reaction
        goes to every member except this node, and the per-member
        results come back in the response.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target message id is required")
        if clear and reaction is not None:
            raise ValueError("give a reaction, or clear it (not both)")
        if not clear and (not isinstance(reaction, str) or not reaction.strip()):
            raise ValueError("a reaction is required")
        token = clean_reaction("" if clear else reaction)
        target = target.strip()
        peer: Optional[str] = None
        group_id: Optional[str] = None
        target_author: Optional[str] = None
        target_sent_at: Optional[float] = None
        with self._lock:
            for message in self._messages:
                if message.get("wire_id") == target:
                    if isinstance(message.get("group"), str) and message.get(
                        "file"
                    ):
                        raise ValueError(
                            "group file transfers cannot be reacted to or"
                            " replied to"
                        )
                    peer = message.get("peer")
                    group = message.get("group")
                    if isinstance(group, str):
                        group_id = group
                        if message.get("direction") == "out":
                            # This entry is one leg of a send from this
                            # node: the peer is the recipient, not the
                            # author, and the send time is the shared
                            # wire time (see send_group_message), not
                            # a console-local timestamp.  An entry
                            # recorded before that fix still carries a
                            # post-delivery timestamp, which simply
                            # fails to resolve on other members — the
                            # pre-fix behaviour — instead of naming a
                            # wrong author.
                            target_author = self.node.destination_hexhash
                        elif isinstance(peer, str):
                            target_author = peer
                        sent_at = message.get("sent_at")
                        if isinstance(sent_at, (int, float)) and not isinstance(
                            sent_at, bool
                        ):
                            target_sent_at = sent_at
                    break
        if group_id is None and peer is None:
            inbox = getattr(self.node, "inbox", None)
            if inbox is None:
                raise ValueError(f"unknown message: {target!r}")
            try:
                record = inbox.resolve(target)
            except ValueError as exc:
                raise ValueError(f"unknown message: {target!r}") from exc
            if record.get("kind") == "group" and isinstance(
                record.get("group"), str
            ):
                group_id = record["group"]
                if record.get("direction") == "out":
                    # An outbound record's destination is empty: the
                    # author is this node, as the console-history
                    # branch above already does.
                    target_author = self.node.destination_hexhash
                else:
                    author = record.get("destination")
                    if isinstance(author, str):
                        target_author = author
                sent_at = record.get("sent_at")
                if isinstance(sent_at, (int, float)) and not isinstance(
                    sent_at, bool
                ):
                    target_sent_at = sent_at
            else:
                peer = record.get("destination")
        if group_id is not None:
            # Reload the persisted store first: a group created or
            # deleted by another process (``tau group``) must be seen
            # by this reaction.  Resolve the stored id exactly: the
            # fan-out takes a record, never a name lookup — a retired
            # id that also matches a group name must not resolve to
            # that other group and send the reaction to its members.
            self.node.groups.list_groups()
            group = self.node.groups.get(group_id)
            if group is None:
                raise ValueError(f"unknown group: {group_id!r}")
            return self.node.send_group_reaction(
                group,
                target,
                token,
                timeout=timeout,
                target_author=target_author,
                target_sent_at=target_sent_at,
            )
        if not peer:
            raise ValueError("that message has no known peer to react to")
        response = self.node.send_reaction(peer, target, token, timeout=timeout)
        # An offline peer queues the reaction instead of raising, so
        # the console reports it as queued rather than a 502.
        result: Dict[str, Any] = {
            "ok": True,
            "target": target,
            "reaction": token,
            "cleared": clear,
            "id": response.get("id"),
            "queued": bool(response.get("queued")),
        }
        if response.get("queued_id"):
            result["queued_id"] = response["queued_id"]
        return result

    def typing(
        self,
        *,
        peer: Optional[str] = None,
        group: Optional[str] = None,
        state: str = "start",
        timeout: float = 20.0,
    ) -> Dict[str, Any]:
        """Send a typing event from the console to a peer or a group.

        Exactly one of *peer* (a destination hash) or *group* (an id)
        names the conversation.  The event is live-only: an offline
        peer raises NodeError and the console surfaces it as a 502,
        exactly like a failed reaction.
        """
        if state not in ("start", "stop"):
            raise ValueError("typing state must be 'start' or 'stop'")
        if peer is not None and group is not None:
            raise ValueError("pass 'peer' or 'group', not both")
        if group is not None:
            # Reload the persisted store first: a group created by
            # another process (``tau group``) must be seen by this
            # typing event.  Resolve the stored id exactly: the
            # fan-out takes a record, never a name lookup.
            self.node.groups.list_groups()
            record = self.node.groups.get(group)
            if record is None:
                raise ValueError(f"unknown group: {group!r}")
            return self.node.send_group_typing(record, state, timeout=timeout)
        if not peer:
            raise ValueError("a peer or a group is required")
        return self.node.send_typing(peer, state, timeout=timeout)

    def delete_message(self, target: int) -> Dict[str, Any]:
        """Delete one stored DM from the console history, by console id.

        Removes the entry from this console's ``messages.json`` log, and
        when the entry carries a wire id also deletes that id from the
        node inbox, so ``tau messages`` agrees with the console
        afterwards.  Only this node's copies are removed — the sender
        keeps theirs, and sealed copies already held by relays are
        unaffected.  A wire id the inbox no longer knows is not an
        error: the console entry is still removed.  Other tabs learn
        through a ``message_deleted`` event, and the unread badge is
        re-published because deleting an unread message clears it.

        Ordering keeps every failure retryable from the console: the
        inbox goes first, so an inbox failure leaves the bubble in
        place; the console log is then persisted strictly, and a
        failed write restores the entry in memory and reports an
        error instead of success.  A retry after either failure
        completes the delete (the inbox delete of an already-removed
        wire id is ignored), so no failure can leave a message the
        console reports as deleted but a restart brings back, nor a
        message deleted from the console but stuck in the inbox.
        """
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            raise ValueError("message id is required")
        with self._lock:
            removed = next(
                (
                    message
                    for message in self._messages
                    if message.get("id") == target
                ),
                None,
            )
            if removed is None:
                raise ValueError(f"unknown message: {target!r}")
            if removed.get("status") == "queued":
                # Deleting would hide the bubble while the outbox keeps
                # delivering it, so cancellation has to go through there.
                raise ValueError(
                    f"message {target!r} is still queued; cancel it from the outbox first"
                )
            wire_id = removed.get("wire_id")
        inbox = None
        if isinstance(wire_id, str) and wire_id:
            inbox = getattr(self.node, "inbox", None)
            if inbox is not None:
                try:
                    inbox.delete(wire_id)
                except InboxError as exc:
                    # Already gone from the inbox (a stale wire id) is
                    # fine.  Any other inbox failure leaves the console
                    # entry in place, so the delete can be retried.
                    if not str(exc).startswith("unknown message"):
                        raise
        self._remove_history_entry(target, removed, publish_unread=inbox is not None)
        return {
            "ok": True,
            "deleted": {
                "id": target,
                "wire_id": wire_id if isinstance(wire_id, str) else None,
            },
        }

    def edit_message(
        self, target: int, text: str, *, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Edit one of this node's sent DMs, from the console.

        Mirrors ``tau edit``: the peer is asked to replace the sent
        message's text, and the local copies update too (console history
        entry, through :meth:`record_edit`; the node inbox copy and sent
        record are updated by :meth:`TauNode.send_edit` itself), so the
        bubble shows the new text with an edited marker.  A peer who had
        no copy answers ``edited`` False, which is not an error — but
        unlike a retract, the local copy is left alone: applying the new
        text locally while the peer keeps the old one would split the
        two histories.

        Only your own sent messages can be edited: a file transfer
        has no text to edit, and a message still queued has not
        reached its recipient yet (cancel it from the outbox instead).
        A sent group message fans out instead (see
        :meth:`_edit_group_message`).  An unreachable peer queues the
        edit instead of failing, so the console reports it as queued
        rather than a 502 — the local copies update when the sweep
        delivers it, through the same ``on_edit`` callback an inbound
        edit uses.

        Ordering keeps every failure retryable from the console: the
        edit goes first, so a failed edit never rewrites the local
        copy; the console entry is updated last, through the same
        ``message_updated`` event an inbound edit uses, so other tabs
        learn.  A retry after a failure re-sends the edit (idempotent —
        the peer answers ``edited`` False for a stale one) and retries
        the local update.
        """
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            raise ValueError("message id is required")
        if not isinstance(text, str):
            raise ValueError("field 'text' must be a string")
        cleaned = normalize_message(text)
        with self._lock:
            entry = next(
                (
                    message
                    for message in self._messages
                    if message.get("id") == target
                ),
                None,
            )
            if entry is None:
                raise ValueError(f"unknown message: {target!r}")
            if entry.get("direction") != "out":
                raise ValueError("only your own sent messages can be edited")
            if entry.get("file"):
                # Before the group dispatch below: a group file leg
                # carries both fields, and the group path would refuse
                # it with a misleading leg-timing error instead.
                raise ValueError("file transfers cannot be edited")
        if entry.get("group"):
            # The group path takes the lock itself to gather the legs,
            # so this stays outside the block above: re-entering it
            # here would deadlock the handler thread.  Queued legs are
            # refused inside that path: a group edit must not re-queue
            # an edit for an offline member.
            return self._edit_group_message(
                target, entry, cleaned, timeout=timeout
            )
        with self._lock:
            if entry.get("status") == "queued":
                # An edit answered "not found" would let the queued
                # copy arrive later with the old text, so cancellation
                # has to go through the outbox first.
                raise ValueError(
                    f"message {target!r} is still queued; cancel it from the outbox first"
                )
            wire_id = entry.get("wire_id")
            peer = entry.get("peer")
        if not isinstance(wire_id, str) or not wire_id:
            raise ValueError("that message has no id to edit")
        if not isinstance(peer, str) or not peer:
            raise ValueError("that message has no known recipient to edit from")
        with self.node.mailbox.transaction():
            if self.node.mailbox.get_outbox(wire_id) is not None:
                raise ValueError(
                    f"message {target!r} is still queued; cancel it from the outbox first"
                )
        response = self.node.send_edit(peer, wire_id, cleaned, timeout=timeout)
        if response.get("queued"):
            # The peer is offline: the edit rides the outbox now, and
            # the local copies update when the sweep delivers it — so
            # the console entry keeps the old text until then instead
            # of showing an edit the peer has not seen.
            return {
                "ok": True,
                "edited": False,
                "queued": True,
                "queued_id": response.get("queued_id")
                if isinstance(response.get("queued_id"), str)
                else None,
                "message": None,
                "id": response.get("id")
                if isinstance(response.get("id"), str)
                else None,
            }
        if response.get("edited") is False:
            # The peer had no copy (or a newer edit already landed):
            # leave the local copy alone and report it, so the console
            # can say so instead of showing the new text one-sidedly.
            return {
                "ok": True,
                "edited": False,
                "message": None,
                "id": response.get("id")
                if isinstance(response.get("id"), str)
                else None,
            }
        # Order by the edit's signed time, not when this request finished,
        # so two overlapping edits keep their send order.
        signed_at = response.get("sent_at")
        if isinstance(signed_at, (int, float)) and not isinstance(signed_at, bool):
            edited_at = float(signed_at)
        else:
            edited_at = time.time()
        inbox = getattr(self.node, "inbox", None)
        if inbox is not None:
            try:
                record = inbox.resolve(wire_id)
            except ValueError:
                record = None
            # The inbox copy speaks for the edit only when it holds this
            # edit or a newer one — and only when it is this node's own
            # sent copy to this peer.  Otherwise the local inbox write did
            # not land, and the text we were given is the accepted version.
            # (An inbound record can reuse the wire id once the sent copy
            # is pruned; its text must never replace our sent bubble.)
            raw_edited = record.get("edited_at") if record is not None else None
            if (
                record is not None
                and record.get("id") == wire_id
                and record.get("direction") == "out"
                and (record.get("destination") or "") == peer
                and isinstance(record.get("text"), str)
                and isinstance(raw_edited, (int, float))
                and not isinstance(raw_edited, bool)
                and float(raw_edited) >= edited_at
            ):
                cleaned = record["text"]
                edited_at = float(raw_edited)
        updated = self.record_edit(
            {
                "target": wire_id,
                "text": cleaned,
                "edited_at": edited_at,
                "direction": "out",
                "destination": peer,
            }
        )
        return {
            "ok": True,
            "edited": True,
            "message": updated,
            "id": response.get("id")
            if isinstance(response.get("id"), str)
            else None,
        }

    def _edit_group_message(
        self, target: int, entry: Dict[str, Any], cleaned: str, *, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Edit one of this node's sent group messages, from the console.

        Mirrors ``tau edit --group`` (see
        :meth:`tau.node.TauNode.send_group_edit`): the edit fans out
        to every member, and the local copies update only when every
        member received it — a partial fan-out keeps the old text, so
        the members still holding it stay retryable, exactly as on the
        CLI.  Unlike the CLI, a leg still queued in the outbox is
        refused outright instead of cancelled and re-queued: edits are
        live-only, and a concurrent mail sweep could deliver the
        queued leg with the old text after the edit was acknowledged
        (see Qodo on #341) — the user cancels the queued leg from the
        outbox first, as for a queued DM edit.

        The console records one history entry per leg, all sharing the
        group's id and the send's shared wire time, so the clicked
        entry names the logical message: the fan-out carries that
        shared send time every member needs to resolve their own copy,
        and on success every leg entry takes the new text with an
        edited marker, through the same ``message_updated`` event an
        inbound edit uses, so other tabs learn.  The shared time is
        recovered from the stored inbox record before the fan-out, as
        in :meth:`_retract_group_message`: an entry restored from
        before the shared time was stamped carries its write time
        instead, which members cannot match — so such a message is
        refused rather than fanned out, or the local copies would
        update while the members keep the old text.  A failed leg
        carries no wire id, so the edit names the first leg that has
        one; a message no leg delivered has nothing to edit.
        """
        group_id = entry.get("group")
        if not isinstance(group_id, str) or not group_id:
            raise ValueError("that group message has no group to edit in")
        sent_at = entry.get("sent_at")
        if (
            not isinstance(sent_at, (int, float))
            or isinstance(sent_at, bool)
        ):
            raise ValueError(
                "that group message carries no send time to edit by"
            )
        try:
            sent_at = float(sent_at)
        except (OverflowError, ValueError):
            raise ValueError(
                "that group message carries no send time to edit by"
            ) from None
        if not math.isfinite(sent_at):
            raise ValueError(
                "that group message carries no send time to edit by"
            )
        with self._lock:
            legs = [
                message
                for message in self._messages
                if message.get("direction") == "out"
                and message.get("group") == group_id
                and message.get("sent_at") == sent_at
            ]
        wire_ids = [
            leg.get("wire_id")
            for leg in legs
            if isinstance(leg.get("wire_id"), str) and leg.get("wire_id")
        ]
        if not wire_ids:
            raise ValueError(
                "that group message was never delivered to any member, "
                "so there is nothing to edit"
            )
        target_wire_id = entry.get("wire_id")
        if not isinstance(target_wire_id, str) or not target_wire_id:
            target_wire_id = wire_ids[0]
        # Reload the persisted store first: a group created or deleted
        # by another process (``tau group``) must be seen by this
        # edit.  Resolve the stored id exactly: the fan-out takes a
        # record, never a name lookup — a retired id that also matches
        # a group name must not resolve to that other group and send
        # the edit to its members.
        self.node.groups.list_groups()
        group = self.node.groups.get(group_id)
        if group is None:
            # A roster change retires the id, but a message sent under
            # it still carries it: fan out to the retained historical
            # roster, never the successor's.
            group = self.node.groups.get_retired(group_id)
        if group is None:
            raise ValueError(f"unknown group: {group_id!r}")
        # Resolve the authoritative shared send time from the stored
        # inbox record before fanning out: the console entry's
        # ``sent_at`` is only the shared time when the send stamped
        # it — a live send, or a restore that found ``leg_sent_at``.
        # A restored entry from before group edits landed carries
        # its write time instead, which members cannot match: they
        # answer ``delivered`` with ``edited`` False, and the fan-out
        # below treats delivery as success, so fanning that out would
        # update the local copies while the members keep the old text.
        # Refuse when no stored record names the shared time, exactly
        # as the CLI refuses (see ``tau.cli._edit_group_message``).
        # Only this node's own sent record for this group names the
        # send: resolve() matches the wire id alone, so a record of
        # another kind must not supply the time.
        inbox = getattr(self.node, "inbox", None)
        stored = None
        if inbox is not None:
            try:
                stored = inbox.resolve(target_wire_id)
            except ValueError:
                stored = None
        leg_sent_at = None
        if (
            stored is not None
            and stored.get("direction") == "out"
            and stored.get("group") == group_id
        ):
            leg_sent_at = stored.get("leg_sent_at")
        if (
            not isinstance(leg_sent_at, (int, float))
            or isinstance(leg_sent_at, bool)
            or not math.isfinite(leg_sent_at)
        ):
            raise ValueError(
                "that group message was sent before group edits "
                "landed; it carries no leg send time, so it cannot "
                "be edited"
            )
        sent_at = float(leg_sent_at)
        # Group edits are live-only: a leg still queued in the outbox
        # is refused instead of cancelled and re-queued, which would
        # store-and-forward an edit to an offline member — and a
        # concurrent mail sweep could deliver the queued leg with the
        # old text after the edit was acknowledged (see Qodo on #341).
        # Check the mailbox for the complete logical send — group id
        # plus the shared send time, the same predicate
        # send_group_edit's own cancel loop uses — not just the legs
        # this console retained: a leg whose entry left the history
        # still counts.  The console entry's status is not consulted:
        # it goes stale when a leg is cancelled from the outbox, so it
        # must not block an edit after the prescribed recovery.
        queued = [
            outbox_entry.id
            for outbox_entry in self.node.mailbox.outbox_list()
            if outbox_entry.group_id == group_id
            and outbox_entry.wire_sent_at == sent_at
        ]
        if queued:
            raise ValueError(
                "this group message is still queued for an offline member; "
                "cancel it from the outbox first"
            )
        # Edit by the record's canonical id: a secondary leg's wire id
        # does not match the inbox record, so the local update would
        # silently miss it.
        canonical_id = stored.get("id")
        edit_wire_id = (
            canonical_id
            if isinstance(canonical_id, str) and canonical_id
            else target_wire_id
        )
        response = self.node.send_group_edit(
            group,
            edit_wire_id,
            cleaned,
            timeout=timeout,
            target_sent_at=sent_at,
        )
        results = response.get("results") or []
        queued = [result for result in results if result.get("queued")]
        failed = [
            result
            for result in results
            if not result.get("delivered") and not result.get("queued")
        ]
        if failed:
            # Keep the local copies: the failed members still hold the
            # old text, and the legs carry the send time a retry needs.
            # A failed edit never rewrites the local copy.
            raise NodeError(
                "group edit reached only some members: "
                + "; ".join(
                    f"{result.get('to_name') or short_hash(str(result.get('to') or ''))}: "
                    f"{result.get('error') or 'unknown error'}"
                    for result in failed
                )
                + "; retry the edit when they are online"
            )
        if queued:
            # Some members are offline: their legs ride the outbox
            # now, and the local copies update when the last queued
            # leg delivers — so no console entry takes the new text
            # until then, exactly as the node holds its own copies.
            return {
                "ok": True,
                "edited": False,
                "queued": True,
                "message": None,
                "messages": [],
                "group": group_id,
                "results": results,
                "cancelled_queued": response.get("cancelled_queued") or [],
                "id": response.get("id")
                if isinstance(response.get("id"), str)
                else None,
            }
        local_errors = response.get("local_errors") or []
        if local_errors:
            # The members already hold the new text, but this node's
            # own copies did not update: keep the old text here so a
            # retry re-sends the edit (idempotent — a member who
            # already applied it answers ``edited`` False) and retries
            # the local update.
            raise NodeError(
                "group edit reached every member but the local copies "
                "could not be updated: "
                + "; ".join(str(error) for error in local_errors)
            )
        # Order by the edit's signed time, not when this request finished,
        # so two overlapping edits keep their send order.
        signed_at = response.get("sent_at")
        if isinstance(signed_at, (int, float)) and not isinstance(signed_at, bool):
            edited_at = float(signed_at)
        else:
            edited_at = time.time()
        updated: List[Dict[str, Any]] = []
        for leg in legs:
            leg_wire_id = leg.get("wire_id")
            leg_peer = leg.get("peer")
            if not isinstance(leg_wire_id, str) or not leg_wire_id:
                continue
            if not isinstance(leg_peer, str) or not leg_peer:
                continue
            changed = self.record_edit(
                {
                    "target": leg_wire_id,
                    "text": cleaned,
                    "edited_at": edited_at,
                    "direction": "out",
                    "destination": leg_peer,
                }
            )
            if changed is not None:
                updated.append(changed)
        tapped = next(
            (entry for entry in updated if entry.get("id") == target),
            updated[0] if updated else None,
        )
        return {
            "ok": True,
            "edited": True,
            "message": tapped,
            "messages": updated,
            "group": group_id,
            "results": results,
            "cancelled_queued": response.get("cancelled_queued") or [],
            "id": response.get("id")
            if isinstance(response.get("id"), str)
            else None,
        }


    def retract_message(self, target: int, *, timeout: float = 20.0) -> Dict[str, Any]:
        """Retract one of this node's sent DMs, from the console.

        Mirrors ``tau retract``: the peer is asked to delete the sent
        message from their inbox, and the local copies go too (console
        history entry, node inbox copy, sent record), so the message is
        gone on both sides.  A peer who had no copy answers ``deleted``
        False, which is not an error — the local copies still go.

        Only your own sent messages can be retracted: a file
        transfer's saved copy lives on the recipient's disk (the peer
        refuses those retracts), a message still queued has not reached
        its recipient yet (cancel it from the outbox instead), and a
        message delivered over LXMF is stored by the recipient under
        an LXMF id the retract cannot name — that copy stays until
        LXMF carries the tau id (see #248).  A sent group message
        fans out instead (see :meth:`_retract_group_message`).  The
        route is stamped on the console entry when delivery is
        confirmed (and falls back to the mailbox sent record for older
        entries), so it survives the sent record being evicted.
        An unreachable peer queues the retract instead of failing:
        the call returns ``queued`` and the local copies stay until
        the sweep delivers it (see
        :meth:`TauNode._deliver_queued_retract`), so the console keeps
        showing the message until the retract actually lands.

        Ordering keeps every failure retryable from the console: the
        retract goes first, so a failed retract never erases the local
        copy; the inbox delete follows, so an inbox failure leaves the
        bubble in place; the console entry is removed last, through the
        same path as a delete, so other tabs learn through
        ``message_deleted``.  A retry after either failure re-sends the
        retract (idempotent — the peer answers ``deleted`` False) and
        retries the local cleanup.  The local inbox delete is exact:
        ``delete_authorized`` checks the id, direction and recipient
        in one transaction, so a stale wire id can never delete a
        different record sharing its prefix.
        """
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            raise ValueError("message id is required")
        with self._lock:
            removed = next(
                (
                    message
                    for message in self._messages
                    if message.get("id") == target
                ),
                None,
            )
            if removed is None:
                raise ValueError(f"unknown message: {target!r}")
            if removed.get("direction") != "out":
                raise ValueError(
                    "only your own sent messages can be retracted"
                )
            if removed.get("file"):
                # Before the group dispatch below: a group file leg
                # carries both fields, and the group path would refuse
                # it with a misleading leg-timing error instead.
                raise ValueError("file transfers cannot be retracted")
        if removed.get("group"):
            # The group path takes the lock itself to gather the legs,
            # so this stays outside the block above: re-entering it
            # here would deadlock the handler thread.
            return self._retract_group_message(
                target, removed, timeout=timeout
            )
        with self._lock:
            if removed.get("status") == "queued":
                # A retract answered "not found" would let the queued
                # copy arrive later, so cancellation has to go through
                # the outbox first.
                raise ValueError(
                    f"message {target!r} is still queued; cancel it from the outbox first"
                )
            wire_id = removed.get("wire_id")
            peer = removed.get("peer")
        if not isinstance(wire_id, str) or not wire_id:
            raise ValueError("that message has no id to retract")
        if not isinstance(peer, str) or not peer:
            raise ValueError("that message has no known recipient to retract from")
        with self.node.mailbox.transaction():
            if self.node.mailbox.get_outbox(wire_id) is not None:
                raise ValueError(
                    f"message {target!r} is still queued; cancel it from the outbox first"
                )
            # The route lives on the console entry itself, so it
            # survives the mailbox sent record being evicted; the
            # sent record is the fallback for entries written before
            # the route was stamped. A missing route keeps the prior
            # behavior — it is not, by itself, a reason to refuse.
            delivered_via = removed.get("delivered_via")
            if delivered_via is None:
                sent_record = self.node.mailbox.sent_record(wire_id)
                if sent_record is not None:
                    delivered_via = sent_record.get("delivered_via")
            if delivered_via == "lxmf":
                # The recipient stores an LXMF-delivered copy under an
                # `lxmf:` id, not this wire id: the retract would
                # answer `deleted` False while the copy stays. Refuse
                # instead of removing the sender's copies around a
                # copy the retract cannot reach.
                raise ValueError(
                    "that message was delivered over LXMF; the recipient "
                    "stores it under an LXMF id, so a retract cannot "
                    "reach that copy yet"
                )
        response = self.node.send_retraction(peer, wire_id, timeout=timeout)
        if response.get("queued"):
            # The retract is stored, not delivered: the local copies
            # stay until the sweep delivers it, and the serving node
            # drops them then (see _deliver_queued_retract), so the
            # console keeps showing the message until the retract
            # actually lands.
            return {
                "ok": True,
                "queued": True,
                "retracted": {
                    "id": target,
                    "wire_id": wire_id,
                },
                "id": response.get("id")
                if isinstance(response.get("id"), str)
                else None,
                "queued_id": response.get("queued_id")
                if isinstance(response.get("queued_id"), str)
                else None,
            }
        inbox = getattr(self.node, "inbox", None)
        if inbox is not None:
            try:
                inbox.delete_authorized(
                    wire_id, direction="out", destination=peer
                )
            except InboxError as exc:
                # A record that exists but is not this node's sent
                # copy, or a delete that could not be persisted,
                # leaves the console entry in place, so the retract
                # can be retried — the retract itself already
                # succeeded. A missing record (None) is fine.
                if str(exc).startswith("could not persist"):
                    raise OSError(str(exc)) from exc
                raise ValueError(str(exc)) from exc
        # The sent record lives in mailbox.json, not the inbox: drop it
        # too, or `tau messages --sent` keeps showing the retracted text.
        # Only after the retract and the inbox delete succeeded, so a
        # failed retract never erases the sent record.
        self.node.mailbox.discard_sent(wire_id)
        self._remove_history_entry(target, removed, publish_unread=inbox is not None)
        return {
            "ok": True,
            "retracted": {
                "id": target,
                "wire_id": wire_id,
            },
            "deleted": bool(response.get("deleted")),
            "id": response.get("id") if isinstance(response.get("id"), str) else None,
        }

    def _retract_group_message(
        self, target: int, removed: Dict[str, Any], *, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Retract one of this node's sent group messages, from the console.

        Mirrors ``tau retract`` for a group message (see
        :meth:`tau.node.TauNode.send_group_retraction`): the retract
        fans out to every member, a leg still queued in the outbox is
        cancelled by the fan-out itself, and the local copies go only
        when every member received it — a partial fan-out keeps the
        bubbles, so the members still holding the message stay
        retryable, exactly as on the CLI.

        The console records one history entry per leg, all sharing the
        group's id and the send's shared wire time, so the clicked
        entry names the logical message: the fan-out carries that
        shared send time every member needs to resolve their own copy,
        and on success every leg entry leaves the feed.  The shared
        time is recovered from the stored inbox record before the
        fan-out: an entry restored from before the shared time was
        stamped carries its write time instead, which members cannot
        match — they answer ``delivered`` with ``deleted`` False —
        so such a message is refused rather than fanned out, or the
        local copies would go while the members keep the message.
        A failed leg carries no wire id, so the retract names the
        first leg that has one; a message no leg delivered has
        nothing to retract.
        """
        group_id = removed.get("group")
        if not isinstance(group_id, str) or not group_id:
            raise ValueError("that group message has no group to retract from")
        sent_at = removed.get("sent_at")
        if (
            not isinstance(sent_at, (int, float))
            or isinstance(sent_at, bool)
        ):
            raise ValueError(
                "that group message carries no send time to retract by"
            )
        try:
            sent_at = float(sent_at)
        except (OverflowError, ValueError):
            raise ValueError(
                "that group message carries no send time to retract by"
            ) from None
        if not math.isfinite(sent_at):
            raise ValueError(
                "that group message carries no send time to retract by"
            )
        with self._lock:
            legs = [
                message
                for message in self._messages
                if message.get("direction") == "out"
                and message.get("group") == group_id
                and message.get("sent_at") == sent_at
            ]
        wire_ids = [
            leg.get("wire_id")
            for leg in legs
            if isinstance(leg.get("wire_id"), str) and leg.get("wire_id")
        ]
        if not wire_ids:
            raise ValueError(
                "that group message was never delivered to any member, "
                "so there is nothing to retract"
            )
        target_wire_id = removed.get("wire_id")
        if not isinstance(target_wire_id, str) or not target_wire_id:
            target_wire_id = wire_ids[0]
        # Reload the persisted store first: a group created or deleted
        # by another process (``tau group``) must be seen by this
        # retract.  Resolve the stored id exactly: the fan-out takes a
        # record, never a name lookup — a retired id that also matches
        # a group name must not resolve to that other group and send
        # the retract to its members.
        self.node.groups.list_groups()
        group = self.node.groups.get(group_id)
        if group is None:
            # A roster change retires the id, but a message sent under
            # it still carries it: fan out to the retained historical
            # roster, never the successor's.
            group = self.node.groups.get_retired(group_id)
        if group is None:
            raise ValueError(f"unknown group: {group_id!r}")
        # Resolve the authoritative shared send time from the stored
        # inbox record before fanning out: the console entry's
        # ``sent_at`` is only the shared time when the send stamped
        # it — a live send, or a restore that found ``leg_sent_at``.
        # A restored entry from before group retracts landed carries
        # its write time instead, which members cannot match: they
        # answer ``delivered`` with ``deleted`` False, and the fan-out
        # below treats delivery as success, so fanning that out would
        # delete the local copies while the members keep the message.
        # Refuse when no stored record names the shared time, exactly
        # as the CLI refuses (see ``tau.cli._retract_group_message``).
        # Only this node's own sent record for this group names the
        # send: resolve() matches the wire id alone, so a record of
        # another kind must not supply the time.
        inbox = getattr(self.node, "inbox", None)
        stored = None
        if inbox is not None:
            try:
                stored = inbox.resolve(target_wire_id)
            except ValueError:
                stored = None
        leg_sent_at = None
        if (
            stored is not None
            and stored.get("direction") == "out"
            and stored.get("group") == group_id
        ):
            leg_sent_at = stored.get("leg_sent_at")
        if (
            not isinstance(leg_sent_at, (int, float))
            or isinstance(leg_sent_at, bool)
            or not math.isfinite(leg_sent_at)
        ):
            raise ValueError(
                "that group message was sent before group retracts "
                "landed; it carries no leg send time, so it cannot "
                "be retracted"
            )
        sent_at = float(leg_sent_at)
        response = self.node.send_group_retraction(
            group,
            target_wire_id,
            timeout=timeout,
            target_sent_at=float(sent_at),
        )
        results = response.get("results") or []
        failed = [
            result
            for result in results
            if not result.get("delivered") and not result.get("queued")
        ]
        queued = [result for result in results if result.get("queued")]
        if failed:
            # Keep the local copies: the failed members still hold the
            # message, and the legs carry the send time a retry needs.
            # A failed retract never erases the local copy.
            raise NodeError(
                "group retract reached only some members: "
                + "; ".join(
                    f"{result.get('to_name') or short_hash(str(result.get('to') or ''))}: "
                    f"{result.get('error') or 'unknown error'}"
                    for result in failed
                )
                + "; retry the retract when they are online"
            )
        if queued:
            # Queued legs keep the local copies: the sweep drops them
            # once the fan-out completes (see
            # TauNode._deliver_queued_retract), and until then the
            # retract stays retryable.  The retract itself is stored,
            # not failed — report the per-leg results and no removed
            # entries, so the console keeps the bubbles.
            delivered = [
                result for result in results if result.get("delivered")
            ]
            return {
                "ok": True,
                "retracted": {"id": target, "wire_id": target_wire_id},
                "retracted_ids": [],
                "deleted": bool(delivered)
                and all(result.get("deleted") for result in delivered),
                "results": results,
                "cancelled_queued": response.get("cancelled_queued") or [],
                "group": group_id,
                "id": response.get("id")
                if isinstance(response.get("id"), str)
                else None,
            }
        # Every member received the retract: drop this node's own
        # copies too.  The node stores one inbox record for the whole
        # send (its id is the first leg id, the rest in leg_ids), so
        # resolve any leg to it and delete by the record's own id.
        inbox = getattr(self.node, "inbox", None)
        if inbox is not None:
            try:
                record = inbox.resolve(wire_ids[0])
            except ValueError:
                record = None
            if record is not None:
                # Only this node's own sent record for this group
                # names the send: resolve() matches the wire id
                # alone, so after the sent copy is pruned it can
                # return an inbound record instead — deleting that
                # would drop a received message.  The legs still go
                # through discard_sent below either way.
                if (
                    record.get("direction") == "out"
                    and record.get("group") == group_id
                ):
                    # Every leg of the send has its own sent record; the
                    # inbox record names them all, including legs the
                    # feed does not mirror.
                    for leg_id in record.get("leg_ids") or []:
                        if isinstance(leg_id, str) and leg_id not in wire_ids:
                            wire_ids.append(leg_id)
                    try:
                        inbox.delete(str(record["id"]))
                    except InboxError as exc:
                        # A record that is already gone is fine; any other
                        # inbox failure leaves the bubbles in place, so
                        # the retract can be retried.
                        if str(exc).startswith("could not persist"):
                            raise OSError(str(exc)) from exc
                        if not str(exc).startswith("unknown message"):
                            raise ValueError(str(exc)) from exc
        # Each leg has its own sent record, so drop every leg id.
        for wire_id in wire_ids:
            self.node.mailbox.discard_sent(wire_id)
        removed_ids = [leg["id"] for leg in legs]
        # One strict write for every leg, like delete_sent_group: a
        # disk error mid-way used to leave a partially deleted group
        # with no inbox record to retry from.
        self._remove_history_entries(
            [(leg["id"], leg) for leg in legs],
            publish_unread=inbox is not None,
        )
        delivered = [result for result in results if result.get("delivered")]
        return {
            "ok": True,
            "retracted": {"id": target, "wire_id": target_wire_id},
            "retracted_ids": removed_ids,
            "deleted": bool(delivered)
            and all(result.get("deleted") for result in delivered),
            "results": results,
            "cancelled_queued": response.get("cancelled_queued") or [],
            "group": group_id,
            "id": response.get("id")
            if isinstance(response.get("id"), str)
            else None,
        }

    def forward_message(
        self,
        target: int,
        to: Optional[str] = None,
        *,
        timeout: float = 20.0,
        group: Optional[str] = None,
        file_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Forward one stored DM to another peer or into a group, from the
        console.

        Mirrors ``tau forward``: the forwarded text is the original
        prefixed with one attribution line, so the recipient sees who
        said it on any transport with no protocol change.  Delivery
        reuses :meth:`send_message` wholesale for a peer target — or
        :meth:`send_group_message` for a group target, fanning out one
        leg per member.  Either way the forward is a new message, so it
        carries no expiry, kind, or reply chain from the original, and
        the new outbound entry appears in the feed like any other send.

        A file entry forwards the stored bytes instead (see
        :meth:`_forward_file_message`): the file offer itself names
        the original sender, so the recipient's file record carries
        the attribution without a separate text leg.

        Exactly one of ``to`` and ``group`` is required.  Same guards
        as the CLI: group messages cannot be forwarded (they would leak
        the group's text to a nonmember), and a received message from a
        blocked peer cannot be forwarded.  An unreadable block-list
        fails closed for received messages, matching the CLI.
        Forwarding your own sent message attributes it as "you"; a
        received message is re-resolved against the registry so a newer
        alias wins, falling back to the name recorded when the message
        arrived.
        """
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            raise ValueError("message id is required")
        if to is not None and (not isinstance(to, str) or not to.strip()):
            raise ValueError("target peer is required")
        if group is not None and (
            not isinstance(group, str) or not group.strip()
        ):
            raise ValueError("target group is required")
        if (to is None) == (group is None):
            raise ValueError(
                "exactly one of 'to' and 'group' is required"
            )
        with self._lock:
            entry = next(
                (
                    message
                    for message in self._messages
                    if message.get("id") == target
                ),
                None,
            )
            if entry is None:
                raise ValueError(f"unknown message: {target!r}")
            expires_at = entry.get("expires_at")
            if (
                isinstance(expires_at, (int, float))
                and not isinstance(expires_at, bool)
                and float(expires_at) <= time.time()
            ):
                # Expired disappearing messages are treated as unknown.
                raise ValueError(f"unknown message: {target!r}")
            if entry.get("group"):
                raise ValueError("group messages cannot be forwarded")
            file_meta = entry.get("file")
            text = entry.get("text")
            direction = entry.get("direction")
            peer_hash = entry.get("peer")
            peer_name = entry.get("peer_name")
        if direction == "out":
            label = "you"
        else:
            # Messages hidden by the block-list are hidden from the
            # feed and must not be forwarded either.  An unreadable
            # block-list fails closed, matching `tau forward`.
            blocklist = getattr(self.node, "blocklist", None)
            if blocklist is None:
                raise ValueError("cannot forward: the block-list could not be read")
            # Mirror the feed's visibility rule: an entry without a peer
            # is checked as None, which fails closed when the list is
            # non-empty or unreadable.
            if blocklist.is_blocked(
                peer_hash if isinstance(peer_hash, str) and peer_hash else None
            ):
                raise ValueError("cannot forward a message from a blocked peer")
            label = None
            if isinstance(peer_hash, str) and peer_hash:
                registry = getattr(self.node, "registry", None)
                if registry is not None:
                    try:
                        found = registry.get(peer_hash)
                    except Exception:  # pragma: no cover - defensive
                        found = None
                    if found is not None:
                        label = found.display_name
            if not label:
                label = (
                    peer_name
                    if isinstance(peer_name, str) and peer_name
                    else None
                )
            if not label:
                label = (
                    short_hash(peer_hash)
                    if isinstance(peer_hash, str) and peer_hash
                    else "unknown"
                )
        if file_meta is not None:
            # A file entry carries no forwardable text: the stored
            # bytes go instead, with the original sender named in the
            # file offer itself.  A file that arrived already
            # forwarded keeps its original sender; otherwise the
            # sender of this record is the original.  The block-list
            # and label checks above already ran.
            forwarded_from = clean_forwarded_from_or_none(
                file_meta.get("forwarded_from")
            )
            if forwarded_from is None:
                if not isinstance(peer_hash, str) or not peer_hash:
                    raise ValueError(
                        "cannot forward a file: the sender is unknown"
                    )
                forwarded_from = {"hash": peer_hash, "name": label}
            return self._forward_file_message(
                entry,
                file_meta,
                forwarded_from,
                to,
                timeout=timeout,
                group=group,
                file_timeout=file_timeout,
            )
        if not isinstance(text, str) or not text:
            raise ValueError("message has no text to forward")
        forwarded = f"Forwarded from {label}:\n{text}"
        if len(forwarded) > MAX_MESSAGE_CHARS:
            raise ValueError(
                f"message is too long to forward "
                f"({len(forwarded)} > {MAX_MESSAGE_CHARS} characters)"
            )
        if group is not None:
            messages, response = self.send_group_message(
                group.strip(), forwarded, timeout=timeout
            )
            # The aggregate ok mirrors the group-send endpoint: a
            # refused or unqueueable leg reports False so the console
            # can name the members who missed the message instead of
            # closing the picker on a success flag.
            return {
                "ok": bool(response.get("ok", True)),
                "messages": messages,
                "response": response,
            }
        message, response = self.send_message(
            to.strip(), forwarded, timeout=timeout
        )
        return {"ok": True, "message": message, "response": response}

    def _forward_file_message(
        self,
        entry: Dict[str, Any],
        file_meta: Dict[str, Any],
        forwarded_from: Dict[str, Any],
        to: Optional[str] = None,
        *,
        timeout: float = 20.0,
        group: Optional[str] = None,
        file_timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Forward a stored received file, from the console.

        The file itself carries the attribution now: the offer names
        the original sender in ``forwarded_from``, so the recipient's
        file record shows who sent it first without a separate text
        leg that could arrive out of order or not at all.  The stored
        bytes come from :meth:`_forward_file_bytes`, which resolves
        the entry's own inbox record by its wire id (an old entry must
        not forward a newer file that arrived under the same name)
        and checks the bytes against the entry's recorded size and
        SHA-256.  A file you sent cannot be forwarded: its bytes were
        staged in a temporary directory for the transfer and not kept.
        A failed file leg reports ``ok: False`` with ``file_error``
        instead of raising, so the console can say the file did not
        go out — nothing else went out either, there is no text leg
        anymore.  The file leg runs under ``file_timeout`` (300s when
        the request gives no timeout), not the text ``timeout``: a
        file of a few MiB on a slow Reticulum link outlasts the 20s
        text default, mirroring the CLI, which uses 300s for file legs.
        """
        if entry.get("direction") == "out":
            raise ValueError(
                "cannot forward a file you sent: the original bytes "
                "were not kept — re-send it with a file send"
            )
        name = file_meta.get("name")
        peer_hash = entry.get("peer")
        if not isinstance(name, str) or not name:
            raise ValueError("cannot forward a file: the file has no name")
        if not isinstance(peer_hash, str) or not peer_hash:
            raise ValueError("cannot forward a file: the sender is unknown")
        data = self._forward_file_bytes(entry, file_meta, peer_hash, name)
        # A forwarded voice note keeps its marker, like it keeps its
        # attribution: the entry's file metadata carries both.
        voice = file_meta.get("voice") is True
        if group is not None:
            try:
                file_messages, file_response = self.send_group_file(
                    group.strip(),
                    name,
                    data,
                    timeout=file_timeout
                    if file_timeout is not None
                    else timeout,
                    forwarded_from=forwarded_from,
                    voice=voice,
                )
            except (NodeError, ValueError, OSError) as exc:
                return {
                    "ok": False,
                    "file_error": str(exc),
                }
            return {
                "ok": bool(file_response.get("ok", True)),
                "file_messages": file_messages,
                "file_response": file_response,
            }
        try:
            file_message, file_response = self.send_file(
                to.strip(),
                name,
                data,
                timeout=file_timeout if file_timeout is not None else timeout,
                forwarded_from=forwarded_from,
                voice=voice,
            )
        except (NodeError, ValueError, OSError) as exc:
            return {
                "ok": False,
                "file_error": str(exc),
            }
        return {
            "ok": True,
            "file_message": file_message,
            "file_response": file_response,
        }

    def _forward_file_bytes(
        self,
        entry: Dict[str, Any],
        file_meta: Dict[str, Any],
        peer_hash: str,
        name: str,
    ) -> bytes:
        """Return the exact stored bytes for a console file forward.

        Live and restored entries carry the inbox record's wire id, so
        the exact record is resolved instead of the newest same-name
        record for the sender: an old entry whose bytes are gone must
        fail, not forward a newer file that arrived under the same
        name.  The resolved bytes are checked against the entry's
        recorded size and SHA-256 as well.  Entries without a wire id
        fall back to :meth:`received_file` with the same check against
        the entry's metadata.
        """
        wire_id = entry.get("wire_id")
        inbox = getattr(self.node, "inbox", None)
        if isinstance(wire_id, str) and wire_id and inbox is not None:
            try:
                record = inbox.resolve(wire_id)
            except ValueError:
                record = None
            if record is not None and record.get("kind") == "file":
                files_dir = getattr(
                    getattr(self.node, "config", None), "files_dir", None
                )
                if files_dir is None:
                    raise ValueError(
                        f"stored file {name} is no longer available — it was "
                        "moved, deleted, or changed since it arrived"
                    )
                try:
                    _path, data = resolve_received_file(record, files_dir)
                except NodeError as exc:
                    raise ValueError(str(exc)) from exc
                if (
                    record.get("name") != name
                    or record.get("size") != file_meta.get("size")
                    or str(record.get("sha256") or "").lower()
                    != str(file_meta.get("sha256") or "").lower()
                ):
                    raise ValueError(
                        f"stored file {name} does not match the selected "
                        "message — it was replaced since it arrived"
                    )
                return data
        try:
            found = self.received_file(peer_hash, name)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        if found is None:
            raise ValueError(
                f"stored file {name} is no longer available — it was "
                "moved, deleted, or changed since it arrived"
            )
        data, _resolved_name = found
        if len(data) != file_meta.get("size") or hashlib.sha256(
            data
        ).hexdigest() != str(file_meta.get("sha256") or "").lower():
            raise ValueError(
                f"stored file {name} does not match the selected "
                "message — it was replaced since it arrived"
            )
        return data

    def pin_message(self, target: int) -> Dict[str, Any]:
        """Pin one stored DM from the console history, by console id.

        The pin itself lives on the node inbox record (``Inbox.pin``),
        so the CLI's ``tau pinned`` listing and this console agree:
        pinning from either side shows up on the other, and the pin is
        local only — the peer's copy is unaffected and nothing is sent.
        Only messages with a stored inbox copy can be pinned: a queued
        message has no wire id yet, so pinning it would record a pin
        with nothing to attach to.  Other tabs learn through a
        ``message_updated`` event carrying the annotated entry — unless
        the message is from a blocked sender, whose text the listing
        hides: then no event is published and tabs reconcile on their
        next poll.

        Returns the pinned console id, its wire id, and whether the pin
        is new — pinning an already-pinned message is a no-op, not an
        error, matching :meth:`Inbox.pin`.
        """
        return self._set_message_pinned(target, pinned=True)

    def unpin_message(self, target: int) -> Dict[str, Any]:
        """Remove the pin from one stored DM, by console id.

        The mirror of :meth:`pin_message`: the inbox record loses its
        pin flag and other tabs learn through a ``message_updated``
        event.  Unpinning a message that was never pinned is a no-op,
        not an error.
        """
        return self._set_message_pinned(target, pinned=False)

    def _set_message_pinned(self, target: int, *, pinned: bool) -> Dict[str, Any]:
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            raise ValueError("message id is required")
        with self._lock:
            entry = next(
                (
                    message
                    for message in self._messages
                    if message.get("id") == target
                ),
                None,
            )
            if entry is None:
                raise ValueError(f"unknown message: {target!r}")
            if entry.get("status") == "queued":
                # A queued message has no stored inbox copy yet, so
                # there is nothing to pin; pin it once it is delivered.
                action = "pin" if pinned else "unpin"
                raise ValueError(
                    f"message {target!r} is still queued; {action} it once delivered"
                )
            wire_id = entry.get("wire_id")
        if not isinstance(wire_id, str) or not wire_id:
            raise ValueError(
                f"message {target!r} has no stored copy to pin"
                if pinned
                else f"message {target!r} has no stored copy to unpin"
            )
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise ValueError("this node has no inbox to pin in")
        try:
            _, changed = (
                inbox.pin(wire_id) if pinned else inbox.unpin(wire_id)
            )
        except InboxError as exc:
            raise ValueError(str(exc)) from exc
        updated = self._inbox_annotated(entry)
        # Set the flag explicitly both ways: clients keep the previous pin
        # state when an update omits it, so an unpin must send false.
        updated["pinned"] = pinned
        # A retained message from a blocked sender stays hidden from the
        # listing (see messages()); publishing its full text here would
        # let a remote client read it back from /api/events by pinning
        # its console id. The pin itself still succeeds — the response
        # carries no text — and other tabs reconcile on their next poll.
        blocklist = getattr(self.node, "blocklist", None)
        hidden = (
            blocklist is not None
            and entry.get("direction") == "in"
            and blocklist.is_blocked(entry.get("destination") or entry.get("peer"))
        )
        if not hidden:
            self._publish_message_updated(updated)
        state = {"id": target, "wire_id": wire_id}
        if pinned:
            state["already_pinned"] = not changed
        else:
            state["was_pinned"] = changed
        return {"ok": True, "pinned" if pinned else "unpinned": state}


    def _remove_history_entries(
        self,
        entries: List[Tuple[int, Dict[str, Any]]],
        *,
        publish_unread: bool,
        remember_wire_id: bool = True,
    ) -> None:
        """Remove several console history entries with one strict write.

        The batch form of :meth:`_remove_history_entry`: every entry
        leaves the in-memory log under one save-lock-protected update
        and a single strict persistence, so a disk error mid-way can
        never leave a partially deleted group — the whole batch is
        restored in memory and the error reported instead, with no
        event published.  Events go out only after the write succeeds:
        one ``message_deleted`` per entry and a single ``unread``
        re-publish.  ``entries`` is a list of ``(console id, entry)``
        pairs; wire ids are remembered exactly as the single-entry
        form remembers them.
        """
        targets = {target for target, _ in entries}
        # Hold the save lock across removal, strict persistence and
        # failure rollback: no other history save can persist the
        # transiently deleted deque between the failed write and the
        # in-memory restore. (Appends may still interleave, but their
        # saves wait on this lock and persist the restored log.)
        with self._save_lock:
            with self._lock:
                kept = [
                    message
                    for message in self._messages
                    if message.get("id") not in targets
                ]
                self._messages.clear()
                self._messages.extend(kept)
                if remember_wire_id:
                    for _, removed in entries:
                        wire_id = removed.get("wire_id")
                        if isinstance(wire_id, str) and wire_id:
                            # Recorded under the same lock as the
                            # append check, so the two cannot interleave.
                            self._remember_removed_wire_id(wire_id)
            # Persist the console history strictly: a failed write
            # restores every entry and reports an error, so success is
            # never reported for a delete that a restart would undo.
            try:
                self._save_messages_locked(strict=True)
            except Exception:
                with self._lock:
                    # A message can arrive while the strict write is in
                    # flight (the save lock serialises saves, not
                    # appends), refilling a bounded log. Make room for
                    # the whole batch up front by evicting the oldest
                    # entries that are NOT part of this batch, so that
                    # no restored leg is evicted by a later insertion
                    # in this same rollback.
                    if self._messages.maxlen is not None:
                        overflow = (
                            len(self._messages)
                            + len(entries)
                            - self._messages.maxlen
                        )
                        if overflow > 0:
                            survivors = []
                            for message in self._messages:
                                if (
                                    overflow > 0
                                    and message.get("id") not in targets
                                ):
                                    overflow -= 1
                                    continue
                                survivors.append(message)
                            self._messages.clear()
                            self._messages.extend(survivors)
                    # Restore in id order, so each entry lands at the
                    # position the single-entry restore would have
                    # chosen for it.
                    for target, removed in sorted(
                        entries, key=lambda pair: pair[0]
                    ):
                        index = next(
                            (
                                i
                                for i, message in enumerate(self._messages)
                                if message.get("id", 0) > target
                            ),
                            len(self._messages),
                        )
                        self._messages.insert(index, removed)
                raise
        # The bus stamps its own sequence into ``id``, so the deleted
        # console id rides under ``message_id`` instead: using ``id``
        # would make other tabs drop whichever bubble shares the
        # event's sequence number.
        for target, _ in entries:
            self.bus.publish({"type": "message_deleted", "message_id": target})
        if publish_unread:
            self.bus.publish({"type": "unread", "unread": self.unread()})

    def _remove_history_entry(
        self,
        target: int,
        removed: Dict[str, Any],
        *,
        publish_unread: bool,
        remember_wire_id: bool = True,
    ) -> None:
        """Remove one console history entry and tell connected tabs.

        The entry leaves the persisted log, its wire id is remembered
        so a delivery callback already in flight cannot append the
        message back afterwards (see :meth:`record_inbound`), and
        other tabs learn through a ``message_deleted`` event.  The
        caller owns the inbox side: console-initiated deletes remove
        the inbox copy first (see :meth:`delete_message`), while the
        retraction path never touches the inbox here — its record is
        already gone, and re-deleting by wire id could prefix-match a
        different message.  ``publish_unread`` re-publishes the unread
        badge when the caller consulted the node inbox.  The wire id
        stays remembered even when the save fails and the entry is
        restored: the message is back in history, so a later append
        of the same id would only duplicate it.  Pass
        ``remember_wire_id=False`` for a sent entry: its id must not
        enter the inbound removal set, or a peer reusing that id
        could hide a later inbound message from the console.
        """
        self._remove_history_entries(
            [(target, removed)],
            publish_unread=publish_unread,
            remember_wire_id=remember_wire_id,
        )

    def delete_by_wire_id(self, wire_id: str) -> Optional[Dict[str, Any]]:
        """Delete the console history entry for one retracted DM, by wire id.

        Called when the node accepts a retraction for a message this
        console already shows: the entry leaves the persisted history
        and connected tabs learn through the same ``message_deleted``
        event as a console delete, so a retracted message never
        survives in the console past a restart.  Only an inbound entry
        can match — a retract deletes a received record, never a sent
        one.  Console-only: the inbox record is already gone (the
        node's retract handler deleted it first), and re-deleting by
        wire id could prefix-match a different message.  Returns the
        delete result, or ``None`` when no inbound entry carries that
        wire id (the console window may not cover it) — the id is
        still remembered, so a delivery callback already in flight
        cannot append the message afterwards.
        """
        if not isinstance(wire_id, str) or not wire_id:
            return None
        with self._lock:
            removed = next(
                (
                    message
                    for message in self._messages
                    if message.get("direction") == "in"
                    and message.get("wire_id") == wire_id
                ),
                None,
            )
            if removed is None:
                # No entry to remove, but the retraction succeeded:
                # remember the id so a pending delivery callback
                # cannot append the message afterwards.
                self._remember_removed_wire_id(wire_id)
                return None
            target = removed.get("id")
        self._remove_history_entry(target, removed, publish_unread=True)
        return {
            "ok": True,
            "deleted": {"id": target, "wire_id": wire_id},
        }

    def delete_sent_by_wire_id(self, wire_id: str) -> Optional[Dict[str, Any]]:
        """Delete the console history entry for one of this node's sent DMs.

        Called when this node retracts its own sent message through the
        CLI while the console is serving: the peer already deleted
        their copy and the CLI deletes the local inbox copy next, so
        the console's outbound entry goes too — otherwise the feed
        keeps showing a message the inbox no longer has, including
        after a restart.  Only an outbound entry can match, mirroring
        :meth:`delete_by_wire_id` for the inbound side.  Returns the
        delete result, or ``None`` when no outbound entry carries that
        wire id (the console window may not cover it).  The id is
        deliberately not remembered in the inbound removal set: that
        set suppresses inbound appends, and a peer reusing a retracted
        sent id must not be able to hide a later inbound message.
        It is remembered in the outbound retraction set instead, so a
        send whose append is still in flight when the retraction
        lands cannot resurrect the message afterwards.
        """
        if not isinstance(wire_id, str) or not wire_id:
            return None
        with self._lock:
            # Remember the id either way: a send still in flight when
            # the retraction lands has no entry to drop yet, and its
            # later append would resurrect the message.  Recorded
            # under the same lock as the append check, so the two
            # cannot interleave.
            self._remember_retracted_outbound_id(wire_id)
            removed = next(
                (
                    message
                    for message in self._messages
                    if message.get("direction") == "out"
                    and message.get("wire_id") == wire_id
                ),
                None,
            )
            if removed is None:
                return None
            target = removed.get("id")
        self._remove_history_entry(
            target, removed, publish_unread=True, remember_wire_id=False
        )
        return {
            "ok": True,
            "deleted": {"id": target, "wire_id": wire_id},
        }

    def delete_sent_group(
        self, group_id: str, sent_at: float
    ) -> Optional[Dict[str, Any]]:
        """Delete the console history entries for one sent group message.

        A group send records one outbound entry per leg, all sharing
        the group's id and the send's shared wire time, so the legs
        are gathered the same way :meth:`_retract_group_message`
        gathers them — by group and shared send time, not by wire id,
        since the legs carry different ids.  Called when this node
        retracts its own sent group message through the CLI after the
        fan-out reached every member; a partial fan-out never calls
        it, so the bubbles stay retryable.  Returns the delete result
        with every removed console id, or ``None`` when no outbound
        entry matches (the console window may not cover the send).
        The send key is remembered in the outbound retraction set
        either way, so legs still in flight when the retraction lands
        cannot resurrect the message afterwards.
        """
        if not isinstance(group_id, str) or not group_id:
            return None
        if (
            not isinstance(sent_at, (int, float))
            or isinstance(sent_at, bool)
            or not math.isfinite(sent_at)
        ):
            return None
        with self._lock:
            # Remember the send key either way: legs still in flight
            # when the retraction lands have no entry to drop yet, and
            # their later appends would resurrect the message.
            # Recorded under the same lock as the append check, so the
            # two cannot interleave.
            self._remember_retracted_outbound_group(group_id, float(sent_at))
            legs = [
                message
                for message in self._messages
                if message.get("direction") == "out"
                and message.get("group") == group_id
                and message.get("sent_at") == float(sent_at)
            ]
        if not legs:
            return None
        # One strict write for every leg: a disk error mid-way used to
        # leave a partially deleted group with no inbox record to retry
        # from, so the batch helper restores the whole group instead.
        self._remove_history_entries(
            [(leg["id"], leg) for leg in legs],
            publish_unread=True,
            remember_wire_id=False,
        )
        return {
            "ok": True,
            "deleted_ids": [leg["id"] for leg in legs],
            "group": group_id,
            "sent_at": float(sent_at),
        }

    def outbox(self) -> Dict[str, Any]:
        """Queued mail waiting on offline peers, with recipient names.

        Read under the mailbox transaction so entries queued by a
        separate process (e.g. a one-shot ``tau send``) are visible
        instead of the serving process's cached snapshot.
        """
        with self.node.mailbox.transaction():
            entries = [
                self._describe_outbox_entry(entry)
                for entry in self.node.mailbox.outbox_list()
            ]
            held = self.node.mailbox.counts()["held"]
        return {"outbox": entries, "count": len(entries), "held_for_others": held}

    def cancel_outbox(self, target: str) -> Dict[str, Any]:
        """Remove one queued message from the outbox and describe it.

        Cancelling stops this node's future delivery attempts; sealed
        copies already held by other peers may still be delivered.
        Cancelling one leg of a queued group edit cancels the whole
        edit: the remaining legs can no longer complete the fan-out.
        Resolve and remove happen inside one mailbox transaction, so a
        cancel cannot miss an entry another process just queued, and a
        delivery that lands in between is reported instead of silently
        claimed as cancelled.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("message id is required")
        with self.node.mailbox.transaction():
            entry = self.node.mailbox.resolve_outbox(target.strip())
            if not self.node.mailbox.remove_outbox(
                entry.id, abort_group_edit=True
            ):
                # Delivered or expired between resolve and remove.
                raise MailboxError(
                    f"queued message {target.strip()!r} is no longer queued"
                )
            if (
                entry.kind == "retract"
                and entry.group_id is not None
                and entry.group_retract_id is not None
            ):
                # Cancelling a queued group-retract leg ends the
                # fan-out the same way a refusal does: the member
                # keeps the message, so a sibling leg's later delivery
                # must not drop the sender's local copies.
                self.node.mailbox.record_retract_cleanup_blocked(
                    entry.group_retract_id
                )
            described = self._describe_outbox_entry(entry)
        self._clear_scheduled_mark(entry.id)
        return described

    def edit_outbox(
        self,
        target: str,
        text: Optional[str] = None,
        send_in: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Change the text and/or send time of a scheduled outbox entry.

        The console counterpart of ``tau outbox edit``: ``send_in`` is
        seconds from now, mirroring the send path.  At least one of
        *text* / *send_in* is required; the mailbox enforces the rest
        (still scheduled, plain text, new time in the future and within
        the delay cap).  A group edit rewrites every leg of the message
        and reports the leg count.  The console's queued record for each
        edited entry is updated in place, so the bubble shows the new
        text and countdown without a refresh.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("message id is required")
        if text is None and send_in is None:
            raise ValueError(
                "nothing to change — pass a new text and/or a new send time"
            )
        if text is not None and not isinstance(text, str):
            raise ValueError("text must be a string")
        send_after = None
        if send_in is not None:
            if not _valid_send_in(send_in):
                raise ValueError(
                    "send_in must be a number of seconds "
                    "(0 < send_in <= 29d23h)"
                )
            send_after = time.time() + float(send_in)
        with self.node.mailbox.transaction():
            # Resolve first so an unknown id or ambiguous prefix stays a
            # MailboxError (404 at the route); the edit below only raises
            # MailboxError for state refusals, which become ValueError
            # (400) here.
            self.node.mailbox.resolve_outbox(target.strip())
            try:
                entries = self.node.mailbox.edit_scheduled_outbox(
                    target.strip(), text=text, send_after=send_after
                )
            except MailboxError as exc:
                raise ValueError(str(exc)) from exc
            described = [
                self._describe_outbox_entry(entry) for entry in entries
            ]
        self._update_scheduled_records(
            [entry.id for entry in entries],
            text=entries[0].text if text is not None else None,
            send_after=send_after,
        )
        return {"edited": described, "legs": len(described)}

    def _update_scheduled_records(
        self,
        mail_ids: List[str],
        *,
        text: Optional[str] = None,
        send_after: Optional[float] = None,
    ) -> None:
        """Rewrite a queued console record after an outbox edit.

        Matches on ``mail_id`` — or any of a group record's ``leg_ids``,
        since a group send keeps one bubble for all its legs — and
        updates the text and/or the "sends in ..." countdown, then
        publishes ``message_updated`` so live tabs re-render in place.
        """
        wanted = set(mail_ids)
        updated = []
        with self._lock:
            for message in self._messages:
                if message.get("direction") != "out":
                    continue
                ids = {message.get("mail_id")} | set(
                    message.get("leg_ids") or []
                )
                if not (ids & wanted):
                    continue
                if text is not None:
                    message["text"] = text
                if send_after is not None:
                    message["send_after"] = send_after
                updated.append(dict(message))
            if updated:
                self._save_messages()
        for message in updated:
            self._publish_message_updated(message)

    def _clear_scheduled_mark(self, mail_id: str) -> None:
        """Drop the "sends in ..." mark from console entries for a cancelled send.

        The cancelled entry stays in the console history as a queued
        message; without this it would keep counting down to a send
        that no longer exists. Other tabs learn through the same
        ``message_updated`` event an edit uses.
        """
        updated = []
        with self._lock:
            for message in self._messages:
                if (
                    message.get("direction") == "out"
                    and message.get("mail_id") == mail_id
                    and message.get("send_after") is not None
                ):
                    message.pop("send_after", None)
                    updated.append(dict(message))
            if updated:
                self._save_messages()
        for message in updated:
            self._publish_message_updated(message)

    def doctor(self) -> Dict[str, Any]:
        """Health verdicts for this node's data directory.

        The same checks as the ``tau doctor`` CLI, run against the
        running node's config.  Read-only: the checks never write
        anything or take the instance lock, so they are safe to run
        against the serving node.  The import is deferred because
        ``tau.doctor`` imports this module for its message-cleaning
        helpers.

        One check runs at a time: a second request while a scan is in
        progress gets a ``WebBridgeError`` (the route maps it to 503)
        instead of starting another full scan.  The lock is taken here,
        not in the route, so a HEAD request cannot bypass it.
        """
        from .doctor import all_ok, run_checks

        if not self._doctor_lock.acquire(blocking=False):
            raise WebBridgeError("a health check is already running")
        try:
            checks = run_checks(self.node.config)
        finally:
            self._doctor_lock.release()
        return {
            "ok": all_ok(checks),
            "checks": [check.to_dict() for check in checks],
        }

    def _was_delivered(self, mail_id: str) -> bool:
        """True if this bridge recorded a delivery for *mail_id*.

        The node's delivery callback flows through
        :meth:`record_delivery`, so a delivery by a concurrent mail
        round — one this retry did not run itself — still shows up
        here, either as a flipped console record or, for mail queued
        outside the console, in the early-delivery buffer.
        """
        with self._lock:
            if mail_id in self._early_deliveries:
                return True
            return any(
                message.get("direction") == "out"
                and message.get("mail_id") == mail_id
                and message.get("status") in ("delivered", "read")
                for message in self._messages
            )

    def retry_outbox(self, target: Optional[str] = None) -> Dict[str, Any]:
        """Try delivering queued mail now, ignoring backoff.

        The console counterpart of ``tau outbox retry``: with
        ``target`` (a message id or unique prefix) only that entry is
        attempted — nothing is deposited with the peer — otherwise the
        whole queue is retried.  Backoff is ignored either way: the
        operator asked for a retry *now*, not at the next scheduled
        attempt.  A targeted entry counts as delivered when this
        flush reports a delivery for it, or when the bridge already
        recorded one — a concurrent mail round can deliver the entry
        after resolution but before this flush visits it, and that
        delivery must not be reported as an expiry or a cancel.
        ``still_queued`` is read back from the queue afterwards.
        """
        to = None
        message_id = None
        if target is not None:
            if not isinstance(target, str) or not target.strip():
                raise ValueError("message id must not be empty")
            with self.node.mailbox.transaction():
                entry = self.node.mailbox.resolve_outbox(target.strip())
                to = entry.to
                message_id = entry.id
        summary = self.node.flush_outbox(
            respect_backoff=False,
            to=to,
            message_id=message_id,
            wait_for_lock=10.0,
        )
        with self.node.mailbox.transaction():
            still_queued = len(self.node.mailbox.outbox_list())
        payload: Dict[str, Any] = {
            "ok": True,
            "delivered": summary["delivered"],
            "deposited": summary["deposited"],
            "received": summary["received"],
            "still_queued": still_queued,
            "lock_busy": bool(summary["lock_busy"]),
        }
        if message_id is not None:
            payload["target"] = message_id
            payload["target_delivered"] = (
                summary["delivered"] > 0
                or self._was_delivered(message_id)
            )
            with self.node.mailbox.transaction():
                payload["target_still_queued"] = (
                    self.node.mailbox.get_outbox(message_id) is not None
                )
        return payload

    def held_mail(self) -> Dict[str, Any]:
        """Sealed mail held for other peers, with recipient names.

        Read under the mailbox transaction so envelopes deposited by a
        separate process are visible instead of the serving process's
        cached snapshot.  Only metadata is exposed: the sealed blobs
        stay unreadable through this API.
        """
        with self.node.mailbox.transaction():
            held = [
                self._describe_held_envelope(envelope)
                for envelope in self.node.mailbox.held_list()
            ]
        return {"held": held, "count": len(held)}

    def drop_held_mail(self, target: str) -> Dict[str, Any]:
        """Drop one held envelope so it is never delivered again.

        Resolve and remove happen inside one mailbox transaction, so a
        drop cannot miss an envelope another process just stored, and a
        fetch that lands in between is reported instead of silently
        claimed as dropped.  The tombstone stops a sender retry from
        resurrecting the envelope; a copy the recipient already fetched
        may still be delivered, and the result says so.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("message id is required")
        with self.node.mailbox.transaction():
            envelope = self.node.mailbox.resolve_held(target.strip())
            if not self.node.mailbox.drop_held(envelope.id, tombstone=True):
                # Fetched or expired between resolve and drop.
                raise MailboxError(
                    f"held message {target.strip()!r} is no longer present"
                )
            dropped = self._describe_held_envelope(envelope)
        dropped["note"] = (
            "a copy already fetched by the recipient may still be"
            " delivered; dropping stops this node handing it out again"
        )
        return dropped

    def _describe_held_envelope(self, envelope: Any) -> Dict[str, Any]:
        peer = self.node.registry.get(envelope.to)
        sender = (
            self.node.registry.get(bytes.fromhex(envelope.depositor))
            if envelope.depositor
            else None
        )
        return {
            "id": envelope.id,
            "to": envelope.to_hex,
            "to_name": peer.display_name if peer is not None else "",
            "from": envelope.depositor,
            "from_name": sender.display_name if sender is not None else "",
            "stored_at": envelope.stored_at,
            "expires_at": envelope.expires_at,
            "blob_bytes": len(envelope.blob),
        }

    def _describe_outbox_entry(self, entry: Any) -> Dict[str, Any]:
        payload = entry.to_dict()
        peer = self.node.registry.get(entry.to)
        payload["to_name"] = peer.display_name if peer is not None else entry.to_name
        payload["held_by"] = sorted(entry.held_by)
        payload["read_at"] = self.node.mailbox.read_at(entry.id)
        return payload

    def bundle_export(self, *, include_tan: bool = False) -> Dict[str, Any]:
        """Build a signed sneakernet bundle from this node's mail.

        Reuses :func:`tau.bundle.build_bundle`, so the console export
        is the same signed document ``tau bundle export`` writes: held
        envelopes verbatim, outbox entries sealed fresh to the
        recipient's key, and — when asked — recent Tan posts.  No
        identity or private material is included.
        """
        from .bundle import build_bundle

        identity = getattr(self.node, "identity", None)
        if identity is None:
            from .identity import load_identity

            identity = load_identity(self.node.config.identity_path)
        if identity is None:
            raise WebBridgeError("this node has no identity yet")
        tan_conn = None
        try:
            if include_tan:
                tan_conn = self._tan_conn()
            # Read under the mailbox transaction, as the outbox API
            # does: a separate process (e.g. a one-shot `tau send`)
            # may have queued mail since this process loaded its
            # snapshot, and the export must not silently omit it.
            with self.node.mailbox.transaction():
                document, summary = build_bundle(
                    identity=identity,
                    sender_name=self.node.name,
                    mailbox=self.node.mailbox,
                    registry=self.node.registry,
                    tan_conn=tan_conn,
                    include_tan=include_tan,
                )
        finally:
            if tan_conn is not None:
                tan_conn.close()
        return {"document": document, "summary": summary}

    def bundle_import(self, document: Dict[str, Any]) -> Dict[str, Any]:
        """Merge a verified sneakernet bundle document into this node.

        *document* must already have passed
        :func:`tau.bundle.parse_bundle` — the HTTP handler verifies the
        container signature and size cap on the request's original bytes
        before calling here — so this only runs
        :func:`tau.bundle.apply_bundle`: every envelope and Tan post
        meets the same checks as the network path.  Returns the merge
        report (imported / already present / skipped).
        """
        from .bundle import apply_bundle

        tan_conn = None
        try:
            if document.get("tan") is not None:
                tan_conn = self._tan_conn()
            admit = None
            if tan_conn is not None:
                admit = self._bundle_tan_admit(tan_conn)
            return apply_bundle(
                mailbox=self.node.mailbox,
                tan_conn=tan_conn,
                document=document,
                admit=admit,
            )
        finally:
            if tan_conn is not None:
                tan_conn.close()

    def _bundle_tan_admit(self, tan_conn: Any) -> Any:
        """Admission check for Tan posts carried in a bundle.

        The same ruleset the network path applies: the running Tan
        app's ruleset when the feed is enabled, else the ruleset file
        from the data directory.  A ruleset that cannot be parsed
        fails closed, denying remote posts, as ``TanApp`` does.
        """
        from .identity import destination_hash
        from .tangents.rules import RulesError, Ruleset, load_ruleset
        from .tangents.tan import following

        app = self._tan_app()
        if app is not None:
            ruleset = app.ruleset
            own_author = app.author
        else:
            try:
                ruleset = load_ruleset(
                    getattr(self.node.config, "tan_rules_path", None)
                )
            except RulesError:
                ruleset = Ruleset(default_allow=False)
            identity = getattr(self.node, "identity", None)
            own_author = (
                destination_hash(identity).hex() if identity is not None else None
            )
        followed: List[str] = []
        if ruleset.allow_followed:
            followed = [record["author"] for record in following(tan_conn)]
        return lambda author: ruleset.decide(
            author, own_author=own_author, followed=followed
        )

    def ping(self, target: str, *, timeout: float = 15.0) -> Dict[str, Any]:
        try:
            peer = self.node.resolve_peer(target.strip(), timeout=min(timeout, 10.0))
        except NodeError as exc:
            # The resolver reports unknown names as NodeError; treat them
            # as an unknown peer (404), not a failed request (502).
            raise PeerError(str(exc)) from exc
        response = self.node.ping(peer, timeout=timeout)
        rtt = response.get("_rtt")
        return {
            "ok": True,
            "peer": peer.public_dict(),
            "server": response.get("server"),
            "rtt_ms": round(float(rtt) * 1000.0, 2)
            if isinstance(rtt, (int, float))
            else None,
        }

    def peer_info(self, target: str, *, timeout: float = 15.0) -> Dict[str, Any]:
        """Ask a peer what it reports about itself (``tau info``)."""
        try:
            peer = self.node.resolve_peer(target.strip(), timeout=min(timeout, 10.0))
        except NodeError as exc:
            # The resolver reports unknown names as NodeError; treat them
            # as an unknown peer (404), not a failed request (502).
            raise PeerError(str(exc)) from exc
        response = self.node.request_info(peer, timeout=timeout)
        return {
            "ok": True,
            "peer": peer.public_dict(),
            "info": _public_peer_info(response),
        }

    def forget_peer(self, target: str, *, force: bool = False) -> Dict[str, Any]:
        """Remove one peer from the serving node's registry.

        The CLI's ``tau peers forget`` refuses while a node is serving,
        so the console — which *is* the serving node — needs this bridge
        path to offer the same recovery for a corrupt peer record (a
        stored key ``upsert`` refuses to overwrite, so only forgetting
        lets the next genuine announce re-add a clean record). The
        mailbox transaction is held across the safety checks and the
        removal, mirroring ``cmd_peers_forget``: a one-shot send cannot
        queue mail for the peer between the check and the removal.
        Aliases are picked up first, so the save does not erase ones a
        one-shot command set while this node was serving — the same
        reason ``TauNode._save_peers`` refreshes before saving. The
        node's peer-save lock is held across the whole removal, before
        the mailbox transaction (the same order ``_save_peers`` uses):
        a concurrent alias, verification or node save could otherwise
        snapshot the peer first and write it back over our removal.
        A node-like without the lock (e.g. in tests) simply forgets.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("peer is required")
        lock = getattr(self.node, "_save_lock", None) or nullcontext()
        with lock, self.node.mailbox.transaction():
            self.node.registry.refresh_aliases()
            try:
                peer = self.node.registry.resolve(target.strip())
            except PeerError as exc:
                raise ValueError(str(exc)) from exc
            if peer is None:
                raise ValueError(f"no peer matches {target.strip()!r}")
            queued = self.node.mailbox.outbox_list(to=peer.destination_hash)
            if queued and not force:
                raise PeerForgetBlocked(
                    f"{peer.display_name} still has {len(queued)} queued "
                    "message(s); forgetting this peer would strand them "
                    "until it is rediscovered. Deliver or cancel the mail "
                    "first, or forget anyway.",
                    code="queued_mail",
                    queued=len(queued),
                )
            if peer.hexhash in self.node.mailbox.pending_ack_holders():
                raise ValueError(
                    f"{peer.display_name} still has mail acknowledgements "
                    "owed; wait for the next mail sweep to send them, "
                    "then try again"
                )
            removed = self.node.registry.forget(peer.destination_hash)
            try:
                self.node.registry.save()
            except Exception:
                # The old record is still on disk: put the live copy back
                # so the serving node and the file agree, then report it.
                self.node.registry.restore(removed)
                raise
        return {"ok": True, "peer": peer.public_dict()}

    def allowlist(self) -> Dict[str, Any]:
        """The DM allow-list: whether it is enforced, and who is on it."""
        return self._describe_allowlist(self.node.allowlist)

    def _describe_allowlist(self, current: Any) -> Dict[str, Any]:
        entries = []
        for destination in sorted(current.allow):
            peer = self.node.registry.get(destination)
            entries.append(
                {
                    "destination": destination,
                    "name": peer.display_name if peer is not None else "",
                }
            )
        return {"enabled": current.enabled, "entries": entries}

    def _resolve_allowlist_target(self, target: Any) -> str:
        """Resolve a console allow-list target to a destination hash.

        Mirrors the CLI's resolution: a registry name, hash or prefix
        first, else a raw 32-hex destination hash.
        """
        if not isinstance(target, str) or not target.strip():
            raise AllowListError("peer is required")
        value = target.strip()
        try:
            peer = self.node.registry.resolve(value, include_alias=False)
        except PeerError as exc:
            raise AllowListError(str(exc)) from exc
        if peer is not None:
            return peer.hexhash
        try:
            return clean_destination(value)
        except AllowListError:
            raise AllowListError(
                f"unknown peer or destination: {value!r}"
            ) from None

    def allowlist_add(self, target: Any) -> Dict[str, Any]:
        """Allow DMs from *target* and return the updated list."""
        destination = self._resolve_allowlist_target(target)
        updated = self.node.update_allowlist(
            lambda current: current.with_added(destination)
        )
        return self._describe_allowlist(updated)

    def allowlist_remove(self, target: Any) -> Dict[str, Any]:
        """Stop allowing DMs from *target* and return the updated list."""
        destination = self._resolve_allowlist_target(target)
        updated = self.node.update_allowlist(
            lambda current: current.with_removed(destination)
        )
        return self._describe_allowlist(updated)

    def allowlist_set_enabled(self, enabled: Any) -> Dict[str, Any]:
        """Turn allow-list enforcement on or off; return the updated list."""
        if not isinstance(enabled, bool):
            raise AllowListError("field 'enabled' must be a boolean")
        updated = self.node.update_allowlist(
            lambda current: current.with_enabled(enabled)
        )
        return self._describe_allowlist(updated)


    def announce(self) -> None:
        self.node.announce()
        self.bus.publish({"type": "status", "action": "announce"})

    def id_rename(self, name: str) -> Dict[str, Any]:
        """Rename this node, applying the new name live.

        The CLI refuses to rename while the node is serving because the
        running node announces with its in-memory name. The console
        runs inside that serving node, so it can update the live name
        instead: the node and its Tan app take the new name, the stored
        metadata is rewritten, and the node re-announces so peers learn
        the new name at once. The identity itself never changes.
        """
        if not isinstance(name, str):
            raise ValueError("field 'name' is required")
        new_name = sanitize_name(name, fallback="")
        if not new_name:
            raise ValueError("new name must not be empty")
        with self._rename_lock:
            old_name = getattr(self.node, "name", None) or "anonymous"
            if new_name == old_name:
                return {
                    "ok": True,
                    "name": new_name,
                    "previous_name": old_name,
                    "changed": False,
                }
            # Persist first: a failed write leaves the live name untouched.
            write_node_metadata(self.node.config.data_dir, new_name)
            self.node.name = new_name
            app = getattr(self.node, "app", None)
            if app is not None and hasattr(app, "name"):
                app.name = new_name
            try:
                self.node.announce()
            except Exception:
                # The rename already landed; the periodic announce loop
                # re-announces with the new name anyway. Any announce
                # failure is best-effort here, not a failed rename.
                log.debug("re-announce after rename failed", exc_info=True)
        self.bus.publish({"type": "status", "action": "rename"})
        return {
            "ok": True,
            "name": new_name,
            "previous_name": old_name,
            "changed": True,
        }

    def backup(self) -> Dict[str, Any]:
        """Write a backup archive of the live data directory.

        The bridge runs inside the serving node, so the archive is
        built with the live backup path: the instance lock is skipped
        (this process already holds it), each state file is read
        through a stable descriptor, because the node's own writes are
        atomic, and the mailbox is read under its transaction, so a
        delivery cannot land between the seen-marker and inbox writes
        (deliveries hold the same transaction across both steps).
        Returns the archive's temp path, download filename, manifest
        file list and size; the caller streams the file and removes
        it.  Raises :class:`WebBridgeError` when this node has no data
        directory to back up.
        """
        config = getattr(self.node, "config", None)
        if config is None or getattr(config, "data_dir", None) is None:
            raise WebBridgeError("this node has no data directory to back up")
        with self._backup_lock:
            if self._closing.is_set():
                raise WebBridgeError("the web console is shutting down")
            if self._backups_building + len(self._backup_artifacts) >= (
                MAX_CONCURRENT_BACKUPS
            ):
                raise WebBridgeError(
                    "too many backups in progress; try again shortly"
                )
            self._backups_building += 1
        try:
            result = self._build_backup(config)
        finally:
            with self._backup_lock:
                self._backups_building -= 1
                self._backup_idle.notify_all()
        target = Path(result["path"])
        with self._backup_lock:
            if self._closing.is_set():
                _unlink_quietly(target)
                raise WebBridgeError("the web console is shutting down")
            self._backup_artifacts.add(target)
        return result

    def verify_latest_auto_backup(self) -> Dict[str, Any]:
        """Verify the newest automatic backup would restore, without restoring it.

        The same checks as ``tau backup-verify`` (#756) — manifest,
        member list, staged-bytes read, scheduled-files hash check, and
        identity load — run over the newest archive the auto-backup
        worker recorded (#750), against a private temp directory, so
        nothing live is touched.  Only names both recorded in
        ``auto-backups.json`` and present on disk count
        (:func:`tau.auto_backup.list_auto_backups`), so a manual archive
        is never verified by mistake; the registry and the directory are
        read fresh on every call, never cached.  An encrypted
        auto-backup is verified with the node's configured backup
        passphrase file — the same source the worker encrypts with —
        so no passphrase travels in the request or the response, and a
        plaintext archive ignores it.  A registered archive is always
        complete (``create_backup`` writes through a temp file and
        renames it onto the target), so a concurrent worker cannot hand
        this a half-written file.

        Returns the CLI payload shape: archive name, node, destination,
        file list, encrypted flag, valid True.  Raises
        :class:`WebBridgeError` when this node has no data directory or
        no automatic backup yet (the route maps it to 503); a failed
        check raises :class:`BackupError` naming it.
        """
        config = getattr(self.node, "config", None)
        if config is None or getattr(config, "data_dir", None) is None:
            raise WebBridgeError("this node has no data directory to back up")
        data_dir = Path(config.data_dir)
        # A scheduled worker may prune the selected archive between the
        # snapshot and the open (retention of one).  A vanished archive
        # is reselected from a fresh registry/directory read, bounded.
        for _attempt in range(3):
            registered = load_auto_backup_registry(data_dir)
            backups = list_auto_backups(
                backup_dir(data_dir), config.name, registered
            )
            if not backups:
                raise WebBridgeError("no automatic backup yet")
            newest = backups[-1]
            try:
                # Only an encrypted archive needs the passphrase; a
                # plaintext one must verify even if the file is missing.
                encrypted = is_encrypted_backup(newest)
                passphrase = None
                if encrypted:
                    passphrase_path = backup_passphrase_file(data_dir)
                    if passphrase_path is not None:
                        passphrase = read_passphrase_file(passphrase_path)
                manifest, files, destination = verify_backup(
                    newest, passphrase=passphrase
                )
            except (BackupError, OSError):
                if newest.exists():
                    raise
                continue
            return {
                "backup": newest.name,
                "node": manifest.get("node"),
                "destination": destination,
                "files": files,
                "encrypted": encrypted,
                "valid": True,
            }
        raise WebBridgeError(
            "the latest automatic backup was pruned during verification; retry"
        )

    def _build_backup(self, config: Any) -> Dict[str, Any]:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        filename = f"tau-backup-{_backup_name(config.name)}-{stamp}.tar.gz"
        fd, tmp_name = tempfile.mkstemp(prefix="tau-backup-", suffix=".tar.gz")
        os.close(fd)
        target = Path(tmp_name)
        try:
            # create_backup refuses an existing target without --force;
            # the mkstemp file only reserved the name.
            target.unlink()
            # Hold the mailbox transaction while the archive is read.
            # Delivery marks a message seen (mailbox) and then records
            # it in the inbox, and holds this same transaction across
            # both steps — so a snapshot between those two writes would
            # restore a seen marker with no inbox entry, and the
            # message would then be rejected as already seen and lost.
            # Holding it here makes the backup see either both writes
            # or neither.  The mail sweep lock alone would not cover
            # this: direct deliveries never take it.
            mailbox = getattr(self.node, "mailbox", None)
            if mailbox is not None:
                with mailbox.transaction():
                    _, manifest = create_backup(config, target, live=True)
            else:
                _, manifest = create_backup(config, target, live=True)
        except BaseException:
            _unlink_quietly(target)
            raise
        return {
            "path": str(target),
            "filename": filename,
            "files": manifest.get("files", []),
            "size": target.stat().st_size,
        }

    # -- snapshots ---------------------------------------------------------

    def peers(self, *, include_notes: bool = False) -> List[Dict[str, Any]]:
        now = time.time()
        try:
            # local_dict: verification is this node's own trust state, so
            # it is shown to the console owner but never sent to peers.
            # Notes are stricter still — a remote console must never see
            # them — so they are included only when the caller asked,
            # which the HTTP layer does only for loopback clients.
            # lookalike_of is the same kind of local-only trust state:
            # the display name of the verified peer or saved contact
            # this unverified peer may be impersonating, or None.  A
            # note-only contact counts only when notes are included, so a
            # remote listing cannot reveal which peers carry a note.
            items = []
            for peer in self.node.registry.all():
                item = peer.local_dict(now, include_note=include_notes)
                collided = self.node.registry.lookalike_for(
                    peer, include_notes=include_notes
                )
                item["lookalike_of"] = (
                    collided.display_name if collided is not None else None
                )
                item["profile"] = self._peer_profile(peer)
                items.append(item)
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read peer registry", exc_info=True)
            return []
        blocklist = getattr(self.node, "blocklist", None)
        for item in items:
            # is_blocked covers the fail-closed case too: with a
            # corrupt list every peer reads as blocked, matching the
            # DM gate, which drops every message then.
            item["blocked"] = bool(
                blocklist is not None
                and blocklist.is_blocked(item.get("destination"))
            )
        # Live reachability from the serving node's path table, so the
        # console peers table can tell a peer with a path now from one
        # merely heard once: the registry's stored hop count is the
        # announce-time value and goes stale as the mesh shifts.  A
        # failed snapshot leaves the rows without the live keys rather
        # than failing the whole peers poll.
        try:
            live = {
                row["destination"]: row for row in self.mesh()
            }
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read mesh snapshot", exc_info=True)
            live = {}
        for item in items:
            row = live.get(item.get("destination"))
            if row is not None:
                item["reachable"] = row["reachable"]
                item["live_hops"] = row["hops"]
        # Pinned conversations stay at the top; the registry order is
        # kept within each half, so the sort is stable.
        pinned = load_pinned_set(self._pinned_path(), "peer")
        for item in items:
            item["pinned"] = item.get("destination") in pinned
        items.sort(key=lambda item: not item["pinned"])
        return items

    def mesh(self) -> List[Dict[str, Any]]:
        """Live reachability snapshot for every known peer.

        Delegates to the serving node's path-table check; a node that
        is not up yet has no live paths, so the snapshot is empty
        rather than a stale registry read.  A node without the method
        (older doubles) reads as no live paths instead of failing.
        """
        node = getattr(self, "node", None)
        snapshot = getattr(node, "mesh_snapshot", None) if node else None
        if not callable(snapshot):
            return []
        return snapshot()

    def heard(self) -> List[Dict[str, Any]]:
        """Non-tau announces heard since this node started, newest first.

        A node-like without the accessor (e.g. in tests) simply has
        nothing heard, mirroring :meth:`peers` returning [] when the
        registry cannot be read.
        """
        foreign_announces = getattr(self.node, "foreign_announces", None)
        if foreign_announces is None:
            return []
        try:
            return list(foreign_announces())
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read heard announces", exc_info=True)
            return []

    def set_peer_alias(
        self, destination: str, alias: Optional[str]
    ) -> Dict[str, Any]:
        """Set a peer's local alias, or clear it when *alias* is blank.

        The alias rules stay in the registry — uniqueness, hex-like
        rejection, never sent to peers — this only routes the console's
        request through them.  A peer event goes out so every open
        console updates its peer list at once.
        """
        # Hold the node's peer-save lock across the edit and its save:
        # an announce can otherwise trigger _save_peers mid-request,
        # whose refresh_aliases() would copy the old disk alias back
        # over the new in-memory one before either save completes.
        # Mirrors peers_verify; a node-like without the lock (e.g. in
        # tests) simply edits.
        lock = getattr(self.node, "_save_lock", None) or nullcontext()
        # The alias the console last saw, before any edit lands: a
        # neighbour announcing it loses its warning when this edit
        # lands, so it must be refreshed even if the alias on disk
        # (and therefore the one read under the lock) differs by now.
        before = self.node.registry.get(destination)
        previous_alias = before.alias if before is not None else None
        with lock:
            # Pick up notes a one-shot command saved since the last
            # periodic refresh, so this save does not write back stale ones.
            self.node.registry.refresh_aliases()
            # Capture the alias being replaced only now, under the
            # lock: a concurrent edit may have changed it between the
            # read above and lock acquisition, and the refresh may
            # have just restored a different alias from disk — either
            # stale value would leave the neighbours announcing the
            # intervening alias with a stale lookalike badge.
            current = self.node.registry.get(destination)
            replaced_alias = current.alias if current is not None else None
            if alias is not None and alias.strip():
                peer = self.node.registry.set_alias(destination, alias)
            else:
                peer = self.node.registry.clear_alias(destination)
        self.record_peer(peer)
        self._refresh_lookalike_neighbours(
            peer, previous_alias, replaced_alias
        )
        # The annotated payload, not bare local_dict: the hook replaces
        # its peer record with this response, and a bare dict would drop
        # the blocked badge until the next snapshot.
        return self._local_peer_payload(peer)

    def set_peer_note(
        self, destination: str, note: Optional[str]
    ) -> Dict[str, Any]:
        """Set a peer's private note, or clear it when *note* is blank.

        The note rules stay in the registry — trimmed, capped at
        ``MAX_NOTE_LENGTH``, never sent to peers — this only routes the
        console's request through them.  Like :meth:`set_peer_alias` a
        peer event goes out so every open console updates its peer list
        at once; the event itself carries no note (remote consoles must
        never see one), and the returned payload does — it goes only to
        the loopback client that made this request.
        """
        # Same lock discipline as set_peer_alias: hold the node's
        # peer-save lock across the edit and its save, and pick up a
        # note or alias a one-shot command saved since the last
        # periodic refresh, so this save does not write back stale ones.
        lock = getattr(self.node, "_save_lock", None) or nullcontext()
        # The alias the console last saw, before any edit lands: the
        # refresh below may restore a different alias from disk, and
        # neighbours announcing the former value must still be
        # refreshed when the note edit lands — same gap as the alias
        # edit's pre-lock value.
        before = self.node.registry.get(destination)
        previous_alias = before.alias if before is not None else None
        with lock:
            self.node.registry.refresh_aliases()
            if note is not None and note.strip():
                peer = self.node.registry.set_note(destination, note)
            else:
                peer = self.node.registry.clear_note(destination)
        self.record_peer(peer)
        # A note makes this peer a saved contact — or stops it being
        # one — which anchors or releases the lookalike warning on
        # peers announcing its name, so refresh those rows too.
        self._refresh_lookalike_neighbours(peer, previous_alias)
        # The annotated payload, not bare local_dict: the hook replaces
        # its peer record with this response, and a bare dict would drop
        # the blocked badge until the next snapshot.
        return self._local_peer_payload(peer, include_note=True)

    def peers_safety_number(self, target: str) -> Dict[str, Any]:
        """Show a peer's pairwise safety number without recording anything.

        Showing the number must not mark the peer verified or clear a
        key-change warning: the owner still has to compare the number
        with the peer over another channel first, and only then confirm
        with :meth:`peers_verify`.
        """
        identity = getattr(self.node, "identity", None)
        if identity is None:
            raise WebBridgeError("no local identity; run `tau init` first")
        peer = self.node.registry.resolve(target)
        if peer is None:
            raise PeerError(f"no peer matches {target!r}")
        return {
            "peer": peer.hexhash,
            "name": peer.display_name,
            "safety_number": safety_number(
                identity.get_public_key(), peer.public_key
            ),
        }

    def peers_verify(self, target: str) -> Dict[str, Any]:
        """Mark a peer verified after comparing safety numbers out of band.

        Call only once the owner has compared the number shown by
        :meth:`peers_safety_number` with the peer over another channel
        and found it matches. Mirrors ``tau peers verify``: resolves
        *target* in the local registry, computes the pairwise safety
        number from this node's identity and the peer's public key,
        records the verification (clearing any key-change warning) and
        persists the registry. Verification itself stays a local
        judgement, never sent to peers.
        """
        identity = getattr(self.node, "identity", None)
        if identity is None:
            raise WebBridgeError("no local identity; run `tau init` first")
        peer = self.node.registry.resolve(target)
        if peer is None:
            raise PeerError(f"no peer matches {target!r}")
        number = safety_number(identity.get_public_key(), peer.public_key)
        previously_verified = peer.is_verified
        previous_fingerprint = peer.verified_fingerprint
        # Hold the node's peer-save lock across the mark and the write
        # when the node has one: a concurrent node save could otherwise
        # snapshot the unverified registry first and replace our file
        # after ours, silently dropping the verification.  A node-like
        # without the lock (e.g. in tests) simply marks and saves.
        lock = getattr(self.node, "_save_lock", None) or nullcontext()
        with lock:
            # Pick up notes a one-shot command saved since the last
            # periodic refresh, so this save does not write back stale
            # ones — the same reason set_peer_alias refreshes first.
            self.node.registry.refresh_aliases()
            self.node.registry.mark_verified(peer.destination_hash, number)
            self.node.registry.save()
        # Rows of unverified peers announcing this name lose or gain their
        # warning with this verification; the verified row itself is
        # updated by the console from the response.
        self._refresh_lookalike_neighbours(peer)
        return {
            "peer": peer.hexhash,
            "name": peer.display_name,
            "safety_number": number,
            "verified_at": peer.verified_at,
            "reverified": previously_verified,
            "fingerprint_changed": previously_verified
            and previous_fingerprint != number,
        }

    def add_peer(self, destination_hash: str, *, timeout: float = 10.0) -> Dict[str, Any]:
        """Resolve a shared contact's hash into the registry.

        A contact card names a peer by destination hash, which is
        not enough to message them until their announce is heard:
        this resolves the hash the way a send does (waiting up to
        *timeout* for the announce) and returns the peer the
        registry now holds — name, hash, and whether they were
        already known.  The card's name is the sender's claim; the
        name returned here is the peer's own announced name, which
        is the source of truth.  A peer that is not announcing
        raises, so the console can say so instead of adding a
        contact it cannot reach.
        """
        if not isinstance(destination_hash, str) or not destination_hash.strip():
            raise ValueError("field 'destination_hash' is required")
        target = destination_hash.strip().lower()
        if len(target) != 32:
            raise ValueError("destination_hash must be a 32 character hex hash")
        try:
            bytes.fromhex(target)
        except ValueError as exc:
            raise ValueError(
                "destination_hash must be a 32 character hex hash"
            ) from exc
        known = self.node.registry.get(target) is not None
        peer = self.node.resolve_peer(target, timeout=timeout)
        # Persist on every successful add, not only when the peer was
        # unknown at the start of the request: a failed save leaves
        # the discovered peer in memory, and a retry would otherwise
        # treat it as known and report success without ever saving
        # it.  The save runs under the node's save lock, like the
        # periodic save, so a concurrent Add peer or periodic save
        # cannot write a stale snapshot over this one.
        lock = getattr(self.node, "_save_lock", None) or nullcontext()
        with lock:
            # Pick up aliases and notes a one-shot command saved since
            # the last refresh, so this save does not write back stale
            # ones — the same reason the verify path refreshes first.
            # (Without it, adding an already-known contact silently
            # erased a `tau peers alias`/`note` change made on disk.)
            self.node.registry.refresh_aliases()
            try:
                saved = self.node.registry.save()
            except OSError as exc:
                raise WebBridgeError(
                    "could not save the peer registry; the contact "
                    "was not added"
                ) from exc
            if not saved:
                raise WebBridgeError(
                    "could not save the peer registry; the contact "
                    "was not added"
                )
        return {
            "peer": peer.hexhash,
            "name": peer.display_name,
            "known": known,
            "verified": peer.is_verified,
        }

    def _resolve_block_target(self, target: str) -> str:
        """Resolve a block/unblock target the way the CLI does.

        Registry name, destination hash or hash prefix first, then a
        bare destination hash; anything else is an unknown peer.
        """
        try:
            peer = self.node.registry.resolve(target)
        except PeerError as exc:
            raise ValueError(str(exc)) from exc
        if peer is not None:
            return peer.hexhash
        try:
            return clean_destination(target)
        except AllowListError:
            raise ValueError(f"unknown peer or destination: {target!r}") from None

    def _describe_blocked(self, destination: str) -> Dict[str, Any]:
        peer = self.node.registry.get(destination)
        return {
            "destination": destination,
            "name": peer.display_name if peer is not None else "",
        }

    def _edit_blocklist(self, target: str, *, block: bool) -> Dict[str, Any]:
        """Block or unblock a peer and persist the change.

        The running node's cached list is refreshed so the DM gate and
        the Tan display rules enforce the change at once, and a ``peer``
        event carries the new blocked flag to every console client.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        destination = self._resolve_block_target(target.strip())
        config = getattr(self.node, "config", None)
        path = getattr(config, "blocklist_path", None)
        setter = getattr(self.node, "set_blocklist", None)
        # Hold the lock across load, modify, save, cache update and publish
        # so a concurrent edit cannot derive its change from the same stale list.
        with self._blocklist_lock, blocklist_edit_lock(path):
            try:
                # Always re-read the file: the cached list may predate CLI
                # edits or a corruption that appeared since it was loaded.
                current = load_blocklist(path)
            except BlockListError as exc:
                if callable(setter):
                    # Fail closed in the running node until the owner
                    # repairs or removes the file.
                    setter(BlockList(block_all=True))
                raise WebBridgeError(
                    "block-list on disk is unusable; fix or remove it "
                    f"before editing ({exc})"
                ) from exc
            updated = (
                current.with_added(destination)
                if block
                else current.with_removed(destination)
            )
            changed = updated.blocked != current.blocked
            if changed:
                if path is None:
                    raise WebBridgeError("this node has no block-list path")
                save_blocklist(path, updated)
            if callable(setter):
                # Refresh the cache from the freshly loaded list, even on a
                # no-op, so a repaired file clears a previous fail-closed state.
                setter(updated)
            if changed:
                peer = self.node.registry.get(destination)
                if peer is not None:
                    # The cached list is refreshed, so the published event
                    # carries the new blocked flag at once.
                    self.record_peer(peer)
        return {
            "peer": self._describe_blocked(destination),
            "blocked": destination in updated.blocked,
            "changed": changed,
        }

    def block_peer(self, target: str) -> Dict[str, Any]:
        """Block a peer: drop their DMs and hide their Tan posts."""
        return self._edit_blocklist(target, block=True)

    def unblock_peer(self, target: str) -> Dict[str, Any]:
        """Unblock a peer."""
        return self._edit_blocklist(target, block=False)

    def _archived_path(self) -> Optional[Path]:
        """This node's archive-list path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "archived_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / ARCHIVED_FILE_NAME

    def _archived_set(self) -> FrozenSet[str]:
        """Archived destination hashes, failing open like the CLI filter."""
        return load_archived_set(self._archived_path())

    def _edit_archive(self, target: str, *, archive: bool) -> Dict[str, Any]:
        """Archive or unarchive one peer's conversation and persist it.

        Mirrors ``tau archive`` / ``tau unarchive``: the target resolves
        through the registry (name, hash or prefix), the list is reloaded
        inside the lock so two archive writes racing cannot discard each
        other's peer, and a corrupt list is a 503 — the owner repairs or
        removes the file before editing, the same as the block-list.
        Unlike the block-list there is no cached copy on the node to
        refresh: every read reloads the file, so the change is visible
        to the next :meth:`messages` call at once.
        """
        if not isinstance(target, str) or not target.strip():
            raise ValueError("target peer is required")
        destination = self._resolve_block_target(target.strip())
        path = self._archived_path()
        if path is None:
            raise WebBridgeError("this node has no archive-list path")
        with self._archive_lock, archive_lock(path):
            try:
                current = load_archive(path)
            except ArchiveError as exc:
                raise WebBridgeError(
                    "archive-list on disk is unusable; fix or remove it "
                    f"before editing ({exc})"
                ) from exc
            updated = (
                current.with_added(destination)
                if archive
                else current.with_removed(destination)
            )
            changed = updated.archived != current.archived
            if changed:
                save_archive(path, updated)
        peer = self.node.registry.get(destination)
        return {
            "destination": destination,
            "name": peer.display_name if peer is not None else "",
            "archived": destination in updated.archived,
            "changed": changed,
        }

    def archive_conversation(self, target: str) -> Dict[str, Any]:
        """Archive a peer's DM conversation, mirroring ``tau archive``."""
        return self._edit_archive(target, archive=True)

    def unarchive_conversation(self, target: str) -> Dict[str, Any]:
        """Restore an archived conversation, mirroring ``tau unarchive``."""
        return self._edit_archive(target, archive=False)

    def _disappearing_path(self) -> Optional[Path]:
        """This node's disappearing-defaults path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "disappearing_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / DISAPPEARING_FILE_NAME

    def disappearing_defaults(self) -> Dict[str, Any]:
        """All per-conversation disappearing defaults, for the console load.

        Mirrors the stored file: peer destination hashes, group ids
        and channel names, each mapped to its default lifetime in
        seconds.  A corrupt file is a 503 — the owner repairs or
        removes it before the console shows defaults, the same as
        the archive list.
        """
        path = self._disappearing_path()
        if path is None:
            return {"peers": {}, "groups": {}, "channels": {}}
        try:
            defaults = load_disappearing_defaults(path)
        except DisappearingError as exc:
            raise WebBridgeError(
                "disappearing defaults on disk are unusable; fix or remove them "
                f"before editing ({exc})"
            ) from exc
        return {
            "peers": dict(defaults.peers),
            "groups": dict(defaults.groups),
            "channels": dict(defaults.channels),
        }

    def set_disappearing_default(
        self,
        *,
        peer: Optional[str] = None,
        group: Optional[str] = None,
        channel: Optional[str] = None,
        seconds: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Set or clear one conversation's disappearing default.

        Exactly one of *peer* (registry name, hash or prefix), *group*
        (id, prefix or name) or *channel* (name) names the conversation;
        *seconds* is the default lifetime, or ``None`` to clear it.
        Mirrors ``tau disappearing``: the list is reloaded inside the lock so
        two writes racing cannot discard each other's conversation, a
        bad duration is a :class:`ValueError`, and a corrupt file is a
        503.  The node picks the default up on the next send — every
        read reloads the file, so there is no cached copy to refresh.
        """
        provided = [value for value in (peer, group, channel) if value is not None]
        if len(provided) != 1:
            raise ValueError(
                "exactly one of 'peer', 'group' or 'channel' is required"
            )
        if group is not None:
            if not isinstance(group, str) or not group.strip():
                raise ValueError("field 'group' is required")
            record = self.node.groups.find(group.strip())
            key = record["id"]
            is_group = True
            is_channel = False
        elif channel is not None:
            if not isinstance(channel, str) or not channel.strip():
                raise ValueError("field 'channel' is required")
            from .channels import clean_channel_name

            key = clean_channel_name(channel.strip())
            is_group = False
            is_channel = True
        else:
            if not isinstance(peer, str) or not peer.strip():
                raise ValueError("field 'peer' is required")
            key = self._resolve_block_target(peer.strip())
            is_group = False
            is_channel = False
        path = self._disappearing_path()
        if path is None:
            raise WebBridgeError("this node has no disappearing-defaults path")
        with self._disappearing_lock, disappearing_lock(path):
            try:
                current = load_disappearing_defaults(path)
            except DisappearingError as exc:
                raise WebBridgeError(
                    "disappearing defaults on disk are unusable; fix or remove them "
                    f"before editing ({exc})"
                ) from exc
            try:
                if is_group:
                    previous = current.group_default(key)
                    updated = (
                        current.without_group(key)
                        if seconds is None
                        else current.with_group(key, seconds)
                    )
                elif is_channel:
                    previous = current.channel_default(key)
                    updated = (
                        current.without_channel(key)
                        if seconds is None
                        else current.with_channel(key, seconds)
                    )
                else:
                    previous = current.peer_default(key)
                    updated = (
                        current.without_peer(key)
                        if seconds is None
                        else current.with_peer(key, seconds)
                    )
            except DisappearingError as exc:
                raise ValueError(str(exc)) from exc
            changed = (previous != seconds) if seconds is not None else (
                previous is not None
            )
            if changed:
                save_disappearing_defaults(path, updated)
        return {
            "target": key,
            "group": is_group,
            "channel": is_channel,
            "disappearing_seconds": seconds,
            "changed": changed,
        }

    def _drafts_path(self) -> Optional[Path]:
        """This node's message-drafts path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "drafts_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / DRAFTS_FILE_NAME

    def list_drafts(self) -> Dict[str, Any]:
        """Saved message drafts, oldest first, with a best-effort name.

        The console resolves a draft's conversation from its own lists,
        but a draft for a peer with no messages yet is in none of them,
        so the name is resolved here too: the peer's registry name, the
        group name, the channel name itself (a channel draft is keyed
        by its name), or ``None`` when neither is known.  A dataless node
        has no drafts file and answers empty instead of failing the
        console poll.
        """
        path = self._drafts_path()
        if path is None:
            return {"drafts": [], "count": 0}
        store = DraftStore(path)
        names: Dict[str, str] = {}
        for peer in self.peers():
            destination = peer.get("destination")
            if isinstance(destination, str):
                names[destination] = str(peer.get("name") or destination)
        for record in self._group_records():
            group_id = record.get("id")
            if isinstance(group_id, str):
                names[group_id] = str(record.get("name") or group_id)
        drafts = []
        for draft in store.list_drafts():
            entry = dict(draft)
            if draft.get("kind") == "channel":
                # A channel draft is keyed by the channel name, so the
                # name is the target itself — no registry lookup applies.
                entry["name"] = draft["target"]
            else:
                entry["name"] = names.get(draft["target"])
            drafts.append(entry)
        return {"drafts": drafts, "count": len(drafts)}

    def save_draft(self, *, kind: Any, target: Any, text: Any) -> Dict[str, Any]:
        """Save (or overwrite) the draft for one conversation.

        *kind* is ``"peer"``, ``"group"`` or ``"channel"`` and *target*
        is the peer destination hash, group id, or channel name — the
        console passes the conversation key straight through, so no
        name resolution runs here.  A bad kind, target or text is a
        :class:`ValueError`; a failed write and a dataless node are
        :class:`WebBridgeError`.
        """
        path = self._drafts_path()
        if path is None:
            raise WebBridgeError("this node has no drafts path")
        if not isinstance(kind, str) or not isinstance(target, str):
            raise ValueError("fields 'kind' and 'target' are required")
        if kind not in DRAFT_KINDS:
            raise ValueError(f"unknown draft target kind: {kind!r}")
        if not isinstance(text, str):
            raise ValueError("field 'text' is required")
        store = DraftStore(path)
        try:
            return store.save(kind, target, text)
        except OSError as exc:
            raise WebBridgeError(f"could not save the draft ({exc})") from exc

    def delete_draft(self, *, kind: Any, target: Any) -> Dict[str, Any]:
        """Discard the draft for one conversation; ``deleted`` says if one was there."""
        path = self._drafts_path()
        if path is None:
            raise WebBridgeError("this node has no drafts path")
        if not isinstance(kind, str) or not isinstance(target, str):
            raise ValueError("fields 'kind' and 'target' are required")
        if kind not in DRAFT_KINDS:
            raise ValueError(f"unknown draft target kind: {kind!r}")
        store = DraftStore(path)
        return {"deleted": store.delete(kind, target)}

    def _reminders_path(self) -> Optional[Path]:
        """This node's message-reminders path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "reminders_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / REMINDERS_FILE_NAME

    def _group_names(self) -> Dict[str, str]:
        """Known group names by group id, read once per call site."""
        names: Dict[str, str] = {}
        for record in self._group_records():
            group_id = record.get("id")
            if isinstance(group_id, str):
                names[group_id] = str(record.get("name") or group_id)
        return names

    def _describe_reminder(
        self,
        reminder: Dict[str, Any],
        *,
        group_names: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """A reminder plus its conversation's display name, for the console.

        Mirrors the CLI's ``_describe_reminder``: the peer's display name
        (the user's alias first), the group name, or a short hash when
        neither is known.  A caller describing many reminders passes a
        precomputed *group_names* map.
        """
        target = reminder["target"]
        if reminder["kind"] == "group":
            if group_names is None:
                group_names = self._group_names()
            name = group_names.get(target)
        elif reminder["kind"] == "channel":
            name = f"#{target}"
        else:
            peer = self.node.registry.get(target)
            name = peer.display_name if peer is not None else None
        return {
            "id": reminder["id"],
            "message_id": reminder["message_id"],
            "kind": reminder["kind"],
            "target": reminder["target"],
            "target_name": name or short_hash(target),
            "text": reminder["text"],
            "sender": reminder["sender"],
            "due_at": reminder["due_at"],
            "created_at": reminder["created_at"],
        }

    def _reminder_sender_blocked(
        self, reminder: Dict[str, Any], blocked: Any
    ) -> bool:
        """Whether a reminder's sender is blocked now (fail closed).

        Mirrors the CLI: a DM reminder's target is the sender, while a
        group reminder names the group, so the sender is read from the
        stored message — and when that message is gone its sender is
        unknown, so the reminder stays hidden.  A channel reminder
        names the channel, so the sender is the stored channel
        message's author; without a channel store the sender is
        unknown too.
        """
        if reminder["kind"] == "group":
            inbox = getattr(self.node, "inbox", None)
            if inbox is None:
                return True
            entry = inbox.find(
                str(reminder["message_id"]), group=str(reminder["target"])
            )
            if entry is None:
                return True
            return entry.get("destination") in blocked
        if reminder["kind"] == "channel":
            try:
                app = self._local_channel_app()
            except WebBridgeError:
                return True
            entry = app.get_visible_message(str(reminder["message_id"]))
            if entry is None or entry.get("channel") != reminder["target"]:
                return True
            return entry.get("author") in blocked
        return reminder["target"] in blocked

    def list_reminders(self) -> Dict[str, Any]:
        """Pending message reminders, soonest first, with display names.

        A reminder whose sender is blocked now stays hidden, like the
        message itself; an unreadable block-list hides everything.  A
        dataless node has no reminders file and answers empty instead
        of failing the console poll.
        """
        path = self._reminders_path()
        if path is None:
            return {"reminders": [], "count": 0}
        config = getattr(self.node, "config", None)
        blocklist_path = getattr(config, "blocklist_path", None)
        blocked = (
            load_blocked_set(blocklist_path)
            if blocklist_path is not None
            else frozenset()
        )
        try:
            store = ReminderStore(path)
            pending = store.list_reminders()
        except OSError as exc:
            raise WebBridgeError(f"could not read the reminders ({exc})") from exc
        inbox = getattr(self.node, "inbox", None)
        now = time.time()
        group_names = self._group_names()
        reminders = [
            self._describe_reminder(reminder, group_names=group_names)
            for reminder in pending
            if blocked is not None
            and not self._reminder_sender_blocked(reminder, blocked)
            and self._reminder_source_live(reminder, inbox, now)
        ]
        return {"reminders": reminders, "count": len(reminders)}

    def _reminder_source_live(
        self, reminder: Dict[str, Any], inbox: Any, now: float
    ) -> bool:
        """Whether the message a reminder came from is still stored.

        A disappearing message that expired or was removed takes its
        reminder with it, so its text is not shown.  The lookup holds
        the inbox's cross-process transaction, so a message deleted by
        another process is seen as gone instead of lingering in the
        serving node's cached copy.  A channel reminder is looked up
        in the channel store instead, as history shows it, so an
        expired or retracted channel message hides its reminder the
        same way.  With no inbox the source cannot be confirmed, so
        the reminder stays hidden.
        """
        if inbox is None:
            return False
        message_id = str(reminder["message_id"])
        target = str(reminder["target"])
        if reminder["kind"] == "channel":
            try:
                app = self._local_channel_app()
            except WebBridgeError:
                return False
            entry = app.get_visible_message(message_id)
            if entry is None or entry.get("channel") != target:
                return False
        else:
            with _inbox_transaction(inbox):
                if reminder["kind"] == "group":
                    entry = inbox.find(message_id, group=target)
                else:
                    entry = inbox.find(message_id, peer=target)
            if entry is None:
                return False
        expires_at = entry.get("expires_at")
        if expires_at is None:
            return True
        return (
            isinstance(expires_at, (int, float))
            and not isinstance(expires_at, bool)
            and float(expires_at) > now
        )

    def add_reminder(
        self, message: Any, *, in_seconds: Any = None, at: Any = None
    ) -> Dict[str, Any]:
        """Snooze one stored DM or group message from the console.

        Mirrors ``tau remind add``: the console message id resolves to
        its inbox record, and the same refusals apply — a file message
        has no text to be reminded about, a private note never leaves
        the node, a message you sent has no received copy to re-ping,
        and a message from a blocked peer is hidden locally.  Exactly
        one of ``in_seconds`` (a delay in seconds, at most 30 days) or
        ``at`` (an ISO 8601 time, like the CLI's ``--at``) sets the due
        time.  A bad message, due time, or reminder is a
        :class:`ValueError`; a failed write and a dataless node are
        :class:`WebBridgeError`.
        """
        path = self._reminders_path()
        if path is None:
            raise WebBridgeError("this node has no reminders path")
        if (
            not isinstance(message, int)
            or isinstance(message, bool)
            or message < 1
        ):
            raise ValueError("message id is required")
        with self._lock:
            entry = next(
                (
                    item
                    for item in self._messages
                    if item.get("id") == message
                ),
                None,
            )
            if entry is None:
                raise ValueError(f"unknown message: {message!r}")
            if entry.get("direction") != "in":
                raise ValueError(
                    "cannot remind on a message you sent: remind on a received message"
                )
            if entry.get("file"):
                raise ValueError("cannot remind on a file message: it has no text")
            wire_id = entry.get("wire_id")
        if not isinstance(wire_id, str) or not wire_id:
            raise ValueError(
                f"message {message!r} has no stored copy to remind on"
            )
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise WebBridgeError("this node has no message inbox")
        try:
            record = inbox.resolve(wire_id)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        if not record.get("text"):
            raise ValueError("cannot remind on a file message: it has no text")
        if record.get("kind") == "note":
            raise ValueError(
                "cannot remind on a private note: remind on a DM or group message"
            )
        if record.get("direction") == "out":
            raise ValueError(
                "cannot remind on a message you sent: remind on a received message"
            )
        config = getattr(self.node, "config", None)
        blocklist_path = getattr(config, "blocklist_path", None)
        blocked = (
            load_blocked_set(blocklist_path)
            if blocklist_path is not None
            else frozenset()
        )
        if blocked is None:
            raise ValueError("cannot remind: the block-list could not be read")
        if record.get("destination") in blocked:
            raise ValueError("cannot remind on a message from a blocked peer")
        if record.get("kind") == "group":
            kind, target = "group", str(record.get("group") or "")
        else:
            kind, target = "peer", str(record.get("destination") or "")
        sender_hash = record.get("destination")
        stored_name = record.get("from")
        if not stored_name or stored_name == "unknown":
            sender_label = (
                short_hash(sender_hash)
                if isinstance(sender_hash, str) and sender_hash
                else "unknown"
            )
        else:
            sender_label = str(stored_name)
        peer = (
            self.node.registry.get(sender_hash)
            if isinstance(sender_hash, str) and sender_hash
            else None
        )
        if peer is not None:
            sender_label = peer.display_name
        if (in_seconds is None) == (at is None):
            raise ValueError("give exactly one of 'in_seconds' or 'at'")
        if in_seconds is not None:
            if (
                isinstance(in_seconds, bool)
                or not isinstance(in_seconds, (int, float))
                or not math.isfinite(in_seconds)
            ):
                raise ValueError("'in_seconds' must be a number of seconds")
            now = time.time()
            due = now + float(in_seconds)
            if due <= now or due - now > MAX_REMINDER_DELAY:
                raise ValueError("reminder must be in the future and within 30d")
        else:
            if not isinstance(at, str):
                raise ValueError("'at' must be an ISO 8601 time")
            try:
                due = parse_remind_at(at)
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
        store = ReminderStore(path)
        try:
            reminder = store.add(
                message_id=str(record.get("id") or ""),
                kind=kind,
                target=target,
                text=str(record.get("text") or ""),
                sender=sender_label,
                due_at=due,
            )
        except ReminderError as exc:
            raise ValueError(str(exc)) from exc
        except OSError as exc:
            raise WebBridgeError(f"could not save the reminder ({exc})") from exc
        return self._describe_reminder(reminder)

    def cancel_reminder(self, ref: Any) -> Dict[str, Any]:
        """Drop a pending reminder by full id or unique prefix.

        Returns the cancelled reminder with its conversation name.  An
        unknown id or ambiguous prefix is a :class:`ValueError`; a
        failed write and a dataless node are :class:`WebBridgeError`.
        """
        path = self._reminders_path()
        if path is None:
            raise WebBridgeError("this node has no reminders path")
        if not isinstance(ref, str) or not ref.strip():
            raise ValueError("reminder id is required")
        store = ReminderStore(path)
        try:
            removed = store.cancel(ref)
        except ReminderError as exc:
            raise ValueError(str(exc)) from exc
        except OSError as exc:
            raise WebBridgeError(f"could not cancel the reminder ({exc})") from exc
        return self._describe_reminder(removed)

    def _muted_path(self) -> Optional[Path]:
        """This node's muted-conversations path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "muted_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / MUTED_FILE_NAME

    def _pinned_path(self) -> Optional[Path]:
        """This node's pinned-conversation path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "pinned_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / PINNED_FILE_NAME

    def _quiet_hours_path(self) -> Optional[Path]:
        """This node's quiet-hours path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "quiet_hours_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / QUIET_HOURS_FILE_NAME

    def _profile_path(self) -> Optional[Path]:
        """This node's local-profile path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "profile_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / PROFILE_FILE_NAME

    def own_profile(self) -> Dict[str, Any]:
        """This node's published public profile, for the console load.

        The display view of the signed document (name, bio, avatar,
        links, version) plus ``published``.  Nothing published yet
        reads as the node-name default with ``published`` False and
        version 0, so the console can seed its form from one shape —
        the same default ``tau profile set`` starts from.
        """
        path = self._profile_path()
        doc = load_local_profile(path) if path is not None else None
        if doc is not None:
            return {**public_profile(doc), "published": True}
        config = getattr(self.node, "config", None)
        return {
            "author": None,
            "name": getattr(config, "name", None) or "",
            "bio": "",
            "avatar": None,
            "links": [],
            "version": 0,
            "created_at": None,
            "published": False,
        }

    def set_own_profile(
        self,
        *,
        name: Optional[Any] = None,
        bio: Optional[Any] = None,
        avatar: Optional[Any] = None,
        links: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Publish a new version of this node's public profile and return it.

        Any of *name*, *bio*, *avatar* and *links* may be omitted, in
        which case the stored value is kept — a small change does not
        wipe the rest of the card, like ``tau profile set``.  At least
        one field is required.  An empty bio clears it, an empty links
        list clears the links, and an empty avatar clears it; a blank
        name keeps the stored name (a profile always carries one).
        The avatar is a 32/64-character hex hash, as the CLI's
        ``--avatar FILE|HASH`` accepts for a hash.  A no-op save — every
        given field already equal to the stored value — publishes
        nothing and leaves the version untouched.  Otherwise the new
        version is written to the data directory and the serving node
        reloads it at once, so it rides the next announce without a
        restart.  A bad field is a :class:`ValueError`.
        """
        if name is None and bio is None and avatar is None and links is None:
            raise ValueError(
                "at least one of 'name', 'bio', 'avatar' or 'links' "
                "is required"
            )
        path = self._profile_path()
        if path is None:
            raise WebBridgeError("this node has no profile path")
        config = getattr(self.node, "config", None)
        identity_path = getattr(config, "identity_path", None)
        if identity_path is None:
            raise WebBridgeError("this node has no identity path")
        from .identity import load_identity

        identity = load_identity(identity_path)
        if identity is None:
            raise WebBridgeError(
                "no identity; run `tau init` first"
            )
        with self._profile_lock:
            current = load_local_profile(path)
            if name is not None and not isinstance(name, str):
                raise ValueError("'name' must be a string")
            if name is None or not name.strip():
                new_name = (
                    current["name"]
                    if current is not None
                    else (getattr(config, "name", None) or "")
                )
            else:
                new_name = name
            if current is not None:
                new_bio = current["bio"] if bio is None else bio
                new_avatar = current["avatar"] if avatar is None else avatar
                new_links = current["links"] if links is None else links
            else:
                new_bio = "" if bio is None else bio
                new_avatar = None if avatar is None else avatar
                new_links = [] if links is None else links
            if isinstance(new_avatar, str) and not new_avatar.strip():
                new_avatar = None
            try:
                new_bio = clean_bio(new_bio)
                new_links = clean_links(new_links)
                new_avatar = (
                    resolve_avatar(new_avatar)
                    if new_avatar is not None
                    else None
                )
            except ProfileError as exc:
                raise ValueError(str(exc)) from exc
            if (
                current is not None
                and new_name == current["name"]
                and new_bio == current["bio"]
                and new_avatar == current["avatar"]
                and new_links == current["links"]
            ):
                return {**public_profile(current), "published": True, "changed": False}
            version = current["version"] + 1 if current is not None else 1
            doc = build_profile(
                identity,
                name=new_name,
                bio=new_bio,
                avatar=new_avatar,
                links=new_links,
                version=version,
            )
            save_local_profile(path, doc)
            refresh = getattr(self.node, "refresh_local_profile", None)
            if refresh is not None:
                refresh()
        return {**public_profile(doc), "published": True, "changed": True}

    def _away_path(self) -> Optional[Path]:
        """This node's away-message path, or ``None`` for a dataless node."""
        config = getattr(self.node, "config", None)
        path = getattr(config, "away_path", None)
        if path is not None:
            return Path(path)
        data_dir = self._data_dir()
        if data_dir is None:
            return None
        return data_dir / AWAY_FILE_NAME

    def away_message(self) -> Dict[str, Any]:
        """This node's away auto-reply, for the console load.

        The stored state (``enabled``, ``message`` and ``since``),
        plus how many peers have already received a reply in this
        away period.  A missing file means off, with the default
        message kept.  A corrupt file is a 503 — the owner repairs
        or removes it before the console shows the reply, the same
        as the quiet-hours window.
        """
        path = self._away_path()
        if path is None:
            state = AwayState()
        else:
            try:
                state = load_away(path)
            except AwayError as exc:
                raise WebBridgeError(
                    "away message on disk is unusable; fix or remove it "
                    f"before editing ({exc})"
                ) from exc
        return {
            **state.to_dict(),
            "replied_count": len(state.replied_to),
        }

    def set_away_message(
        self,
        *,
        enabled: Optional[Any] = None,
        message: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Set the away auto-reply (or turn it off) and return it.

        Either of *enabled* and *message* may be omitted, in which
        case the stored value is kept — turning the reply off keeps
        the message, so turning it back on restores the same text,
        like ``tau away off``.  At least one field is required.
        Turning it on, or changing the message while it is on, starts
        a fresh away period (the per-peer replied list resets and
        ``since`` restarts), like ``tau away on``; a no-op save — on
        already, same message — leaves the current period untouched.
        Mirrors the CLI setters: the state is reloaded inside the
        lock so a corrupt file fails loudly instead of being silently
        overwritten, a bad message is a :class:`ValueError`, and a
        corrupt file is a 503.
        """
        if enabled is None and message is None:
            raise ValueError(
                "at least one of 'enabled' or 'message' is required"
            )
        if enabled is not None and not isinstance(enabled, bool):
            raise ValueError("'enabled' must be a boolean")
        path = self._away_path()
        if path is None:
            raise WebBridgeError("this node has no away-message path")
        with self._away_lock, away_lock(path):
            try:
                current = load_away(path)
            except AwayError as exc:
                raise WebBridgeError(
                    "away message on disk is unusable; fix or remove it "
                    f"before editing ({exc})"
                ) from exc
            new_enabled = current.enabled if enabled is None else enabled
            if message is None:
                new_message = current.message
            else:
                try:
                    new_message = AwayState.on(message).message
                except AwayError as exc:
                    raise ValueError(str(exc)) from exc
            if new_enabled:
                if current.enabled and new_message == current.message:
                    updated = current
                else:
                    updated = AwayState.on(new_message)
            else:
                updated = AwayState(enabled=False, message=new_message)
            changed = updated != current
            if changed:
                save_away(path, updated)
        return {
            **updated.to_dict(),
            "replied_count": len(updated.replied_to),
            "changed": changed,
        }

    def quiet_hours(self) -> Dict[str, Any]:
        """This node's quiet-hours window, for the console load.

        The stored window (``enabled``, ``start`` and ``end`` as HH:MM),
        plus whether it is quiet right now and how many minutes remain.
        A missing file means off, with the default 22:00–07:00 window
        kept as the start/end.  A corrupt file is a 503 — the owner
        repairs or removes it before the console shows the window, the
        same as the disappearing defaults.
        """
        path = self._quiet_hours_path()
        if path is None:
            window = QuietHours()
        else:
            try:
                window = load_quiet_hours(path)
            except QuietHoursError as exc:
                raise WebBridgeError(
                    "quiet hours on disk are unusable; fix or remove them "
                    f"before editing ({exc})"
                ) from exc
        return {
            **window.to_dict(),
            "active": window.is_quiet(),
            "minutes_until_end": window.minutes_until_end(),
        }

    def set_quiet_hours(
        self,
        *,
        enabled: Optional[Any] = None,
        start: Optional[Any] = None,
        end: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Set the quiet-hours window (or turn it off) and return it.

        Any of *enabled*, *start* and *end* may be omitted, in which
        case the stored value is kept — turning the window off keeps
        the start/end, so turning it back on restores the same window,
        like ``tau quiet-hours off``.  At least one field is required.
        Mirrors the CLI setters: the window is reloaded inside the
        lock so a corrupt file fails loudly instead of being silently
        overwritten, a bad time is a :class:`ValueError`, and a corrupt
        file is a 503.
        """
        if enabled is None and start is None and end is None:
            raise ValueError(
                "at least one of 'enabled', 'start' or 'end' is required"
            )
        path = self._quiet_hours_path()
        if path is None:
            raise WebBridgeError("this node has no quiet-hours path")
        with self._quiet_hours_lock, quiet_hours_lock(path):
            try:
                current = load_quiet_hours(path)
            except QuietHoursError as exc:
                raise WebBridgeError(
                    "quiet hours on disk are unusable; fix or remove them "
                    f"before editing ({exc})"
                ) from exc
            stored = current.to_dict()
            try:
                updated = QuietHours.from_dict(
                    {
                        "enabled": stored["enabled"]
                        if enabled is None
                        else enabled,
                        "start": stored["start"] if start is None else start,
                        "end": stored["end"] if end is None else end,
                    }
                )
            except QuietHoursError as exc:
                raise ValueError(str(exc)) from exc
            changed = updated != current
            if changed:
                save_quiet_hours(path, updated)
        return {
            **updated.to_dict(),
            "active": updated.is_quiet(),
            "minutes_until_end": updated.minutes_until_end(),
            "changed": changed,
        }

    def _muted_sets(self) -> "tuple[FrozenSet[str], FrozenSet[str]]":
        """Muted (peers, groups), failing open on a corrupt file.

        Count paths use this: a corrupt mutes file must never break
        an unread read — the conversations count as unmuted, and the
        warning is what surfaces the corruption.
        """
        path = self._muted_path()
        return (
            muted_peers_for(path),
            expand_muted_groups(muted_groups_for(path), self._group_records()),
        )

    def _muted_channels(self) -> FrozenSet[str]:
        """Muted channels, failing open on a corrupt file."""
        return muted_channels_for(self._muted_path())

    def _group_records(self) -> List[Dict[str, Any]]:
        """Known group records, so mutes follow a group across renames."""
        groups = getattr(self.node, "groups", None)
        if groups is None:
            return []
        try:
            return groups.list_groups()
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read group store", exc_info=True)
            return []

    def _restored_entry(
        self,
        counts: Dict[str, Any],
        *,
        peer: Optional[str] = None,
        group: Optional[str] = None,
        channel: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """The restored-mail entry for one conversation, or ``None``.

        *counts* are the fresh unread counts; the entry names the
        conversation by the bare peer hash, group id or channel name
        the console holds its badges under, with the restored unread
        count.  A conversation with no unread mail gets no entry, so a
        change that restores nothing sends an ordinary unread event.
        """
        if sum(target is not None for target in (peer, group, channel)) != 1:
            raise ValueError("exactly one of 'peer', 'group' or 'channel' is required")
        if channel is not None:
            bucket = counts.get("per_channel")
            key = channel
        else:
            bucket = counts.get("per_group") if group is not None else counts.get("per_peer")
            key = group if group is not None else peer
        unread_after = int((bucket or {}).get(key, 0))
        if unread_after <= 0:
            return None
        return {"target": key, "unread": unread_after}

    def _publish_unread(
        self,
        counts: Dict[str, Any],
        *,
        restored: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        """Publish fresh unread counts to every open console.

        *restored* names conversations whose unread mail this change
        restored — mail that arrived while muted or ignored, not new
        arrivals.  A console that has one of those conversations open
        holds the restored count instead of auto-reading it as new
        mail.  The key is omitted when nothing was restored, so
        ordinary unread events keep their existing shape.
        """
        event: Dict[str, Any] = {"type": "unread", "unread": counts}
        if restored:
            event["restored"] = restored
        self.bus.publish(event)

    def _publish_groups(self) -> None:
        """Push the current group list (with ignore flags) to every console.

        Ignore state lives in a file the snapshot reads fresh, but no
        snapshot is pushed when it changes — a console that re-read
        /api/groups/left in between would suppress a freshly ignored
        group from the Ignored section until the next snapshot (#784).
        Publishing the groups keeps every open console's snapshot
        current, which also re-triggers its left-list re-read.

        A failed group read publishes nothing: the [] fallback is for
        a snapshot that must not crash, not an authoritative empty
        list — broadcasting it would clear every console's sidebar
        while the request still reports success.
        """
        groups = self._read_groups()
        if groups is None:
            log.debug(
                "Could not read group store for groups event", exc_info=True
            )
            return
        self.bus.publish({"type": "groups", "groups": groups})

    def muted_conversations(self, *, visible_only: bool = False) -> Dict[str, Any]:
        """All muted conversations, for the console load.

        Mirrors the stored file: peer destination hashes, group ids
        and channel names, each sorted, with a group's muted rename
        successors included.  With ``visible_only`` (remote consoles)
        only the peers and groups the console already lists are
        returned, so no conversation outside that view is named.
        Channels are public by design, so their names are not
        filtered: a muted channel the owner left stays listed until
        it is unmuted.  A corrupt file is a 503 — the owner repairs
        or removes it before the console shows mutes, the same as
        the disappearing defaults.
        """
        path = self._muted_path()
        if path is None:
            return {"peers": [], "groups": [], "channels": []}
        try:
            muted = load_muted(path)
        except MutedError as exc:
            raise WebBridgeError(
                "muted conversations on disk are unusable; fix or remove them "
                f"before editing ({exc})"
            ) from exc
        records = self._group_records()
        peers = set(muted.peers)
        groups = set(expand_muted_groups(muted.groups, records))
        if visible_only:
            peers &= {str(item.get("destination") or "") for item in self.peers()}
            visible_groups: set = set()
            for record in records:
                visible_groups |= group_lineage(record)
            groups &= visible_groups
        return {
            "peers": sorted(peers),
            "groups": sorted(groups),
            "channels": sorted(muted.channels),
        }

    def set_muted(
        self,
        *,
        peer: Optional[str] = None,
        group: Optional[str] = None,
        channel: Optional[str] = None,
        muted: bool = True,
    ) -> Dict[str, Any]:
        """Mute or unmute one conversation.

        Exactly one of *peer* (registry name, hash or prefix), *group*
        (id, prefix or name) or *channel* (name) names the
        conversation; *muted* is the new state.  Mirrors ``tau mute``:
        the list is reloaded inside the lock so two writes racing
        cannot discard each other's conversation, and a corrupt file
        is a 503.  The unread counts change with the mute, so the new
        counts are published for other tabs at once.  The read cursor
        is untouched: unmuting restores counting, including messages
        that arrived while muted.
        """
        if sum(target is not None for target in (peer, group, channel)) != 1:
            raise ValueError(
                "exactly one of 'peer', 'group' or 'channel' is required"
            )
        if group is not None:
            if not isinstance(group, str) or not group.strip():
                raise ValueError("field 'group' is required")
            record = self.node.groups.find(group.strip())
            key = record["id"]
            lineage = group_lineage(record)
            is_group = True
            is_channel = False
        elif channel is not None:
            from .channels import ChannelError, clean_channel_name

            if not isinstance(channel, str) or not channel.strip():
                raise ValueError("field 'channel' is required")
            try:
                key = clean_channel_name(channel.strip())
            except ChannelError as exc:
                raise ValueError(str(exc)) from exc
            is_group = False
            is_channel = True
        else:
            if not isinstance(peer, str) or not peer.strip():
                raise ValueError("field 'peer' is required")
            key = self._resolve_block_target(peer.strip())
            is_group = False
            is_channel = False
        path = self._muted_path()
        if path is None:
            raise WebBridgeError("this node has no muted-conversations path")
        with self._muted_lock, muted_lock(path):
            try:
                current = load_muted(path)
            except MutedError as exc:
                raise WebBridgeError(
                    "muted conversations on disk are unusable; fix or remove them "
                    f"before editing ({exc})"
                ) from exc
            if is_group:
                # The whole rename lineage moves together, so a mute
                # made before or after a rename covers both ids.
                previous = current.is_muted_group_lineage(lineage)
                updated = (
                    current.with_group_lineage(lineage)
                    if muted
                    else current.without_group_lineage(lineage)
                )
            elif is_channel:
                previous = current.is_muted_channel(key)
                updated = (
                    current.with_channel(key)
                    if muted
                    else current.without_channel(key)
                )
            else:
                previous = current.is_muted_peer(key)
                updated = (
                    current.with_peer(key)
                    if muted
                    else current.without_peer(key)
                )
            changed = previous != muted
            if changed:
                save_muted(path, updated)
        counts: Optional[Dict[str, Any]] = None
        restored: List[Dict[str, Any]] = []
        if changed:
            # unread() takes the unread lock itself; the publish rides
            # the same SSE event a mark-read sends.
            counts = self.unread()
            if not muted:
                # Unmuting restores counting for mail that arrived
                # while muted; name it in the event, so every open
                # console — not just the one that unmuted — holds the
                # restored mail instead of auto-reading it as new.
                entry = self._restored_entry(
                    counts,
                    group=key if is_group else None,
                    peer=None if (is_group or is_channel) else key,
                    channel=key if is_channel else None,
                )
                if entry is not None:
                    restored.append(entry)
            self._publish_unread(counts, restored=restored or None)
        return {
            "target": key,
            "group": is_group,
            "channel": is_channel,
            "muted": muted,
            "changed": changed,
            # The counts after the change, so the console can hold the
            # restored unread count of an unmuted open conversation.
            "unread": counts,
        }

    def archived_conversations(self) -> Dict[str, Any]:
        """Archived DM conversations, with the console log's message counts.

        Mirrors ``tau archived``: one entry per archived destination hash
        (destination, display name, message count), sorted by hash.  The
        count covers the console log's non-group entries for that peer —
        both directions, since an archived conversation is a thread, not
        just its inbound half.  A corrupt list fails open to no archived
        conversations, like the :meth:`messages` filter.
        """
        archived = self._archived_set()
        counts: Dict[str, int] = {}
        with self._lock:
            entries = list(self._messages)
        for entry in entries:
            if entry.get("group"):
                continue
            destination = entry.get("peer") or entry.get("destination") or ""
            if destination in archived:
                counts[destination] = counts.get(destination, 0) + 1
        described = []
        for destination in sorted(archived):
            peer = self.node.registry.get(destination)
            described.append(
                {
                    "destination": destination,
                    "name": peer.display_name if peer is not None else "",
                    "messages": counts.get(destination, 0),
                }
            )
        return {"archived": described, "count": len(described)}

    def pinned_conversations(self) -> Dict[str, Any]:
        """Pinned conversations, newest pin first, for the console load.

        Mirrors the stored file: one entry per pin (kind, target,
        display label, pinned_at).  A corrupt file is a 503 — the
        owner repairs or removes it before the console shows pins,
        the same as the mute list.  The list endpoints stay usable
        with a corrupt file (they fail open to unpinned), so only
        this explicit listing is gated.
        """
        path = self._pinned_path()
        if path is None:
            return {"pinned": [], "count": 0}
        try:
            pinned = load_pinned(path)
        except PinnedError as exc:
            raise WebBridgeError(
                "pinned-conversation list on disk is unusable; fix or remove it "
                f"before editing ({exc})"
            ) from exc
        described = []
        for entry in pinned.entries:
            if entry.kind == "peer":
                peer = self.node.registry.get(entry.target)
                name = peer.display_name if peer is not None else ""
                label = f"{name} ({entry.target[:8]})" if name else entry.target[:8]
            elif entry.kind == "group":
                try:
                    group = self.node.groups.find(entry.target)
                    label = f"group {group['name']} ({entry.target[:8]})"
                except ValueError:
                    label = f"group {entry.target[:8]}"
            else:
                label = f"channel #{entry.target}"
            described.append(
                {
                    "kind": entry.kind,
                    "target": entry.target,
                    "label": label,
                    "pinned_at": entry.pinned_at,
                }
            )
        return {"pinned": described, "count": len(described)}

    def set_pinned(
        self,
        *,
        peer: Optional[str] = None,
        group: Optional[str] = None,
        channel: Optional[str] = None,
        pinned: bool = True,
    ) -> Dict[str, Any]:
        """Pin or unpin one conversation.

        Exactly one of *peer* (registry name, hash or prefix), *group*
        (id, prefix or name) or *channel* (name, must be joined)
        names the conversation; *pinned* is the new state.  Mirrors
        ``tau pin-conversation``: a group pin covers the whole rename
        lineage, the list is reloaded inside the lock so two writes
        racing cannot discard each other's conversation, and a
        corrupt file is a 503.  Pinning is display state only, so no
        unread counts change and nothing is published.
        """
        given = [value for value in (peer, group, channel) if value is not None]
        if len(given) != 1:
            raise ValueError(
                "exactly one of 'peer', 'group' or 'channel' is required"
            )
        if group is not None:
            if not isinstance(group, str) or not group.strip():
                raise ValueError("field 'group' is required")
            record = self.node.groups.find(group.strip())
            keys = sorted(group_lineage(record))
            kind = "group"
            label = f"group {record['name']} ({record['id'][:8]})"
        elif channel is not None:
            if not isinstance(channel, str) or not channel.strip():
                raise ValueError("field 'channel' is required")
            from .channels import clean_channel_name

            name = clean_channel_name(channel.strip())
            memberships = self._local_channel_app().memberships()
            if not any(item.get("channel") == name for item in memberships):
                raise ValueError(f"not a member of channel {name!r}; join it first")
            keys = [name]
            kind = "channel"
            label = f"channel #{name}"
        else:
            if not isinstance(peer, str) or not peer.strip():
                raise ValueError("field 'peer' is required")
            key = self._resolve_block_target(peer.strip())
            keys = [key]
            kind = "peer"
            record = self.node.registry.get(key)
            label = record.display_name if record is not None else key[:8]
        path = self._pinned_path()
        if path is None:
            raise WebBridgeError("this node has no pinned-conversation path")
        with self._pinned_lock, pinned_lock(path):
            try:
                current = load_pinned(path)
            except PinnedError as exc:
                raise WebBridgeError(
                    "pinned-conversation list on disk is unusable; fix or remove it "
                    f"before editing ({exc})"
                ) from exc
            updated = current
            changed = False
            for key in keys:
                previous = updated.is_pinned(kind, key)
                if pinned and not previous:
                    updated = updated.with_pinned(kind, key)
                    changed = True
                elif not pinned and previous:
                    updated = updated.without(kind, key)
                    changed = True
            if changed:
                save_pinned(path, updated)
        return {
            "kind": kind,
            "target": keys[0],
            "label": label,
            "pinned": pinned,
            "changed": changed,
        }

    def groups(self) -> List[Dict[str, Any]]:
        described = self._read_groups()
        return [] if described is None else described

    def _read_groups(self) -> Optional[List[Dict[str, Any]]]:
        """The described group list, or None when the store cannot be read."""
        try:
            ignored = load_ignored_group_ids(
                getattr(self.node.config, "ignored_groups_path", None)
            )
            pinned = load_pinned_set(self._pinned_path(), "group")
            described = [
                self._describe_group(group, ignored, pinned)
                for group in self.node.groups.list_groups()
            ]
            described.sort(key=lambda item: not item["pinned"])
            return described
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read group store", exc_info=True)
            return None

    def _describe_group(
        self,
        group: Dict[str, Any],
        ignored_ids: FrozenSet[str] = frozenset(),
        pinned_ids: Optional[FrozenSet[str]] = None,
    ) -> Dict[str, Any]:
        members = []
        for member_hash in group["members"]:
            peer = self.node.registry.get(member_hash)
            members.append(
                {
                    "hash": member_hash,
                    "name": (
                        peer.display_name
                        if peer is not None
                        else member_hash[:8]
                    ),
                }
            )
        if pinned_ids is None:
            pinned_ids = load_pinned_set(self._pinned_path(), "group")
        return {
            "id": group["id"],
            "name": group["name"],
            "members": members,
            "created_at": group["created_at"],
            "topic": group.get("topic", ""),
            "announcements_only": bool(group.get("announcements_only", False)),
            "secret": bool(group.get("secret", False)),
            # A group reads as pinned when any id in its rename
            # lineage is pinned, like a mute — the pin follows the
            # conversation across a rename.
            "pinned": bool(group_lineage(group) & pinned_ids),
            # The console only offers member changes on groups this
            # node created; the store refuses anyone else.  A learned
            # group only claims its creator in the message, so it never
            # counts, even when it names this node.
            "created_by_me": bool(group.get("local"))
            and group.get("creator") == self.node.destination_hexhash,
            # Only a member can leave: a group this node created —
            # under this identity or an earlier one — uses delete
            # instead, so the sidebar never offers a leave the bridge
            # would refuse.
            "can_leave": not bool(group.get("local")),
            # Ignored groups stay listed but muted: the flag rides on
            # the description so the sidebar can show it without a
            # second round-trip.
            "ignored": group["id"] in ignored_ids,
        }

    def create_group(
        self,
        name: str,
        members: List[str],
        *,
        secret: bool = False,
    ) -> Dict[str, Any]:
        """Create a group from the console, mirroring ``tau group create``.

        The creator is always a member, so this node's own hash is
        added when the caller did not include it.  Members are peer
        hashes from the console's picker; the store validates each one
        and the roster size.  With *secret* the group is a secret
        group — an opaque random id bound to the roster by a
        creator-signed attestation, like ``tau group create
        --secret`` — so the serving node's identity signs it.
        """
        if not isinstance(secret, bool):
            raise ValueError("field 'secret' must be true or false")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'name' is required")
        if not isinstance(members, list) or not members:
            raise ValueError("field 'members' must be a non-empty list")
        cleaned: List[str] = []
        for member in members:
            if not isinstance(member, str) or not member.strip():
                raise ValueError("field 'members' must contain peer hashes")
            cleaned.append(member.strip().lower())
        own_hash = self.node.destination_hexhash
        for member in cleaned:
            if member == own_hash:
                continue
            # Only known peers can receive a group leg; an unknown hash
            # would leave a delivery that can never be sent.
            peer = self.node.registry.get(member)
            if peer is None or peer.destination_hash.hex() != member:
                raise ValueError(f"unknown peer: {member}")
        if own_hash not in cleaned:
            cleaned.append(own_hash)
        if len(cleaned) < 2:
            raise ValueError("a group needs at least one other peer")
        group = self.node.groups.create(
            name.strip(),
            cleaned,
            created_by=own_hash,
            secret=secret,
            identity=getattr(self.node, "identity", None),
        )
        return self._describe_group(group)

    def delete_group(self, query: str) -> Dict[str, Any]:
        """Delete a known group from the console, mirroring ``tau group delete``."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        group = self.node.groups.find(query.strip())
        if not self.node.groups.delete(group["id"]):
            raise ValueError(f"unknown group: {query.strip()!r}")
        return {"id": group["id"], "name": group["name"]}

    # -- broadcast lists -------------------------------------------------
    # CLI-only until now (`tau broadcast`); the console lists, creates,
    # sends and deletes them.  Lists never travel on the wire: a send
    # fans out as one ordinary DM per member through send_message, so
    # an offline member queues exactly like a one-to-one DM and no
    # list metadata ever reaches a recipient.

    def _describe_broadcast(self, broadcast: Dict[str, Any]) -> Dict[str, Any]:
        members = []
        for member_hash in broadcast["members"]:
            peer = self.node.registry.get(member_hash)
            members.append(
                {
                    "hash": member_hash,
                    "name": (
                        peer.display_name
                        if peer is not None
                        else member_hash[:8]
                    ),
                }
            )
        return {
            "name": broadcast["name"],
            "members": members,
            "created_at": broadcast["created_at"],
        }

    def list_broadcasts(self) -> List[Dict[str, Any]]:
        try:
            return [
                self._describe_broadcast(broadcast)
                for broadcast in self.node.broadcasts.list_broadcasts()
            ]
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read broadcast store", exc_info=True)
            return []

    def create_broadcast(
        self, name: Any, members: Any
    ) -> Dict[str, Any]:
        """Create a broadcast list from the console, mirroring ``tau broadcast create``.

        Members are peer hashes from the console's picker; like group
        creation, each must already be in the registry — an unknown
        hash would leave a DM that can never be sent — and this node
        is the sender, never a member.
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'name' is required")
        if not isinstance(members, list) or not members:
            raise ValueError("field 'members' must be a non-empty list")
        cleaned: List[str] = []
        for member in members:
            if not isinstance(member, str) or not member.strip():
                raise ValueError("field 'members' must contain peer hashes")
            cleaned.append(member.strip().lower())
        own_hash = self.node.destination_hexhash
        for member in cleaned:
            if member == own_hash:
                raise ValueError(
                    "cannot add yourself to a broadcast list;"
                    " you are the sender, not a member"
                )
            peer = self.node.registry.get(member)
            if peer is None or peer.destination_hash.hex() != member:
                raise ValueError(f"unknown peer: {member}")
        broadcast = self.node.broadcasts.create(name.strip(), cleaned)
        return self._describe_broadcast(broadcast)

    def delete_broadcast(self, name: str) -> Dict[str, Any]:
        """Delete a broadcast list from the console, mirroring ``tau broadcast delete``."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'broadcast' is required")
        broadcast = self.node.broadcasts.find(name.strip())
        if not self.node.broadcasts.delete(broadcast["name"]):
            raise ValueError(f"unknown broadcast list: {name.strip()!r}")
        # The tick would fail on its own once the list is gone, but
        # the beacon would stay due until it expires: stop it now.
        # Best effort — the list is already deleted.
        try:
            stop_broadcast_beacons(
                self.node.config.beacons_path,
                broadcast["name"],
                list_id=broadcast.get("id"),
            )
        except (OSError, BeaconsError) as exc:
            log.warning("Could not stop beacons for deleted list: %s", exc)
        return {"name": broadcast["name"]}

    def rename_broadcast(self, name: str, new_name: Any) -> Dict[str, Any]:
        """Rename a broadcast list from the console, mirroring ``tau broadcast rename``."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'broadcast' is required")
        if not isinstance(new_name, str) or not new_name.strip():
            raise ValueError("field 'new_name' is required")
        broadcast = self.node.broadcasts.find(name.strip())
        renamed = self.node.broadcasts.rename(
            broadcast["name"], new_name.strip()
        )
        # The list keeps its stable id, so ticks keep resolving —
        # but beacons match lists by name, so re-point the stored
        # name or the console loses track of the running beacon.
        # Best effort: the rename already landed.
        try:
            repoint_broadcast_beacons(
                self.node.config.beacons_path,
                broadcast["name"],
                renamed["name"],
            )
        except (OSError, BeaconsError) as exc:
            log.warning(
                "Could not re-point beacons for renamed list: %s", exc
            )
        return {
            "broadcast": self._describe_broadcast(renamed),
            "previous_name": broadcast["name"],
        }

    def send_broadcast(
        self,
        name: str,
        text: str,
        *,
        timeout: float = 20.0,
    ) -> Dict[str, Any]:
        """Send a broadcast from the console: one DM per member.

        The text is validated once, up front, so a bad send never
        reaches the first member before failing on the second.  Each
        member is then sent independently: a member whose peer cannot
        be resolved or whose send fails is reported as ``failed`` with
        the reason, and the rest still go out — a partial fan-out is
        visible in the response, never silent.
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'broadcast' is required")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("message text is required")
        if len(text) > MAX_MESSAGE_CHARS:
            raise ValueError(
                f"message is longer than {MAX_MESSAGE_CHARS} characters"
            )
        broadcast = self.node.broadcasts.find(name.strip())
        results = []
        for member_hash in broadcast["members"]:
            peer = self.node.registry.get(member_hash)
            display = (
                peer.display_name if peer is not None else member_hash[:8]
            )
            try:
                _, response = self.send_message(
                    member_hash, text, timeout=timeout
                )
            except Exception as exc:  # one bad member must not stop the rest
                results.append(
                    {
                        "hash": member_hash,
                        "name": display,
                        "status": "failed",
                        "error": str(exc),
                    }
                )
                continue
            results.append(
                {
                    "hash": member_hash,
                    "name": display,
                    "status": "queued" if response.get("queued") else "delivered",
                }
            )
        return {
            "name": broadcast["name"],
            "results": results,
            "delivered": sum(
                1 for result in results if result["status"] == "delivered"
            ),
            "queued": sum(
                1 for result in results if result["status"] == "queued"
            ),
            "failed": sum(
                1 for result in results if result["status"] == "failed"
            ),
        }

    def leave_group(self, query: str) -> Dict[str, Any]:
        """Leave a known group from the console, mirroring ``tau group leave``.

        Only a member can leave: a group this node created is removed
        with delete instead, because a later message from a member
        cannot re-pin a created group the way it can a learned one.
        Leaving is local only — the creator is not told and keeps this
        node on the roster, so the messages keep coming and are
        rejected here.  Returns the left id and name, plus any
        successor roster for the same creator and name left with it.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        try:
            group = self.node.groups.find(query.strip())
        except ValueError:
            # Leaving twice is not an error: a full id already on the
            # left list reports as already left, as the CLI does.
            full = query.strip().lower()
            if len(full) == 32 and self.node.groups.is_left(full):
                return {"id": full, "name": "", "already_left": True}
            raise
        if group["local"]:
            raise ValueError(
                "only members can leave a group they did not create —"
                " delete your own group with `tau group delete`"
            )
        left_ids = self.node.groups.leave(group["id"])
        if not left_ids:
            raise ValueError(f"unknown group: {query.strip()!r}")
        siblings = [gid for gid in left_ids if gid != group["id"]]
        result: Dict[str, Any] = {"id": group["id"], "name": group["name"]}
        if siblings:
            result["also_left"] = siblings
        return result

    def rejoin_group(self, group_id: str) -> Dict[str, Any]:
        """Undo a leave from the console, mirroring ``tau group rejoin``.

        The next group message pins the group again.  Takes the full
        32-character id: a left group has no record left to resolve a
        name or prefix against.
        """
        if not isinstance(group_id, str) or not group_id.strip():
            raise ValueError("field 'group' is required")
        cleaned = group_id.strip().lower()
        valid = len(cleaned) == 32
        if valid:
            try:
                bytes.fromhex(cleaned)
            except ValueError:
                valid = False
        if not valid:
            raise ValueError(f"invalid group id: {group_id.strip()!r}")
        if not self.node.groups.rejoin(cleaned):
            raise ValueError(f"group {cleaned} was never left")
        return {"rejoined": cleaned}

    def ignore_group(self, query: str) -> Dict[str, Any]:
        """Ignore a known group from the console, mirroring ``tau group ignore``.

        Ignoring never deletes anything and never stops delivery: it
        is a local display preference, so the group's messages keep
        arriving and stay stored, and unignoring restores the full
        history.  ``changed`` is false when the group was already
        ignored.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        group = self.node.groups.find(query.strip())
        group_id = group["id"]
        path = getattr(self.node.config, "ignored_groups_path", None)
        if path is None:
            raise ValueError("ignored-groups is not configured for this node")
        # Reload inside the lock: two ignore commands racing must not
        # discard each other's change to a different group.  The
        # publishes stay inside it too: the groups event is read from
        # the file, so publishing after the lock is released could let
        # a newer ignore-state change publish first and leave every
        # console with stale flags (#784).
        with ignored_groups_lock(path):
            ignored = load_ignored_groups(path)
            already = ignored.is_ignored(group_id)
            if not already:
                ignored = ignored.with_added(group_id)
                save_ignored_groups(path, ignored)
            if not already:
                # The group's posts stop lighting the badge at once:
                # push the recomputed counts so every open console
                # reconciles without waiting for the next message.
                # Push the groups too, so the snapshot's ignored flag
                # never lags the ignore file (#784).
                self.bus.publish({"type": "unread", "unread": self.unread()})
                self._publish_groups()
        return {
            "group": group_id,
            "name": group["name"],
            "ignored": True,
            "changed": not already,
        }

    def unignore_group(self, query: str) -> Dict[str, Any]:
        """Unignore a group from the console, mirroring ``tau group unignore``.

        The group record can be gone (deleted, or a backup restored
        the ignore list without groups.json): a full id or unique id
        prefix still resolves against the ignored list itself, so an
        ignored group is never stuck hidden with no way out.
        ``changed`` is false when the group was not ignored.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        path = getattr(self.node.config, "ignored_groups_path", None)
        if path is None:
            raise ValueError("ignored-groups is not configured for this node")
        find_error: Optional[ValueError] = None
        group: Optional[Dict[str, Any]] = None
        try:
            group = self.node.groups.find(query.strip())
        except ValueError as exc:
            find_error = exc
        with ignored_groups_lock(path):
            ignored = load_ignored_groups(path)
            if group is not None:
                group_id = group["id"]
                name = group["name"]
            else:
                # The orphan fallback is only for a lookup that found
                # no stored group at all: an ambiguous name or id
                # prefix must still be rejected, not silently resolved
                # against an orphaned ignored id that happens to share
                # the prefix.
                if _stored_group_matches(self.node.groups, query.strip()):
                    raise find_error
                resolved = _ignored_id_for_query(
                    ignored.ignored, query.strip()
                )
                if resolved is None:
                    raise find_error
                group_id = resolved
                name = ""
            was_ignored = ignored.is_ignored(group_id)
            if was_ignored:
                ignored = ignored.with_removed(group_id)
                save_ignored_groups(path, ignored)
                # Publish the groups under the lock, so events reach
                # consoles in the same order as the saved states (#784).
                # This also makes every console re-read /api/groups/left,
                # which clears an orphan row for a group whose record is
                # gone.
                self._publish_groups()
        if was_ignored:
            # Stored history returns on unignore, including its unread
            # posts: push the recomputed counts so every open console
            # reconciles without waiting for the next message.  Name
            # the restored posts in the event, like an unmute does, so
            # a console with the group open holds them instead of
            # auto-reading them as new mail.
            counts = self.unread()
            entry = self._restored_entry(counts, group=group_id)
            self._publish_unread(
                counts, restored=[entry] if entry is not None else None
            )
        return {
            "group": group_id,
            "name": name,
            "ignored": False,
            "changed": was_ignored,
        }

    def left_groups(self) -> Dict[str, Any]:
        """Groups this node has left, plus the ignored groups, for the console.

        Left groups carry only their id and the time they were left —
        the record is gone, so there is no name to show.  Ignored
        groups carry the name when a record still exists, so the
        console can offer unignore for an ignored group whose record
        was deleted (or a backup restored the ignore list without
        groups.json) instead of leaving it hidden with no way out.
        """
        left = self.node.groups.left_groups()
        ignored_ids = load_ignored_group_ids(
            getattr(self.node.config, "ignored_groups_path", None)
        )
        ignored = []
        for group_id in ignored_ids:
            stored = self.node.groups.get(group_id)
            ignored.append(
                {
                    "id": group_id,
                    "name": stored["name"] if stored is not None else "",
                }
            )
        # Named groups first, alphabetically; orphaned ids last, by id.
        ignored.sort(
            key=lambda entry: (
                not entry["name"],
                entry["name"] or entry["id"],
            )
        )
        return {"left": left, "ignored": ignored}

    def change_group_members(
        self, query: str, members: List[str], *, adding: bool
    ) -> Dict[str, Any]:
        """Add peers to, or remove peers from, a group from the console.

        Mirrors ``tau group add-member`` / ``tau group remove-member``:
        only the group's creator can change its members, adding refuses
        an unknown peer before the roster changes, and removing only
        needs the hash already in the roster, so an offline member can
        still be dropped.  The id derives from the roster, so the change
        is a successor group (same name, new id); the old id is reported
        as ``previous_id``.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if (
            not isinstance(members, list)
            or not members
            or any(
                not isinstance(member, str) or not member.strip()
                for member in members
            )
        ):
            raise ValueError("field 'members' must be a non-empty list")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError("only the creator can change a group's members")
        roster = list(group["members"])
        for target in members:
            cleaned = target.strip().lower()
            if adding:
                # The creator is always a member, so this is refused
                # before the registry lookup: the node's own hash is
                # not in the registry.
                if cleaned == own_hash:
                    raise ValueError("the creator is already a member")
                try:
                    peer = self.node.registry.resolve(cleaned)
                except PeerError as exc:
                    raise ValueError(str(exc)) from exc
                if peer is None:
                    raise ValueError(f"unknown peer: {cleaned}")
                resolved = peer.destination_hash.hex()
                if resolved in roster:
                    raise ValueError(
                        f"{peer.display_name} is already a member of"
                        f" {group['name']!r}"
                    )
                roster.append(resolved)
            else:
                # A roster hash drops the member without a registry
                # lookup, so an offline member can still be removed.
                # Anything else resolves through the registry first,
                # so the picker can pass a name as well as a hash.
                if len(cleaned) == 32 and cleaned in roster:
                    resolved = cleaned
                else:
                    try:
                        peer = self.node.registry.resolve(cleaned)
                    except PeerError as exc:
                        raise ValueError(str(exc)) from exc
                    if peer is None:
                        raise ValueError(
                            f"{target.strip()} is not a member of"
                            f" {group['name']!r}"
                        )
                    resolved = peer.destination_hash.hex()
                    if resolved not in roster:
                        raise ValueError(
                            f"{peer.display_name} is not a member of"
                            f" {group['name']!r}"
                        )
                if resolved == own_hash:
                    raise ValueError("cannot remove the creator from the group")
                roster.remove(resolved)
        new_group = self.node.groups.update_members(
            group["id"], roster, created_by=own_hash, identity=self.node.identity
        )
        if new_group["id"] != group["id"]:
            self._carry_group_successor(group["id"], new_group["id"])
        return {
            "group": self._describe_group(new_group),
            "previous_id": group["id"],
        }

    def _carry_group_successor(self, old_id: str, new_id: str) -> None:
        """Move a retired group's disappearing default and draft to its successor.

        Defaults and drafts are keyed by exact group id, so a roster
        rotation would otherwise orphan them. Best effort: the roster
        change has already committed, so a failure is logged, not raised.
        """
        try:
            path = self._disappearing_path()
            if path is not None:
                with self._disappearing_lock, disappearing_lock(path):
                    current = load_disappearing_defaults(path)
                    seconds = current.group_default(old_id)
                    if seconds is not None:
                        updated = current.with_group(new_id, seconds).without_group(old_id)
                        save_disappearing_defaults(path, updated)
        except Exception:
            log.exception("failed to carry the disappearing default to the successor group")
        try:
            drafts_path = self._drafts_path()
            if drafts_path is not None:
                store = DraftStore(drafts_path)
                draft = store.get("group", old_id)
                if draft is not None:
                    store.save("group", new_id, draft["text"])
                    store.delete("group", old_id)
        except Exception:
            log.exception("failed to carry the saved draft to the successor group")

    def _describe_banned(self, group: Dict[str, Any]) -> List[Dict[str, str]]:
        """A group's ban list with display names for the console."""
        entries = []
        for banned_hash in group.get("banned") or []:
            peer = self.node.registry.get(banned_hash)
            entries.append(
                {
                    "hash": banned_hash,
                    "name": (
                        peer.display_name
                        if peer is not None
                        else banned_hash[:8]
                    ),
                }
            )
        return entries

    def ban_group_member(self, query: str, peer: str) -> Dict[str, Any]:
        """Ban a peer from a group from the console.

        Mirrors ``tau group ban``: only the group's creator can ban,
        the peer is removed from the roster when they are a member
        and recorded on the ban list either way, so they cannot be
        re-added or approved through a join request afterwards.  The
        id derives from the roster, so banning a member is a
        successor group (same name, new id) and the old id is
        reported as ``previous_id``.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if not isinstance(peer, str) or not peer.strip():
            raise ValueError("field 'peer' is required")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError("only the creator can ban members of a group")
        cleaned = peer.strip().lower()
        # A member (or an already-banned peer) resolves straight from
        # the roster, like a removal; anything else resolves through
        # the registry, so the picker can pass a name as well as a hash.
        known = list(group["members"]) + list(group.get("banned") or [])
        if len(cleaned) == 32 and cleaned in known:
            resolved = cleaned
        else:
            try:
                found = self.node.registry.resolve(cleaned)
            except PeerError as exc:
                raise ValueError(str(exc)) from exc
            if found is None:
                raise ValueError(f"unknown peer: {peer.strip()}")
            resolved = found.destination_hash.hex()
        new_group = self.node.groups.ban(
            group["id"], resolved, created_by=own_hash, identity=self.node.identity
        )
        return {
            "group": self._describe_group(new_group),
            "banned": self._describe_banned(new_group),
            "previous_id": group["id"],
        }

    def unban_group_member(self, query: str, peer: str) -> Dict[str, Any]:
        """Lift a ban on a group from the console.

        Mirrors ``tau group unban``: only the group's creator can
        unban, and the peer is not re-added to the roster — they can
        join again afterwards, but only through the normal paths.  A
        banned hash (full or unique prefix) needs no lookup; anything
        else resolves through the registry, so the picker can pass a
        name as well as a hash.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if not isinstance(peer, str) or not peer.strip():
            raise ValueError("field 'peer' is required")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError("only the creator can unban members of a group")
        banned = list(group.get("banned") or [])
        cleaned = peer.strip().lower()
        matches = [entry for entry in banned if entry.startswith(cleaned)]
        if len(matches) == 1:
            resolved = matches[0]
        elif len(matches) > 1:
            raise ValueError(
                f"ambiguous peer: {peer.strip()!r} matches several banned"
                " peers; pass a longer hash prefix"
            )
        else:
            try:
                found = self.node.registry.resolve(cleaned)
            except PeerError as exc:
                raise ValueError(str(exc)) from exc
            if found is not None:
                resolved = found.destination_hash.hex()
            elif len(cleaned) == 32:
                try:
                    bytes.fromhex(cleaned)
                except ValueError:
                    raise ValueError(f"unknown peer: {peer.strip()}") from None
                resolved = cleaned
            else:
                raise ValueError(f"unknown peer: {peer.strip()}")
        was_banned = resolved in banned
        new_group = self.node.groups.unban(
            group["id"], resolved, created_by=own_hash
        )
        described = self._describe_group(new_group)
        found_peer = self.node.registry.get(resolved)
        return {
            "group": described,
            "unbanned": {
                "hash": resolved,
                "name": (
                    found_peer.display_name
                    if found_peer is not None
                    else resolved[:8]
                ),
            },
            "was_banned": was_banned,
        }

    def banned_group_members(self, query: str) -> Dict[str, Any]:
        """List the peers banned from a group, for the console."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        group = self.node.groups.find(query.strip())
        return {
            "group": self._describe_group(group),
            "banned": self._describe_banned(group),
            "count": len(group.get("banned") or []),
        }

    def rename_group(self, query: str, name: str) -> Dict[str, Any]:
        """Rename a group from the console, mirroring ``tau group rename``.

        Only the group's creator can rename it: the id derives from
        the name, so the rename is a successor group (same roster, new
        name, new id) and the old id is reported as ``previous_id`` so
        the console can follow the swap.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("field 'name' is required")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError("only the creator can rename a group")
        new_group = self.node.groups.rename(
            group["id"], name.strip(), created_by=own_hash, identity=self.node.identity
        )
        return {
            "group": self._describe_group(new_group),
            "previous_id": group["id"],
        }

    def set_group_topic(
        self, query: str, *, topic: Optional[str] = None, clear: bool = False
    ) -> Dict[str, Any]:
        """Set or clear a group's topic from the console.

        Mirrors ``tau group topic``: only the group's creator can
        change it, and the topic is local state until the next group
        message carries it to the members.  The id does not change.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if clear and topic is not None:
            raise ValueError("pass a topic or clear, not both")
        if not clear and topic is None:
            raise ValueError("field 'topic' is required")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError("only the creator can change a group's topic")
        updated = self.node.groups.set_topic(
            group["id"], "" if clear else topic, created_by=own_hash
        )
        # The id is unchanged, so the ignore flag must carry over too.
        ignored = load_ignored_group_ids(
            getattr(self.node.config, "ignored_groups_path", None)
        )
        return {"group": self._describe_group(updated, ignored)}

    def set_group_announcements(
        self, query: str, *, announcements_only: bool
    ) -> Dict[str, Any]:
        """Switch a group to (or from) announcements-only from the console.

        Mirrors ``tau group announcements``: only the group's creator
        can change it, and the setting is local state until the next
        group message carries it to the members.  The id does not change.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("field 'group' is required")
        if not isinstance(announcements_only, bool):
            raise ValueError("field 'announcements_only' must be true or false")
        group = self.node.groups.find(query.strip())
        own_hash = self.node.destination_hexhash
        if not group["local"] or group["creator"] != own_hash:
            raise ValueError(
                "only the creator can change a group's announcements setting"
            )
        updated = self.node.groups.set_announcements_only(
            group["id"], announcements_only, created_by=own_hash
        )
        # The id is unchanged, so the ignore flag must carry over too.
        ignored = load_ignored_group_ids(
            getattr(self.node.config, "ignored_groups_path", None)
        )
        return {"group": self._describe_group(updated, ignored)}

    def messages(
        self,
        limit: int = 200,
        *,
        strict_pins: bool = False,
        include_ignored: bool = False,
    ) -> List[Dict[str, Any]]:
        # Drop disappearing messages whose deadline has passed while the
        # Drop disappearing messages whose deadline has passed while the
        # bridge is running, not only at startup, so snapshots and the
        # live feed never show an expired entry.
        now = time.time()
        with self._lock:
            kept = [
                message
                for message in self._messages
                if message.get("expires_at") is None
                or float(message["expires_at"]) > now
            ]
            removed = len(kept) != len(self._messages)
            if removed:
                # _messages is a deque (no slice assignment): rebuild it.
                self._messages.clear()
                self._messages.extend(kept)
            items = list(self._messages)
        if removed:
            self._save_messages()
        # Blocked senders' history stays stored but is hidden locally;
        # unblocking restores the view.  Inbound records carry the
        # sender hash as "destination" (node inbox) or "peer" (console
        # log); outbound records carry the recipient, which blocking
        # never hides.  is_blocked covers the fail-closed case too.
        blocklist = getattr(self.node, "blocklist", None)
        if blocklist is not None:
            items = [
                item
                for item in items
                if item.get("direction") != "in"
                or not blocklist.is_blocked(
                    item.get("destination") or item.get("peer")
                )
            ]
        # Archived conversations stay stored but are hidden locally;
        # unarchiving restores the view.  Group posts are never part
        # of an archived conversation, so they pass through untouched.
        # Inbound records carry the sender hash as "destination" (node
        # inbox) or "peer" (console log); outbound records carry the
        # recipient under "peer".
        archived = self._archived_set()
        if archived:
            items = [
                item
                for item in items
                if item.get("group")
                or (item.get("peer") or item.get("destination") or "")
                not in archived
            ]
        # Ignored groups stay stored but are hidden from the default
        # listing, like the CLI's `tau messages`: the console feed is
        # the default listing, so an ignored group's posts — inbound
        # and outbound legs alike — stay out of it until unignored.
        # A search is an explicit lookup and still finds them, so it
        # calls with include_ignored=True.
        if not include_ignored:
            ignored = load_ignored_group_ids(
                getattr(self.node.config, "ignored_groups_path", None)
            )
            if ignored:
                items = [
                    item
                    for item in items
                    if str(item.get("group") or "") not in ignored
                ]
        # Hidden entries must not use up the window: slice only after
        # the blocklist and archive filters have run.
        if limit >= 0:
            items = items[-limit:]
        by_target = self._inbox_reactions_by_target()
        pinned_ids = self._inbox_pinned_ids(strict=strict_pins)
        groups = getattr(self.node, "groups", None)
        rosters: Dict[str, Optional[Set[str]]] = {}
        if groups is not None:
            rosters = pinned_rosters(
                groups,
                {
                    str(item.get("group"))
                    for item in items
                    if isinstance(item.get("group"), str) and item.get("group")
                },
            )
        # Group polls: the tally derives from the node inbox, so each
        # group entry is matched to its inbox record by wire id and
        # the tally attached to the poll itself; vote, unvote and close
        # entries carry their marker so the feed can hide them.
        poll_records = self._group_poll_records(
            {
                str(item.get("group"))
                for item in items
                if isinstance(item.get("group"), str) and item.get("group")
            }
        )
        # DM polls: the same enrichment, keyed by the peer instead of
        # the group — a DM entry's peer is its conversation partner.
        dm_poll_records = self._dm_poll_records(
            {
                str(item.get("peer") or item.get("destination"))
                for item in items
                if not item.get("group")
                and (item.get("peer") or item.get("destination"))
            }
        )

        def _with_dm_poll(item: Dict[str, Any]) -> Dict[str, Any]:
            if item.get("group"):
                return item
            peer = item.get("peer") or item.get("destination")
            wire_id = item.get("wire_id")
            if not isinstance(peer, str) or not peer:
                return item
            if not isinstance(wire_id, str) or not wire_id:
                return item
            record = dm_poll_records.get((peer, wire_id))
            if record is None:
                return item
            if record.get("poll_options") is not None:
                item["poll_options"] = list(record["poll_options"])
                if "poll" in record:
                    item["poll"] = record["poll"]
            if record.get("poll_vote") is not None:
                item["poll_vote"] = dict(record["poll_vote"])
            if record.get("poll_unvote") is not None:
                item["poll_unvote"] = dict(record["poll_unvote"])
            if record.get("poll_close") is not None:
                item["poll_close"] = dict(record["poll_close"])
            return item

        def _with_group_poll(item: Dict[str, Any]) -> Dict[str, Any]:
            group = item.get("group")
            wire_id = item.get("wire_id")
            if not isinstance(group, str) or not group:
                return item
            if not isinstance(wire_id, str) or not wire_id:
                return item
            record = poll_records.get((group, wire_id))
            if record is None:
                return item
            if record.get("poll_options") is not None:
                item["poll_options"] = list(record["poll_options"])
                if "poll" in record:
                    item["poll"] = record["poll"]
            if record.get("poll_vote") is not None:
                item["poll_vote"] = dict(record["poll_vote"])
            if record.get("poll_unvote") is not None:
                item["poll_unvote"] = dict(record["poll_unvote"])
            if record.get("poll_close") is not None:
                item["poll_close"] = dict(record["poll_close"])
            return item

        return [
            _with_dm_poll(
                _with_group_poll(
                    self._with_inbox_pinned(
                        self._with_inbox_reactions(dict(item), by_target, rosters),
                        pinned_ids,
                    )
                )
            )
            for item in items
        ]

    def received_file(
        self, sender: str, name: str
    ) -> Optional[Tuple[bytes, str]]:
        """Return the bytes and name of a received file, or ``None``.

        The file must be one the node inbox actually records for
        *sender* under *name*: the stored record's size and SHA-256
        are re-checked against the bytes on disk, and the recorded
        path must resolve inside this sender's directory under the
        node's files directory — a record pointing anywhere else (a
        hand-edited inbox, a planted symlink) serves nothing.

        Raises ``ValueError`` when the sender or name is not usable
        at all (a malformed hash, a name that is not already a safe
        bare file name); anything else that does not check out is
        simply not found.
        """
        try:
            sender = clean_destination(sender)
        except AllowListError as exc:
            raise ValueError("sender must be a destination hash") from exc
        if not isinstance(name, str) or sanitize_file_name(name) != name:
            raise ValueError("file name is not usable")
        # Blocked senders' files stay hidden, matching messages(); the
        # blocklist's is_blocked is fail-closed, so an unreadable list
        # hides the file too.
        blocklist = getattr(self.node, "blocklist", None)
        if blocklist is not None and blocklist.is_blocked(sender):
            return None
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            return None
        record = None
        for entry in inbox.list_messages(peer=sender, direction="in"):
            if entry.get("kind") == "file" and entry.get("name") == name:
                record = entry
                break
        if record is None:
            return None
        files_dir = getattr(getattr(self.node, "config", None), "files_dir", None)
        if files_dir is None:
            return None
        path = record.get("path")
        if not isinstance(path, str) or not path:
            return None
        try:
            resolved = Path(path).resolve()
            base = Path(files_dir).resolve()
        except (OSError, RuntimeError, ValueError):
            # RuntimeError: symlink loops on supported Python versions.
            return None
        if resolved.parent != base / sender or resolved.name != name:
            return None
        if not resolved.is_file():
            return None
        size = record.get("size")
        if (
            not isinstance(size, int)
            or isinstance(size, bool)
            or size < 1
            or size > MAX_FILE_BYTES
        ):
            return None
        sha256 = record.get("sha256")
        if not isinstance(sha256, str):
            return None
        try:
            # Read at most one byte past the recorded size so a file
            # replaced by something much larger is never loaded whole.
            with resolved.open("rb") as handle:
                data = handle.read(size + 1)
        except OSError:
            return None
        if len(data) != size:
            return None
        if hashlib.sha256(data).hexdigest() != sha256.lower():
            return None
        return data, name

    def tan_media(
        self, sha256: str, *, allow_draft: bool = False
    ) -> Optional[Tuple[bytes, str, str]]:
        """Return ``(bytes, mime, name)`` for a cached Tan image, or ``None``.

        The mime and name come from the signed post carrying the
        digest, so a stored file is always served with the type its
        author declared; a digest with no local post falls back to a
        generic name and ``application/octet-stream``.  The bytes are
        re-checked against the digest before serving.  A digest carried
        only by a saved draft is served the same way, but only when
        ``allow_draft`` is true: drafts are unpublished, so only the
        owner's own console — a local client, resolved through a
        trusted proxy's X-Forwarded-For when one is configured — may
        load a draft's image back for the composer.  A remote client
        that learned the digest from the drafts listing gets nothing
        for it; the peer fetch path still refuses unpublished uploads.
        """
        from .tangents.tan import (
            find_draft_by_image,
            find_post_by_image,
            init_db,
            media_path,
            media_requires_publication,
        )

        digest = str(sha256).strip().lower()
        if len(digest) != 64:
            return None
        try:
            bytes.fromhex(digest)
        except ValueError:
            return None
        # The media store lives next to the Tan database, so the
        # bridge resolves it from the DB path rather than the node's
        # data directory — the two are the same directory, but the DB
        # path is what the bridge already knows.
        stored = media_path(Path(self._tan_db_path()).parent, digest)
        if stored is None:
            return None
        try:
            data = stored.read_bytes()
        except OSError:
            return None
        if hashlib.sha256(data).hexdigest() != digest:
            return None
        mime = "application/octet-stream"
        name = f"tan-{digest[:12]}.img"
        try:
            conn = init_db(self._tan_db_path())
            try:
                post = find_post_by_image(conn, digest)
                draft = (
                    find_draft_by_image(conn, digest)
                    if post is None and allow_draft
                    else None
                )
            finally:
                conn.close()
        except Exception:  # pragma: no cover - a broken Tan DB must not block serving
            post = None
            draft = None
        if post is None and draft is None and media_requires_publication(stored):
            # A local upload whose post was never published stays private.
            return None
        carrier = post if post is not None else draft
        if carrier is not None:
            image = carrier.get("image") or {}
            if isinstance(image.get("mime"), str) and image["mime"]:
                mime = image["mime"]
            if isinstance(image.get("name"), str) and image["name"]:
                name = image["name"]
        return data, mime, name

    def tan_fetch_media(self, sha256: str, author: str) -> Dict[str, Any]:
        """Ask the node to fetch a Tan image in the background.

        Returns at once with ``{"accepted": True}`` — the transfer
        takes seconds to minutes on a mesh, so the console polls
        ``GET /api/tan/media/<sha256>`` until the bytes arrive.
        """
        digest = str(sha256).strip().lower()
        node = self.node
        key = (str(author), digest)
        with _MEDIA_FETCHES_INFLIGHT_LOCK:
            if key in _MEDIA_FETCHES_INFLIGHT:
                # The same image from the same author is already being fetched;
                # the console's polling picks it up when it lands.
                return {"accepted": True, "sha256": digest}
            _MEDIA_FETCHES_INFLIGHT.add(key)
        try:
            threading.Thread(
                target=self._fetch_media_in_background,
                args=(node, digest, author, key),
                name="tau-media-fetch",
                daemon=True,
            ).start()
        except Exception:
            with _MEDIA_FETCHES_INFLIGHT_LOCK:
                _MEDIA_FETCHES_INFLIGHT.discard(key)
            raise
        return {"accepted": True, "sha256": digest}

    @staticmethod
    def _fetch_media_in_background(
        node: Any, sha256: str, author: str, key: Tuple[str, str]
    ) -> None:
        try:
            node.fetch_tan_media(author, sha256, timeout=120.0)
        except Exception as exc:  # pragma: no cover - network dependent
            log.warning(
                "Background Tan media fetch for %s failed: %s", sha256[:8], exc
            )
        finally:
            with _MEDIA_FETCHES_INFLIGHT_LOCK:
                _MEDIA_FETCHES_INFLIGHT.discard(key)

    def messages_search(
        self,
        *,
        query: str,
        peer: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """Return stored messages matching a keyword, newest first.

        A case-insensitive substring match over the message text, over
        the same stored history the traffic view shows: :meth:`messages`
        already purges expired disappearing messages, hides blocked
        senders and annotates reactions, so search reuses it instead of
        re-reading the log.  An optional *peer* narrows to one peer by
        destination prefix or peer-name substring.  An empty query
        raises :class:`RequestError`, which the HTTP layer reports as a
        400; anything unexpected stays an exception and becomes a 500.
        """
        if not isinstance(query, str) or not query.strip():
            raise RequestError("search text must not be empty")
        needle = query.strip().casefold()
        # A search is an explicit lookup, so it still finds ignored
        # groups' posts — the same stored history the traffic view
        # shows, minus the default listing's ignore filter.
        items = self.messages(limit=-1, include_ignored=True)
        if peer is not None and peer.strip():
            target = peer.strip().casefold()
            items = [
                item
                for item in items
                if (item.get("peer") or "").casefold().startswith(target)
                or target in (item.get("peer_name") or "").casefold()
            ]
        matches = [
            item for item in items if needle in (item.get("text") or "").casefold()
        ]
        return matches[::-1][:limit] if limit > 0 else []

    def _inbox_reactions_by_target(self) -> Dict[str, List[Dict[str, Any]]]:
        """Node inbox reactions grouped by target, reloaded once per read.

        One reload serves the whole listing: reloading per message
        would take the cross-process lock and re-read ``inbox.json``
        once per history entry.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            return {}
        try:
            reactions = inbox.all_reactions()
        except Exception:  # pragma: no cover - defensive
            return {}
        by_target: Dict[str, List[Dict[str, Any]]] = {}
        for entry in reactions:
            target = entry.get("target")
            if isinstance(target, str) and target:
                by_target.setdefault(target, []).append(entry)
        return by_target

    def _own_hash(self) -> Optional[str]:
        """This node's destination hash, or ``None`` when unavailable.

        The read path serves stored history even when the node never
        started, and ``destination_hexhash`` raises on an unstarted
        node — ``getattr``'s default does not catch a property that
        raises — so the lookup is guarded here.
        """
        try:
            return getattr(self.node, "destination_hexhash", None)
        except Exception:
            return None

    def _group_poll_records(
        self, group_ids: Collection[str]
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Poll/vote/unvote/close inbox records for these groups, by wire id.

        One reload serves the whole listing, like
        :meth:`_inbox_reactions_by_target`: each record carries its
        derived ``poll`` tally when it is a poll.  The key covers the
        record's own id and every leg id, so both an inbound copy and
        an outbound leg resolve to the same record.  An unvote-only
        record carries no tally, but it still resolves: the feed
        item needs its marker so the unvote is hidden like a vote.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None or not group_ids:
            return {}
        groups = getattr(self.node, "groups", None)
        lineages = None
        read_ids = sorted(group_ids)
        if groups is not None:
            # A poll posted under a predecessor id tallies votes
            # recorded under its successor: read the whole verified
            # lineage, or a post-rename withdrawal never clears the
            # vote in the feed.
            lineages = {
                gid: groups.lineage_for(gid) for gid in sorted(group_ids)
            }
            read_ids = sorted(
                {gid for lineage in lineages.values() for gid in lineage}
            )
        try:
            history = inbox.list_messages(
                limit=None, group=read_ids, direction=None
            )
        except Exception:  # pragma: no cover - defensive
            return {}
        own_hash = self._own_hash()
        attach_group_poll_tallies(
            history, own_hash=own_hash, lineages=lineages
        )
        by_wire: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for record in history:
            if (
                record.get("poll_options") is None
                and record.get("poll_vote") is None
                and record.get("poll_unvote") is None
                and record.get("poll_close") is None
            ):
                continue
            group = str(record.get("group") or "")
            ids = [record.get("id")] + list(record.get("leg_ids") or [])
            for wire_id in ids:
                if isinstance(wire_id, str) and wire_id:
                    by_wire[(group, wire_id)] = record
        return by_wire

    def _dm_poll_records(
        self, peer_hashes: Collection[str]
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Poll/vote/close inbox records for these peers, by wire id.

        One reload serves the whole listing, like
        :meth:`_group_poll_records`: each record carries its derived
        ``poll`` tally when it is a poll.  The key is the peer plus
        the record's wire id, so both an inbound copy and the outbound
        record resolve to the same poll.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None or not peer_hashes:
            return {}
        history: List[Dict[str, Any]] = []
        for peer_hash in sorted(peer_hashes):
            try:
                history.extend(
                    inbox.list_messages(
                        limit=None, peer=peer_hash, direction=None
                    )
                )
            except Exception:  # pragma: no cover - defensive
                continue
        own_hash = self._own_hash()
        attach_dm_poll_tallies(history, own_hash=own_hash)
        by_wire: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for record in history:
            if (
                record.get("poll_options") is None
                and record.get("poll_vote") is None
                and record.get("poll_unvote") is None
                and record.get("poll_close") is None
            ):
                continue
            peer = str(record.get("destination") or "")
            wire_id = record.get("id")
            if peer and isinstance(wire_id, str) and wire_id:
                by_wire[(peer, wire_id)] = record
        return by_wire

    def _with_inbox_reactions(
        self,
        message: Dict[str, Any],
        by_target: Dict[str, List[Dict[str, Any]]],
        rosters: Optional[Dict[str, Optional[Set[str]]]] = None,
    ) -> Dict[str, Any]:
        """Overlay the node inbox's reaction state on one history entry.

        The bridge learns reactions live through its own node's callback,
        but a reaction made from another process (``tau react`` from the
        CLI) only lands in the shared ``inbox.json``.  The inbox is the
        durable authority — per reactor its entry wins over the bridge's
        live state (the two agree for live traffic; the inbox additionally
        holds the CLI-made ones, in ``sent_at`` order) — so every read of
        the history shows the current state.  A live push to an already
        open console tab for a CLI-made reaction is still a follow-up:
        this reconciles reads, not the SSE stream.

        *rosters* maps group ids to their pinned member sets (``None``
        when nothing is pinned): a stored reaction from a reactor who
        is not on the group's roster — stored before its target's copy
        arrived, or left behind when an authorization recheck or its
        cleanup failed — is dropped here, whether it was seeded live
        or overlaid from the inbox, so it is never displayed.
        """
        wire_id = message.get("wire_id")
        if wire_id:
            stored = by_target.get(wire_id)
            if stored:
                merged: Dict[str, Dict[str, Any]] = {
                    str(item.get("reactor")): dict(item)
                    for item in message.get("reactions") or []
                    if item.get("reactor")
                }
                for entry in stored:
                    reactor = str(entry.get("destination") or "")
                    if not reactor:
                        continue
                    if entry.get("reaction"):
                        merged[reactor] = {
                            "reactor": reactor,
                            "name": str(entry.get("from") or "unknown"),
                            "reaction": entry["reaction"],
                        }
                    else:
                        merged.pop(reactor, None)
                message["reactions"] = list(merged.values())
        group_id = message.get("group")
        if (
            isinstance(group_id, str)
            and group_id
            and rosters is not None
            and message.get("reactions")
        ):
            message["reactions"] = visible_reactions(
                message["reactions"], rosters.get(group_id)
            )
        return message

    def _inbox_pinned_ids(self, *, strict: bool = False) -> Set[str]:
        """Wire ids of pinned inbox messages, reloaded once per read.

        One reload serves the whole listing, like
        :meth:`_inbox_reactions_by_target`: the inbox is the durable
        authority for pins, so a pin made from another process (``tau
        pin`` from the CLI) shows up on the next read.

        A read failure is logged and treated as no pin overlay for the
        live stream; with ``strict`` it propagates, so the pinned view
        reports the error instead of an empty pin list.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            return set()
        try:
            pinned = inbox.list_messages(
                pinned_only=True, direction=None, limit=None
            )
        except Exception:
            if strict:
                raise
            log.warning("Could not read inbox pins", exc_info=True)
            return set()
        return {
            str(entry.get("id"))
            for entry in pinned
            if isinstance(entry.get("id"), str) and entry.get("id")
        }

    def _with_inbox_pinned(
        self, message: Dict[str, Any], pinned_ids: Set[str]
    ) -> Dict[str, Any]:
        """Mark one history entry pinned when the inbox has it pinned.

        Only pinned entries carry the flag — an absent ``pinned`` reads
        as unpinned, the same way an absent ``reactions`` reads as no
        reactions.  A live push to an already open console tab for a
        CLI-made pin is still a follow-up: this reconciles reads, not
        the SSE stream.
        """
        wire_id = message.get("wire_id")
        if wire_id and wire_id in pinned_ids:
            message["pinned"] = True
        return message

    def _inbox_annotated(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """Copy *message* with the inbox's reaction and pin overlays.

        The inbox is the durable authority for both, so a copy annotated
        here agrees with what :meth:`messages` serves — a pin made from
        the CLI, or a reaction recorded by the node, rides on the event
        too instead of being silently dropped from the payload.
        """
        by_target = self._inbox_reactions_by_target()
        pinned_ids = self._inbox_pinned_ids()
        groups = getattr(self.node, "groups", None)
        group_id = message.get("group")
        rosters: Dict[str, Optional[Set[str]]] = {}
        if groups is not None and isinstance(group_id, str) and group_id:
            rosters = pinned_rosters(groups, [group_id])
        return self._with_inbox_pinned(
            self._with_inbox_reactions(dict(message), by_target, rosters),
            pinned_ids,
        )

    def counts(self) -> Dict[str, int]:
        with self._lock:
            message_count = len(self._messages)
        return {"messages": message_count, "peers": len(self.peers())}

    def _stamp_unread(self, counts: Dict[str, Any]) -> Dict[str, Any]:
        """Attach the next revision to *counts* (caller holds ``_unread_lock``)."""
        self._unread_revision = max(time.time_ns(), self._unread_revision + 1)
        return dict(counts, revision=self._unread_revision)

    def _group_lineage(self, group_id: str) -> List[str]:
        """A group id plus its verified rename predecessors, current id first.

        Group posts keep the id they arrived under, so a renamed
        group's history spans its current id and every predecessor.
        The lineage comes from the store, which only keeps a
        predecessor whose live or retired record shares this group's
        creator — a claimed id from another creator is not history.
        An unknown id has no lineage: it stands alone.  Reading the
        store never breaks an unread call — a failure falls back to
        the id alone, exactly as the unknown case.
        """
        try:
            groups = getattr(self.node, "groups", None)
            if groups is None:
                return [group_id]
            return groups.lineage(group_id)
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read group store for lineage", exc_info=True)
            return [group_id]

    def _fold_group_counts(self, counts: Dict[str, Any]) -> Dict[str, Any]:
        """Fold predecessor unread counts into their successor's entry.

        ``per_group`` is keyed by the id each post arrived under, but
        the console only ever shows a group's current id — so a
        renamed group's older posts would inflate ``total`` with no
        badge to clear them from.  Fold each predecessor's count into
        its successor, so the badge on the current group covers the
        whole lineage.  ``total`` is unchanged: it is the sum of the
        same posts, just bucketed under the current id.
        """
        per_group = counts.get("per_group") or {}
        if not per_group:
            return counts
        try:
            groups = getattr(self.node, "groups", None)
            known = groups.list_groups() if groups is not None else []
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read group store for folding", exc_info=True)
            known = []
        successor: Dict[str, str] = {}
        for group in known:
            if not isinstance(group, dict):
                continue
            # Only verified predecessors fold: the store drops a
            # claimed id whose record belongs to another creator.  A
            # store read that fails for one group leaves its counts
            # under the predecessor's own id, still visible.
            try:
                lineage = groups.lineage(group["id"])
            except Exception:  # pragma: no cover - defensive
                log.debug("Could not read group lineage for folding", exc_info=True)
                continue
            for predecessor in lineage[1:]:
                successor[predecessor] = group["id"]
        folded: Dict[str, int] = {}
        for group_id, count in per_group.items():
            target = successor.get(group_id, group_id)
            folded[target] = folded.get(target, 0) + count
        if folded == per_group:
            return counts
        return dict(counts, per_group=folded)

    def unread(self) -> Dict[str, Any]:
        """Per-conversation unread counts from the node inbox.

        A node without an inbox (tests, embeds) simply has nothing
        unread; read state is local to this node either way.  An
        archived conversation never lights the badge, so its direct
        messages are excluded at the source — but the sender's group
        posts still count, since the group thread stays visible.  An
        ignored group's posts never light a badge either, so they are
        excluded too; the members' direct messages still count.  A
        muted conversation never lights a badge either, by the same
        per-side rule as archived and ignored.  Quiet hours silence
        every conversation at once, like a mute on the whole node, so
        no badge lights while the window is active.  A renamed group's
        posts count under its current id, so the badge on the group
        covers its whole history.
        """
        inbox = getattr(self.node, "inbox", None)
        with self._unread_lock:
            counts: Dict[str, Any] = {
                "per_peer": {},
                "per_group": {},
                "per_channel": {},
                "total": 0,
            }
            if inbox is not None:
                try:
                    muted_peers, muted_groups = self._muted_sets()
                    counts = inbox.unread_counts(
                        exclude_dm_from=self._archived_set() | muted_peers,
                        exclude_group=load_ignored_group_ids(
                            getattr(
                                self.node.config,
                                "ignored_groups_path",
                                None,
                            )
                        )
                        | muted_groups,
                        # Quiet hours silence every conversation at
                        # once, like a mute on the whole node.
                        quiet=quiet_hours_active(self._quiet_hours_path()),
                    )
                except Exception:  # pragma: no cover - defensive
                    log.debug("Could not read inbox unread counts", exc_info=True)
                else:
                    counts = self._fold_group_counts(counts)
            # Channels carry their own counts, outside the inbox: a
            # node always has a channel store, even without an inbox.
            counts["per_channel"] = self._channel_unread_counts()
            counts["total"] = int(counts.get("total", 0)) + sum(
                counts["per_channel"].values()
            )
            return self._stamp_unread(counts)

    def _channel_unread_counts(self) -> Dict[str, int]:
        """Per-channel unread counts, or ``{}`` when unreadable.

        A missing identity or an unreadable block-list fails closed
        to no channel counts rather than breaking the whole unread
        snapshot for the console.
        """
        try:
            return self._local_channel_app().unread_counts()
        except Exception:  # pragma: no cover - defensive
            log.debug("Could not read channel unread counts", exc_info=True)
            return {}

    def _readable_group_lineage(
        self, group_id: str, ignored: FrozenSet[str]
    ) -> List[str]:
        """A group's lineage minus its ignored predecessors.

        Ignored groups keep their own read state: opening the current
        group must never advance a hidden predecessor's cursor, or
        unignoring it later shows no unread history from before the
        rename — and marking unread must never move one either.  The
        current id always stays: its own read behavior does not change.
        """
        lineage = self._group_lineage(group_id)
        if not lineage:
            return lineage
        return [
            gid for gid in lineage if gid == lineage[0] or gid not in ignored
        ]

    def mark_read(
        self,
        peer: Optional[str] = None,
        *,
        group: Optional[str] = None,
        channel: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Advance the inbox read cursor for one conversation, or all.

        The console calls this when a conversation is opened, so its
        unread badge clears; other tabs learn from the ``unread`` SSE
        event.  ``peer`` names a DM conversation and ``group`` a group
        conversation; each advances only its own cursor, so opening a
        DM never consumes a group post from the same sender.  A group
        mark advances the whole rename lineage, so opening a renamed
        group clears its older posts too — except an ignored
        predecessor, whose read state stays frozen until it is
        unignored.  ``channel`` names a joined channel instead, and
        advances its read cursor to the newest stored message; a
        channel you have not joined is an error.  Read state never
        leaves this node.
        """
        inbox = getattr(self.node, "inbox", None)
        with self._unread_lock:
            counts: Dict[str, Any] = {
                "per_peer": {},
                "per_group": {},
                "per_channel": {},
                "total": 0,
            }
            if channel is not None:
                from .channels import ChannelError, clean_channel_name

                name = clean_channel_name(channel)
                try:
                    self._local_channel_app().mark_read(name)
                except ChannelError as exc:
                    raise WebBridgeError(str(exc)) from exc
            if inbox is not None:
                muted_peers, muted_groups = self._muted_sets()
                ignored = load_ignored_group_ids(
                    getattr(self.node.config, "ignored_groups_path", None)
                )
                if channel is None:
                    counts = inbox.mark_read(
                        peer=peer,
                        group=(
                            self._readable_group_lineage(group, ignored)
                            if group is not None
                            else None
                        ),
                        exclude_dm_from=self._archived_set() | muted_peers,
                        exclude_group=ignored | muted_groups,
                    )
                else:
                    # A channel mark clears only that channel: read the
                    # inbox counts without moving any cursor, so the
                    # response still carries the DM/group badges.
                    counts = inbox.unread_counts(
                        exclude_dm_from=self._archived_set() | muted_peers,
                        exclude_group=ignored | muted_groups,
                    )
                counts = self._fold_group_counts(counts)
            counts["per_channel"] = self._channel_unread_counts()
            counts["total"] = int(counts.get("total", 0)) + sum(
                counts["per_channel"].values()
            )
            stamped = self._stamp_unread(counts)
        if inbox is not None or channel is not None:
            self.bus.publish({"type": "unread", "unread": stamped})
        return stamped

    def mark_unread(
        self,
        peer: Optional[str] = None,
        *,
        group: Optional[str] = None,
        all: bool = False,
    ) -> Dict[str, Any]:
        """Move one conversation's read cursor back so it shows unread again.

        The console marks a conversation read when it is opened, so this
        is the way back — the mirror of :meth:`mark_read`, backed by
        :meth:`Inbox.mark_unread`.  By default the newest received message
        in the conversation becomes unread again; ``all=True`` clears the
        cursor so the whole conversation shows unread.  ``peer`` names a
        DM conversation and ``group`` a group conversation; a group mark
        covers the whole rename lineage, so a renamed group's older
        posts mark unread together — except an ignored predecessor,
        whose read state stays frozen until it is unignored.  Other
        tabs learn from the ``unread`` SSE event, exactly as they do
        for a mark-read.  Read receipts are untouched: a receipt
        already sent for a message stays sent, and only the local
        display cursor moves.  Raises :class:`ValueError` when the
        conversation has no stored messages to mark, or when the node
        has no inbox to mark them in.
        """
        inbox = getattr(self.node, "inbox", None)
        if inbox is None:
            raise ValueError("this node has no inbox to mark unread")
        with self._unread_lock:
            muted_peers, muted_groups = self._muted_sets()
            ignored = load_ignored_group_ids(
                getattr(self.node.config, "ignored_groups_path", None)
            )
            moved = inbox.mark_unread(
                peer,
                group=(
                    self._readable_group_lineage(group, ignored)
                    if group is not None
                    else None
                ),
                all=all,
                exclude_dm_from=self._archived_set() | muted_peers,
                exclude_group=ignored | muted_groups,
            )
            if moved is None:
                target = group if group is not None else peer
                raise ValueError(f"no stored messages in {target!r}")
            moved = self._fold_group_counts(moved)
            # Same shape as unread()/mark_read(): channel counts ride
            # along so every unread payload has per_channel.
            moved["per_channel"] = self._channel_unread_counts()
            moved["total"] = int(moved.get("total", 0)) + sum(
                moved["per_channel"].values()
            )
            stamped = self._stamp_unread(moved)
        self.bus.publish({"type": "unread", "unread": stamped})
        return stamped

    def snapshot(self, *, include_notes: bool = False) -> Dict[str, Any]:
        return {
            "node": self.node.info(),
            "peers": self.peers(include_notes=include_notes),
            "groups": self.groups(),
            "messages": self.messages(limit=200),
            "counts": self.counts(),
            "unread": self.unread(),
            "bridge": {
                "version": __version__,
                "web": self.web_dir is not None,
                "url": self.url,
                # Private notes are readable and writable only from a
                # loopback client; the console offers note editing only
                # when this is true.
                "notes_editable": include_notes,
            },
            "social": {
                "enabled": self._tan_app() is not None,
                "posts": self.tan_post_count(),
            },
        }

    def _append_message(
        self,
        *,
        direction: str,
        peer: Optional[str],
        peer_name: str,
        text: str,
        sent_at: float,
        received_at: float,
        status: str,
        rtt: Optional[float] = None,
        mail_id: Optional[str] = None,
        group: Optional[str] = None,
        group_name: Optional[str] = None,
        expires_at: Optional[float] = None,
        send_after: Optional[float] = None,
        wire_id: Optional[str] = None,
        delivered_via: Optional[str] = None,
        in_reply_to: Optional[Dict[str, Any]] = None,
        file: Optional[Dict[str, Any]] = None,
        poll_options: Optional[List[str]] = None,
        poll_multiple: Optional[bool] = None,
        poll_vote: Optional[Dict[str, Any]] = None,
        poll_unvote: Optional[Dict[str, Any]] = None,
        poll_close: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        contact: Optional[Dict[str, Any]] = None,
        save: bool = True,
        reject_removed_wire_id: bool = False,
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            if (
                reject_removed_wire_id
                and wire_id is not None
                and wire_id in self._removed_wire_ids
            ):
                # The entry was removed (by retraction or a console
                # delete) while this delivery callback was in flight;
                # appending now would resurrect it.  The check runs
                # under the same lock as the removal, so the two cannot
                # interleave.
                return None
            if direction == "out":
                if isinstance(group, str) and group:
                    # A group leg: keyed by the shared send time,
                    # like delete_sent_group — legs carry different
                    # wire ids, so no single id names the send.
                    if (group, float(sent_at)) in self._retracted_outbound_groups:
                        return None
                elif (
                    wire_id is not None
                    and wire_id in self._retracted_outbound_ids
                ):
                    # The send was retracted while its append was
                    # still in flight; appending now would resurrect
                    # it after a successful retraction.  The check
                    # runs under the same lock as the removal, so the
                    # two cannot interleave.
                    return None
            message = {
                "id": self._next_message_id,
                "direction": direction,
                "peer": peer,
                "peer_name": peer_name,
                "text": text,
                "sent_at": sent_at,
                "received_at": received_at,
                "status": status,
                "reactions": [],
            }
            if rtt is not None:
                message["rtt_ms"] = round(rtt * 1000.0, 2)
            if mail_id is not None:
                message["mail_id"] = mail_id
            if group is not None:
                message["group"] = group
                if group_name:
                    message["group_name"] = group_name
            if expires_at is not None:
                message["expires_at"] = expires_at
            if send_after is not None:
                message["send_after"] = send_after
            if wire_id is not None:
                message["wire_id"] = wire_id
                # A reaction may have arrived before this entry was
                # appended; apply the latest known state for it now.
                for entry in self._reaction_state:
                    if entry["target"] == wire_id and entry["reaction"]:
                        message["reactions"] = _with_reaction(
                            message["reactions"], entry["destination"], entry
                        )
            if delivered_via in ("direct", "lxmf"):
                message["delivered_via"] = delivered_via
            message["excerpt_hash"] = excerpt_hash(text)
            reply_to = clean_in_reply_to(in_reply_to)
            if reply_to is not None:
                message["in_reply_to"] = reply_to
            cleaned_file = _clean_stored_file(file) if file is not None else None
            if cleaned_file is not None:
                message["file"] = cleaned_file
            # A group poll, vote, unvote, or close rides on the console
            # entry itself, so the feed can render the tally and hide
            # the votes without another inbox lookup per entry.
            if poll_options is not None:
                message["poll_options"] = list(poll_options)
            if poll_options is not None and poll_multiple:
                message["poll_multiple"] = True
            if poll_vote is not None:
                message["poll_vote"] = dict(poll_vote)
            if poll_unvote is not None:
                message["poll_unvote"] = dict(poll_unvote)
            if poll_close is not None:
                message["poll_close"] = dict(poll_close)
            # A location pin rides on the console entry so the feed
            # can render it; a malformed pin drops instead of the
            # entry, like a malformed poll field above.
            cleaned_location = (
                clean_location(location) if location is not None else None
            )
            if cleaned_location is not None:
                message["location"] = cleaned_location
            # A shared contact card rides on the console entry so the
            # feed can render it; a malformed card drops instead of
            # the entry, like a malformed pin above.
            cleaned_contact = (
                clean_contact(contact) if contact is not None else None
            )
            if cleaned_contact is not None:
                message["contact"] = cleaned_contact
            self._next_message_id += 1
            self._messages.append(message)
        # A bulk caller (import mirroring) passes save=False and saves
        # once after the loop instead of once per entry.
        if save:
            self._save_messages()
        return message

    # -- static files ------------------------------------------------------

    def resolve_static(self, request_path: str) -> Optional[Path]:
        """Return a file inside ``web_dir`` for a URL path, or ``None``."""
        if self.web_dir is None:
            return None
        relative = unquote(request_path).lstrip("/")
        if not relative:
            relative = "index.html"
        base = self.web_dir
        try:
            candidate = (base / relative).resolve()
        except (OSError, ValueError):
            return None
        if candidate != base and base not in candidate.parents:
            return None
        if candidate.is_dir():
            candidate = candidate / "index.html"
        if candidate.is_file() and not _has_hidden_part(candidate, base):
            return candidate
        # Static export uses trailing slashes; fall back to the SPA entry point.
        if "." not in Path(relative).name:
            index = base / "index.html"
            if index.is_file():
                return index
        return None


def _has_hidden_part(path: Path, base: Path) -> bool:
    try:
        parts = path.relative_to(base).parts
    except ValueError:
        return True
    return any(part.startswith(".") for part in parts)


def _with_reaction(
    reactions: List[Dict[str, Any]], reactor: str, entry: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Return a message's reaction list with the reactor's choice set.

    Drops the reactor's previous entry; a retraction (empty token) leaves
    none, while a reaction appends one carrying the reactor's name.
    """
    kept = [item for item in reactions if item.get("reactor") != reactor]
    if entry["reaction"]:
        kept.append(
            {"reactor": reactor, "name": entry["from"], "reaction": entry["reaction"]}
        )
    return kept


def _backup_name(name: Any) -> str:
    """Node name made safe for a download filename.

    Keeps letters, digits and ``-_.``; anything else becomes ``-``.
    A name with nothing keepable falls back to ``node``.
    """
    cleaned = "".join(
        char if char.isascii() and (char.isalnum() or char in "-_.") else "-"
        for char in str(name or "")
    ).strip(".-")
    return cleaned[:64] or "node"


def _as_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    return default


def _effective_expires_at(response: Any, fallback: Optional[float]) -> Optional[float]:
    """The node's effective expiry for a send, or *fallback* when absent.

    A send with no explicit expiry may still expire by the
    per-conversation default; the node reports that value so the
    console record can carry it and be purged on time.
    """
    if not isinstance(response, dict):
        return fallback
    value = response.get("expires_at")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return fallback
    value = float(value)
    if not math.isfinite(value):
        return fallback
    return value


def file_arrival_text(record: Dict[str, Any]) -> str:
    """Feed line for a received file: name, size and short SHA-256.

    Shared by live file delivery and backup restore so both show the
    same entry for a file.  A forwarded file names its original
    sender first, so the attribution reads the same way a forwarded
    text does (``Forwarded from <name>:``) instead of arriving as a
    bare file from the forwarder.
    """
    forwarded_from = clean_forwarded_from_or_none(record.get("forwarded_from"))
    prefix = ""
    if forwarded_from is not None:
        prefix = f"Forwarded from {forwarded_from['name']}:\n"
    return (
        f"{prefix}Received file: {record.get('name')} "
        f"({record.get('size')} bytes, "
        f"sha256 {short_hash(str(record.get('sha256') or ''), 12)})"
    )


def _sent_file_text(
    name: str, size: int, forwarded_from: Optional[Dict[str, Any]]
) -> str:
    """Feed line for a sent file, naming the original sender when forwarded.

    A forward reads the same way a received forward does
    (``Forwarded from <name>:``) so the sender's feed keeps the
    attribution the removed text leg used to carry.
    """
    prefix = ""
    if forwarded_from is not None:
        prefix = f"Forwarded from {forwarded_from['name']}:\n"
    return f"{prefix}Sent file: {name} ({size} bytes)"


def _valid_expires_in(value: Any) -> bool:
    """True when ``value`` is a finite lifetime in (0, MAX_MAIL_TTL] seconds.

    Huge JSON integers overflow ``float()``, so the conversion is guarded
    here instead of raising past the 400 response.
    """
    try:
        seconds = float(value)
    except OverflowError:
        return False
    return math.isfinite(seconds) and 0 < seconds <= MAX_MAIL_TTL


def _valid_send_in(value: Any) -> bool:
    """True when ``value`` is a finite delay in (0, MAX_MAIL_TTL - 1h] seconds.

    The cap mirrors the CLI's ``tau send --delay`` limit: a scheduled
    message must leave at least an hour of delivery window before the
    30-day mail TTL. Huge JSON integers overflow ``float()`` and
    non-numeric values raise ``ValueError``, so the conversion is
    guarded here instead of raising past the 400 response.
    """
    try:
        seconds = float(value)
    except (OverflowError, ValueError):
        return False
    return math.isfinite(seconds) and 0 < seconds <= MAX_MAIL_TTL - 3600.0


def _valid_tan_expires_in(value: Any) -> bool:
    """True when ``value`` is a finite Tan post lifetime in (0, 7d] seconds.

    The cap mirrors the CLI's ``tau tan post --expire`` limit
    (``MAX_TAN_POST_EXPIRY``): a post cannot disappear later than the
    CLI allows. Huge JSON integers overflow ``float()``, so the
    conversion is guarded here instead of raising past the 400 response.
    """
    from .tangents.tan import MAX_TAN_POST_EXPIRY

    try:
        seconds = float(value)
    except OverflowError:
        return False
    return math.isfinite(seconds) and 0 < seconds <= MAX_TAN_POST_EXPIRY


def _valid_schedule_in(value: Any) -> bool:
    """True when ``value`` is a finite delay in (0, MAX_SCHEDULED_POST_DELAY] seconds.

    The cap mirrors the CLI's ``tau tan post --delay`` limit (7 days).
    Huge JSON integers overflow ``float()``, so the conversion is guarded
    here instead of raising past the 400 response.
    """
    from .scheduled_posts import MAX_SCHEDULED_POST_DELAY

    try:
        seconds = float(value)
    except OverflowError:
        return False
    return math.isfinite(seconds) and 0 < seconds <= MAX_SCHEDULED_POST_DELAY


# Bound for one typing POST: the link setup inside it is the slow part, and
# a typing event is stale once it is late, so it gets a short fixed budget.
_TYPING_TIMEOUT_SECONDS = 5.0


def _clamped_timeout(value: Any, default: float, maximum: float = 120.0) -> float:
    """Clamp a request ``timeout`` to [1.0, ``maximum``] seconds.

    Non-numeric, boolean, and non-finite values fall back to ``default``.
    Huge JSON integers overflow ``float()``, so the conversion is guarded
    here instead of raising past the handler.
    """
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return default
    try:
        seconds = float(value)
    except OverflowError:
        # An integer too large for a float is far above the cap — in
        # either direction, so the overflow path follows the same
        # bounds as the normal clamp.
        return maximum if value > 0 else 1.0
    if not math.isfinite(seconds):
        return default
    return max(1.0, min(seconds, maximum))


class _WebServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    bridge: WebBridge


class _WebHandler(BaseHTTPRequestHandler):
    server: _WebServer
    server_version = f"tau-web/{__version__}"
    protocol_version = "HTTP/1.1"

    # -- plumbing ----------------------------------------------------------

    @property
    def bridge(self) -> WebBridge:
        return self.server.bridge

    def _is_local_client(self) -> bool:
        """True when the request comes from the owner's own console.

        The socket peer is the client — unless it is a configured
        trusted proxy that sent an ``X-Forwarded-For`` header, in
        which case the real client is the last address of the last
        field, in wire order: the hop the proxy appended, since a
        visitor can prepend anything to the left of it — including a
        whole spoofed first field when the proxy appends a second one
        instead of extending the first. A present-but-empty header
        fails closed, and an untrusted peer's forwarding header is
        ignored entirely, so a spoofed header buys nothing.

        A trusted peer with no forwarding header is the owner's own
        console connecting directly: a correctly configured proxy
        always sends the header, and a loopback peer with none is
        indistinguishable from the owner, so it stays local. (That is
        also why the flag's docs require the proxy to send the header:
        a proxy that strips it leaves its visitors looking like the
        owner.) Without a trusted proxy configured, a loopback reverse
        proxy still looks like a loopback client — that is the hole
        #821 closes only once the operator names the proxy with
        ``--http-trusted-proxy``.
        """
        peer = self.client_address[0]
        try:
            peer_ip = ipaddress.ip_address(peer)
        except ValueError:
            return False
        if peer_ip in self.bridge.trusted_proxies:
            fields = self.headers.get_all("X-Forwarded-For") or []
            if not fields:
                return _is_loopback_client(peer)
            values = [
                part.strip()
                for field in fields
                for part in field.split(",")
                if part.strip()
            ]
            if not values:
                return False
            return _is_loopback_client(values[-1])
        return _is_loopback_client(peer)

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        log.debug("web %s - %s", self.address_string(), fmt % args)

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(HTTPStatus.NO_CONTENT)
        self._cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle(head_only=True)

    def do_GET(self) -> None:  # noqa: N802
        self._handle()

    def do_POST(self) -> None:  # noqa: N802
        self._handle()

    def _handle(self, *, head_only: bool = False) -> None:
        parsed = urlsplit(self.path)
        path = parsed.path
        try:
            if path.startswith("/api/"):
                if self.command == "POST" and not self._post_is_allowed():
                    self._send_error(
                        HTTPStatus.FORBIDDEN,
                        "cross-origin requests are not allowed",
                        head_only,
                    )
                    return
                self._handle_api(path, parse_qs(parsed.query), head_only)
            elif path == "/ws":
                if self.command == "GET" and not head_only:
                    self._serve_websocket()
                else:
                    self._send_error(
                        HTTPStatus.METHOD_NOT_ALLOWED,
                        "websocket upgrade required",
                        head_only,
                    )
            elif path == "/healthz":
                self._send_json({"ok": True, "version": __version__}, head_only)
            else:
                self._serve_static(path, head_only)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except RequestError as exc:
            self._send_error(HTTPStatus.BAD_REQUEST, str(exc), head_only)
        except WebBridgeError as exc:
            self._send_error(HTTPStatus.TOO_MANY_REQUESTS, str(exc), head_only)
        except Exception:  # pragma: no cover - defensive
            log.exception("Unhandled web request error")
            self._send_error(
                HTTPStatus.INTERNAL_SERVER_ERROR, "internal error", head_only
            )

    # -- API ---------------------------------------------------------------

    def _handle_api(
        self, path: str, query: Dict[str, List[str]], head_only: bool
    ) -> None:
        if path == "/api/events" and self.command == "GET" and not head_only:
            self._serve_events(query)
            return

        if self.command in ("GET", "HEAD"):
            if path == "/api/status":
                self._send_json(
                    self.bridge.snapshot(
                        include_notes=self._is_local_client()
                    ),
                    head_only,
                )
                return
            if path == "/api/peers":
                peers = self.bridge.peers(
                    include_notes=self._is_local_client()
                )
                self._send_json({"peers": peers, "count": len(peers)}, head_only)
                return
            if path == "/api/mesh":
                rows = self.bridge.mesh()
                self._send_json({"peers": rows, "count": len(rows)}, head_only)
                return
            if path == "/api/heard":
                heard = self.bridge.heard()
                self._send_json({"heard": heard, "count": len(heard)}, head_only)
                return
            if path == "/api/groups":
                groups = self.bridge.groups()
                self._send_json({"groups": groups, "count": len(groups)}, head_only)
                return
            if path == "/api/devices":
                # The list names issued offers by token, and a token
                # alone cannot redeem a bundle — but the offers and the
                # pairing itself are owner-only state, so this stays
                # loopback-only like the bundle download.
                if not self._is_local_client():
                    self._send_error(
                        HTTPStatus.FORBIDDEN,
                        "linked devices are only available from localhost",
                        head_only,
                    )
                    return
                try:
                    self._send_json(self.bridge.devices(), head_only)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/groups/left":
                self._send_json(self.bridge.left_groups(), head_only)
                return
            if path == "/api/groups/banned":
                target = query.get("group")
                if not target or not target[0].strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    banned = self.bridge.banned_group_members(target[0].strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(banned, head_only)
                return
            if path == "/api/broadcasts":
                broadcasts = self.bridge.list_broadcasts()
                self._send_json(
                    {"broadcasts": broadcasts, "count": len(broadcasts)},
                    head_only,
                )
                return
            if path == "/api/groups/join-requests":
                requests = self.bridge.join_requests()
                self._send_json(
                    {"requests": requests, "count": len(requests)}, head_only
                )
                return
            if path == "/api/groups/invite":
                target = query.get("group")
                if not target or not target[0].strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    status = self.bridge.group_invite_status(target[0].strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(status, head_only)
                return
            if path == "/api/messages":
                pinned_only = query.get("pinned") == ["1"]
                # A pinned view spans the whole console log, not just
                # the newest 200 the live feed shows: a pin from long
                # ago is exactly the one worth finding.
                limit = (
                    -1
                    if pinned_only
                    else _int_param(query, "limit", default=200, minimum=1, maximum=500)
                )
                # An explicit single-group lookup may ask for that
                # group's ignored posts: opening an ignored group
                # fetches its stored history this way. The default
                # listing keeps hiding ignored posts, and
                # include_ignored without a group is ignored, so the
                # feed can never leak them by accident.
                group_id = (query.get("group") or [None])[0]
                include_ignored = (
                    group_id is not None and query.get("include_ignored") == ["1"]
                )
                fetch_limit = -1 if group_id is not None else limit
                items = self.bridge.messages(
                    fetch_limit,
                    strict_pins=pinned_only,
                    include_ignored=include_ignored,
                )
                if group_id is not None:
                    # Slice after filtering: the window is the group's
                    # own newest messages, not the node's. A pinned
                    # view already spans the whole log (limit -1).
                    items = [
                        item
                        for item in items
                        if str(item.get("group") or "") == group_id
                    ]
                    if limit >= 0:
                        items = items[-limit:]
                if pinned_only:
                    items = [item for item in items if item.get("pinned")]
                self._send_json({"messages": items}, head_only)
                return
            if path == "/api/messages/requests":
                try:
                    requests = self.bridge.dm_requests()
                except DmRequestsError as exc:
                    # An unreadable store is an expected state, not a
                    # server fault: answer with its message instead of
                    # a 500 traceback on every console poll.
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                self._send_json(
                    {"requests": requests, "count": len(requests)}, head_only
                )
                return
            if path == "/api/beacons":
                try:
                    beacons = self.bridge.list_beacons()
                except BeaconsError as exc:
                    # A damaged beacons file is a server fault, not a
                    # bad request: answer with its message instead of
                    # a 500 traceback on every console poll.
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                self._send_json(beacons, head_only)
                return
            if path == "/api/conversations/archived":
                try:
                    result = self.bridge.archived_conversations()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/conversations/pinned":
                try:
                    result = self.bridge.pinned_conversations()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/messages/disappearing":
                # The full map names every locally configured conversation,
                # including peers absent from the registry, so it goes
                # only to the local machine, like the messages export.
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": "disappearing defaults are only available from localhost"
                            }
                        },
                        head_only,
                        403,
                    )
                    return
                try:
                    result = self.bridge.disappearing_defaults()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/messages/muted":
                # The full mute list names every muted conversation,
                # including peers absent from the registry, so a remote
                # client gets only the conversations its console lists.
                # Mutes stay settable from any client, so the console
                # can always show and undo them.
                visible_only = not self._is_local_client()
                try:
                    result = self.bridge.muted_conversations(
                        visible_only=visible_only
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/drafts":
                try:
                    result = self.bridge.list_drafts()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/reminders":
                try:
                    result = self.bridge.list_reminders()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/messages/export":
                # The full inbox backup goes only to the local machine,
                # even when the bridge is bound to a remote interface.
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": "messages export is only available from localhost"
                            }
                        },
                        head_only,
                        403,
                    )
                    return
                try:
                    document = self.bridge.messages_export()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(document, head_only)
                return
            if path.startswith("/api/files/"):
                parts = [
                    unquote(part) for part in path[len("/api/files/") :].split("/")
                ]
                if len(parts) != 2 or not parts[0] or not parts[1]:
                    self._send_json(
                        {"error": {"message": "not found"}}, head_only, 404
                    )
                    return
                self._handle_download_file(parts[0], parts[1], head_only)
                return
            if path.startswith("/api/tan/media/"):
                sha256 = unquote(path[len("/api/tan/media/") :])
                if not sha256 or "/" in sha256:
                    self._send_json(
                        {"error": {"message": "not found"}}, head_only, 404
                    )
                    return
                self._handle_tan_media(sha256, head_only)
                return
            if path == "/api/messages/search":
                limit = _int_param(query, "limit", default=100, minimum=1, maximum=200)
                text = (query.get("q") or [""])[0]
                peer = (query.get("peer") or [None])[0]
                try:
                    found = self.bridge.messages_search(
                        query=text, peer=peer, limit=limit
                    )
                except RequestError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"messages": found, "count": len(found)}, head_only)
                return
            if path == "/api/outbox":
                self._send_json(self.bridge.outbox(), head_only)
                return
            if path == "/api/settings":
                try:
                    self._send_json(self.bridge.settings(), head_only)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/profile":
                try:
                    self._send_json(self.bridge.own_profile(), head_only)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/settings/away-message":
                try:
                    self._send_json(self.bridge.away_message(), head_only)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/settings/quiet-hours":
                try:
                    self._send_json(self.bridge.quiet_hours(), head_only)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/backup":
                # The archive holds the node identity and peers.json —
                # which now stores private peer notes — so it goes only
                # to the local machine, like the messages export.
                if not self._is_local_client():
                    self._send_error(
                        HTTPStatus.FORBIDDEN,
                        "backup downloads are only available from localhost",
                        head_only,
                    )
                    return
                try:
                    result = self.bridge.backup()
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                except BackupError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 500
                    )
                    return
                archive = Path(result["path"])
                try:
                    self._send_file(archive, result["filename"], head_only)
                finally:
                    # The archive holds the node identity: never leave
                    # the temp file behind after the download.
                    self.bridge.finish_backup(archive)
            if path.startswith("/api/devices/bundle/"):
                # A pairing bundle holds the private identity: it goes
                # only to the local machine, like the backup archive.
                if not self._is_local_client():
                    self._send_error(
                        HTTPStatus.FORBIDDEN,
                        "pairing bundles are only available from localhost",
                        head_only,
                    )
                    return
                token = path[len("/api/devices/bundle/"):]
                try:
                    if head_only:
                        # A HEAD peeks without consuming the download.
                        staged, filename, _expires = self.bridge.device_bundle(
                            token
                        )
                    else:
                        # Claim before streaming, so a second concurrent
                        # GET gets a missing-bundle response instead of
                        # streaming the same single-use bundle twice.
                        staged, filename = self.bridge.claim_device_bundle(token)
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 404
                    )
                    return
                try:
                    self._send_file(
                        staged, filename, head_only, content_type="application/json"
                    )
                except FileNotFoundError:
                    # Only a missing file reads as gone: the open
                    # happens before any header is committed, so a
                    # permissions or I/O failure is not this case — it
                    # reaches the logged internal-error path instead.
                    # A missing file means a concurrent download already
                    # consumed the bundle, or shutdown deleted it.
                    self._send_json(
                        {
                            "error": {
                                "message": (
                                    "pairing bundle is no longer available; "
                                    "mint a new one"
                                )
                            }
                        },
                        head_only,
                        404,
                    )
                    return
                finally:
                    # The staged file is the only copy of the bundle:
                    # delete it after the download attempt, so a bundle
                    # never lingers in the temp directory — except on a
                    # HEAD, which must not consume the download.
                    if not head_only:
                        self.bridge.finish_claimed_device_bundle(staged)
                return
            if path == "/api/doctor":
                try:
                    self._send_json(self.bridge.doctor(), head_only)
                except WebBridgeError as exc:
                    # A check already in progress: 503, like the other
                    # bridge errors, so the caller retries instead of
                    # queueing another full scan.
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                return
            if path == "/api/outbox/held":
                self._send_json(self.bridge.held_mail(), head_only)
                return
            if path == "/api/allowlist":
                self._send_json(self.bridge.allowlist(), head_only)
                return
            if path == "/api/tan/timeline":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                include_all = _query_flag(query, "all")
                author = (query.get("author") or [None])[0]
                tag = (query.get("tag") or [None])[0]
                list_name = (query.get("list") or [None])[0]
                try:
                    posts = self.bridge.tan_timeline(
                        limit=limit,
                        include_all=include_all,
                        author=author,
                        tag=tag,
                        list_name=list_name,
                    )
                except Exception as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/lists":
                records = self.bridge.tan_lists()
                self._send_json(
                    {"lists": records, "count": len(records)}, head_only
                )
                return
            if path == "/api/tan/lists/members":
                name = (query.get("name") or [None])[0]
                if not name or not name.strip():
                    self._send_json(
                        {"error": {"message": "query 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    payload = self.bridge.tan_list_members(name.strip())
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(payload, head_only)
                return
            if path == "/api/tan/tags":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=100)
                entries = self.bridge.tan_tags(limit=limit)
                self._send_json(
                    {"tags": entries, "count": len(entries)}, head_only
                )
                return
            if path == "/api/tan/top":
                limit = _int_param(query, "limit", default=10, minimum=1, maximum=100)
                author = (query.get("author") or [None])[0]
                from .tangents.tan import TanError

                try:
                    posts = self.bridge.tan_top(limit=limit, author=author)
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/search":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                text = (query.get("q") or [""])[0]
                author = (query.get("author") or [None])[0]
                try:
                    posts = self.bridge.tan_search(
                        query=text, author=author, limit=limit
                    )
                except RequestError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/mentions":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                try:
                    posts = self.bridge.tan_mentions(limit=limit)
                except RequestError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/thread":
                ref = (query.get("ref") or [None])[0]
                if not ref or not ref.strip():
                    self._send_json(
                        {"error": {"message": "field 'ref' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    posts = self.bridge.tan_thread(ref.strip())
                except ValueError as exc:
                    # Only an invalid reference is a client error; an
                    # unexpected failure (a database error, say) must
                    # reach the server-error handler as a 500, so the
                    # console does not mistake it for a deleted anchor
                    # and close the thread.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/following":
                records = self.bridge.tan_following()
                self._send_json(
                    {"following": records, "count": len(records)}, head_only
                )
                return
            if path == "/api/tan/followers":
                records = self.bridge.tan_followers()
                self._send_json(
                    {"followers": records, "count": len(records)}, head_only
                )
                return
            if path == "/api/tan/authors":
                sort = (query.get("sort") or ["recent"])[0]
                limit = _int_param(query, "limit", default=50, minimum=1, maximum=200)
                offset = _int_param(
                    query, "offset", default=0, minimum=0, maximum=100000
                )
                try:
                    result = self.bridge.tan_authors(
                        sort=sort, limit=limit, offset=offset
                    )
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(
                    {
                        "authors": result["authors"],
                        "count": len(result["authors"]),
                        "total": result["total"],
                    },
                    head_only,
                )
                return
            if path == "/api/tan/suggest":
                limit = _int_param(query, "limit", default=5, minimum=1, maximum=50)
                suggestions = self.bridge.tan_suggest(limit=limit)
                self._send_json(
                    {"suggestions": suggestions, "count": len(suggestions)}, head_only
                )
                return
            if path == "/api/tan/export":
                scope = (query.get("scope") or ["mine"])[0]
                if scope not in ("mine", "all"):
                    self._send_json(
                        {"error": {"message": "query 'scope' must be 'mine' or 'all'"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    document = self.bridge.tan_export(all_authors=(scope == "all"))
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(document, head_only)
                return
            if path == "/api/tan/likes":
                from .tangents.tan import TanError

                target = (query.get("target") or [None])[0]
                try:
                    payload = self.bridge.tan_likers(target)
                except (TanError, ValueError) as exc:
                    # Only target validation is a client error; a
                    # database or storage failure falls through to
                    # _handle, which logs the traceback and answers 500.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(payload, head_only)
                return
            if path == "/api/tan/reposts":
                from .tangents.tan import TanError

                target = (query.get("target") or [None])[0]
                try:
                    payload = self.bridge.tan_reposters(target)
                except (TanError, ValueError) as exc:
                    # Only target validation is a client error; a
                    # database or storage failure falls through to
                    # _handle, which logs the traceback and answers 500.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(payload, head_only)
                return
            if path == "/api/tan/quotes":
                from .tangents.tan import TanError

                target = (query.get("target") or [None])[0]
                try:
                    payload = self.bridge.tan_quoters(target)
                except (TanError, ValueError) as exc:
                    # Only target validation is a client error; a
                    # database or storage failure falls through to
                    # _handle, which logs the traceback and answers 500.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(payload, head_only)
                return
            if path == "/api/tan/muted":
                records = self.bridge.tan_muted()
                self._send_json(
                    {"muted": records, "count": len(records)}, head_only
                )
                return
            if path == "/api/tan/muted-keywords":
                records = self.bridge.tan_muted_keywords()
                self._send_json(
                    {"muted_keywords": records, "count": len(records)},
                    head_only,
                )
                return
            if path == "/api/tan/followed-tags":
                records = self.bridge.tan_followed_tags()
                self._send_json(
                    {"followed_tags": records, "count": len(records)},
                    head_only,
                )
                return
            if path == "/api/tan/muted-tags":
                records = self.bridge.tan_muted_tags()
                self._send_json(
                    {"muted_tags": records, "count": len(records)},
                    head_only,
                )
                return

            if path == "/api/tan/saved":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                offset = _int_param(
                    query, "offset", default=0, minimum=0, maximum=100000
                )
                try:
                    result = self.bridge.tan_saved(limit=limit, offset=offset)
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to load saved Tan posts")
                    self._send_json(
                        {"error": {"message": "could not load saved posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {
                        "posts": result["posts"],
                        "count": len(result["posts"]),
                        "next_offset": result["next_offset"],
                    },
                    head_only,
                )
                return
            if path == "/api/tan/hidden":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                offset = _int_param(
                    query, "offset", default=0, minimum=0, maximum=100000
                )
                try:
                    result = self.bridge.tan_hidden(limit=limit, offset=offset)
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to load hidden Tan posts")
                    self._send_json(
                        {"error": {"message": "could not load hidden posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {
                        "posts": result["posts"],
                        "count": len(result["posts"]),
                        "next_offset": result["next_offset"],
                    },
                    head_only,
                )
                return
            if path == "/api/tan/pinned":
                limit = _int_param(query, "limit", default=30, minimum=1, maximum=200)
                offset = _int_param(
                    query, "offset", default=0, minimum=0, maximum=100000
                )
                try:
                    result = self.bridge.tan_pinned(limit=limit, offset=offset)
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to load pinned Tan posts")
                    self._send_json(
                        {"error": {"message": "could not load pinned posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {
                        "posts": result["posts"],
                        "count": len(result["posts"]),
                        "next_offset": result["next_offset"],
                    },
                    head_only,
                )
                return
            if path == "/api/tan/posts":
                limit = _int_param(query, "limit", default=100, minimum=1, maximum=500)
                posts = self.bridge.tan_posts(limit=limit)
                self._send_json({"posts": posts, "count": len(posts)}, head_only)
                return
            if path == "/api/tan/scheduled":
                try:
                    scheduled = self.bridge.tan_scheduled_posts()
                except Exception:
                    log.exception("failed to load scheduled Tan posts")
                    self._send_json(
                        {"error": {"message": "could not load scheduled posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {"scheduled": scheduled, "count": len(scheduled)}, head_only
                )
                return
            if path == "/api/tan/drafts":
                try:
                    drafts = self.bridge.tan_drafts()
                except Exception:
                    log.exception("failed to load saved Tan drafts")
                    self._send_json(
                        {"error": {"message": "could not load saved drafts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {"drafts": drafts, "count": len(drafts)}, head_only
                )
                return
            if path == "/api/tan/rules":
                from .tangents.tan import ENTRY_KINDS

                try:
                    rules = self.bridge.tan_rules()
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(
                    {"rules": rules, "available_kinds": list(ENTRY_KINDS)},
                    head_only,
                )
            if path == "/api/tan/verify":
                try:
                    report = self.bridge.tan_verify()
                except FileNotFoundError as exc:
                    # Expected state (no store yet). Anything else
                    # propagates to _handle, which logs the traceback
                    # and answers 500 instead of dressing an audit
                    # failure up as a client mistake.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(report, head_only)
                return
            if path == "/api/channels":
                channels = self.bridge.channel_list()
                self._send_json(
                    {"channels": channels, "count": len(channels)}, head_only
                )
                return
            if path == "/api/channels/messages":
                channel = query.get("channel", [None])[0]
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "query 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                limit = _int_param(query, "limit", default=20, minimum=1, maximum=50)
                try:
                    messages = self.bridge.channel_messages(channel, limit=limit)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(
                    {"channel": channel, "messages": messages, "count": len(messages)},
                    head_only,
                )
                return
            if path == "/api/channels/scheduled":
                channel = query.get("channel", [None])[0]
                try:
                    scheduled = self.bridge.channel_scheduled_messages(channel)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to load scheduled channel messages")
                    self._send_json(
                        {"error": {"message": "could not load scheduled messages"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json(
                    {"scheduled": scheduled, "count": len(scheduled)}, head_only
                )
                return
            if path == "/api/channels/topic":
                channel = query.get("channel", [None])[0]
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "query 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.channel_topic(channel)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/channels/pins":
                channel = query.get("channel", [None])[0]
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "query 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    pins = self.bridge.channel_pins(channel)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(
                    {"channel": channel, "pins": pins, "count": len(pins)},
                    head_only,
                )
                return
            if path == "/api/channels/search":
                channel = query.get("channel", [None])[0]
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "query 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                q = query.get("q", [None])[0]
                if not isinstance(q, str) or not q.strip():
                    self._send_json(
                        {"error": {"message": "query 'q' is required"}},
                        head_only,
                        400,
                    )
                    return
                limit = _int_param(query, "limit", default=20, minimum=1, maximum=50)
                try:
                    messages = self.bridge.channel_search(channel, q, limit=limit)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json(
                    {
                        "channel": channel,
                        "query": q.strip(),
                        "messages": messages,
                        "count": len(messages),
                    },
                    head_only,
                )
                return
            if path == "/api/pages":
                self._send_json(self.bridge.page_list(), head_only)
                return
            if path.startswith("/api/pages/"):
                parts = path[len("/api/pages/") :].split("/")
                if len(parts) != 3 or parts[1] != "files" or not parts[0] or not parts[2]:
                    self._send_json(
                        {"error": {"message": "not found"}}, head_only, 404
                    )
                    return
                self._handle_page_file(parts[0], parts[2], head_only)
                return
            self._send_json({"error": {"message": "not found"}}, head_only, 404)
            return

        if self.command == "POST":
            # Bulk imports write many entries with no per-request quota, so
            # they are accepted only from the local machine, even when the
            # bridge is bound to a remote interface.
            if path == "/api/messages/import" and not self._is_local_client():
                self._send_json(
                    {
                        "error": {
                            "message": "messages import is only accepted from localhost"
                        }
                    },
                    head_only,
                    403,
                )
                return
            if path == "/api/tan/import" and not self._is_local_client():
                self._send_json(
                    {"error": {"message": "tan import is only accepted from localhost"}},
                    head_only,
                    403,
                )
                return
            if path == "/api/bundle/import":
                if not self._is_local_client():
                    self._send_json(
                        {"error": {"message": "bundle import is only accepted from localhost"}},
                        head_only,
                        403,
                    )
                    return
                self._handle_bundle_import(head_only)
                return
            # A file send carries base64 bytes, a Tan post may carry a
            # base64 image, and an import carries a whole message history
            # or a whole signed chain, so each gets a larger body cap than
            # a chat message or a single action.  A quote may carry an
            # image too, immediate or scheduled, so both quote routes
            # get the file cap as well.  A draft may carry a base64
            # image too, so its save route gets the file cap as well.
            if path in (
                "/api/send-file",
                "/api/groups/send-file",
                "/api/broadcasts/send-file",
                "/api/tan/posts",
                "/api/tan/drafts",
                "/api/tan/quote",
                "/api/tan/schedule",
            ):
                limit = MAX_FILE_BODY_BYTES
            elif path in ("/api/messages/import", "/api/tan/import"):
                limit = MAX_IMPORT_BYTES
            else:
                limit = MAX_BODY_BYTES
            body = self._read_body(max_bytes=limit)
            if path == "/api/messages":
                self._handle_send(body, head_only)
                return
            if path == "/api/send-file":
                self._handle_send_file(body, head_only)
                return
            if path == "/api/groups/send-file":
                self._handle_send_group_file(body, head_only)
                return
            if path == "/api/broadcasts/send-file":
                self._handle_send_broadcast_file(body, head_only)
                return
            if path == "/api/react":
                self._handle_react(body, head_only)
                return
            if path == "/api/typing":
                self._handle_typing(body, head_only)
                return
            if path == "/api/beacons/start":
                self._handle_beacon_start(body, head_only)
                return
            if path == "/api/beacons/stop":
                self._handle_beacon_stop(body, head_only)
                return
            if path == "/api/beacons/position":
                self._handle_beacon_position(body, head_only)
                return
            if path == "/api/messages/delete":
                self._handle_delete_message(body, head_only)
                return
            if path == "/api/messages/edit":
                self._handle_edit_message(body, head_only)
                return
            if path == "/api/messages/retract":
                self._handle_retract_message(body, head_only)
                return
            if path == "/api/messages/forward":
                self._handle_forward_message(body, head_only)
                return
            if path == "/api/messages/pin":
                self._handle_pin_message(body, head_only, pinned=True)
                return
            if path == "/api/messages/unpin":
                self._handle_pin_message(body, head_only, pinned=False)
                return
            if path == "/api/messages/requests/accept":
                self._handle_accept_dm_request(body, head_only)
                return
            if path == "/api/messages/requests/decline":
                self._handle_decline_dm_request(body, head_only)
                return
            if path == "/api/messages/read":
                peer = body.get("peer")
                if peer is not None and (
                    not isinstance(peer, str) or not peer.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'peer' must be a peer hash"}},
                        head_only,
                        400,
                    )
                    return
                group = body.get("group")
                if group is not None and (
                    not isinstance(group, str) or not group.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'group' must be a group id"}},
                        head_only,
                        400,
                    )
                    return
                channel = body.get("channel")
                if channel is not None and (
                    not isinstance(channel, str) or not channel.strip()
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'channel' must be a channel name"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                targets = [
                    field
                    for field in (peer, group, channel)
                    if field is not None
                ]
                if len(targets) > 1:
                    self._send_json(
                        {
                            "error": {
                                "message": "pass 'peer', 'group' or 'channel', "
                                "not more than one"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    counts = self.bridge.mark_read(
                        peer.strip() if isinstance(peer, str) else None,
                        group=group.strip() if isinstance(group, str) else None,
                        channel=(
                            channel.strip()
                            if isinstance(channel, str)
                            else None
                        ),
                    )
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}},
                        head_only,
                        400,
                    )
                    return
                self._send_json({"ok": True, "unread": counts}, head_only)
                return
            if path == "/api/messages/unread":
                peer = body.get("peer")
                if peer is not None and (
                    not isinstance(peer, str) or not peer.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'peer' must be a peer hash"}},
                        head_only,
                        400,
                    )
                    return
                group = body.get("group")
                if group is not None and (
                    not isinstance(group, str) or not group.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'group' must be a group id"}},
                        head_only,
                        400,
                    )
                    return
                if (peer is None) == (group is None):
                    self._send_json(
                        {
                            "error": {
                                "message": "pass exactly one of 'peer' and 'group'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                mark_all = body.get("all", False)
                if not isinstance(mark_all, bool):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'all' must be a boolean"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    counts = self.bridge.mark_unread(
                        peer.strip() if isinstance(peer, str) else None,
                        group=group.strip() if isinstance(group, str) else None,
                        all=mark_all,
                    )
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                except OSError:
                    # The cursor moved in memory but could not be saved,
                    # so the mark did not land: say so instead of the
                    # generic 500, and leave the badge alone.
                    log.warning(
                        "Could not save the read state for mark-unread",
                        exc_info=True,
                    )
                    self._send_json(
                        {
                            "error": {
                                "message": (
                                    "could not save the read state; "
                                    "the conversation was not marked unread"
                                )
                            }
                        },
                        head_only,
                        503,
                    )
                    return
                self._send_json({"ok": True, "unread": counts}, head_only)
                return
            if path in (
                "/api/conversations/archive",
                "/api/conversations/unarchive",
            ):
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unarchive"):
                        result = self.bridge.unarchive_conversation(
                            target.strip()
                        )
                    else:
                        result = self.bridge.archive_conversation(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, PeerError) as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "archive": result}, head_only)
                return
            if path == "/api/conversations/pin":
                # ``pinned`` defaults to true: posting a target pins
                # it; posting ``"pinned": false`` unpins it.
                pinned = body.get("pinned", True)
                if not isinstance(pinned, bool):
                    self._send_json(
                        {"error": {"message": "field 'pinned' must be a boolean"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.set_pinned(
                        peer=body.get("peer"),
                        group=body.get("group"),
                        channel=body.get("channel"),
                        pinned=pinned,
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, PeerError) as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "pin": result}, head_only)
                return
            if path == "/api/messages/disappearing":
                try:
                    result = self.bridge.set_disappearing_default(
                        peer=body.get("peer"),
                        group=body.get("group"),
                        channel=body.get("channel"),
                        seconds=body.get("seconds"),
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "disappearing": result}, head_only)
                return
            if path == "/api/drafts":
                try:
                    draft = self.bridge.save_draft(
                        kind=body.get("kind"),
                        target=body.get("target"),
                        text=body.get("text"),
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "draft": draft}, head_only)
                return
            if path == "/api/reminders":
                try:
                    reminder = self.bridge.add_reminder(
                        body.get("id"),
                        in_seconds=body.get("in_seconds"),
                        at=body.get("at"),
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "reminder": reminder}, head_only)
                return
            if path == "/api/reminders/cancel":
                try:
                    cancelled = self.bridge.cancel_reminder(body.get("id"))
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "cancelled": cancelled}, head_only)
                return
            if path == "/api/drafts/delete":
                try:
                    result = self.bridge.delete_draft(
                        kind=body.get("kind"),
                        target=body.get("target"),
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/messages/mute":
                # ``muted`` defaults to true: posting a target mutes
                # it; posting ``"muted": false`` unmutes it.
                muted = body.get("muted", True)
                if not isinstance(muted, bool):
                    self._send_json(
                        {"error": {"message": "field 'muted' must be a boolean"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.set_muted(
                        peer=body.get("peer"),
                        group=body.get("group"),
                        channel=body.get("channel"),
                        muted=muted,
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "mute": result}, head_only)
                return
            if path == "/api/messages/import":
                try:
                    result = self.bridge.messages_import(body)
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "import": result}, head_only)
                return
            if path == "/api/outbox/cancel":
                self._handle_outbox_cancel(body, head_only)
                return
            if path == "/api/outbox/edit":
                self._handle_outbox_edit(body, head_only)
                return
            if path == "/api/settings":
                self._handle_settings(body, head_only)
                return
            if path == "/api/profile":
                try:
                    result = self.bridge.set_own_profile(
                        name=body.get("name"),
                        bio=body.get("bio"),
                        avatar=body.get("avatar"),
                        links=body.get("links"),
                    )
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "profile": result}, head_only)
                return
            if path == "/api/settings/away-message":
                try:
                    result = self.bridge.set_away_message(
                        enabled=body.get("enabled"),
                        message=body.get("message"),
                    )
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json(
                    {"ok": True, "away_message": result}, head_only
                )
                return
            if path == "/api/settings/quiet-hours":
                try:
                    result = self.bridge.set_quiet_hours(
                        enabled=body.get("enabled"),
                        start=body.get("start"),
                        end=body.get("end"),
                    )
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json(
                    {"ok": True, "quiet_hours": result}, head_only
                )
                return
            if path == "/api/groups":
                try:
                    group = self.bridge.create_group(
                        body.get("name"),
                        body.get("members"),
                        secret=body.get("secret", False),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "group": group}, head_only)
                return
            if path == "/api/devices/pair":
                # Minting a bundle hands out the private identity, so
                # only the local machine may do it — like the backup
                # and private-note endpoints.
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": (
                                    "pairing bundles are only available "
                                    "from localhost"
                                )
                            }
                        },
                        head_only,
                        403,
                    )
                    return
                history = body.get("history", True)
                if not isinstance(history, bool):
                    self._send_json(
                        {"error": {"message": "field 'history' must be a boolean"}},
                        head_only,
                        400,
                    )
                    return
                ttl_seconds = body.get(
                    "ttl_seconds", DEFAULT_PAIRING_TTL_SECONDS
                )
                if (
                    isinstance(ttl_seconds, bool)
                    or not isinstance(ttl_seconds, (int, float))
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'ttl_seconds' must be a number"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.pair_device(
                        history=history, ttl_seconds=ttl_seconds
                    )
                except (ValueError, DevicesError) as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/devices/revoke":
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": (
                                    "linked devices are only available "
                                    "from localhost"
                                )
                            }
                        },
                        head_only,
                        403,
                    )
                    return
                token = body.get("token")
                if not isinstance(token, str) or not token.strip():
                    self._send_json(
                        {"error": {"message": "field 'token' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    revoked = self.bridge.revoke_device_offer(token.strip())
                except (ValueError, DevicesError) as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                self._send_json({"ok": True, "revoked": revoked}, head_only)
                return
            if path == "/api/groups/delete":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    deleted = self.bridge.delete_group(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "deleted": deleted}, head_only)
                return
            if path == "/api/broadcasts":
                try:
                    broadcast = self.bridge.create_broadcast(
                        body.get("name"), body.get("members")
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "broadcast": broadcast}, head_only)
                return
            if path == "/api/broadcasts/delete":
                target = body.get("broadcast")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'broadcast' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    deleted = self.bridge.delete_broadcast(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **deleted}, head_only)
                return
            if path == "/api/broadcasts/rename":
                target = body.get("broadcast")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'broadcast' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    renamed = self.bridge.rename_broadcast(
                        target.strip(), body.get("new_name")
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **renamed}, head_only)
                return
            if path == "/api/broadcasts/send":
                target = body.get("broadcast")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'broadcast' is required"}},
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if not isinstance(text, str):
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                timeout = body.get("timeout")
                if timeout is None:
                    timeout = 20.0
                if (
                    not isinstance(timeout, (int, float))
                    or isinstance(timeout, bool)
                ):
                    timeout = 20.0
                timeout = max(1.0, min(float(timeout), 120.0))
                try:
                    result = self.bridge.send_broadcast(
                        target.strip(), text, timeout=timeout
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/groups/leave":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    left = self.bridge.leave_group(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **left}, head_only)
                return
            if path == "/api/groups/rejoin":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    rejoined = self.bridge.rejoin_group(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **rejoined}, head_only)
                return
            if path == "/api/groups/ignore":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    ignored = self.bridge.ignore_group(target.strip())
                except IgnoredGroupsError as exc:
                    # Stored ignore data is damaged: the request was
                    # valid, so this is a server failure, not a 400.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 500)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **ignored}, head_only)
                return
            if path == "/api/groups/unignore":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    unignored = self.bridge.unignore_group(target.strip())
                except IgnoredGroupsError as exc:
                    # Stored ignore data is damaged: the request was
                    # valid, so this is a server failure, not a 400.
                    self._send_json({"error": {"message": str(exc)}}, head_only, 500)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **unignored}, head_only)
                return
            if path in (
                "/api/groups/add-member",
                "/api/groups/remove-member",
            ):
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    changed = self.bridge.change_group_members(
                        target.strip(),
                        body.get("members"),
                        adding=(path == "/api/groups/add-member"),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **changed}, head_only)
                return
            if path in (
                "/api/groups/ban",
                "/api/groups/unban",
            ):
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                peer = body.get("peer")
                if not isinstance(peer, str) or not peer.strip():
                    self._send_json(
                        {"error": {"message": "field 'peer' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/groups/ban":
                        changed = self.bridge.ban_group_member(
                            target.strip(), peer.strip()
                        )
                    else:
                        changed = self.bridge.unban_group_member(
                            target.strip(), peer.strip()
                        )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **changed}, head_only)
                return
            if path in (
                "/api/groups/approve-join",
                "/api/groups/deny-join",
            ):
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                peer = body.get("peer")
                if not isinstance(peer, str) or not peer.strip():
                    self._send_json(
                        {"error": {"message": "field 'peer' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/groups/approve-join":
                        decided = self.bridge.approve_join_request(
                            target.strip(), peer.strip()
                        )
                    else:
                        decided = self.bridge.deny_join_request(
                            target.strip(), peer.strip()
                        )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **decided}, head_only)
                return
            if path == "/api/groups/invite":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    minted = self.bridge.mint_group_invite(
                        target.strip(), body.get("mode")
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **minted}, head_only)
                return
            if path == "/api/groups/invite/revoke":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    revoked = self.bridge.revoke_group_invites(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **revoked}, head_only)
                return
            if path == "/api/groups/join":
                link = body.get("link")
                if not isinstance(link, str) or not link.strip():
                    self._send_json(
                        {"error": {"message": "field 'link' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    joined = self.bridge.join_group_via_link(link.strip())
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                except MailboxError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **joined}, head_only)
                return
            if path == "/api/groups/rename":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                name = body.get("name")
                if not isinstance(name, str) or not name.strip():
                    self._send_json(
                        {"error": {"message": "field 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    renamed = self.bridge.rename_group(
                        target.strip(), name.strip()
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **renamed}, head_only)
                return
            if path == "/api/groups/topic":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                topic = body.get("topic")
                clear = body.get("clear") is True
                if topic is not None and not isinstance(topic, str):
                    self._send_json(
                        {"error": {"message": "field 'topic' must be text"}},
                        head_only,
                        400,
                    )
                    return
                if clear and topic is not None:
                    self._send_json(
                        {
                            "error": {
                                "message": "pass a topic or clear, not both"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if not clear and topic is None:
                    self._send_json(
                        {"error": {"message": "field 'topic' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    updated = self.bridge.set_group_topic(
                        target.strip(), topic=topic, clear=clear
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **updated}, head_only)
                return
            if path == "/api/groups/announcements":
                target = body.get("group")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                announcements_only = body.get("announcements_only")
                if not isinstance(announcements_only, bool):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'announcements_only' must be true or false"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    updated = self.bridge.set_group_announcements(
                        target.strip(),
                        announcements_only=announcements_only,
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except OSError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **updated}, head_only)
                return
            if path in ("/api/groups/vote", "/api/groups/close-poll"):
                target = body.get("group")
                poll_ref = body.get("poll")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'group' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(poll_ref, str) or not poll_ref.strip():
                    self._send_json(
                        {"error": {"message": "field 'poll' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/groups/vote":
                        messages, response = self.bridge.send_group_poll_vote(
                            target.strip(), poll_ref.strip(), body.get("option")
                        )
                    else:
                        messages, response = self.bridge.close_group_poll(
                            target.strip(), poll_ref.strip()
                        )
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                except MailboxError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(
                    {
                        "ok": bool(response.get("ok", True)),
                        "messages": messages,
                        "response": response,
                    },
                    head_only,
                )
                return
            if path in (
                "/api/dm/vote",
                "/api/dm/unvote",
                "/api/dm/close-poll",
            ):
                target = body.get("to")
                poll_ref = body.get("poll")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'to' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(poll_ref, str) or not poll_ref.strip():
                    self._send_json(
                        {"error": {"message": "field 'poll' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/dm/vote":
                        messages, response = self.bridge.send_dm_poll_vote(
                            target.strip(), poll_ref.strip(), body.get("option")
                        )
                    elif path == "/api/dm/unvote":
                        messages, response = self.bridge.send_dm_poll_unvote(
                            target.strip(), poll_ref.strip()
                        )
                    else:
                        messages, response = self.bridge.close_dm_poll(
                            target.strip(), poll_ref.strip()
                        )
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                except MailboxError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json(
                    {
                        "ok": bool(response.get("ok", True)),
                        "messages": messages,
                        "response": response,
                    },
                    head_only,
                )
                return
            if path == "/api/outbox/retry":
                self._handle_outbox_retry(body, head_only)
                return
            if path == "/api/outbox/drop-held":
                self._handle_outbox_drop_held(body, head_only)
                return
            if path == "/api/ping":
                self._handle_ping(body, head_only)
                return
            if path == "/api/info":
                self._handle_info(body, head_only)
                return
            if path == "/api/peers/forget":
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.forget_peer(
                        target.strip(), force=body.get("force") is True
                    )
                except PeerForgetBlocked as exc:
                    self._send_json(
                        {
                            "error": {
                                "message": str(exc),
                                "code": exc.code,
                                "queued": exc.queued,
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                except (ValueError, PeerError) as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json(result, head_only)
                return
            if path in (
                "/api/allowlist/add",
                "/api/allowlist/remove",
                "/api/allowlist/set-enabled",
            ):
                self._handle_allowlist(body, head_only, path.rsplit("/", 1)[1])
                return
            if path == "/api/peers/safety-number":
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.peers_safety_number(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except PeerError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "safety_number": result}, head_only)
                return
            if path == "/api/peers/verify":
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.peers_verify(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except PeerError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "verify": result}, head_only)
                return
            if path == "/api/peers/add":
                destination_hash = body.get("destination_hash")
                if not isinstance(destination_hash, str) or not destination_hash.strip():
                    self._send_json(
                        {"error": {"message": "field 'destination_hash' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.add_peer(destination_hash.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, PeerError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                self._send_json({"ok": True, "peer": result}, head_only)
                return
            if path in ("/api/peers/block", "/api/peers/unblock"):
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unblock"):
                        result = self.bridge.unblock_peer(target.strip())
                    else:
                        result = self.bridge.block_peer(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "block": result}, head_only)
                return
            if path == "/api/announce":
                self.bridge.announce()
                self._send_json({"ok": True}, head_only)
                return
            if path == "/api/backup/verify":
                # The result names the archive, node and destination —
                # and the archive holds the node identity — so it goes
                # only to the local machine, like the backup download.
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": "backup verification is only available from localhost"
                            }
                        },
                        head_only,
                        403,
                    )
                    return
                try:
                    result = self.bridge.verify_latest_auto_backup()
                except WebBridgeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 503
                    )
                    return
                except BackupError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 500
                    )
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/id/rename":
                name = body.get("name")
                if not isinstance(name, str) or not name.strip():
                    self._send_json(
                        {"error": {"message": "field 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.id_rename(name)
                except ValueError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                except NodeError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 502
                    )
                    return
                self._send_json(result, head_only)
                return
            if path == "/api/peers/alias":
                destination = body.get("destination") or body.get("target")
                if not isinstance(destination, str) or not destination.strip():
                    self._send_json(
                        {"error": {"message": "field 'destination' is required"}},
                        head_only,
                        400,
                    )
                    return
                alias = body.get("alias")
                if alias is not None and not isinstance(alias, str):
                    self._send_json(
                        {"error": {"message": "field 'alias' must be a string"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    peer = self.bridge.set_peer_alias(
                        destination.strip(), alias
                    )
                except PeerError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "peer": peer}, head_only)
                return
            if path == "/api/peers/note":
                # Private notes are owner-only: a remote console can be
                # opened without authentication, so only the local
                # machine may write them — like the backup/export
                # endpoints, which are loopback-only for the same reason.
                if not self._is_local_client():
                    self._send_json(
                        {
                            "error": {
                                "message": "peer notes are only available from localhost"
                            }
                        },
                        head_only,
                        HTTPStatus.FORBIDDEN,
                    )
                    return
                destination = body.get("destination") or body.get("target")
                if not isinstance(destination, str) or not destination.strip():
                    self._send_json(
                        {"error": {"message": "field 'destination' is required"}},
                        head_only,
                        400,
                    )
                    return
                note = body.get("note")
                if note is not None and not isinstance(note, str):
                    self._send_json(
                        {"error": {"message": "field 'note' must be a string"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    peer = self.bridge.set_peer_note(
                        destination.strip(), note
                    )
                except PeerError as exc:
                    self._send_json(
                        {"error": {"message": str(exc)}}, head_only, 400
                    )
                    return
                self._send_json({"ok": True, "peer": peer}, head_only)
                return
            if path.startswith("/api/tan/media/") and path.endswith("/fetch"):
                sha256 = unquote(
                    path[len("/api/tan/media/") : -len("/fetch")]
                ).strip("/")
                author = body.get("author")
                if (
                    not isinstance(sha256, str)
                    or len(sha256) != 64
                    or not isinstance(author, str)
                    or len(author.strip()) != 32
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "a 64 character image sha256 and a "
                                "32 character author hash are required"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    bytes.fromhex(sha256)
                    bytes.fromhex(author.strip())
                except ValueError:
                    self._send_json(
                        {"error": {"message": "sha256 and author must be hex"}},
                        head_only,
                        400,
                    )
                    return
                result = self.bridge.tan_fetch_media(sha256, author.strip())
                self._send_json(result, head_only, HTTPStatus.ACCEPTED)
                return
            if path == "/api/tan/posts":
                text = body.get("text")
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                reply_to = body.get("reply_to")
                if reply_to is not None and (
                    not isinstance(reply_to, str) or not reply_to.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'reply_to' must be a post hash"}},
                        head_only,
                        400,
                    )
                    return
                expires_in = body.get("expires_in")
                if expires_in is not None:
                    if (
                        not isinstance(expires_in, (int, float))
                        or isinstance(expires_in, bool)
                        or not _valid_tan_expires_in(expires_in)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'expires_in' must be a number of "
                                    "seconds (0 < expires_in <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                image = body.get("image")
                if image is not None and not isinstance(image, (str, dict)):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image' must be a base64 data URL or an object with a sha256"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                image_alt = body.get("image_alt")
                if image_alt is not None and not isinstance(image_alt, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' must be a string"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if image is None and image_alt is not None and image_alt.strip():
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' requires an 'image'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                location = body.get("location")
                if location is not None:
                    if not isinstance(location, dict) or (
                        clean_location(location) is None
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'location' must be an "
                                    "object with latitude -90..90 and "
                                    "longitude -180..180"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                contact = body.get("contact")
                if contact is not None:
                    if not isinstance(contact, dict):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be an object "
                                    "with a name and a destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if clean_contact(contact) is None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be a card "
                                    "with a name and a 32-character hex "
                                    "destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                try:
                    post = self.bridge.tan_post(
                        text,
                        reply_to=reply_to,
                        expires_in=(
                            float(expires_in) if expires_in is not None else None
                        ),
                        image=image,
                        image_alt=image_alt,
                        location=location,
                        contact=contact,
                        # A descriptor names bytes the caller may
                        # never have held — the drafts listing hands
                        # digests to any remote client — so only a
                        # local client may publish a draft-only
                        # image by reference; anyone else must send
                        # the bytes.  Saving a draft by descriptor
                        # stays open to remote clients: the draft
                        # itself never leaves the node.
                        allow_descriptor=self._is_local_client(),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "post": post}, head_only)
                return
            if path == "/api/tan/schedule":
                kind = body.get("kind")
                if kind is not None and kind not in ("repost", "quote"):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'kind' must be 'repost' or 'quote'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                target_post = body.get("target_post")
                if kind is not None:
                    if not isinstance(target_post, str) or not target_post.strip():
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'target_post' is required to "
                                    "schedule a repost or quote"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                elif target_post is not None:
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'target_post' needs kind "
                                "'repost' or 'quote'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if kind == "repost":
                    # A repost carries no text; an absent text is fine,
                    # a non-string one is a client bug, and a non-empty
                    # one would be silently dropped.
                    if text is not None and not isinstance(text, str):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'text' must be a string"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if isinstance(text, str) and text.strip():
                        self._send_json(
                            {
                                "error": {
                                    "message": "a scheduled repost carries no text"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    text = ""
                elif not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                reply_to = body.get("reply_to")
                if reply_to is not None and (
                    not isinstance(reply_to, str) or not reply_to.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'reply_to' must be a post hash"}},
                        head_only,
                        400,
                    )
                    return
                if kind is not None and reply_to is not None:
                    self._send_json(
                        {
                            "error": {
                                "message": "a scheduled repost or quote cannot "
                                "be a reply"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                send_in = body.get("send_in")
                if (
                    not isinstance(send_in, (int, float))
                    or isinstance(send_in, bool)
                    or not _valid_schedule_in(send_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'send_in' must be a number of "
                                "seconds (0 < send_in <= 604800)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                expires_in = body.get("expires_in")
                if kind is not None and expires_in is not None:
                    self._send_json(
                        {
                            "error": {
                                "message": "a scheduled repost or quote cannot "
                                "expire"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if expires_in is not None:
                    # A scheduled post's expiry shares the 7d queue cap
                    # (see schedule_post): it cannot outlive the furthest
                    # it may be queued.
                    if (
                        not isinstance(expires_in, (int, float))
                        or isinstance(expires_in, bool)
                        or not _valid_schedule_in(expires_in)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'expires_in' must be a number "
                                    "of seconds (0 < expires_in <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if float(send_in) >= float(expires_in):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'send_in' must be shorter than "
                                    "'expires_in' — the post would expire before "
                                    "it is published"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                close_after = body.get("close_after")
                if close_after is not None:
                    # A close deadline shares the 7d cap (see
                    # schedule_poll) and only applies to a poll: the
                    # bridge refuses it for any other kind, and the
                    # store refuses a deadline at or past the expiry.
                    if (
                        not isinstance(close_after, (int, float))
                        or isinstance(close_after, bool)
                        or not _valid_schedule_in(close_after)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'close_after' must be a number "
                                    "of seconds (0 < close_after <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                poll_options = body.get("poll_options")
                if poll_options is not None:
                    # A poll is a top-level entry: it cannot be a reply,
                    # and its options are fixed at schedule time.
                    if reply_to is not None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "a scheduled poll cannot be a reply"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if (
                        not isinstance(poll_options, list)
                        or not 2 <= len(poll_options) <= 8
                        or any(
                            not isinstance(option, str) or not option.strip()
                            for option in poll_options
                        )
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'poll_options' must be a list "
                                    "of 2-8 non-empty strings"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                image = body.get("image")
                if image is not None and not isinstance(image, (str, dict)):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image' must be a base64 data URL or an object with a sha256"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                image_alt = body.get("image_alt")
                if image_alt is not None and not isinstance(image_alt, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' must be a string"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if image is None and image_alt is not None and image_alt.strip():
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' requires an 'image'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                location = body.get("location")
                if location is not None and not isinstance(location, dict):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'location' must be an object "
                                "with latitude -90..90 and longitude -180..180"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                contact = body.get("contact")
                if contact is not None:
                    if not isinstance(contact, dict):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be an object "
                                    "with a name and a destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if clean_contact(contact) is None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be a card "
                                    "with a name and a 32-character hex "
                                    "destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                try:
                    scheduled = self.bridge.tan_schedule_post(
                        text,
                        reply_to=reply_to,
                        send_in=float(send_in),
                        expires_in=(
                            float(expires_in) if expires_in is not None else 0.0
                        ),
                        close_after=(
                            float(close_after) if close_after is not None else 0.0
                        ),
                        kind=kind,
                        target_post=target_post,
                        poll_options=poll_options,
                        image=image,
                        image_alt=image_alt,
                        location=location,
                        contact=contact,
                        # Same bar as publishing: only a local
                        # client may schedule a draft-only image by
                        # descriptor; a remote client must send the
                        # bytes.
                        allow_descriptor=self._is_local_client(),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "scheduled": scheduled}, head_only)
                return
            if path == "/api/tan/cancel-scheduled":
                target = body.get("id") or body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'id' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.tan_cancel_scheduled_post(target.strip())
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/tan/edit-scheduled":
                target = body.get("id") or body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'id' is required"}},
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if text is not None and (
                    not isinstance(text, str) or not text.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'text' must be non-empty"}},
                        head_only,
                        400,
                    )
                    return
                send_in = body.get("send_in")
                if send_in is not None and (
                    not isinstance(send_in, (int, float))
                    or isinstance(send_in, bool)
                    or not _valid_schedule_in(send_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'send_in' must be a number of "
                                "seconds (0 < send_in <= 604800)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if text is None and send_in is None:
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'text' and/or 'send_in' is required"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    scheduled = self.bridge.tan_edit_scheduled_post(
                        target.strip(),
                        text=text,
                        send_in=(
                            float(send_in) if send_in is not None else None
                        ),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "scheduled": scheduled}, head_only)
                return
            if path == "/api/tan/drafts":
                text = body.get("text")
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                reply_to = body.get("reply_to")
                if reply_to is not None and (
                    not isinstance(reply_to, str) or not reply_to.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'reply_to' must be a post hash"}},
                        head_only,
                        400,
                    )
                    return
                expires_in = body.get("expires_in")
                if expires_in is not None:
                    if (
                        not isinstance(expires_in, (int, float))
                        or isinstance(expires_in, bool)
                        or not _valid_tan_expires_in(expires_in)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'expires_in' must be a number of "
                                    "seconds (0 < expires_in <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                image = body.get("image")
                if image is not None and not isinstance(image, (str, dict)):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image' must be a base64 data URL or an object with a sha256"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                image_alt = body.get("image_alt")
                if image_alt is not None and not isinstance(image_alt, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' must be a string"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if image is None and image_alt is not None and image_alt.strip():
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' requires an 'image'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                location = body.get("location")
                if location is not None:
                    if not isinstance(location, dict) or (
                        clean_location(location) is None
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'location' must be an "
                                    "object with latitude -90..90 and "
                                    "longitude -180..180"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                contact = body.get("contact")
                if contact is not None:
                    if not isinstance(contact, dict):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be an object "
                                    "with a name and a destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if clean_contact(contact) is None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be a card "
                                    "with a name and a 32-character hex "
                                    "destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                try:
                    draft = self.bridge.tan_save_draft(
                        text,
                        reply_to=reply_to,
                        expires_in=(
                            float(expires_in) if expires_in is not None else None
                        ),
                        image=image,
                        image_alt=image_alt,
                        location=location,
                        contact=contact,
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "draft": draft}, head_only)
                return
            if path == "/api/tan/drafts/delete":
                target = body.get("id") or body.get("draft")
                if target is None or isinstance(target, bool):
                    self._send_json(
                        {"error": {"message": "field 'id' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    draft = self.bridge.tan_delete_draft(target)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "draft": draft}, head_only)
                return
            if path == "/api/tan/quote":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                image = body.get("image")
                if image is not None and not isinstance(image, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image' must be a base64 data URL"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                image_alt = body.get("image_alt")
                if image_alt is not None and not isinstance(image_alt, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' must be a string"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                if image is None and image_alt is not None and image_alt.strip():
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'image_alt' requires an 'image'"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    quote = self.bridge.tan_quote(
                        target.strip(), text, image=image, image_alt=image_alt
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "post": quote}, head_only)
                return
            if path in ("/api/tan/follow", "/api/tan/unfollow"):
                target = body.get("target") or body.get("author")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unfollow"):
                        result = self.bridge.tan_unfollow(target.strip())
                    else:
                        result = self.bridge.tan_follow(target.strip())
                except Exception as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "follow": result}, head_only)
                return
            if path in ("/api/tan/mute", "/api/tan/unmute"):
                target = body.get("target") or body.get("author")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    if path.endswith("unmute"):
                        result = self.bridge.tan_unmute(target.strip())
                    else:
                        result = self.bridge.tan_mute(target.strip())
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "mute": result}, head_only)
                return
            if path == "/api/tan/lists":
                name = body.get("name")
                if not isinstance(name, str) or not name.strip():
                    self._send_json(
                        {"error": {"message": "field 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    result = self.bridge.tan_create_list(name.strip())
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "list": result}, head_only)
                return
            if path == "/api/tan/lists/delete":
                name = body.get("name")
                if not isinstance(name, str) or not name.strip():
                    self._send_json(
                        {"error": {"message": "field 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    result = self.bridge.tan_delete_list(name.strip())
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "list": result}, head_only)
                return
            if path in ("/api/tan/lists/add", "/api/tan/lists/remove"):
                name = body.get("name")
                target = body.get("target") or body.get("author")
                if not isinstance(name, str) or not name.strip():
                    self._send_json(
                        {"error": {"message": "field 'name' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    if path.endswith("remove"):
                        result = self.bridge.tan_list_remove(
                            name.strip(), target.strip()
                        )
                    else:
                        result = self.bridge.tan_list_add(
                            name.strip(), target.strip()
                        )
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "member": result}, head_only)
                return
            if path in ("/api/tan/mute-keyword", "/api/tan/unmute-keyword"):
                keyword = body.get("keyword")
                if not isinstance(keyword, str) or not keyword.strip():
                    self._send_json(
                        {"error": {"message": "field 'keyword' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unmute-keyword"):
                        result = self.bridge.tan_unmute_keyword(keyword)
                    else:
                        result = self.bridge.tan_mute_keyword(keyword)
                except Exception as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "mute": result}, head_only)
                return
            if path in ("/api/tan/follow-tag", "/api/tan/unfollow-tag"):
                tag = body.get("tag")
                if not isinstance(tag, str) or not tag.strip():
                    self._send_json(
                        {"error": {"message": "field 'tag' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    if path.endswith("unfollow-tag"):
                        result = self.bridge.tan_unfollow_tag(tag)
                    else:
                        result = self.bridge.tan_follow_tag(tag)
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "follow": result}, head_only)
                return
            if path in ("/api/tan/mute-tag", "/api/tan/unmute-tag"):
                tag = body.get("tag")
                if not isinstance(tag, str) or not tag.strip():
                    self._send_json(
                        {"error": {"message": "field 'tag' is required"}},
                        head_only,
                        400,
                    )
                    return
                from .tangents.tan import TanError

                try:
                    if path.endswith("unmute-tag"):
                        result = self.bridge.tan_unmute_tag(tag)
                    else:
                        result = self.bridge.tan_mute_tag(tag)
                except TanError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "mute": result}, head_only)
                return
            if path in ("/api/tan/like", "/api/tan/unlike"):
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_react(
                        target.strip(), liked=(path == "/api/tan/like")
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "reaction": record}, head_only)
                return
            if path == "/api/tan/vote":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                option = body.get("option")
                if not isinstance(option, int) or isinstance(option, bool):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'option' must be an option index"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_vote(target.strip(), option)
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "vote": record}, head_only)
                return
            if path == "/api/tan/unvote":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_unvote(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "unvote": record}, head_only)
                return
            if path == "/api/tan/poll":
                question = body.get("question") or body.get("text")
                if not isinstance(question, str) or not question.strip():
                    self._send_json(
                        {"error": {"message": "field 'question' is required"}},
                        head_only,
                        400,
                    )
                    return
                options = body.get("options")
                if not isinstance(options, list):
                    self._send_json(
                        {"error": {"message": "field 'options' must be a list"}},
                        head_only,
                        400,
                    )
                    return
                expires_in = body.get("expires_in")
                if expires_in is not None:
                    if (
                        not isinstance(expires_in, (int, float))
                        or isinstance(expires_in, bool)
                        or not _valid_tan_expires_in(expires_in)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'expires_in' must be a number of "
                                    "seconds (0 < expires_in <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                close_after = body.get("close_after")
                if close_after is not None:
                    if (
                        not isinstance(close_after, (int, float))
                        or isinstance(close_after, bool)
                        or not _valid_schedule_in(close_after)
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'close_after' must be a number "
                                    "of seconds (0 < close_after <= 604800)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                try:
                    poll = self.bridge.tan_poll(
                        question,
                        options,
                        expires_in=(
                            float(expires_in) if expires_in is not None else None
                        ),
                        close_after=(
                            float(close_after) if close_after is not None else None
                        ),
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "poll": poll}, head_only)
                return
            if path == "/api/tan/repost":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_repost(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "repost": record}, head_only)
                return
            if path == "/api/tan/share":
                self._handle_tan_share(body, head_only)
                return
            if path == "/api/tan/delete":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_delete(target.strip())
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "delete": record}, head_only)
                return
            if path == "/api/bundle/export":
                self._handle_bundle_export(body, head_only)
                return
            if path == "/api/tan/edit":
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.tan_edit(target.strip(), text)
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "edit": record}, head_only)
                return
            if path in ("/api/tan/save", "/api/tan/unsave"):
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unsave"):
                        result = self.bridge.tan_unsave(target.strip())
                    else:
                        result = self.bridge.tan_save(target.strip())
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to update a saved Tan post")
                    self._send_json(
                        {"error": {"message": "could not update saved posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json({"ok": True, "save": result}, head_only)
                return
            if path in ("/api/tan/hide", "/api/tan/unhide"):
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unhide"):
                        result = self.bridge.tan_unhide(target.strip())
                    else:
                        result = self.bridge.tan_hide(target.strip())
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to update a hidden Tan post")
                    self._send_json(
                        {"error": {"message": "could not update hidden posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json({"ok": True, "hide": result}, head_only)
                return
            if path in ("/api/tan/pin", "/api/tan/unpin"):
                target = body.get("target") or body.get("hash")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path.endswith("unpin"):
                        result = self.bridge.tan_unpin(target.strip())
                    else:
                        result = self.bridge.tan_pin(target.strip())
                except RequestError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except Exception:
                    log.exception("failed to update a pinned Tan post")
                    self._send_json(
                        {"error": {"message": "could not update pinned posts"}},
                        head_only,
                        500,
                    )
                    return
                self._send_json({"ok": True, "pin": result}, head_only)
                return
            if path == "/api/tan/sync":
                try:
                    result = self.bridge.tan_sync(
                        explore=bool(body.get("explore", True))
                    )
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                self._send_json({"ok": True, "sync": result}, head_only)
                return
            if path in ("/api/channels/join", "/api/channels/leave"):
                channel = body.get("channel")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/channels/join":
                        result = self.bridge.channel_join(channel)
                    else:
                        result = self.bridge.channel_leave(channel)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path in ("/api/channels/pin", "/api/channels/unpin"):
                channel = body.get("channel")
                digest = body.get("hash")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(digest, str) or not digest.strip():
                    self._send_json(
                        {"error": {"message": "field 'hash' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    if path == "/api/channels/pin":
                        result = self.bridge.channel_pin(channel, digest)
                    else:
                        result = self.bridge.channel_unpin(channel, digest)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/channels/send":
                channel = body.get("channel")
                text = body.get("text")
                reply_to = body.get("reply_to")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                if reply_to is not None and not isinstance(reply_to, str):
                    self._send_json(
                        {"error": {"message": "field 'reply_to' must be a string"}},
                        head_only,
                        400,
                    )
                    return
                expires_in = body.get("expires_in")
                if expires_in is not None and (
                    not isinstance(expires_in, (int, float))
                    or isinstance(expires_in, bool)
                    or not _valid_expires_in(expires_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'expires_in' must be a number of "
                                "seconds (0 < expires_in <= 2592000)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                location = body.get("location")
                if location is not None:
                    if not isinstance(location, dict):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'location' must be an object "
                                    "with lat/lon (and an optional name)"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if clean_location(location) is None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'location' must have a "
                                    "latitude -90..90 and a longitude -180..180"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                contact = body.get("contact")
                if contact is not None:
                    if not isinstance(contact, dict):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be an object "
                                    "with a name and a destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                    if clean_contact(contact) is None:
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'contact' must be a card "
                                    "with a name and a 32-character hex "
                                    "destination hash"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                try:
                    message = self.bridge.channel_send(
                        channel,
                        text,
                        reply_to=reply_to,
                        expires_in=(
                            float(expires_in)
                            if expires_in is not None
                            else None
                        ),
                        location=location,
                        contact=contact,
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "message": message}, head_only)
                return
            if path == "/api/channels/schedule":
                channel = body.get("channel")
                text = body.get("text")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                send_in = body.get("send_in")
                if (
                    not isinstance(send_in, (int, float))
                    or isinstance(send_in, bool)
                    or not _valid_schedule_in(send_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'send_in' must be a number of "
                                "seconds (0 < send_in <= 604800)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                poll_options = body.get("poll_options")
                if poll_options is not None:
                    # A poll is a top-level entry: its options are fixed
                    # at schedule time.
                    if (
                        not isinstance(poll_options, list)
                        or not 2 <= len(poll_options) <= 8
                        or any(
                            not isinstance(option, str) or not option.strip()
                            for option in poll_options
                        )
                    ):
                        self._send_json(
                            {
                                "error": {
                                    "message": "field 'poll_options' must be a list "
                                    "of 2-8 non-empty strings"
                                }
                            },
                            head_only,
                            400,
                        )
                        return
                expires_in = body.get("expires_in")
                if expires_in is not None and (
                    not isinstance(expires_in, (int, float))
                    or isinstance(expires_in, bool)
                    or not _valid_expires_in(expires_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'expires_in' must be a number of "
                                "seconds (0 < expires_in <= 2592000)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    scheduled = self.bridge.channel_schedule(
                        channel, text, send_in=float(send_in),
                        poll_options=poll_options,
                        location=body.get("location"),
                        contact=body.get("contact"),
                        expires_in=(
                            float(expires_in)
                            if expires_in is not None
                            else None
                        ),
                        reply_to=body.get("reply_to"),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "scheduled": scheduled}, head_only)
                return
            if path == "/api/channels/cancel-scheduled":
                target = body.get("id") or body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'id' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.channel_cancel_scheduled_message(
                        target.strip()
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/channels/edit-scheduled":
                target = body.get("id") or body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'id' is required"}},
                        head_only,
                        400,
                    )
                    return
                text = body.get("text")
                if text is not None and not isinstance(text, str):
                    self._send_json(
                        {"error": {"message": "field 'text' must be a string"}},
                        head_only,
                        400,
                    )
                    return
                send_in = body.get("send_in")
                if send_in is not None and (
                    not isinstance(send_in, (int, float))
                    or isinstance(send_in, bool)
                    or not _valid_schedule_in(send_in)
                ):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'send_in' must be a number of "
                                "seconds (0 < send_in <= 604800)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    edited = self.bridge.channel_edit_scheduled_message(
                        target.strip(),
                        text=text,
                        send_in=(float(send_in) if send_in is not None else None),
                    )
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "edited": edited}, head_only)
                return
            if path == "/api/channels/poll":
                channel = body.get("channel")
                question = body.get("question")
                options = body.get("options")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(question, str) or not question.strip():
                    self._send_json(
                        {"error": {"message": "field 'question' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(options, list):
                    self._send_json(
                        {"error": {"message": "field 'options' must be a list"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    message = self.bridge.channel_poll(channel, question, options)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "message": message}, head_only)
                return
            if path == "/api/channels/vote":
                channel = body.get("channel")
                poll = body.get("poll")
                option = body.get("option")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(poll, str) or not poll.strip():
                    self._send_json(
                        {"error": {"message": "field 'poll' is required"}},
                        head_only,
                        400,
                    )
                    return
                if option is None or (isinstance(option, str) and not option.strip()):
                    self._send_json(
                        {"error": {"message": "field 'option' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    message = self.bridge.channel_vote(channel, poll, option)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "message": message}, head_only)
                return
            if path == "/api/channels/close-poll":
                channel = body.get("channel")
                poll = body.get("poll")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(poll, str) or not poll.strip():
                    self._send_json(
                        {"error": {"message": "field 'poll' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    message = self.bridge.channel_close_poll(channel, poll)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "message": message}, head_only)
                return
            if path == "/api/channels/topic":
                channel = body.get("channel")
                topic = body.get("topic")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(topic, str):
                    self._send_json(
                        {"error": {"message": "field 'topic' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.channel_set_topic(channel, topic)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/channels/react":
                channel = body.get("channel")
                target = body.get("target")
                reaction = body.get("reaction")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(reaction, str):
                    self._send_json(
                        {
                            "error": {
                                "message": "field 'reaction' is required "
                                "(empty clears yours)"
                            }
                        },
                        head_only,
                        400,
                    )
                    return
                try:
                    record = self.bridge.channel_react(channel, target, reaction)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "reaction": record}, head_only)
                return
            if path == "/api/channels/edit":
                channel = body.get("channel")
                target = body.get("target")
                text = body.get("text")
                if not isinstance(channel, str) or not channel.strip():
                    self._send_json(
                        {"error": {"message": "field 'channel' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                if not isinstance(text, str) or not text.strip():
                    self._send_json(
                        {"error": {"message": "field 'text' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    edit = self.bridge.channel_edit(channel, target, text)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                self._send_json({"ok": True, "edit": edit}, head_only)
                return
            if path == "/api/channels/sync":
                channel = body.get("channel")
                if channel is not None and (
                    not isinstance(channel, str) or not channel.strip()
                ):
                    self._send_json(
                        {"error": {"message": "field 'channel' must be a channel name"}},
                        head_only,
                        400,
                    )
                    return
                limit = body.get("limit", 20)
                if (
                    not isinstance(limit, int)
                    or isinstance(limit, bool)
                    or not 1 <= limit <= 50
                ):
                    self._send_json(
                        {"error": {"message": "field 'limit' must be 1-50"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.channel_sync(channel, limit=limit)
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                self._send_json({"ok": True, "sync": result}, head_only)
                return
            if path == "/api/pages/fetch":
                peer = body.get("peer")
                if not isinstance(peer, str) or not peer.strip():
                    self._send_json(
                        {"error": {"message": "field 'peer' is required"}},
                        head_only,
                        400,
                    )
                    return
                try:
                    result = self.bridge.page_fetch(peer)
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except NodeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 502)
                    return
                self._send_json({"ok": True, **result}, head_only)
                return
            if path == "/api/tan/rules":
                try:
                    rules = self.bridge.update_tan_rules(body)
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except (ValueError, ProtocolError) as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "rules": rules}, head_only)
            if path == "/api/tan/import":
                try:
                    result = self.bridge.tan_import(body)
                except WebBridgeError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 503)
                    return
                except ValueError as exc:
                    self._send_json({"error": {"message": str(exc)}}, head_only, 400)
                    return
                self._send_json({"ok": True, "import": result}, head_only)
                return
            self._send_json({"error": {"message": "not found"}}, head_only, 404)
            return

        self._send_json({"error": {"message": "method not allowed"}}, head_only, 405)

    def _handle_download_file(
        self, sender: str, name: str, head_only: bool
    ) -> None:
        """Serve one received file's bytes as an attachment.

        The bridge resolves the file against the node inbox, so only
        a file this node actually received from *sender* under *name*
        is ever served; anything else is a 404, and a malformed
        sender or name is a 400.
        """
        try:
            found = self.bridge.received_file(sender, name)
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        if found is None:
            self._send_json(
                {"error": {"message": "no such received file"}}, head_only, 404
            )
            return
        data, file_name = found
        # The name is already sanitised, but the header value must
        # still be ASCII-safe: quote anything outside it, and carry
        # the exact name in the RFC 5987 form for non-ASCII names.
        ascii_name = "".join(
            char if 32 <= ord(char) < 127 and char not in '"\\' else "_"
            for char in file_name
        )
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Disposition",
            f'attachment; filename="{ascii_name}"; '
            f"filename*=UTF-8''{quote(file_name)}",
        )
        self._cors_headers()
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def _handle_tan_media(self, sha256: str, head_only: bool) -> None:
        """Serve one cached Tan image's bytes inline.

        The digest is the address: only a file this node actually
        holds under that digest is ever served, with the mime its
        signed post declared; anything else is a 404.  A digest
        carried only by an unpublished draft is served to the owner's
        own console — a local client, resolved through a trusted
        proxy's X-Forwarded-For when one is configured — and to no
        one else.
        """
        found = self.bridge.tan_media(
            sha256,
            allow_draft=self._is_local_client(),
        )
        if found is None:
            self._send_json(
                {"error": {"message": "no such cached image"}}, head_only, 404
            )
            return
        data, mime, file_name = found
        ascii_name = "".join(
            char if 32 <= ord(char) < 127 and char not in '"\\' else "_"
            for char in file_name
        )
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", mime)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Disposition",
            f'inline; filename="{ascii_name}"; '
            f"filename*=UTF-8''{quote(file_name)}",
        )
        self._cors_headers()
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def _handle_page_file(self, author: str, sha256: str, head_only: bool) -> None:
        """Serve one stored linked page file's bytes as a download.

        The author and digest are the address: only a file this node
        actually holds under that digest, linked from that author's
        stored page, is ever served; anything else is a 404.
        """
        found = self.bridge.page_file(author, sha256)
        if found is None:
            self._send_json(
                {"error": {"message": "no such page file"}}, head_only, 404
            )
            return
        data, file_name = found
        mime, _ = mimetypes.guess_type(file_name)
        ascii_name = "".join(
            char if 32 <= ord(char) < 127 and char not in '"\\' else "_"
            for char in file_name
        )
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", mime or "application/octet-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Disposition",
            f'attachment; filename="{ascii_name}"; '
            f"filename*=UTF-8''{quote(file_name)}",
        )
        self._cors_headers()
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def _handle_send(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("to")
        group = body.get("group")
        text = body.get("text")
        timeout = body.get("timeout", 20.0)
        expires_in = body.get("expires_in")
        send_in = body.get("send_in")
        if group is not None:
            self._handle_group_send(
                body, group, text, timeout, expires_in, send_in, head_only
            )
            return
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'to' is required"}}, head_only, 400
            )
            return
        if text is None and (
            body.get("location") is not None or body.get("contact") is not None
        ):
            # A pin without its own text: the bridge defaults it to
            # the place name (or the coordinates), like the CLI.  A
            # card without its own text defaults the same way, to the
            # card line.
            text = ""
        if not isinstance(text, str):
            self._send_json(
                {"error": {"message": "field 'text' is required"}}, head_only, 400
            )
            return
        timeout = _clamped_timeout(timeout, 20.0)
        expires_at = None
        if expires_in is not None:
            if (
                not isinstance(expires_in, (int, float))
                or isinstance(expires_in, bool)
                or not _valid_expires_in(expires_in)
            ):
                self._send_json(
                    {
                        "error": {
                            "message": "field 'expires_in' must be a number of "
                            "seconds between 0 and 30 days"
                        }
                    },
                    head_only,
                    400,
                )
                return
            expires_at = time.time() + float(expires_in)
        reply_to = body.get("reply_to")
        if reply_to is not None and (
            not isinstance(reply_to, str) or not reply_to.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'reply_to' must be a message id"}},
                head_only,
                400,
            )
            return
        send_after = None
        if send_in is not None:
            if (
                not isinstance(send_in, (int, float))
                or isinstance(send_in, bool)
                or not _valid_send_in(send_in)
            ):
                self._send_json(
                    {
                        "error": {
                            "message": "field 'send_in' must be a number of "
                            "seconds between 0 and 29d23h"
                        }
                    },
                    head_only,
                    400,
                )
                return
            send_after = time.time() + float(send_in)
            if expires_at is not None and send_after >= expires_at:
                self._send_json(
                    {
                        "error": {
                            "message": "field 'send_in' must be shorter than "
                            "'expires_in' — the message would expire before "
                            "it is sent"
                        }
                    },
                    head_only,
                    400,
                )
                return
        poll_multiple = body.get("poll_multiple")
        if poll_multiple is not None and not isinstance(poll_multiple, bool):
            self._send_json(
                {"error": {"message": "field 'poll_multiple' must be a boolean"}},
                head_only,
                400,
            )
            return
        try:
            message, response = self.bridge.send_message(
                target,
                text,
                timeout=timeout,
                expires_at=expires_at,
                send_after=send_after,
                reply_to=reply_to,
                poll_options=body.get("poll_options"),
                poll_multiple=poll_multiple,
                location=body.get("location"),
                contact=body.get("contact"),
            )
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except MailboxError as exc:
            # A full outbox (or any other mailbox failure) is a
            # capacity problem, not a bad request: 503, like the
            # forward handler.
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(
            {"ok": True, "message": message, "response": response}, head_only
        )

    def _handle_group_send(
        self,
        body: Dict[str, Any],
        group: Any,
        text: Any,
        timeout: Any,
        expires_in: Any,
        send_in: Any,
        head_only: bool,
    ) -> None:
        # A group send is addressed by group, not by peer, so the two
        # forms are exclusive.
        if body.get("to") is not None:
            self._send_json(
                {"error": {"message": "give 'to' or 'group', not both"}},
                head_only,
                400,
            )
            return
        if not isinstance(group, str) or not group.strip():
            self._send_json(
                {
                    "error": {
                        "message": "field 'group' must be a group id, "
                        "id prefix or name"
                    }
                },
                head_only,
                400,
            )
            return
        if text is None and (
            body.get("location") is not None or body.get("contact") is not None
        ):
            # A pin without its own text: the bridge defaults it to
            # the place name (or the coordinates), like the CLI.  A
            # card without its own text defaults the same way, to the
            # card line.
            text = ""
        if not isinstance(text, str):
            self._send_json(
                {"error": {"message": "field 'text' is required"}}, head_only, 400
            )
            return
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
            timeout = 20.0
        timeout = max(1.0, min(float(timeout), 120.0))
        expires_at = None
        if expires_in is not None:
            if (
                not isinstance(expires_in, (int, float))
                or isinstance(expires_in, bool)
                or not _valid_expires_in(expires_in)
            ):
                self._send_json(
                    {
                        "error": {
                            "message": "field 'expires_in' must be a number of "
                            "seconds between 0 and 30 days"
                        }
                    },
                    head_only,
                    400,
                )
                return
            expires_at = time.time() + float(expires_in)
        reply_to = body.get("reply_to")
        if reply_to is not None and (
            not isinstance(reply_to, str) or not reply_to.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'reply_to' must be a message id"}},
                head_only,
                400,
            )
            return
        send_after = None
        if send_in is not None:
            if (
                not isinstance(send_in, (int, float))
                or isinstance(send_in, bool)
                or not _valid_send_in(send_in)
            ):
                self._send_json(
                    {
                        "error": {
                            "message": "field 'send_in' must be a number of "
                            "seconds between 0 and 29d23h"
                        }
                    },
                    head_only,
                    400,
                )
                return
            send_after = time.time() + float(send_in)
            if expires_at is not None and send_after >= expires_at:
                self._send_json(
                    {
                        "error": {
                            "message": "field 'send_in' must be shorter than "
                            "'expires_in' — the message would expire before "
                            "it is sent"
                        }
                    },
                    head_only,
                    400,
                )
                return
        try:
            messages, response = self.bridge.send_group_message(
                group.strip(),
                text,
                timeout=timeout,
                expires_at=expires_at,
                send_after=send_after,
                reply_to=reply_to,
                poll_options=body.get("poll_options"),
                location=body.get("location"),
                contact=body.get("contact"),
            )
        except ValueError as exc:
            # GroupStore.find raises ValueError for both an unknown
            # group and an ambiguous query; only the unknown case is
            # a 404, the ambiguous one stays a 400.
            status = 404 if str(exc).startswith("unknown group:") else 400
            self._send_json({"error": {"message": str(exc)}}, head_only, status)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(
            {
                "ok": bool(response.get("ok", True)),
                "messages": messages,
                "response": response,
            },
            head_only,
        )


    def _handle_send_file(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("to")
        name = body.get("name")
        data = body.get("data")
        timeout = body.get("timeout", 300.0)
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'to' is required"}}, head_only, 400
            )
            return
        if not isinstance(name, str) or not name.strip():
            self._send_json(
                {"error": {"message": "field 'name' is required"}}, head_only, 400
            )
            return
        if not isinstance(data, str):
            self._send_json(
                {"error": {"message": "field 'data' must be base64"}},
                head_only,
                400,
            )
            return
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
            timeout = 300.0
        # Clamp before float(): huge ints would overflow float() otherwise.
        timeout = float(max(1, min(timeout, 300)))
        try:
            raw = base64.b64decode(data, validate=True)
        except (ValueError, base64.binascii.Error):
            self._send_json(
                {"error": {"message": "field 'data' must be valid base64"}},
                head_only,
                400,
            )
            return
        try:
            message, response = self.bridge.send_file(
                target,
                name,
                raw,
                timeout=timeout,
                voice=body.get("voice") is True,
            )
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(
            {"ok": True, "message": message, "response": response}, head_only
        )

    def _handle_send_group_file(self, body: Dict[str, Any], head_only: bool) -> None:
        group = body.get("group")
        name = body.get("name")
        data = body.get("data")
        timeout = body.get("timeout", 300.0)
        if not isinstance(group, str) or not group.strip():
            self._send_json(
                {"error": {"message": "field 'group' is required"}},
                head_only,
                400,
            )
            return
        if not isinstance(name, str) or not name.strip():
            self._send_json(
                {"error": {"message": "field 'name' is required"}},
                head_only,
                400,
            )
            return
        if not isinstance(data, str):
            self._send_json(
                {"error": {"message": "field 'data' must be base64"}},
                head_only,
                400,
            )
            return
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
            timeout = 300.0
        # Clamp before float(): huge ints would overflow float() otherwise.
        timeout = float(max(1, min(timeout, 300)))
        try:
            raw = base64.b64decode(data, validate=True)
        except (ValueError, base64.binascii.Error):
            self._send_json(
                {"error": {"message": "field 'data' must be valid base64"}},
                head_only,
                400,
            )
            return
        try:
            messages, response = self.bridge.send_group_file(
                group.strip(),
                name,
                raw,
                timeout=timeout,
                voice=body.get("voice") is True,
            )
        except ValueError as exc:
            # GroupStore.find raises ValueError for both an unknown
            # group and an ambiguous query; only the unknown case is
            # a 404, the ambiguous one stays a 400.
            status = 404 if str(exc).startswith("unknown group:") else 400
            self._send_json({"error": {"message": str(exc)}}, head_only, status)
            return
        except (ProtocolError, NodeError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(
            {
                "ok": bool(response.get("ok", True)),
                "messages": messages,
                "response": response,
            },
            head_only,
        )

    def _handle_send_broadcast_file(self, body: Dict[str, Any], head_only: bool) -> None:
        broadcast = body.get("broadcast")
        name = body.get("name")
        data = body.get("data")
        timeout = body.get("timeout", 300.0)
        if not isinstance(broadcast, str) or not broadcast.strip():
            self._send_json(
                {"error": {"message": "field 'broadcast' is required"}},
                head_only,
                400,
            )
            return
        if not isinstance(name, str) or not name.strip():
            self._send_json(
                {"error": {"message": "field 'name' is required"}},
                head_only,
                400,
            )
            return
        if not isinstance(data, str):
            self._send_json(
                {"error": {"message": "field 'data' must be base64"}},
                head_only,
                400,
            )
            return
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
            timeout = 300.0
        # Clamp before float(): huge ints would overflow float() otherwise.
        timeout = float(max(1, min(timeout, 300)))
        try:
            raw = base64.b64decode(data, validate=True)
        except (ValueError, base64.binascii.Error):
            self._send_json(
                {"error": {"message": "field 'data' must be valid base64"}},
                head_only,
                400,
            )
            return
        try:
            messages, response = self.bridge.send_broadcast_file(
                broadcast.strip(),
                name,
                raw,
                timeout=timeout,
                voice=body.get("voice") is True,
            )
        except ValueError as exc:
            # BroadcastStore.find raises ValueError for an unknown
            # list; only that case is a 404.
            status = 404 if str(exc).startswith("unknown broadcast list:") else 400
            self._send_json({"error": {"message": str(exc)}}, head_only, status)
            return
        except (ProtocolError, NodeError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(
            {
                "ok": bool(response.get("ok", True)),
                "messages": messages,
                "response": response,
            },
            head_only,
        )

    def _handle_react(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("target")
        reaction = body.get("reaction")
        clear = bool(body.get("clear", False))
        timeout = body.get("timeout", 20.0)
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'target' is required"}},
                head_only,
                400,
            )
            return
        if reaction is not None and not isinstance(reaction, str):
            self._send_json(
                {"error": {"message": "field 'reaction' must be a string"}},
                head_only,
                400,
            )
            return
        timeout = _clamped_timeout(timeout, 20.0)
        try:
            result = self.bridge.react(
                target.strip(), reaction, clear=clear, timeout=timeout
            )
        except ValueError as exc:
            # GroupStore.find raises ValueError for both an unknown
            # group and an ambiguous query; only the unknown case is
            # a 404, the ambiguous one stays a 400.
            status = 404 if str(exc).startswith("unknown group:") else 400
            self._send_json({"error": {"message": str(exc)}}, head_only, status)
            return
        except ProtocolError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(result, head_only)

    def _handle_typing(self, body: Dict[str, Any], head_only: bool) -> None:
        peer = body.get("peer")
        group = body.get("group")
        state = body.get("state")
        if state not in ("start", "stop"):
            self._send_json(
                {"error": {"message": "field 'state' must be 'start' or 'stop'"}},
                head_only,
                400,
            )
            return
        if peer is not None and group is not None:
            self._send_json(
                {"error": {"message": "pass 'peer' or 'group', not both"}},
                head_only,
                400,
            )
            return
        if peer is not None and (not isinstance(peer, str) or not peer.strip()):
            self._send_json(
                {"error": {"message": "field 'peer' must be a peer hash"}},
                head_only,
                400,
            )
            return
        if group is not None and (not isinstance(group, str) or not group.strip()):
            self._send_json(
                {"error": {"message": "field 'group' must be a group id"}},
                head_only,
                400,
            )
            return
        try:
            # Typing is live-only and fired every few seconds: a short fixed
            # bound, not the user-facing clamp, so a stalled link cannot tie
            # up the browser's connection pool for tens of seconds.
            result = self.bridge.typing(
                peer=peer.strip() if isinstance(peer, str) else None,
                group=group.strip() if isinstance(group, str) else None,
                state=state,
                timeout=_TYPING_TIMEOUT_SECONDS,
            )
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(result, head_only)

    def _handle_beacon_start(self, body: Dict[str, Any], head_only: bool) -> None:
        peer = body.get("peer")
        group = body.get("group")
        broadcast = body.get("broadcast")
        channel = body.get("channel")
        given = [name for name, value in
                 (("peer", peer), ("group", group), ("broadcast", broadcast),
                  ("channel", channel))
                 if value is not None]
        if len(given) != 1:
            self._send_json(
                {
                    "error": {
                        "message": "pass exactly one of 'peer', 'group', 'broadcast', 'channel'"
                    }
                },
                head_only,
                400,
            )
            return
        target = peer if peer is not None else group if group is not None else broadcast if broadcast is not None else channel
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'peer'/'group'/'broadcast'/'channel' is required"}},
                head_only,
                400,
            )
            return
        coarse = body.get("coarse", False)
        if not isinstance(coarse, bool):
            self._send_json(
                {"error": {"message": "field 'coarse' must be true or false"}},
                head_only,
                400,
            )
            return
        location: Dict[str, Any] = {"lat": body.get("lat"), "lon": body.get("lon")}
        if isinstance(body.get("name"), str):
            location["name"] = body["name"]
        try:
            started = self.bridge.start_beacon(
                target.strip(),
                location,
                group=group is not None,
                broadcast=broadcast is not None,
                channel=channel is not None,
                coarse=coarse,
                duration=body.get("duration_seconds", BEACON_DEFAULT_DURATION),
            )
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except (BeaconsError, MailboxError, OSError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json({"ok": True, **started}, head_only)

    def _handle_beacon_stop(self, body: Dict[str, Any], head_only: bool) -> None:
        beacon_id = body.get("id")
        if not isinstance(beacon_id, str) or not beacon_id.strip():
            self._send_json(
                {"error": {"message": "field 'id' is required"}},
                head_only,
                400,
            )
            return
        try:
            stopped = self.bridge.stop_beacon(beacon_id.strip())
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except (BeaconsError, OSError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json({"ok": True, **stopped}, head_only)

    def _handle_beacon_position(
        self, body: Dict[str, Any], head_only: bool
    ) -> None:
        beacon_id = body.get("id")
        if not isinstance(beacon_id, str) or not beacon_id.strip():
            self._send_json(
                {"error": {"message": "field 'id' is required"}},
                head_only,
                400,
            )
            return
        location: Dict[str, Any] = {"lat": body.get("lat"), "lon": body.get("lon")}
        if isinstance(body.get("name"), str):
            location["name"] = body["name"]
        try:
            updated = self.bridge.update_beacon_position(
                beacon_id.strip(), location
            )
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except (BeaconsError, OSError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json({"ok": True, **updated}, head_only)

    def _handle_bundle_export(self, body: Dict[str, Any], head_only: bool) -> None:
        include_tan = body.get("include_tan", False)
        if not isinstance(include_tan, bool):
            self._send_json(
                {"error": {"message": "field 'include_tan' must be a boolean"}},
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.bundle_export(include_tan=include_tan)
        except BundleError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except WebBridgeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        from .bundle import serialize_bundle

        # Return the server's serialised bundle text, not a re-encoded
        # object: the bundle is signed, and a client that parses and
        # re-stringifies it can rewrite a number the signature covers
        # (an integral float such as 1700000000.0 becomes 1700000000)
        # and break verification of the file it downloads.
        self._send_json(
            {
                "ok": True,
                "bundle": serialize_bundle(result["document"]).decode("utf-8"),
                "summary": result["summary"],
            },
            head_only,
        )

    def _handle_bundle_import(self, head_only: bool) -> None:
        # A bundle import carries the whole signed document, up to the
        # 8 MiB bundle cap — far past the 32 KiB limit every other
        # route uses. Verify the submitted bytes themselves: measuring
        # a pretty-printed reconstruction instead would reject a
        # compact, correctly signed document near the cap, and parsing
        # through JavaScript numbers on the way in can rewrite a float
        # the signature covers.
        raw = self._read_raw_body(max_bytes=DEFAULT_MAX_BUNDLE_BYTES)
        from .bundle import parse_bundle

        try:
            document = parse_bundle(raw)
        except BundleError as exc:
            self._send_json(
                {"error": {"message": f"invalid bundle: {exc}"}}, head_only, 400
            )
            return
        try:
            result = self.bridge.bundle_import(document)
        except WebBridgeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json({"ok": True, "import": result}, head_only)

    def _handle_accept_dm_request(self, body: Dict[str, Any], head_only: bool) -> None:
        ref = body.get("id")
        if not isinstance(ref, str) or not ref:
            self._send_json(
                {"error": {"message": "field 'id' must be a DM request id"}},
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.accept_dm_request(ref)
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except WebBridgeError as exc:
            # A missing inbox or mailbox is a missing capability, not
            # a rate limit: answer 503, like the other handlers do for
            # a store write that failed.
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)

    def _handle_decline_dm_request(self, body: Dict[str, Any], head_only: bool) -> None:
        ref = body.get("id")
        if not isinstance(ref, str) or not ref:
            self._send_json(
                {"error": {"message": "field 'id' must be a DM request id"}},
                head_only,
                400,
            )
            return
        block = body.get("block", False)
        if not isinstance(block, bool):
            self._send_json(
                {"error": {"message": "field 'block' must be a boolean"}},
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.decline_dm_request(ref, block=block)
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except WebBridgeError as exc:
            # A missing inbox or mailbox is a missing capability, not
            # a rate limit: answer 503, like the other handlers do for
            # a store write that failed.
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)

    def _handle_delete_message(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("id")
        if target is None:
            target = body.get("target")
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            self._send_json(
                {"error": {"message": "field 'id' must be a message id"}},
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.delete_message(target)
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        self._send_json(result, head_only)

    def _handle_edit_message(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("id")
        if target is None:
            target = body.get("target")
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            self._send_json(
                {"error": {"message": "field 'id' must be a message id"}},
                head_only,
                400,
            )
            return
        text = body.get("text")
        if not isinstance(text, str):
            self._send_json(
                {"error": {"message": "field 'text' must be a string"}},
                head_only,
                400,
            )
            return
        timeout = _clamped_timeout(body.get("timeout", 20.0), 20.0)
        try:
            result = self.bridge.edit_message(target, text, timeout=timeout)
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)


    def _handle_retract_message(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("id")
        if target is None:
            target = body.get("target")
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            self._send_json(
                {"error": {"message": "field 'id' must be a message id"}},
                head_only,
                400,
            )
            return
        timeout = _clamped_timeout(body.get("timeout", 20.0), 20.0)
        try:
            result = self.bridge.retract_message(target, timeout=timeout)
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)

    def _handle_forward_message(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("id")
        if target is None:
            target = body.get("target")
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            self._send_json(
                {"error": {"message": "field 'id' must be a message id"}},
                head_only,
                400,
            )
            return
        to = body.get("to")
        group = body.get("group")
        if to is not None and (not isinstance(to, str) or not to.strip()):
            self._send_json(
                {"error": {"message": "field 'to' must be a peer name"}},
                head_only,
                400,
            )
            return
        if group is not None and (
            not isinstance(group, str) or not group.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'group' must be a group name"}},
                head_only,
                400,
            )
            return
        if (to is None) == (group is None):
            self._send_json(
                {
                    "error": {
                        "message": "exactly one of 'to' and 'group' is required"
                    }
                },
                head_only,
                400,
            )
            return
        timeout = _clamped_timeout(body.get("timeout", 20.0), 20.0)
        # The file legs get the send-file timeout (300s when the
        # request gives none), not the 20s text timeout: a file of a
        # few MiB on a slow link outlasts the text default.  An
        # explicit timeout is clamped to 300s for the file legs, as
        # the send-file handler does.
        file_timeout = _clamped_timeout(body.get("timeout", 300.0), 300.0, 300.0)
        try:
            result = self.bridge.forward_message(
                target,
                to.strip() if isinstance(to, str) else None,
                timeout=timeout,
                group=group.strip() if isinstance(group, str) else None,
                file_timeout=file_timeout,
            )
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except MailboxError as exc:
            # A full outbox (or a failed queue write) surfaces with its
            # message instead of a bare 500: the forward never went out,
            # and the user can retry once the queue drains.
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)

    def _handle_tan_share(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("target") or body.get("hash")
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'target' is required"}},
                head_only,
                400,
            )
            return
        to = body.get("to")
        group = body.get("group")
        broadcast = body.get("broadcast")
        channel = body.get("channel")
        if to is not None and (not isinstance(to, str) or not to.strip()):
            self._send_json(
                {"error": {"message": "field 'to' must be a peer name"}},
                head_only,
                400,
            )
            return
        if group is not None and (
            not isinstance(group, str) or not group.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'group' must be a group name"}},
                head_only,
                400,
            )
            return
        if broadcast is not None and (
            not isinstance(broadcast, str) or not broadcast.strip()
        ):
            self._send_json(
                {
                    "error": {
                        "message": "field 'broadcast' must be a broadcast list name"
                    }
                },
                head_only,
                400,
            )
            return
        if channel is not None and (
            not isinstance(channel, str) or not channel.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'channel' must be a channel name"}},
                head_only,
                400,
            )
            return
        if (
            sum(
                value is not None
                for value in (to, group, broadcast, channel)
            )
            != 1
        ):
            self._send_json(
                {
                    "error": {
                        "message": "exactly one of 'to', 'group', 'broadcast', and 'channel' is required"
                    }
                },
                head_only,
                400,
            )
            return
        timeout = _clamped_timeout(body.get("timeout", 20.0), 20.0)
        try:
            result = self.bridge.tan_share(
                target.strip(),
                to=to.strip() if isinstance(to, str) else None,
                timeout=timeout,
                group=group.strip() if isinstance(group, str) else None,
                broadcast=(
                    broadcast.strip() if isinstance(broadcast, str) else None
                ),
                channel=channel.strip() if isinstance(channel, str) else None,
            )
        except WebBridgeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        except MailboxError as exc:
            # A full outbox (or a failed queue write) surfaces with its
            # message instead of a bare 500: the share never went out,
            # and the user can retry once the queue drains.
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        except OSError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json(result, head_only)

    def _handle_pin_message(
        self, body: Dict[str, Any], head_only: bool, *, pinned: bool
    ) -> None:
        target = body.get("id")
        if target is None:
            target = body.get("target")
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            self._send_json(
                {"error": {"message": "field 'id' must be a message id"}},
                head_only,
                400,
            )
            return
        try:
            result = (
                self.bridge.pin_message(target)
                if pinned
                else self.bridge.unpin_message(target)
            )
        except (ValueError, ProtocolError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        self._send_json(result, head_only)

    def _handle_outbox_cancel(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("target") or body.get("id")
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'target' is required"}},
                head_only,
                400,
            )
            return
        try:
            cancelled = self.bridge.cancel_outbox(target.strip())
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except MailboxError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        self._send_json({"ok": True, "cancelled": cancelled}, head_only)

    def _handle_outbox_edit(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("target") or body.get("id")
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'target' is required"}},
                head_only,
                400,
            )
            return
        text = body.get("text")
        send_in = body.get("send_in")
        if text is None and send_in is None:
            self._send_json(
                {
                    "error": {
                        "message": "nothing to change — pass 'text' and/or "
                        "'send_in'"
                    }
                },
                head_only,
                400,
            )
            return
        if text is not None and (
            not isinstance(text, str) or not text.strip()
        ):
            self._send_json(
                {"error": {"message": "field 'text' must be a non-empty string"}},
                head_only,
                400,
            )
            return
        if send_in is not None and not _valid_send_in(send_in):
            self._send_json(
                {
                    "error": {
                        "message": "field 'send_in' must be a number of "
                        "seconds (0 < send_in <= 29d23h)"
                    }
                },
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.edit_outbox(
                target.strip(),
                text=text,
                send_in=send_in,
            )
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except MailboxError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        self._send_json({"ok": True, **result}, head_only)

    def _handle_settings(self, body: Dict[str, Any], head_only: bool) -> None:
        setting = body.get("setting")
        if not isinstance(setting, str) or not setting.strip():
            self._send_json(
                {"error": {"message": "field 'setting' is required"}},
                head_only,
                400,
            )
            return
        if "value" not in body:
            self._send_json(
                {"error": {"message": "field 'value' is required"}},
                head_only,
                400,
            )
            return
        try:
            settings = self.bridge.update_setting(setting.strip(), body["value"])
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except WebBridgeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 503)
            return
        self._send_json({"ok": True, "settings": settings}, head_only)

    def _handle_outbox_retry(self, body: Dict[str, Any], head_only: bool) -> None:
        # An explicitly supplied target (even blank) must be valid; only
        # an absent one means "retry the whole queue".
        supplied = "target" in body or "id" in body
        target = body["target"] if "target" in body else body.get("id")
        if supplied and (not isinstance(target, str) or not target.strip()):
            self._send_json(
                {"error": {"message": "field 'target' must be a message id"}},
                head_only,
                400,
            )
            return
        try:
            result = self.bridge.retry_outbox(
                target.strip() if supplied else None
            )
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except MailboxError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        if result["lock_busy"]:
            self._send_json(
                {
                    "error": {
                        "message": "a mail round is already running; "
                        "try again shortly"
                    }
                },
                head_only,
                409,
            )
            return
        self._send_json(result, head_only)

    def _handle_outbox_drop_held(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("target") or body.get("id")
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'target' is required"}},
                head_only,
                400,
            )
            return
        try:
            dropped = self.bridge.drop_held_mail(target.strip())
        except ValueError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        except MailboxError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        self._send_json({"ok": True, "dropped": dropped}, head_only)

    def _handle_ping(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("to")
        timeout = body.get("timeout", 15.0)
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'to' is required"}}, head_only, 400
            )
            return
        timeout = _clamped_timeout(timeout, 15.0)
        try:
            result = self.bridge.ping(target, timeout=timeout)
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(result, head_only)

    def _handle_info(self, body: Dict[str, Any], head_only: bool) -> None:
        target = body.get("to")
        timeout = body.get("timeout", 15.0)
        if not isinstance(target, str) or not target.strip():
            self._send_json(
                {"error": {"message": "field 'to' is required"}}, head_only, 400
            )
            return
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
            timeout = 15.0
        try:
            timeout = float(timeout)
        except OverflowError:
            # An integer too large for a float is far above the cap.
            timeout = 120.0
        timeout = max(1.0, min(timeout, 120.0))
        try:
            result = self.bridge.peer_info(target, timeout=timeout)
        except PeerError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 404)
            return
        except NodeError as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 502)
            return
        self._send_json(result, head_only)

    def _handle_allowlist(
        self, body: Dict[str, Any], head_only: bool, action: str
    ) -> None:
        try:
            if action == "set-enabled":
                result = self.bridge.allowlist_set_enabled(body.get("enabled"))
            else:
                target = body.get("target")
                if not isinstance(target, str) or not target.strip():
                    self._send_json(
                        {"error": {"message": "field 'target' is required"}},
                        head_only,
                        400,
                    )
                    return
                if action == "add":
                    result = self.bridge.allowlist_add(target)
                else:
                    result = self.bridge.allowlist_remove(target)
        except (AllowListError, PeerError) as exc:
            self._send_json({"error": {"message": str(exc)}}, head_only, 400)
            return
        self._send_json(result, head_only)

    # -- server-sent events ------------------------------------------------

    def _serve_websocket(self) -> None:
        """Serve the /ws live stream: RFC 6455 upgrade, then JSON frames.

        The first frame is the snapshot, like the SSE stream's, and every
        bus event after it goes out as one text frame carrying the event
        itself (``type`` plus payload). A sender thread owns the bus
        subscription and the ping heartbeat; this thread reads client
        frames — ping is answered, text is ignored (the console sends
        nothing but pings today), and a close frame ends the stream.
        """
        upgrade = (self.headers.get("Upgrade") or "").strip().lower()
        connection = (self.headers.get("Connection") or "").lower()
        key = (self.headers.get("Sec-WebSocket-Key") or "").strip()
        version = (self.headers.get("Sec-WebSocket-Version") or "").strip()
        # Browsers do not apply CORS to WebSocket handshakes, so a page
        # on another origin could otherwise read the console over /ws.
        origin = (self.headers.get("Origin") or "").strip()
        if origin and not _is_local_origin(origin):
            host_header = (self.headers.get("Host") or "").strip().lower()
            try:
                origin_netloc = urlsplit(origin).netloc.lower()
            except ValueError:
                origin_netloc = ""
            if not host_header or origin_netloc != host_header:
                self._send_error(
                    HTTPStatus.FORBIDDEN,
                    "cross-origin websocket connections are not allowed",
                )
                return
        if (
            upgrade != "websocket"
            or "upgrade" not in connection
            or not key
            or not _ws_key_is_valid(key)
            or version != "13"
        ):
            self._send_error(
                HTTPStatus.BAD_REQUEST, "websocket upgrade required"
            )
            return
        try:
            subscriber = self.bridge.bus.subscribe()
        except WebBridgeError as exc:
            self._send_error(HTTPStatus.TOO_MANY_REQUESTS, str(exc))
            return

        try:
            self.close_connection = True
            self.send_response(HTTPStatus.SWITCHING_PROTOCOLS)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", _ws_accept_key(key))
            self._cors_headers()
            self.end_headers()
        except BaseException:
            self.bridge.bus.unsubscribe(subscriber)
            raise

        stopped = threading.Event()
        send_lock = threading.Lock()

        def stop() -> None:
            # Unblock the reader thread, which is parked in a blocking
            # read on the client socket, so the handler can unwind.
            stopped.set()
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        def send_frame(payload: bytes, *, opcode: int = _WS_OPCODE_TEXT) -> bool:
            try:
                with send_lock:
                    self.wfile.write(
                        _ws_encode_frame(payload, opcode=opcode)
                    )
                    self.wfile.flush()
                return True
            except (BrokenPipeError, ConnectionResetError, OSError):
                stop()
                return False

        def send_json(payload: Dict[str, Any]) -> bool:
            data = json.dumps(
                payload, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")
            return send_frame(data)

        def pump() -> None:
            try:
                while not stopped.is_set() and not self.bridge.closing:
                    try:
                        event = subscriber.get(timeout=SSE_HEARTBEAT_SECONDS)
                    except queue.Empty:
                        if not send_frame(b"", opcode=_WS_OPCODE_PING):
                            return
                        continue
                    if event is None:
                        return
                    if not send_json(dict(event)):
                        return
            finally:
                stop()

        sender = threading.Thread(
            target=pump, name="tau-ws-pump", daemon=True
        )
        try:
            self.bridge._register_ws_connection(stop)
            # A shutdown that started between the handshake and this
            # registration is not in the bridge's snapshot; bail out
            # instead of serving a connection stop() will never close.
            if self.bridge.closing:
                return
            if not send_json(
                {
                    "type": "snapshot",
                    # Notes are owner-only: a remote console opening the
                    # live stream gets a snapshot without them, like the
                    # GET /api/status listing.
                    "snapshot": self.bridge.snapshot(
                        include_notes=self._is_local_client()
                    ),
                }
            ):
                return
            # A client just opened the console, so the thread view is
            # displaying these messages: send their read receipts.
            self.bridge.mark_displayed_read()
            sender.start()
            # Blocking reads: a socket timeout would poison the buffered
            # rfile (later reads raise OSError), dropping idle clients.
            # The pump's stop() shuts the socket down to wake this read.
            reader = _WebSocketReader(self.rfile, send_frame=send_frame)
            while not stopped.is_set() and not self.bridge.closing:
                try:
                    message = reader.read_message()
                except (_WebSocketFrameError, ConnectionResetError, OSError):
                    break
                if message is None:  # close frame
                    send_frame(b"", opcode=_WS_OPCODE_CLOSE)
                    break
                # Text frames from the client are a no-op: a future
                # client message must not mutate node state unasked.
        finally:
            # Shut the socket down before unregistering: a sender
            # blocked in a write to a non-reading client must be failed
            # here, or bridge shutdown can miss it — the handler may
            # unregister between the bridge's snapshot of live
            # connections and its shutdown of them. The join below
            # then returns promptly instead of waiting on the sender.
            stop()
            stopped.set()
            self.bridge._unregister_ws_connection(stop)
            try:
                subscriber.put_nowait(None)
            except queue.Full:
                pass
            sender.join(timeout=2.0)
            self.bridge.bus.unsubscribe(subscriber)

    def _serve_events(self, query: Dict[str, List[str]]) -> None:
        since = _int_param(query, "since", default=0, minimum=0, maximum=2**31 - 1)
        replay = "since" in query and since > 0
        try:
            subscriber = self.bridge.bus.subscribe()
        except WebBridgeError as exc:
            self._send_error(HTTPStatus.TOO_MANY_REQUESTS, str(exc))
            return

        self.close_connection = True
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self._cors_headers()
        self.end_headers()

        try:
            self._write_event(
                "snapshot",
                {
                    # Notes are owner-only: see the WebSocket snapshot
                    # above — a remote console gets none here either.
                    "snapshot": self.bridge.snapshot(
                        include_notes=self._is_local_client()
                    )
                },
            )
            # A client just opened the console, so the thread view is
            # displaying these messages: send their read receipts.
            self.bridge.mark_displayed_read()
            if replay:
                for event in self.bridge.bus.replay(since):
                    self._write_event(
                        str(event.get("type", "message")),
                        {key: value for key, value in event.items() if key != "type"},
                        event.get("id"),
                    )
            while not self.bridge.closing:
                try:
                    event = subscriber.get(timeout=SSE_HEARTBEAT_SECONDS)
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    continue
                if event is None:
                    break
                self._write_event(
                    str(event.get("type", "message")),
                    {key: value for key, value in event.items() if key != "type"},
                    event.get("id"),
                )
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.bridge.bus.unsubscribe(subscriber)

    def _write_event(
        self,
        name: str,
        payload: Dict[str, Any],
        event_id: Optional[int] = None,
    ) -> None:
        if event_id is not None:
            self.wfile.write(f"id: {event_id}\n".encode("utf-8"))
        self.wfile.write(f"event: {name}\n".encode("utf-8"))
        data = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
        self.wfile.flush()

    # -- static files ------------------------------------------------------

    def _serve_static(self, path: str, head_only: bool) -> None:
        resolved = self.bridge.resolve_static(path)
        if resolved is None:
            if path in ("/", "/index.html"):
                self._send_json(
                    {
                        "name": "tau",
                        "version": __version__,
                        "message": (
                            "web console not built; run `make web-build` or use "
                            "the API under /api/"
                        ),
                    },
                    head_only,
                    404,
                )
            else:
                self._send_error(HTTPStatus.NOT_FOUND, "not found", head_only)
            return

        try:
            data = resolved.read_bytes()
        except OSError:
            self._send_error(HTTPStatus.NOT_FOUND, "not found", head_only)
            return

        content_type = mimetypes.guess_type(str(resolved))[0] or (
            "application/octet-stream"
        )
        if resolved.suffix in (".js", ".mjs"):
            content_type = "text/javascript; charset=utf-8"
        elif resolved.suffix == ".css":
            content_type = "text/css; charset=utf-8"
        elif resolved.suffix == ".html":
            content_type = "text/html; charset=utf-8"
        elif resolved.suffix == ".svg":
            content_type = "image/svg+xml"

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self._cors_headers()
        self.send_header("X-Content-Type-Options", "nosniff")
        if "/_next/static/" in path or path.startswith("/assets/"):
            self.send_header("Cache-Control", "public, max-age=31536000, immutable")
        else:
            self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    # -- helpers -----------------------------------------------------------

    def _post_is_allowed(self) -> bool:
        origin = self.headers.get("Origin")
        return not origin or _is_local_origin(origin)

    def _read_raw_body(self, *, max_bytes: int) -> bytes:
        """Read the request body as bytes, enforcing a size cap.

        The JSON parsing lives in :meth:`_read_body`; routes that must
        verify the submitted bytes themselves (a signed bundle) read
        them here instead, so no re-serialisation can change what the
        signature covers or how large it measures.
        """
        content_type = (
            (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        )
        if content_type != "application/json":
            raise RequestError("Content-Type must be application/json")
        raw_length = self.headers.get("Content-Length")
        try:
            length = int(raw_length or 0)
        except ValueError:
            raise RequestError("invalid Content-Length")
        if length > max_bytes:
            raise RequestError("request body is too large")
        if length <= 0:
            return b""
        return self.rfile.read(length)

    def _read_body(self, *, max_bytes: int = MAX_BODY_BYTES) -> Dict[str, Any]:
        raw = self._read_raw_body(max_bytes=max_bytes)
        if not raw:
            return {}
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise RequestError("request body must be valid JSON")
        if not isinstance(payload, dict):
            raise RequestError("request body must be a JSON object")
        return payload

    def _cors_headers(self) -> None:
        origin = self.headers.get("Origin")
        if origin:
            origin = origin.replace("\r", "").replace("\n", "").strip()
        if origin and _is_local_origin(origin):
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Access-Control-Max-Age", "600")
            # Lets cross-origin console pages read the download's filename.
            self.send_header("Access-Control-Expose-Headers", "Content-Disposition")

    def _send_file(
        self,
        path: Path,
        filename: str,
        head_only: bool = False,
        *,
        content_type: str = "application/gzip",
    ) -> None:
        """Stream *path* as a download named *filename*."""
        # Open before any header is committed: a missing or unreadable
        # archive then reaches the caller as an ordinary error response.
        with path.open("rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header(
                "Content-Disposition", f'attachment; filename="{filename}"'
            )
            self.send_header("Cache-Control", "no-store")
            self._cors_headers()
            self.send_header("Content-Length", str(size))
            self.end_headers()
            if head_only:
                return
            try:
                shutil.copyfileobj(handle, self.wfile)
            except OSError:
                # The 200 and headers are already on the wire, so a second
                # response would corrupt the reply.  Log, and drop the
                # connection so the client sees a truncated transfer.
                log.warning("backup download aborted", exc_info=True)
                self.close_connection = True

    def _send_json(
        self,
        payload: Dict[str, Any],
        head_only: bool = False,
        status: int = HTTPStatus.OK,
    ) -> None:
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode(
            "utf-8"
        )
        if status >= 400:
            # The request body may not have been consumed; close instead of
            # risking keep-alive desynchronisation.
            self.close_connection = True
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        if status >= 400:
            self.send_header("Connection", "close")
        self._cors_headers()
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def _send_error(self, status: int, message: str, head_only: bool = False) -> None:
        self._send_json({"error": {"message": message}}, head_only, status)


def _query_flag(query: Dict[str, List[str]], name: str) -> bool:
    values = query.get(name) or []
    if not values:
        return False
    return values[0].strip().lower() in ("1", "true", "yes", "on")


def _int_param(
    query: Dict[str, List[str]],
    name: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    values = query.get(name)
    if not values:
        return default
    try:
        value = int(values[0])
    except (TypeError, ValueError):
        return default
    return max(minimum, min(value, maximum))
