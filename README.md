# About

**A peer-to-peer network in Python, built on the [Reticulum Network Stack](https://reticulum.network/).**

`tau` gives every participant a cryptographic identity, a self-authenticating
address, and an encrypted link to other peers. There is no server, no account
and no central directory: nodes find each other through signed Reticulum
announces, then talk directly over encrypted links.

```
             announce: "tau.node",  name + capabilities
        .----------------------------------------------.
        |                                              |
        v                                              |
  +-----------+      encrypted RNS Link          +-----------+
  |   alice   | <------------------------------> |    bob    |
  |  identity |   /tau/ping   /tau/info         |  identity |
  |  tau.node |   /tau/message /tau/peers        |  tau.node |
  +-----------+                                  +-----------+
        ^                                              ^
        |          Reticulum transports:               |
        +------ TCP, LAN AutoInterface, LoRa, ... -----+
```

Reticulum handles identity, encryption, path discovery and transport. `tau`
adds the peer-to-peer application layer:

- **Self-sovereign identity** — X25519 + Ed25519 keys stored locally.
- **Encrypted, authenticated links** — no plaintext on the wire.
- **Transport agnostic** — TCP, LAN multicast, packet radio, and the other
  Reticulum interfaces work without changing the application.
- **Small and local-first** — a single Python package and one dependency
  (`rns`); no database, broker or daemon required.

What it includes:

- **Direct messages** — encrypted DMs with replies, reactions, edits,
  retracts, polls, disappearing messages, drafts, and read cursors.
- **Group DMs and public channels** — signed group messages, polls and
  retracts; channels with topics, pins, search and sync.
- **Tan** — a federated social feed on the same destinations: every post is
  signed by its author and chained to that author's previous post by SHA-256,
  so any node can relay and verify it.
- **Store-and-forward** — when a peer is offline, messages wait in the
  sender's outbox and sealed, encrypted copies are left with up to three
  reachable peers, so the recipient can collect them later from any holder.
- **Web console** — a Next.js console served by the Python bridge, mirroring
  messages, peers and the Tan feed at `http://127.0.0.1:8787/`.
- **LXMF interop** — every peer's LXMF delivery address derives from its
  public key; `tau serve --lxmf` also runs an LXMF router and propagation
  node.
- **File transfer** — signed offers over an RNS Resource, up to 10 MiB, to
  nodes that opted in.

# Setup

Requires Python 3.9+ and [Reticulum](https://pypi.org/project/rns/).

```bash
git clone https://github.com/lucipas/tau.git
cd tau
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"     # or: make venv
.venv/bin/tau --help
```

The package installs a `tau` console script. In the examples below, use
`.venv/bin/tau` if the virtualenv is not activated.

## Quick start: two nodes on one machine

The included demo starts both nodes, discovers the peer and exchanges a
message:

```bash
make demo
```

Or do it by hand. **Terminal 1** — start a listening node:

```bash
tau init --data-dir /tmp/alice --name alice \
  --tcp-listen 127.0.0.1:4343 --no-auto-interface
tau serve --data-dir /tmp/alice --announce-interval 5
```

**Terminal 2** — start a second node, discover Alice and message her:

```bash
tau init --data-dir /tmp/bob --name bob \
  --tcp-connect 127.0.0.1:4343 --no-auto-interface

tau discover --data-dir /tmp/bob --duration 10
tau send --data-dir /tmp/bob --to alice "hello over reticulum"
tau ping --data-dir /tmp/bob --to alice
```

`--to` accepts a peer name, a full 32-character destination hash, or a unique
hash prefix (at least 4 characters). Alice sees the message in her `serve`
terminal; Bob gets the echoed response and the round-trip time.

## LAN use

`tau init` enables Reticulum's **AutoInterface** by default, so nodes on the
same LAN find each other with no configuration:

```bash
tau init --name alice
tau serve
```

```bash
tau init --name bob
tau discover --duration 10
tau send --to alice "hi"
```

If multicast is unavailable (some containers, firewalled networks), use
`--tcp-listen` / `--tcp-connect` as in the quick start, or edit
`<data-dir>/reticulum/config` and add any interface Reticulum supports (TCP,
I2P, RNode/LoRa, serial, KISS, ...). All tau nodes must use the `tau` app name
and the `node` aspect, which is hard-coded in the protocol.

## Web console

A small Next.js + Tailwind console can mirror everything that reaches a node
and send messages back over the mesh. It is exported as static files and served
by the Python bridge, so no Node process is needed at runtime.

```bash
make web-build            # npm install && next build -> web/out
tau serve --http          # console + JSON API on http://127.0.0.1:8787/
```

Open <http://127.0.0.1:8787/>. The page streams inbound messages, peers and
their latency in real time over server-sent events. Use `--web-dir` or
`TAU_WEB_DIR` to serve a different build, and `make web-dev` for the Next.js
dev server on port 3000 (the console talks to the bridge on port 8787).

The bridge binds to loopback by default. It can send messages as this node, so
only pass `--http-allow-remote` together with a non-loopback `--http` address
when you really mean to expose it.

## Data directory and backups

By default everything lives in `~/.tau` (override with `TAU_HOME` or
`--data-dir`): the identity (`identity`, mode `0600` — this is your address),
the peer registry, the outbox, the inbox, the Tan database, and the Reticulum
config. Back up the identity if you want to keep the same address:

```bash
tau id export --to ~/tau-identity.backup   # atomic write, chmod 600
tau id import --from ~/tau-identity.backup # into a fresh data directory
```

To back up everything at once, use `tau backup` (identity, peers, outbox,
inbox, Tan database and rules, allowlist, groups, block list, files, and the
Reticulum config):

```bash
tau backup ~/tau-backup.tar.gz
tau restore ~/tau-backup.tar.gz   # into a fresh data directory
```

The archive holds the identity, so keep it as private as the identity file
itself. Both commands refuse while a node is serving on the data directory.

## Full command reference

Every command and flag — DMs, groups, channels, Tan, polls, files, LXMF,
backups — is documented in [FLAGS.md](FLAGS.md).
