# claude-io-stub

A lab for driving a `claude` binary that lives on a different machine than
the agent harness. One context: the stub pair, its protocol, and the e2e
harness around it.

## Language

**Machine A**:
The zone where the agent harness (OpenCode / Agent SDK) runs. It spawns the
stub-client and never touches machine B's filesystem.
_Avoid_: client side, local

**Machine B**:
The zone where the real `claude` binary runs, spawned and owned by the
stub-server. It only ever accepts connections.
_Avoid_: server side, remote (use it only with a qualifier, e.g. "remote store")

**stub-server**:
The B-side daemon. Accepts client connections, spawns/owns `claude` children,
and owns the session store.
_Avoid_: daemon, relay (relay is what the pair collectively does)

**stub-client**:
The A-side process the SDK spawns instead of `claude`. Faces: transport
mode (long-lived stdio relay with mirror sync), sess CLI (one-shot store
RPC), and the setup/doctor/sync/unset utilities.
_Avoid_: proxy

**stdio-v1**:
The raw-byte transport protocol: one hello header line, one ack line, then
transparent byte piping for the lifetime of one claude process.
_Avoid_: raw mode, tcp mode

**sess-v1**:
The stateless session-store RPC: exists, messages, fork, delete, merge, list.
_Avoid_: store RPC, projection RPC

**carrier**:
Which listener surface carries a protocol — `tcp-line-v1` or `ws-line-v1`.
Protocols (stdio-v1, sess-v1) are defined independently of the carrier; a
carrier is a choice of how those lines reach the server, not a protocol.
_Avoid_: transport mode, wire mode (they name the stub-client mode, not the surface)

**tcp-line-v1**:
The raw-TCP listener surface: a hello line, an ack line, then the protocol's
lines or byte stream directly on the socket. Has no request boundaries, so no
gateway can route, authenticate or observe it.
_Superseded_: removed by ADR-0005 — the only carrier is `ws-line-v1`.
_Avoid_: raw listener, plain TCP, tcp mode

**ws-line-v1**:
The HTTP/WS listener surface: the store operations as plain HTTP endpoints,
and stdio-v1 re-framed as one text frame per protocol line.
_Avoid_: v2, http mode (it is a second listener, not a replacement)

**tunnel**:
A pre-opened, A-initiated WS that carries one MCP JSON-RPC line per frame,
paired with a B-side helper so tool execution happens on A.
_Superseded_: removed by ADR-0007 — the only MCP consumer was the stock-claude
lab exhibit, which had no runner; production bridges tools over the stdio
control channel instead.
_Avoid_: reverse proxy, port forward

**hello header**:
The first line a client sends: proto name plus argv/env/cwd for the child to
spawn. Env keys are filtered by the allowlist.
_Avoid_: handshake (the ack is part of stdio-v1, not a separate thing)

**store**:
The JSONL session directory (`<store>/projects/**/*.jsonl`) that the server
pins as `CLAUDE_CONFIG_DIR`, so a real claude's own session files ARE the
projected state.
_Avoid_: database, cache

**fork**:
A store copy of a session prefix under a fresh session id with fresh uuids
and a rewritten parentUuid chain, mirroring Agent SDK semantics.
_Avoid_: branch, clone

**tunnel side**:
Which end of a paired WS connection initiates: side=a queues from machine A,
side=b pairs from B's own loopback (the helper claude spawns).
_Superseded_: removed by ADR-0007 with the tunnel itself.
_Avoid_: upstream/downstream

**no-dial assertion**:
The e2e check that the server process owns no outbound connections — the
invariant that machine B never dials machine A.
_Avoid_: network test, ss check

**mirror**:
The A-local copy of B's store at `CLAUDE_CONFIG_DIR`, where opencode's
in-process store helpers do their file work.
_Avoid_: cache (it is the working copy the SDK mutates), replica

**sync**:
The append-only union of the mirror and B's store, by uuid, in both
directions — around each turn automatically, or on demand via
`stub-client sync`.
_Avoid_: replication, backup

**client config**:
The A-side TOML file at `zonepair/client.toml` under the platform config
directory (`ZONEPAIR_CLIENT_CONFIG` overrides the path) that owns
stub-client's relay knobs — server URL, bearer token, mirror dir, mirror
switch — resolved as flag > env > file > default (ADR-0008).
_Avoid_: settings, preferences, opencode env (only `OPENCODE_CLAUDE_PATH`
and `CLAUDE_CONFIG_DIR` live there)

**lab proof**:
A driver mode that demonstrates a production question in miniature (e.g.
`--mcp` proved A-side tool execution) without implying the production shape.
_Avoid_: demo, experiment (they don't name the proven property)

**manifest**:
B's sid→path index plus its presence snapshot (full/delta/unchanged),
persisted as a rebuildable cache at `<store>/.zonepair/manifest.json`; A
consumes it once a day for convergence.
_Avoid_: cache (it is one — but the index role is the point), session list

**presence snapshot**:
A positive manifest answer — one of the three exact JSON shapes. `Unknown`
is never an empty set and never authorizes a deletion.
_Avoid_: session list, exists probe (those are the per-sid/fallback paths)

**idle** (for GC):
`max(<sid>.jsonl mtime, <sid>/ dir mtime)`; a session idle longer than
`--gc-idle` (default 72h) is collectable.
_Avoid_: last-active, stale

**GC**:
B's daily deletion of idle sessions — `<sid>.jsonl` plus its `<sid>/`
directory — skipping sids in `ActiveSessions`. No dry-run.
_Avoid_: prune, cleanup (cleanup-only is A's mode), vacuum

**cleanup-only**:
A's daily reconcile mode: only the purge/reap rows run (11/18/20/27); no
publish, pull, or task work.
_Avoid_: reconcile (the full pass still exists for boot/manual), sweep

**ActiveSessions**:
B's in-memory set of sids currently owned by a `/v1/stdio` child; GC skips
them, and a live child whose `--resume`/`--continue` target cannot be
resolved aborts the GC run.
_Avoid_: live set, session lock
