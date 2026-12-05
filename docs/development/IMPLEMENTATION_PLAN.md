# Implementation plan and binding design decisions

This file records decisions that later milestones depend on. Change a decision
only with an ADR (`docs/adr/`) and a note here.

## Toolchain

* Go 1.27.4 (current stable on go.dev as of 2026-12-05; 1.27 and 1.26 are the
  supported lines). `GOTOOLCHAIN=local`. Module path
  `github.com/M-amir1998/DistributedKV`.
* **Zero third-party Go dependencies** in the core. Standard library only
  (`net/http`, `encoding/binary`, `hash/crc32`, `log/slog`, `crypto/tls`).
* Race detector: requires cgo; on Windows hosts it runs in
  `golang:1.27.4-bookworm` via `scripts/ci/race-docker.sh`.
* Secret scan: gitleaks v8.30.1 container image (`scripts/ci/secret-scan.sh`).

## D1 — Filesystem seam (`internal/vfs`)

All persistence (WAL, SSTable, manifest, raft log, snapshots) goes through
`vfs.FS`. Two implementations:

* `vfs.OS` — real files. `SyncDir` is a no-op on Windows (directory fsync is
  not supported there); documented as a platform limitation.
* `vfs.Mem` — in-memory crash model: each file keeps *volatile* and *synced*
  contents; directory entries (create/rename/remove) become durable only after
  `SyncDir`. `Crash()` reverts to durable state (optionally keeping a torn
  prefix of unsynced appends). An injectable hook fails any operation by
  name/ordinal so tests can crash or error at every persistence boundary.

## D2 — Key namespaces

Engine-level key = 1 namespace byte + raw bytes.
`0x01` = user keys (all public APIs prepend it), `0x02` = internal metadata
(applied index, client sessions, cluster identity). Metadata keys use
length-prefixed components after the namespace byte. A client key can never
collide with metadata because public APIs cannot emit a `0x02` prefix.

## D3 — Sequence numbers / versions

One logical sequence source per engine. Every atomic batch gets exactly one
sequence number shared by all its records (duplicate keys within one batch are
collapsed, last write wins, at batch build time).

* Standalone: `Write(batch)` assigns `lastSeq+1`.
* Cluster: the state machine calls `WriteAt(batch, seq=raftIndex)`; the
  engine requires `seq > lastSeq`. Hence a key's **version = Raft log index**
  of the command that last wrote it.

The memtable stores only the newest record per user key. Each SSTable holds at
most one record per user key. Lookups across tables choose the **maximum
sequence**, never file order.

## D4 — Raft core shape

`internal/raft` is a pure step machine: `Tick()`, `Step(Message)`,
`Propose(data)`, `Ready()` and `Advance(Ready)`. A Ready contains, in the
order the driver must honour them:

1. `HardState` + `Entries` (append, implicitly truncating from first index)
   + `Snapshot` → **persist** (one atomic raftstore frame, fsync).
2. `Messages` → **send** (only after step 1).
3. `CommittedEntries` → **apply** (only entries ≤ commit and ≤ durable index).

`Advance` reports the durable index; only then does the leader count its own
copy toward the commit quorum. The same driver (`internal/node`) is used by
the deterministic simulator and the real process.

## D5 — Durability per layer

* Raft log (`internal/raftstore`): append-only checksummed frames; each Ready
  written as one frame then fsynced. HardState = {Term, Vote, Commit}.
* State machine engine: every applied entry writes `meta/applied = index` in
  the same atomic batch as its effects; the driver calls `engine.Sync()` once
  per Ready before completing client waiters.
* Standalone engine: `SyncAlways` by default.

## D6 — Transport

Standard-library HTTP/1.1 with a versioned binary codec for peer messages and
a JSON gateway for clients. gRPC/protobuf remains **PLANNED** (see
`docs/adr/0004-transport-stdlib-http.md`).

## D7 — Read path

Default linearizable reads (Get and bounded Scan) are proposed through the Raft
log and evaluated at apply time. ReadIndex, lease reads and follower reads are
not implemented in v0.1.

## D8 — Client dedup

Per-session `(clientID, seq)` with one outstanding write per session. The state
machine stores the last `(seq, payload digest, result)` per session, bounded
session count, deterministic LRU eviction by last-applied log index.

## Milestone order

See `PROJECT_STATUS.md` for the live registry.
