# Changelog

All notable changes are recorded here. The project follows semantic
versioning once a release is tagged; until then versions are `v0.1.0-dev`.

## [Unreleased]

### Added
- Repository bootstrap: Go module, `dkv-server` version stub, Makefile,
  local CI scripts, Jenkinsfile skeleton, security/contributing policies and
  status tracking documents.
- `internal/vfs`: filesystem seam with OS implementation (exclusive lock
  files) and an in-memory crash model (unsynced data and directory entries
  lost on crash, torn tails, failpoint hooks).
- `pkg/kv` contract, `internal/keyspace` namespaces, `internal/storage`
  store interface, `internal/refmodel` oracle and `pkg/engine` embedded API
  (Get/Put/Delete/CAS/WriteBatch/Scan).
- `internal/codec` (CRC32C, bounded decoder, frames, batch encoding) and
  `internal/wal` (segmented checksummed log with torn-tail vs corruption
  classification, sticky fatal write/sync errors, offline inspection).
- `internal/memtable`: seeded skip list keeping the newest record per key,
  tombstones, atomic batch insertion, read-locked iterators, benchmarks.
- `internal/bloom` (double-hashing filter, versioned, safe disable) and
  `internal/sstable` (checksummed blocks, sparse index, validated footer,
  ReadAt reader, iterator) with corruption and fuzz tests.
- `internal/lsm`: manifest-backed LSM store with WAL-per-memtable, ordered
  flush publication, size-tiered compaction with safe tombstone handling,
  k-way merge scans, fail-closed recovery, sync modes, disk quota and
  crash-at-every-boundary tests.
- `engine.Open` (persistent embedded engine over the LSM), `internal/bench`
  (log-linear histograms, seeded uniform/zipf workloads, closed/open-loop
  runner, high-resolution Windows clock, results manifests) and
  `cmd/dkv-bench` standalone scenarios with a measured baseline in
  docs/benchmarks/STANDALONE.md.
- `internal/raft` (independent Raft step machine: elections, replication with
  the current-term commit rule, CheckQuorum, flow control, recovered-state
  validation), `internal/node` driver (persist → send → apply → advance),
  `internal/raftstore` in-memory durable model, `internal/simulator`
  (deterministic discrete-event simulator with continuous safety invariants
  and JSONL traces) and `cmd/dkv-sim`.
- Raft replication evidence: Figure 8 scenario with a mutation check,
  divergent-follower repair, stale/duplicate response handling, bounded
  append batches, and simulator tests that committed entries survive faults
  while minority-leader proposals never commit.
- `raftstore.FileStore`: durable Raft hard state, entries and snapshot
  boundary in checksummed `KindRaft` segments (one frame + fsync per save,
  checkpoint rotation, fail-closed recovery). The simulator can run every
  node on it with power-loss crashes and kills during persistence.

### Fixed (found in review before commit)
- Append rejections were ignored when a heartbeat re-issued the probe under a
  new request ID, livelocking follower catch-up whenever the round trip
  exceeded the heartbeat interval.
- A follower whose log already contained a received snapshot point
  acknowledged its whole log instead of the snapshot index, which could let
  a leader count a divergent suffix toward a quorum.
