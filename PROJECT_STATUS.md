# Project status

Repository: https://github.com/M-amir1998/DistributedKV
Status: **development (v0.1.0-dev), educational, not production-ready.**

Status vocabulary: `PLANNED` (not started), `EXPERIMENTAL` (code exists,
partial evidence), `IMPLEMENTED` (code + unit tests), `VALIDATED` (code +
tests of the claimed guarantee: crash/failpoint, simulator or multi-process
evidence, as listed).

## Environment (audited 2026-12-05)

| Item | Value |
|---|---|
| OS | Windows 11 Pro (10.0.26300), 12 logical CPUs |
| Go | go1.27.4 windows/amd64, `CGO_ENABLED=0` (no C toolchain) |
| Race detector | Linux container `golang:1.27.4-bookworm` only |
| Docker | 29.8.1 (Linux engine, ~7.6 GB memory) |
| Jenkins | not installed locally — pipeline execution **pending** |
| Secret scan | gitleaks v8.30.1 (container) |
| Disk | ~37 GB free; project data budget kept well under 5 GB |

## Milestones

| # | Milestone | Status | Evidence |
|---|---|---|---|
| 1 | Environment and repo bootstrap | IMPLEMENTED | `go test ./...`, gofmt, vet, gitleaks |
| 2 | Storage interfaces and reference model | IMPLEMENTED | `internal/vfs` crash-model tests, `storagetest` conformance + differential harness, `pkg/engine` contract tests (CAS concurrency, batches, scans) |
| 3 | Binary codec and WAL | IMPLEMENTED | torn-tail at every byte, interior/last-frame CRC corruption, length bomb, header/kind checks, sticky write/sync failure, 50-seed crash replay, batch prefix rejection, 2 fuzz targets |
| 4 | Ordered memtable | IMPLEMENTED | 5-seed differential vs sorted map, SeekGE lower-bound probes, seeded structure determinism, no-aliasing, batch atomicity under concurrent iterators; race-clean in Linux container |
| 5 | SSTables and Bloom filter | IMPLEMENTED | every-byte flip corruption test, truncation, ordering/overlap validation, FuzzOpen + bloom FuzzDecode, no false negatives, measured FPR close to theory (docs/storage/SSTABLE.md) |
| 6 | LSM manifest, flush and compaction | VALIDATED (crash model) | kill at all 1,169 mutating ops of a flush+compaction workload + torn-tail power loss, crash during recovery, 6-seed differential vs oracle with reopen/compaction, tombstone non-resurrection, fail-closed cases, race-clean |
| 7 | Embedded API and standalone benchmark | IMPLEMENTED | `engine.Open` over the LSM; full engine contract suite run on both reference and LSM backends; `internal/bench` histogram/workload/runner tests; measured standalone baseline (docs/benchmarks/STANDALONE.md) |
| 8 | Raft core + deterministic simulator | VALIDATED (simulation: elections) | Raft unit tests (vote rules, durable vote before grant, step-down, CheckQuorum, recovered-state validation, snapshot-ack rule); driver ordering tests (persist before send/apply, failed save sends nothing); simulator: 100-seed election convergence, leader crash, minority partition, crash/restart durability, 40-seed random faults (347 terms, 881 commits, 0 violations), slow-network catch-up, byte-identical replay, negative invariant tests; race-clean. Snapshot/compaction paths unexercised until M13 |
| 9 | Raft replication and commit | VALIDATED (simulation + deterministic scenarios) | Figure 8 (with mutation check of the current-term rule), indirect commit, divergent follower repair (memory + durable log), stale/duplicate/reordered responses, bounded batches; simulator: committed entries survive 30 seeds of crashes/partitions/loss (384/394 committed, all applied everywhere identically), minority-leader proposals never commit |
| 10 | Durable Raft store | VALIDATED (crash model) | one frame + fsync per Save, checkpoint-based space reclamation, fail-closed recovery; kill at all 391 filesystem ops + torn-tail power loss (fsync mutation check), crash during recovery, every-byte flips (2,798 fail closed, none invents state), structural corruption, sticky fsync failure, 8-seed differential vs MemStore, fuzz smoke; 5-node simulator on the file store with 45 mid-persistence kills: all committed proposals applied everywhere |
| 11 | Replicated application and dedup | PLANNED | |
| 12 | Linearizable reads and transport | PLANNED | |
| 13 | Snapshots and catch-up | PLANNED | |
| 14 | Fault injection and history checking | PLANNED | |
| 15 | Telemetry, limits and security | PLANNED | |
| 16 | Deployment and Jenkins | PLANNED | |
| 17 | Measured benchmarks and graphics | PLANNED | |
| 18 | Documentation and verified release | PLANNED | |

## Last verified

* Local build/test: see `docs/development/NEXT_STEPS.md`.
* Race detector: `scripts/ci/race-docker.sh ./...` clean at milestone 4
  (golang:1.27.4-bookworm, linux/amd64).
* Last pushed SHA: recorded after each push in `NEXT_STEPS.md`.

## Known limitations

* No race-detector run on native Windows (cgo unavailable); Linux container
  runs are reported separately.
* Directory fsync is a no-op on Windows; crash-durability of renames on NTFS
  relies on the OS and is not validated by power-loss tests.
