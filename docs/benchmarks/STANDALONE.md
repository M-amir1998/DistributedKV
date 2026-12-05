# Standalone engine benchmark (milestone 7)

Kind: **real-process, single-node, embedded engine** measurement. These
numbers describe this machine, this filesystem and this build only. They are
not cluster numbers, not production numbers and not comparable to other
systems' published results.

Run: `standalone-small-20261205T012313Z`. The compact data (manifest,
config, per-trial summary, metrics CSV) is committed under
[`data/standalone-small-20261205T012313Z/`](data/standalone-small-20261205T012313Z/).
Full histograms stay in the local, ignored `results/` directory.

Reproduce:

```bash
go run ./cmd/dkv-bench -profile small -fs-label NTFS -results results
```

## Environment

| Item | Value |
|---|---|
| OS / arch | windows/amd64 (Windows 11) |
| CPU | 13th Gen Intel Core i5-1335U, 12 logical CPUs (laptop, power management active) |
| Go | go1.27.4 |
| Filesystem | NTFS, internal SSD |
| Latency clock | QueryPerformanceCounter (Go's monotonic clock is too coarse on Windows) |
| Build | `d67224f` plus uncommitted milestone-7 changes (`dirty_worktree: true`) |

## Method

* Profile `small`: 10,000 preloaded keys, 128-byte values, 1 s warm-up, 5 s
  measured, 3 trials per configuration, each trial in a fresh data directory.
* Closed loop: each worker issues the next operation when the previous one
  completes. Latency therefore excludes client-side queueing. The open-loop
  mode in `internal/bench` exists but is not used in this run.
* Throughput counts successful operations only. No operation failed in this
  run.
* Tables report the **median of the 3 trials**, with the throughput range
  across trials. Latency percentiles come from log-linear histograms with 32
  sub-buckets per power of two (≈3% relative bucket error).
* The laptop runs other software. Trial-to-trial variance is large, up to
  2× for some configurations. Treat the numbers as an order of magnitude,
  not as precise values.

## Results

### Sync policy (write-only, uniform keys)

| Sync | Concurrency | Throughput ops/s (median, range) | p50 µs | p99 µs | p99.9 µs |
|---|---:|---|---:|---:|---:|
| always (fsync per write) | 1 | 2,740 (1,850–4,024) | 279 | 1,114 | 2,687 |
| always | 4 | 3,118 (2,941–4,148) | 1,344 | 4,588 | 11,272 |
| always | 16 | 1,073 (1,039–1,228) | 7,471 | 90,178 | 142,606 |
| none (OS buffered) | 1 | 76,995 (56,196–111,231) | 8.1 | 68 | 279 |
| none | 4 | 55,489 (51,105–59,613) | 13.8 | 541 | 2,064 |
| none | 16 | 26,451 (25,232–51,121) | 13.6 | 14,418 | 57,672 |

Interpretation:

* `SyncAlways` costs one WAL fsync per write: about 0.2–0.4 ms each on this
  SSD.
* The engine has **no group commit**. Writers serialize on one lock and each
  pays its own fsync, so added concurrency only adds queueing. At 16 writers,
  throughput drops and tail latency explodes. Group commit (one fsync for
  several queued batches) is the obvious improvement. It is listed as future
  work, not implemented.
* `SyncNone` acknowledges writes before they are durable. A crash can lose a
  suffix of acknowledged writes (see docs/storage/LSM.md). Concurrency does
  not help there either: the single writer lock is the bottleneck.

### Mixed workloads (zipf s=1.1, concurrency 4, SyncAlways)

| Mix | Throughput ops/s (median, range) | p50 µs | p99 µs | p99.9 µs |
|---|---|---:|---:|---:|
| 95% read / 5% write | 34,081 (5,991–37,655) | 1.8 | 2,228 | 12,583 |
| 50% read / 50% write | 3,902 (2,263–4,643) | 71.7 | 6,292 | 26,214 |
| 60% read / 20% CAS / 20% write | 3,641 (3,162–4,901) | 7.8 | 16,515 | 50,332 |
| 90% read / 10% scan (20 keys) | 21,704 (6,901–25,789) | 2.2 | 2,556 | 12,845 |

Reads are served from the memtable or a SSTable whose index and Bloom filter are held in memory in a few
microseconds. The tails come from reads that queue behind fsync-bound
writers and background flushes. Every write and CAS pays a durable fsync,
so write-heavy mixes are bounded by the sync-policy numbers above.

### Value size (write-only, SyncNone, concurrency 1)

| Value bytes | Throughput ops/s (median, range) | p50 µs | p99 µs | p99.9 µs |
|---:|---|---:|---:|---:|
| 16 | 143,351 (142,633–204,089) | 3.9 | 36 | 135 |
| 128 | 118,380 (117,616–159,750) | 5.6 | 49 | 156 |
| 1,024 | 69,795 (66,332–81,754) | 5.9 | 61 | 225 |
| 8,192 | 1,253 (1,249–1,352) | 32.8 | 254 | 343,933 |

With 8 KiB values the default memtable (4 MiB) fills every ~500 writes. The
design keeps a single immutable memtable (backpressure, see LSM.md), so
writers stall while the previous flush and its compactions complete. The
p99.9 of ~0.34 s is those stalls. This is a deliberate simplicity/robustness
trade-off, made visible here.

### Recovery time (WAL replay)

| WAL records (128-byte values) | Open time, 3 trials (ms) |
|---:|---|
| 10,000 | 98.5, 106.2, 80.8 |
| 50,000 | 427.5, 410.5, 454.5 |
| 100,000 | 945.8, 998.9, 905.6 |

Recovery is linear in the WAL length, about 9 µs per record. It includes CRC
validation, replay into a memtable, the mandatory flush of recovered data to
an SSTable, and WAL rotation.

### Compaction under churn (20% deletes, concurrency 4, SyncNone, 256 KiB memtable)

| Metric | Trials |
|---|---|
| Throughput ops/s | 42,464 / 42,132 / 42,991 |
| Flushes / compactions | 179–180 / 58 |
| Write amplification (bytes written to WAL+tables ÷ user bytes) | 3.24 / 3.25 / 3.24 |
| Space amplification ((table + WAL bytes) ÷ live logical bytes) | 2.65 / 2.62 / 2.74 |

Size-tiered compaction keeps write amplification low. The cost is space
amplification: obsolete versions and tombstones persist until a tier merges.
Write amplification is defined in docs/storage/LSM.md; space amplification
is computed by `dkv-bench` from end-of-run table/WAL sizes and a full scan.

## Limitations

* Single laptop, single run of 3 trials, shared with other processes.
* No group commit, a single writer lock and a single immutable memtable.
  These are the main known bottlenecks.
* The Windows directory fsync is a no-op (see PROJECT_STATUS.md). `SyncAlways`
  numbers include only file fsync cost.
* Cluster benchmarks (Raft replication, HTTP transport) come in milestone 17
  and are reported separately.
