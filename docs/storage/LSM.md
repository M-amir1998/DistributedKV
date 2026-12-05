# LSM engine: manifest, flush, compaction, recovery

Code: [`internal/lsm`](../../internal/lsm). The engine implements
`storage.Store` and is the backend of `pkg/engine` and of the replicated state
machine.

## Components

| Component | Role |
|---|---|
| `LOCK` | exclusive process lock (`vfs.Lock`) — two processes can never open one directory |
| mutable memtable + `NNNN.wal` | absorbs writes; the WAL segment holds exactly the memtable's batches |
| immutable memtable (≤ 1) | frozen memtable waiting for flush; a second freeze waits → write backpressure |
| `NNNN.sst` | immutable sorted tables (see SSTABLE.md) |
| `MANIFEST` | authoritative live-table set, `logNumber`, `nextFile`, replaced atomically |

There is one sequence source: `Apply(batch, seq)` requires `seq > lastSeq`.

## Lookup priority

`Get`: mutable memtable → immutable memtable → tables. Memtables are always
newer than every table. Among tables, the record with the **highest sequence**
wins; tables are visited in descending `MaxSeq` and the search stops once the
best sequence found is ≥ the next table's `MaxSeq`. Key ranges and Bloom
filters skip tables. File enumeration order is never used.

`Scan`: k-way heap merge (`mergeIter`) over memtables and range-overlapping
tables, ordered by (key ascending, sequence descending); the first record per
key wins; tombstones are masked; output is bounded by `limit`.

## Flush protocol

1. Under the writer lock: if the memtable exceeds `MemtableBytes`, wait until
   no immutable memtable exists, **fsync the current WAL segment**, create a
   new segment (header fsynced, directory fsynced), freeze the memtable.
2. Write the immutable memtable to `NNNN.sst`, fsync it, fsync the directory.
3. Publish a new `MANIFEST` (tmp → fsync → rename → dir fsync) listing the
   table with `logNumber` = the new segment.
4. Delete WAL segments below `logNumber`.

## Compaction (size-tiered baseline)

Tables are bucketed into size tiers (`floor(log4(size / 64 KiB))`). When a tier
holds ≥ `CompactionTrigger` tables, up to `MaxCompactionInputs` of its oldest
tables are merged, newest record per key, into outputs split at
`TargetFileSize`. Outputs are fsynced and published via `MANIFEST`; only after
publication (and after all readers released the state lock) are inputs closed
and deleted. Compaction checks for cancellation every 1024 records and removes
partial outputs. A disk-quota guard skips compaction when the outputs might not
fit.

**Tombstones** are dropped only when the inputs are *all* live tables: then no
older version of the key exists anywhere (memtables are strictly newer and
there are no long-lived snapshots). A partial compaction keeps them
(`TestTombstonesNeverResurrect`). Leveled compaction is **not** implemented.

## Recovery

1. Take the lock. Remove `MANIFEST.tmp` (never authoritative).
2. No `MANIFEST`: if WAL/table files exist → fail closed (`ErrCorruption`, never
   reinitialise a non-empty directory); otherwise create a fresh store.
3. Load and checksum `MANIFEST`; open and validate every live table (metadata
   must match) — missing or corrupt live tables fail closed. Unknown files fail
   closed.
4. Delete unpublished (orphan) tables: their data is still in WAL segments
   ≥ `logNumber`, because WAL segments are deleted only after publication.
5. Replay segments ≥ `logNumber` in order; skip batches with
   `seq ≤ max table seq` (already flushed); require strictly increasing
   sequences; a torn tail is accepted only in the last segment.
6. Write the recovered memtable to a table, start a fresh WAL segment, publish
   `MANIFEST`, delete older segments. Recovery never appends after a torn tail.

## Crash-consistency matrix

State after a crash at each step (durability under the `vfs` model: fsynced
file data and directory entries survive, everything else may be lost).

| Crash point | Durable state | Recovery result |
|---|---|---|
| before WAL append | previous batches | batch absent (was not acknowledged) |
| after append, before fsync | previous batches + maybe a torn/complete frame | batch absent or complete; never partial |
| after fsync (acknowledged) | batch in WAL | batch present |
| rotation: new segment created | old segment fsynced; new may be absent | all acknowledged data in old segment |
| flush: table written, not published | orphan `.sst`, WAL intact | orphan deleted, data replayed from WAL |
| manifest tmp written, not renamed | old `MANIFEST` + tmp | tmp removed, old state + WAL |
| manifest renamed | new `MANIFEST` | table live, older WAL ignored then deleted |
| WAL deletion partially done | obsolete segments < `logNumber` | deleted on recovery |
| compaction outputs written, not published | orphan outputs, inputs live | orphans deleted |
| compaction published, inputs not deleted | inputs are orphans | deleted on recovery |
| crash during recovery itself | any of the above | second recovery converges (tested) |

### Evidence

* `TestCrashAtEveryPersistenceBoundary`: a 250-batch workload (19 flushes,
  9 compactions) is killed at **every one** of its 1,169 mutating filesystem
  operations, followed by simulated power loss with random torn tails. Each
  recovery matches exactly the acknowledged batches, or those plus the single
  in-flight batch, and accepts new writes.
* `TestCrashDuringRecovery`: kills recovery itself at its first 40 operations.
* `TestDifferentialWithFlushCompactionReopen`: 6 seeds × 3,000 random
  operations vs the reference model with forced flushes, compactions, full
  compactions and reopens, in inline and background modes.
* `TestFailClosed`: corrupt/missing live table, missing or corrupt manifest,
  unexpected files, exclusive lock.
* `TestSyncFailureIsFatalAndRecoverable`: a failed fsync makes the store reject
  all writes until reopen; acknowledged data survives.
* Race detector (Linux container) on concurrent readers during background
  flush/compaction.

All of this uses the in-memory crash model and real files on Windows; none of
it is a physical power-loss test.

## Sync modes

* `SyncAlways` (default): fsync before every acknowledgement.
* `SyncNone` (opt-in, weaker): acknowledgement after the OS write; a crash may
  lose an acknowledged *suffix* of batches (never a partial batch, never a gap —
  `TestSyncNoneLosesOnlyUnsyncedSuffix`). Rotation and `Close` still fsync.

Group commit is not implemented (status PLANNED).

## Amplification accounting

* **Write amplification** = (WAL bytes + flush bytes + compaction output
  bytes) / encoded user batch bytes, from `Stats`. Scope: bytes the engine asks
  the OS to write; excludes manifest rewrites and filesystem metadata. The
  differential workload above (tiny 2 KiB memtables, aggressive compaction)
  measured WA ≈ 5.7–6.1 — a stress configuration, not a representative value.
* **Read amplification** (point lookup) = number of table probes per `Get`
  after Bloom/range filtering; bounded by the number of live tables.
* **Space amplification** = live on-disk table + WAL bytes / logical bytes of
  live keys (requires a full scan; reported by the benchmark tool).

## Concurrency

Writers are serialized by `wmu` (WAL append + fsync + memtable insert +
rotation). The state `RWMutex` is held shared by readers for the whole bounded
read and exclusively for state swaps (rotation, table installation). Lock
order: `wmu` → `mu` → memtable lock. At most one background goroutine runs
flush/compaction; `Close` stops it at a safe boundary and waits for it.
