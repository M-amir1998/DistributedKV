# Durable Raft store (`internal/raftstore`)

The Raft store persists **consensus state**: the hard state (term, vote,
commit), the log entries and the snapshot boundary. It is a separate log from
the storage engine's WAL. The Raft log protects consensus order. The storage
WAL protects state-machine persistence. They never share files, although
both use the same segment and frame format (`internal/wal`, kind
`KindRaft`).

## Contract

`Save(hardState?, entries, snapshot?)` returns only after the update is
**durable and atomic**. Each call is exactly one checksummed frame followed
by `fsync`, so after a crash the update is either fully present or absent.
The node driver sends messages only after `Save` returns. This is how a vote
grant or an append acknowledgement is never sent for state that a crash
could lose.

Every update is validated before it is written:

* the term never decreases;
* the vote never changes within a term;
* entries are contiguous and start inside `(snapshot, last+1]`. Starting
  below `last+1` truncates the conflicting suffix.

A rejected update returns an error and changes nothing. Recovery applies the
same validation, so a log that violates it on disk is reported as
corruption, not silently repaired.

## On-disk format

```
segment  := header(20 bytes, kind=KindRaft) frame*
frame    := [len u32][crc32c u32][type u8][payload]
type 1 update      := flags u8 (1=hard state, 2=snapshot)
                      [term u64 vote u64 commit u64]?  [snapIndex u64 snapTerm u64]?
                      count uvarint, entry*
       entry       := index u64, term u64, type u8, len uvarint, data
type 2 ckpt-begin  := term, vote, commit, snapIndex, snapTerm, entryCount (u64 each)
type 3 ckpt-chunk  := update payload with entries only (≤ ~4 MiB per chunk)
type 4 ckpt-end    := empty
type 5 compact     := index u64, term u64
```

## Space reclamation: checkpoints

Once the active segment exceeds `SegmentBytes` (default 64 MiB), the store
writes a **checkpoint** of the full current state into a new segment:

1. `ckpt-begin`, chunks, `ckpt-end`, then `fsync` the new segment (its
   creation is already directory-synced by `wal.Create`);
2. delete every older segment, then sync the directory.

Replay adopts a checkpoint only when its `ckpt-end` frame is present. Every
segment begins with a checkpoint, and older segments are deleted only after
a newer checkpoint is durable. Recovery therefore requires:

* segment numbers are consecutive;
* the oldest segment holds a complete checkpoint, unless it is segment 1;
* a torn frame or an incomplete checkpoint appears only at the end of the
  last segment.

Anything else fails closed with `ErrCorrupt`, and the node must not start.

**Recovery always writes a fresh checkpoint** into a new segment and deletes
the old ones. This discards a torn tail or an incomplete checkpoint together
with the segment that held it, so later appends never follow garbage. The
cost is proportional to the retained log, which log compaction (milestone
13) bounds.

`Compact(index, term)` records a local snapshot boundary (one frame plus
`fsync`). The caller must make the state-machine snapshot durable first.

## Failure behaviour

| Event | Behaviour |
|---|---|
| Write or fsync error | Sticky: every later `Save` fails (`wal.ErrFatal`). The node stops and must restart through recovery. A failed fsync leaves the page-cache state unknown, so retrying is never safe |
| Torn final frame | Discarded at recovery. The caller never received success for it |
| Complete frame with a bad checksum, bad header or unknown type | `ErrCorrupt`. Fail closed |
| A flip in the final frame's length field | Can look like a torn tail, and the last update is lost. This is an inherent limit of length-prefixed logs without a trailing commit marker. The byte-flip test confirms recovery never invents state |
| Second process opens the directory | `vfs.ErrLocked` (exclusive lock file) |

## Evidence

| Test | Result |
|---|---|
| `TestFileStoreDifferentialWithReopen` | 8 seeds × 400 Raft-shaped operations (term changes, votes, truncating appends, commit advances, snapshot installs, compactions) with 2 KiB segments, random reopen and power loss. The state always equals the in-memory reference |
| `TestFileStoreCrashAtEveryOperation` | Kills the process at every one of the 391 mutating filesystem operations of a 120-operation workload, including checkpoints and segment deletion, then power loss with torn tails. Every acknowledged update survives, and the recovered state equals the acknowledged prefix or that prefix plus the in-flight update. **Mutation check:** removing the `fsync` from `Save` makes this test fail |
| `TestFileStoreCrashDuringRecovery` | Crashes at each of the first 39 operations of recovery itself never change the recovered state |
| `TestFileStoreByteFlips` | Every byte of every segment flipped. 2,798 flips fail closed; 68 recover a state equal to an earlier acknowledged prefix (final frame length or tail cases). None invents state |
| `TestFileStoreStructuralCorruption` | Segment gap, oldest segment without a checkpoint, and an on-disk term regression all fail closed |
| `TestFileStoreSyncFailureIsSticky`, `TestFileStoreRejectsInvalidUpdates`, `TestFileStoreLockAndOSRoundTrip` | Sticky failure; validation without side effects; exclusive lock and a round trip on the real OS filesystem |
| `FuzzDecodeUpdate` | 20 s local smoke run (about 4.1M executions), no failures |
| Simulator `TestFileStoreClusterSurvivesPowerLoss` | 20 seeds, 5 nodes, all on the file store over the crash-model filesystem with 2 KiB segments. Crashes are power loss with torn tails, plus 45 kills part-way through persistence calls. 220 of 226 proposals committed; every committed proposal is applied on every node; all safety invariants hold |

## Limitations

* The store keeps a full in-memory mirror of the retained log (as does the
  Raft instance). Memory is bounded by log compaction (milestone 13).
* A single `Save` must fit in one frame (64 MiB). Raft batching
  (`MaxAppendBytes`) and the client limits (4 MiB batches) keep updates far
  below this.
* Directory fsync is a no-op on Windows (see PROJECT_STATUS.md).
