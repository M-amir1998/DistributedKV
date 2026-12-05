# Record format and write-ahead log

Code: [`internal/codec`](../../internal/codec), [`internal/wal`](../../internal/wal).

## Frame

```
+---------------+---------------+---------+------------------+
| length uint32 | crc32c uint32 | type u8 | payload [length] |
+---------------+---------------+---------+------------------+
```

* Little-endian, explicit sizes, no architecture-dependent encoding, no `gob`.
* `crc32c` (Castagnoli) covers `type || payload`. A checksum detects accidental
  corruption only; it is not authentication.
* `length` is checked against a configured maximum (default 64 MiB) **before**
  any allocation.

## Segment

```
header: "DKVL" | version u16 | kind u8 | reserved u8 | segment u64 | crc32c u32
frames...
```

`kind` separates storage-engine WALs (`1`) from Raft logs (`2`): a file of one
kind is rejected by the other subsystem.

## Atomic batches

A write batch is encoded as **one** frame
(`version | seq | count | ops…`), so a batch is either fully recovered or not
at all. Every strict prefix of a batch payload fails to decode (tested), and a
torn frame is never delivered to the caller.

## Recovery classification

| Observation | Classification | Action |
|---|---|---|
| File shorter than the 20-byte header | torn header (crash during creation) | treat segment as empty, rewrite header on reopen |
| Header complete but bad magic / version / kind / checksum | corruption | fail closed |
| < 9 bytes after the last valid frame | torn tail | truncate on reopen |
| Header present, declared length runs past EOF | torn tail | truncate on reopen |
| Declared length > maximum | corruption (length bomb) | fail closed |
| Complete frame, checksum mismatch (anywhere, including last frame) | corruption | fail closed, report offset |

Replay never scans past a corrupt frame and never deletes data automatically.
`wal.Inspect` reports frame counts, types, valid end and the offset of any
torn tail or corruption **without** exposing payload bytes.

The torn-tail rule assumes the append-only failure model: a crash can lose or
truncate unsynced appended bytes but does not invent garbage inside synced
data. Media corruption that happens to look like a truncated final frame would
be classified as a torn tail — an accepted limitation shared with most
log-structured stores.

## Write and sync errors

Any write or `fsync` error marks the writer permanently failed (`wal.ErrFatal`).
`fsync` is never retried: after a failed `fsync` the kernel may have dropped
dirty pages, so the durable state is unknown. The owner stops accepting writes
and recovery happens by reopening (which re-reads what is actually on disk).

## Crash-consistency table (single segment)

| Step | Durable state after a crash at this point |
|---|---|
| `Create`: file created, header written | segment absent (directory not synced) or torn header |
| header `fsync`, directory `fsync` | empty valid segment |
| `Append` (write only) | frame absent, torn, or (if the OS flushed it) complete |
| `Sync` returns OK | frame complete and recoverable |
| `Sync` returns error | unknown → writer failed, recovery decides from disk |
| `OpenAppend` after recovery | torn bytes truncated and synced before new appends |

These guarantees are validated with `vfs.Mem` crash simulation (unsynced bytes
dropped, random torn prefixes kept) and byte-by-byte truncation tests. They
are **not** validated against physical power loss.
