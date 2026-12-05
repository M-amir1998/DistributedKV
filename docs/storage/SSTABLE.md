# SSTables and Bloom filters

Code: [`internal/sstable`](../../internal/sstable/sstable.go),
[`internal/bloom`](../../internal/bloom/bloom.go).

## Table format (version 1)

```
header (16)   "DKVSST01" | version u32 | reserved u32
data blocks   entries… | crc32c u32          (target 4 KiB, max 8 MiB)
  entry       key bytes | seq u64 | kind u8 | value bytes (puts only)
index block   smallest bytes | count | count × {lastKey bytes | offset u64 | length u32} | crc32c
bloom block   filter encoding | crc32c
footer (64)   indexOff u64 | indexLen u32 | bloomOff u64 | bloomLen u32 |
              entries u64 | minSeq u64 | maxSeq u64 | version u32 | crc32c u32 | "DKVSST01"
```

* One record per key, keys strictly increasing (the writer rejects anything
  else). Each record carries its sequence number and tombstone flag.
* The reader uses positionless `ReadAt` (no mmap). Index and filter are loaded
  and validated at open: layout must be contiguous
  (`header | data | index | bloom | footer`), every block must be inside the
  data region with no gaps or overlap, index keys must increase, and checksums
  must match.
* Each block read is checksum-verified and its key order is re-validated
  against the index (last key must match, first key must follow the previous
  block). Corruption is an error, never a wrong answer.
* Lookup: Bloom filter → binary search on the sparse index → decode one block
  → binary search inside the block. O(log B + block size).

### Corruption evidence

`TestCorruptionDetectedEverywhere` flips **every byte** of a multi-block table
in turn: each flip either fails `Open`/`Get`/iteration with `ErrCorrupt` or
leaves results byte-identical (reserved header word). `TestTruncatedFileRejected`
truncates at every 7th byte. `FuzzOpen` feeds arbitrary bytes (20 s smoke).

## Bloom filter

* k probes with Kirsch–Mitzenmacher double hashing over a 64-bit hash
  (FNV-1a + fmix64 finaliser), `k = round(bitsPerKey · ln 2)`.
* Explicit `version` and `hashVersion` bytes. An unknown version decodes to a
  **disabled** filter (`MayContain` always true): an unsupported filter may cost
  extra block reads but can never skip valid data. A malformed filter of a
  known version, or a filter failing its block checksum, fails the table open.
* No false negatives (tested across 1–16 bits/key).

### Measured false-positive rate

Workload: 100,000 inserted keys (`in-%08d`), 100,000 disjoint probes
(`out-%08d`), one deterministic run (`go test -v -run TestFalsePositive ./internal/bloom/`).

| bits/key | k | observed FPR | theoretical (1−e^(−k/b))^k |
|---:|---:|---:|---:|
| 6 | 4 | 0.05583 | 0.05606 |
| 10 | 7 | 0.00857 | 0.00819 |
| 14 | 10 | 0.00127 | 0.00120 |

Observed variability: the test tolerates ±60% around the theory because a
single 100k-probe run of a ~1% event has a standard error near 3%; across
different key sets the rate fluctuates accordingly. Memory cost is exactly
`bitsPerKey/8` bytes per key; CPU cost is k hash-position probes per lookup.

### Lookup microbenchmarks

Environment: i5-1335U, Windows 11, go1.27.4, in-memory `vfs.Mem`, 20,000
records, single run (`go test -bench . -benchmem ./internal/sstable/`):

| Benchmark | ns/op | B/op |
|---|---:|---:|
| Get hit (bloom 10 bits/key) | 2890 | 9769 |
| Get miss, bloom 10 bits/key | 27 | 36 |
| Get miss, no bloom | 3291 | 9280 |

The filter turns a negative lookup from a block read + decode into ~27 ns.
A hit decodes a whole block (allocation-heavy); a block cache and allocation-
free block search are deferred optimisations (status: PLANNED).
