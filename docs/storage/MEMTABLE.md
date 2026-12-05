# Memtable

Code: [`internal/memtable`](../../internal/memtable/memtable.go).

## Structure

A skip list over engine keys with unsigned lexicographic ordering.

* Node height is drawn from a seeded `math/rand` source with promotion
  probability p = 1/4 and a configurable maximum level (default 12, enough for
  ~4¹² = 16M keys). The same seed gives the same structure (tested).
* Expected cost: O(log n) search/insert, O(log n + k) for a k-key range.
* Each key stores only its **newest** record `(seq, value | tombstone)`.
  v0.1 has no long-lived read snapshots, so older versions inside one memtable
  are never observable. Tombstones are kept: they must mask older values in
  SSTables until compaction proves no older version can reappear.
* Absent vs deleted vs empty: absent = no node; deleted = node with
  `Tombstone=true`; empty value = node with a zero-length non-nil value.

## Concurrency

`sync.RWMutex`: a batch is inserted under the write lock (readers see whole
batches only; tested with concurrent iterators), lookups use the read lock,
and an iterator holds the read lock until `Close`. Iterators must therefore be
short-lived; the engine only uses them for bounded scans and flushes of
*immutable* memtables (which receive no further writes).

Lock order in the engine: engine state lock → memtable lock. Writers follow
the same order, so no lock-order inversion exists.

## Ownership

Keys/values are copied on insert. `Get` returns copies. Iterator records alias
internal slices that are never mutated in place (an overwrite installs a new
value slice), so a value obtained before an overwrite remains intact (tested).

## Measured microbenchmarks

Environment: 13th Gen Intel Core i5-1335U, Windows 11, go1.27.4, single run of
200,000 iterations each (`go test -bench . -benchtime 200000x -benchmem
./internal/memtable/`), random 20-byte keys. These are indicative laptop
numbers from one run, not a performance claim.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Memtable insert | 2131 | 250 | 5 |
| `map` insert (baseline, unordered) | 248 | 173 | 2 |
| Memtable get (100k keys) | 1565 | 48 | 2 |
| Sorted-slice binary search (baseline, static) | 270 | 0 | 0 |
| Memtable 100-key range scan | 12921 | 24 | 1 |

Interpretation: the skip list pays for ordered, incrementally updatable
iteration with ~6–9× the cost of the unordered/static baselines (pointer
chasing, defensive copies, per-batch scratch allocation). Optimisations
(arena allocation, reusing the `prev` array, lock-free reads) are deferred
until the full engine benchmarks show the memtable on the critical path.
