# Key-value contract

The authoritative contract is the package documentation of
[`pkg/kv`](../../pkg/kv/kv.go); this page summarises it with rationale.

| Topic | Rule |
|---|---|
| Keys | Non-empty, ≤ 1024 bytes, arbitrary bytes, unsigned lexicographic order (`bytes.Compare`). Empty keys → `ErrInvalidArgument`. |
| Values | ≤ 1 MiB, arbitrary bytes. Empty value ≠ missing key: `Get` returns a non-nil zero-length slice vs `ErrNotFound`. |
| Ownership | All slices are copied on the way in and on the way out. Results never alias engine memory. |
| Versions | Standalone: engine sequence of the atomic batch. Cluster: Raft log index of the committed command. One version per batch. |
| Delete | Deleting an absent key succeeds, writes a tombstone and returns `existed=false`. |
| CAS | Condition is either *absent* or *exact value*. A failed condition is a successful call with `Swapped=false` and the observed current value. CAS is atomic with respect to every other writer. |
| Batch | ≤ 1000 distinct keys, ≤ 4 MiB. Duplicate keys collapse (last op wins). All-or-nothing visibility and recovery. |
| Scan | Range `[start, end)`, `end=nil` unbounded, limit ∈ [1, 1000]. Each page is a separate read; `Next` = successor of the last key. Pages are **not** a repeatable snapshot. |
| Deadlines | A timeout after submission never implies rollback; see `ErrUnknownOutcome`. |

## Internal namespaces

Engine keys carry a namespace byte (`internal/keyspace`): `0x01` user data,
`0x02` metadata (applied Raft index, client sessions, cluster identity). Public
APIs always prepend `0x01`, so client bytes can never address metadata, and
metadata keys use length-prefixed components to stay unambiguous.

## Sequence numbers

One logical sequence source per store: every atomic batch is applied with a
sequence strictly greater than the last (`storage.ErrSeqOrder` otherwise).
Lookups choose the record with the highest sequence; file order is never used.

## Concurrency

Writers are serialized by the engine (making CAS atomic); readers run
concurrently and observe whole batches only. `Close` waits for the in-flight
writer and then rejects new calls with `ErrClosed`.

## Reference model

`internal/refmodel` is a map-based `storage.Store` used as the test oracle.
`internal/storage/storagetest` provides a conformance suite and a seeded
differential workload (random batches, point reads and range scans with
binary, short and long keys) that every store implementation must pass.
