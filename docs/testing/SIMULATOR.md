# Deterministic simulator (`internal/simulator`)

Evidence produced here is **simulation evidence**: virtual time, a modelled
network, an in-memory durable-state model. It complements, and is reported
separately from, real-process tests.

## What is simulated

| Aspect | Model |
|---|---|
| Time | Virtual milliseconds. An event heap is ordered by (time, sequence number), so ties are broken deterministically |
| Randomness | One `math/rand` source seeded from `Config.Seed`. Each Raft instance gets its own seeded source, derived from seed, node ID and incarnation |
| Network | Per-message delay uniform in `[MinDelayMs, MaxDelayMs]`, so messages reorder. Also drop probability, duplication probability, symmetric partitions and one-way link blocks |
| Crash | Volatile Raft state and the volatile state machine are discarded. Only what reached `LogStore.Save` survives. Messages already in flight to the node are dropped while it is down, but delivered if it has restarted by their arrival time. This is deliberately adversarial: old messages reach a new incarnation |
| Restart | `raft.New` from the durable `raftstore.MemStore`, which validates the recovered state |
| Persistence failure | `MemStore.FailSave` injects errors. The driver error stops the node (fail-stop) |

The simulator drives the **production** `node.Driver`, so it tests the real
persist→send→apply→advance ordering.

## Invariants checked continuously

| Invariant | Check |
|---|---|
| Election safety | At most one leader per term (on every role change and after every event) |
| Log matching (entry level) | Every `(index, term)` ever persisted or sent maps to one command hash |
| Log matching (prefix) | `CheckLogPrefixes`: live logs agree on every entry up to their last common `(index, term)` |
| State-machine safety | All nodes apply the same command at each index, including re-application after crash/restart |
| Leader completeness | A new leader's log contains every entry already applied anywhere |
| Monotonicity | Commit and applied never decrease within an incarnation; applied ≤ commit ≤ last index |
| Durable hard state | Durable term never decreases, and the vote never changes within a term (`MemStore.Save`) |
| Apply order | The state machine sees indices strictly consecutively (no gaps, no repeats) |

Negative tests (`TestInvariantCheckerDetectsViolations`,
`TestDurableStateRegressionRejected`) confirm that each checker fires on a
fabricated violation.

## Scenarios covered by tests (milestone 8)

| Test | Coverage |
|---|---|
| `TestElectionConvergesAcrossSeeds` | 100 seeds, 3 nodes, 1% loss and 1% duplication. A leader is elected within 5 s virtual time. Worst first election observed: 310 ms |
| `TestDeterministicReplay` | The same seed produces a byte-identical JSONL trace |
| `TestLeaderCrashTriggersReelection` | 30 seeds: the leader crashes, a new leader is elected in a higher term, and the old node restarts as a follower |
| `TestPartitionedLeaderStepsDownAndMajorityElects` | 30 seeds, 5 nodes: the minority leader steps down (CheckQuorum), the majority elects, and the cluster heals |
| `TestDurableTermAndVoteSurviveCrashes` | 20 full-cluster crash/restart rounds; recovered term/vote equals durable state |
| `TestRandomFaultsKeepElectionSafety` | 40 seeds × 150 random steps (crash, restart, one-way link block, heal, propose), 5 nodes, 10% loss, 5% duplication, 1–40 ms delay. Non-vacuity is asserted: 347 leader terms, 881 committed entries, 664 crashes and about 583k invariant checks with zero violations |
| `TestSlowNetworkCatchUp` | 20 seeds, 15–25 ms one-way delay, so the round trip exceeds the heartbeat interval. A partitioned follower catches up after heal. This is a regression test for a reject-livelock bug found in review: rejections were dropped whenever a heartbeat had re-issued the probe under a new request ID |
| `TestCommittedEntriesSurviveFaults` | 30 seeds × 120 steps of crashes, restarts, random 2/3 partitions and heals, 5% loss and duplication, proposals on every self-believed leader. After quiescence every committed proposal is applied on every node, and all nodes apply identical sequences. Measured: 394 proposals, 384 committed, 10 lost before commit (never acknowledged) |
| `TestMinorityLeaderProposalsNeverCommit` | 30 seeds, 5 nodes. An isolated old leader accepts proposals until CheckQuorum demotes it. None of them ever commits or is applied anywhere, and the old leader converges to the majority history |

Not yet exercised (milestone 13): log compaction, `MsgSnap` and
`InstallSnapshot`. The simulator never compacts in milestone 8. The
snapshot-ack rule (`TestSnapshotAckDoesNotClaimDivergentSuffix`) has a unit
test only.

## Traces

`Trace` records role changes, persisted hard state and entries, proposals
(as command **hashes**, never payloads), first applications, crashes,
restarts and partitions. Message drops are counted, not listed, unless
`Verbose` is set. `cmd/dkv-sim` writes a scenario trace as JSON lines:

```bash
go run ./cmd/dkv-sim -seed 3 -nodes 5 -scenario partition -out var/sim-partition.jsonl
```

Scenarios: `leader-crash`, `partition`, `churn`. The process exits non-zero
on any invariant violation. Milestone 17 renders figures from these traces.
