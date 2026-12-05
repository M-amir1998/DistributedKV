# Raft core (`internal/raft`)

An independent implementation of the Raft consensus algorithm (Ongaro &
Ousterhout, *In Search of an Understandable Consensus Algorithm*, 2014). It
is written for this project and does not wrap or copy another library.

## Shape: a pure step machine

`raft.Raft` performs no I/O, starts no goroutines and reads no clocks. Its
inputs are:

* `Tick()`: one logical time unit;
* `Step(Message)`: a received message;
* `Propose(data)`: a client command (leader only);
* `Advance(Ready)`: acknowledgement that a `Ready` batch was processed.

Its output is `Ready()`, a batch of side effects. The node driver
(`internal/node`) is the **only** code that executes them, always in this
order:

1. install a received snapshot into the state machine, if any;
2. **persist** the hard state (term, vote, commit), the new log entries
   (truncating a conflicting suffix) and the snapshot boundary, atomically
   and durably (`LogStore.Save`);
3. **send** messages, only after everything they depend on is durable. A
   vote grant or an append acknowledgement is never sent for state that
   could be lost in a crash;
4. **apply** committed entries in log order;
5. `Advance`.

The deterministic simulator and the real server run this same driver, so the
simulator tests the production control loop, not a model of it.

## Safety rules implemented

| Rule | Where |
|---|---|
| A node votes at most once per term; the vote is durable before the grant is sent | `handleVote`, `Ready.HardState`, driver ordering |
| Vote only for a candidate whose log is at least as up to date (last term, then last index) | `handleVote` |
| A higher term in any message makes the node a follower and clears its vote | `Step` |
| Messages from older terms are not processed. Requests get a response carrying the newer term; stale responses are dropped | `Step` |
| A leader appends a no-op in its new term | `becomeLeader` |
| **Current-term commit rule**: the commit index advances only to an index replicated on a quorum whose entry has the leader's current term. Older entries commit indirectly | `maybeCommit` |
| The leader counts its own entry toward the quorum only once it is durable (`Match = stable`, updated in `Advance`) | `Advance`, `becomeLeader` |
| Entries are applied only up to `min(commit, stable)` | `committedEnd` |
| A follower never truncates entries that match the leader, and never overwrites a committed entry (doing so panics: fail-stop) | `handleAppend` |
| Log consistency check on `(prevIndex, prevTerm)`; conflict hint skips a whole term | `handleAppend` |
| Two leaders in one term is impossible. Receiving a leader message while leader panics (fail-stop, caught by the simulator) | `followLeader` |
| CheckQuorum: a leader that has not heard from a quorum within an election timeout steps down, so an isolated old leader stops accepting proposals | `Tick` |
| Stale append rejections (an old `ReqID`) cannot move `Next` backwards | `handleAppResp` |
| Recovered state is validated (contiguous log, monotone terms, commit within the log, applied within `[snapshot, commit]`). Invalid state fails closed | `New` |

## Replication and flow control

* One AppendEntries in flight per follower (`Progress.Waiting`), tagged with
  a request ID. Each heartbeat re-sends the current window under a new
  request ID, which recovers from message loss.
* Batches are bounded by `MaxAppendEntries` and `MaxAppendBytes`.
* `MaxUncommitted` bounds the leader's uncommitted suffix. Beyond it,
  `Propose` returns `ErrProposalDropped` (explicit backpressure).
* If a follower needs compacted entries, the leader sends `MsgSnap` (snapshot
  metadata; the data travels out of band, see milestone 13).

## Timing

The election timeout is randomized in `[ElectionTicks, 2·ElectionTicks)`
ticks, drawn from the seeded `Config.Rand`, so runs are reproducible. The
heartbeat interval must be shorter than the election timeout. Granting a
vote resets the election timer; rejecting does not.

## Known limitations

* No PreVote. A node returning from a partition with a higher term forces the
  current leader to step down. This hurts liveness only (an extra election),
  never safety.
* No membership changes: the voter set is fixed at bootstrap.
* No leader leases. Reads are linearized through the log (milestone 12).
