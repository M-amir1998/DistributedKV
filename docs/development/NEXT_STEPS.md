# Next steps (resume point)

## Current milestone

Milestone 10 complete (`raftstore.FileStore`). Next: milestone 11:
replicated state machine over the LSM engine. Command encoding (put,
delete, CAS, batch) with client session (clientID, seq) dedup, applied index
stored atomically with each applied batch (engine seq = Raft index), noop
handling, deterministic results, restart from the durable applied index, and
simulator tests on a real engine per node.

Notes carried forward:

* M13: followers do not answer `MsgHeartbeat`. With CheckQuorum, a leader
  whose only live follower is mid-snapshot will step down. Make followers
  reply (e.g. an AppResp with their commit index), or count snapshot
  progress as activity.
* M13: `recordingSM` restart with a snapshot must set its last index to the
  snapshot index.

## Resume commands

```bash
export PATH="/c/Program Files/Go/bin:$PATH" GOTOOLCHAIN=local   # Windows Git Bash
git status --short && git log --oneline -5
go test -count=1 ./...
bash scripts/ci/secret-scan.sh
```

## Blockers

* Jenkins is not installed locally; the Jenkinsfile is validated only by
  running its underlying commands.

## Last verified local commit / pushed SHA

Updated by each milestone commit (see `git log`); remote comparison via
`git ls-remote origin refs/heads/main`.
