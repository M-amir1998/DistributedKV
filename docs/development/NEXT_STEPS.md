# Next steps (resume point)

## Current milestone

Milestone 9 complete (replication and commit tests). Next: milestone 10:
file-backed durable Raft store (`internal/raftstore`). Hard state plus
entries in checksummed WAL frames (`wal.KindRaft`), one frame and fsync per
Ready, suffix truncation records, snapshot boundary, fail-closed recovery,
crash tests with `vfs.Mem`, and the simulator running on the file store.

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
