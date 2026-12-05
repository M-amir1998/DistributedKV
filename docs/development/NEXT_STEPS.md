# Next steps (resume point)

## Current milestone

Milestone 8 complete (Raft elections, driver, simulator, `cmd/dkv-sim`).
Next: milestone 9: replication and commit tests in the simulator (Figure 8
scenario, current-term commit rule, partitions with divergent logs, stale and
duplicated responses, follower conflict resolution).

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
