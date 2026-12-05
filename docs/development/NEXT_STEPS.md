# Next steps (resume point)

## Current milestone

Milestone 5 complete (SSTable + Bloom). Next: milestone 6 — `internal/lsm`:
manifest (atomic replace), WAL per memtable, freeze/flush ordering, recovery
(manifest → tables → replay WALs ≥ logNumber), size-tiered compaction with
tombstone retention, k-way merge scans, crash failpoint tests vs refmodel.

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
