# Next steps (resume point)

## Current milestone

Milestone 7 complete (`engine.Open`, `internal/bench`, `cmd/dkv-bench`,
docs/benchmarks/STANDALONE.md). Next: milestone 8 — Raft core
(`internal/raft`), node driver (`internal/node`), in-memory durable model
(`internal/raftstore`) and the deterministic simulator
(`internal/simulator`) with election-safety tests and JSONL traces.
Uncommitted M8 drafts may exist in those packages.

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
