# Next steps (resume point)

## Current milestone

Milestone 1 (bootstrap) complete locally. Next: milestone 2 — `internal/vfs`,
key namespaces, engine contracts and the map-based reference model.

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
