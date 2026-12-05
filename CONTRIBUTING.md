# Contributing

Thanks for your interest. DistributedKV values correctness evidence over
feature count.

## Ground rules

1. Every change to consensus, persistence or recovery code needs a test that
   fails without the change (unit, simulator scenario or crash failpoint).
2. Do not loosen assertions or skip failing tests to get a green build.
3. Keep the Raft core (`internal/raft`) pure: no clocks, goroutines, disk or
   network inside it.
4. Never log raw key/value bytes, credentials or request payloads.
5. Generated or third-party code must keep its license and attribution.

## Local checks

```bash
make check            # gofmt, go vet, go test ./...
bash scripts/ci/race-docker.sh   # race detector in a Linux container (Windows hosts)
bash scripts/ci/secret-scan.sh
```

On Windows without `make`:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\ci\check.ps1
```

## Commit style

Conventional commits (`feat(raft): ...`, `fix(wal): ...`, `test: ...`,
`docs: ...`). Keep commits small and coherent; each must build and pass tests.
