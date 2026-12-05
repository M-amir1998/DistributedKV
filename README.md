# DistributedKV

Distributed key-value storage engine in Go featuring Raft consensus, LSM-tree
storage, write-ahead logging, replication, crash recovery and fault-tolerant
networking — implemented from scratch for learning.

> **Status:** early development (`v0.1.0-dev`). Educational fixed-membership
> implementation; not production-ready. See [PROJECT_STATUS.md](PROJECT_STATUS.md).

## Build

```bash
go build ./cmd/...
go test ./...
```

Requires Go 1.27.4. No third-party Go dependencies.

## License

MIT — see [LICENSE](LICENSE).
