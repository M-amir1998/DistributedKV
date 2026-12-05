package engine

import (
	"log/slog"

	"github.com/M-amir1998/DistributedKV/internal/lsm"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

// SyncMode selects the durability of acknowledged writes.
type SyncMode int

const (
	// SyncAlways (default): every successful write has been fsynced to the
	// write-ahead log; it survives a process crash (and, on filesystems that
	// honour fsync, an OS crash).
	SyncAlways SyncMode = iota
	// SyncNone (opt-in, weaker): writes are acknowledged after the OS write
	// call; call Sync to make them durable. A crash may lose an acknowledged
	// suffix of writes (never part of a batch, never a gap).
	SyncNone
)

// Options configures Open. The zero value is valid apart from Dir.
type Options struct {
	Dir            string
	SyncMode       SyncMode
	MemtableBytes  int64 // default 4 MiB
	BitsPerKey     int   // Bloom filter bits per key, default 10
	DiskQuotaBytes int64 // 0 = unlimited
	Limits         *kv.Limits
	Logger         *slog.Logger

	fs vfs.FS // tests only
}

// Open opens (or creates) a persistent engine in opts.Dir. Only one process
// may open a directory at a time.
func Open(opts Options) (*Engine, error) {
	lo := lsm.Options{
		FS: opts.fs, Dir: opts.Dir, MemtableBytes: opts.MemtableBytes,
		BitsPerKey: opts.BitsPerKey, DiskQuotaBytes: opts.DiskQuotaBytes, Logger: opts.Logger,
	}
	if opts.SyncMode == SyncNone {
		lo.SyncMode = lsm.SyncNone
	}
	db, err := lsm.Open(lo)
	if err != nil {
		return nil, err
	}
	limits := kv.DefaultLimits()
	if opts.Limits != nil {
		limits = *opts.Limits
	}
	e := New(db, limits)
	e.lsm = db
	return e, nil
}

// Stats returns storage statistics for an engine created by Open.
func (e *Engine) Stats() (lsm.Stats, bool) {
	if e.lsm == nil {
		return lsm.Stats{}, false
	}
	return e.lsm.Stats(), true
}
