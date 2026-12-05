// Package lsm is the persistent log-structured merge-tree store implementing
// storage.Store.
//
// Durable layout of a data directory:
//
//	LOCK          exclusive process lock
//	MANIFEST      authoritative live-table set, logNumber, nextFile
//	NNNN.wal      WAL segments; only segments >= logNumber can hold unflushed data
//	NNNN.sst      immutable tables; only tables listed in MANIFEST are live
//
// Write path (Apply): encode batch → append one WAL frame → fsync (SyncAlways)
// → insert into the mutable memtable → acknowledge.
//
// Flush ordering (never reordered):
//
//  1. freeze the mutable memtable together with its WAL segment and start a
//     new segment for new writes;
//  2. write the immutable memtable to NNNN.sst and fsync it and the directory;
//  3. atomically publish a MANIFEST listing the table with logNumber = the
//     new segment (so only older segments become reclaimable);
//  4. delete WAL segments < logNumber.
//
// A crash between any two steps leaves either the old manifest (data still
// in the WAL, the unpublished table is an orphan and is deleted on recovery)
// or the new one (data in the table, old WAL obsolete).
//
// Compaction merges a bounded set of tables, keeps the newest record per key,
// keeps tombstones unless every live table is an input (only then can no
// older version reappear), publishes the replacement via MANIFEST and only
// then closes and deletes the inputs.
//
// Reads hold the state read lock for their whole (bounded) duration; table
// installation takes the write lock, so obsolete tables are closed only after
// all readers that could reference them are done.
package lsm

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/memtable"
	"github.com/M-amir1998/DistributedKV/internal/sstable"
	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/internal/wal"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

// SyncMode selects when WAL appends are fsynced.
type SyncMode int

const (
	// SyncAlways fsyncs before acknowledging every Apply (default).
	SyncAlways SyncMode = iota
	// SyncNone acknowledges after the OS write; data is durable only after an
	// explicit Sync, a memtable rotation or Close. Opt-in and weaker: a
	// crash may lose acknowledged writes (never partially).
	SyncNone
)

// Options configures a DB.
type Options struct {
	FS                  vfs.FS
	Dir                 string
	SyncMode            SyncMode
	MemtableBytes       int64 // rotate the memtable beyond this size (default 4 MiB)
	BitsPerKey          int   // Bloom filter bits per key (default 10, <0 disables)
	BlockSize           int   // SSTable block size (default 4 KiB)
	TargetFileSize      int64 // compaction output split size (default 16 MiB)
	CompactionTrigger   int   // tables in one size tier that trigger compaction (default 4)
	MaxCompactionInputs int   // bound on inputs per compaction (default 8)
	DiskQuotaBytes      int64 // reject writes beyond this footprint (0 = unlimited)
	// Inline runs flush and compaction synchronously inside Apply instead of
	// on a background goroutine. Deterministic; used by crash tests and the
	// simulator.
	Inline bool
	Seed   int64 // memtable skip-list seed
	Logger *slog.Logger
}

func (o *Options) setDefaults() {
	if o.FS == nil {
		o.FS = vfs.OS{}
	}
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 4 << 20
	}
	if o.BitsPerKey == 0 {
		o.BitsPerKey = 10
	} else if o.BitsPerKey < 0 {
		o.BitsPerKey = 0
	}
	if o.BlockSize <= 0 {
		o.BlockSize = sstable.DefaultBlockSize
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 16 << 20
	}
	if o.CompactionTrigger < 2 {
		o.CompactionTrigger = 4
	}
	if o.MaxCompactionInputs < o.CompactionTrigger {
		o.MaxCompactionInputs = max(8, o.CompactionTrigger)
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// Stats are cumulative counters and current gauges.
type Stats struct {
	Tables             int
	TableBytes         int64
	WALBytes           int64
	MemtableBytes      int64
	ImmutablePending   bool
	Flushes            uint64
	Compactions        uint64
	UserBytesWritten   uint64 // encoded batch payload bytes accepted
	WALBytesWritten    uint64
	FlushBytesWritten  uint64
	CompactBytesRead   uint64
	CompactBytesWrite  uint64
	WriteStalls        uint64
	TombstonesDropped  uint64
	CompactionDebtTbls int // tables beyond the trigger in the fullest tier
}

// WriteAmplification = bytes written to disk / user bytes accepted.
func (s Stats) WriteAmplification() float64 {
	if s.UserBytesWritten == 0 {
		return 0
	}
	return float64(s.WALBytesWritten+s.FlushBytesWritten+s.CompactBytesWrite) / float64(s.UserBytesWritten)
}

type table struct {
	meta sstable.Meta
	r    *sstable.Reader
}

// DB is a persistent LSM store.
type DB struct {
	opts Options
	fs   vfs.FS
	dir  string
	lock io.Closer

	wmu sync.Mutex // serializes writers (WAL append + memtable insert + rotation)

	mu        sync.RWMutex // protects everything below
	cond      *sync.Cond   // signalled when imm is flushed or bg state changes
	mem       *memtable.Memtable
	memLog    *wal.Writer
	imm       *memtable.Memtable
	tables    []*table // sorted by MaxSeq descending
	nextFile  uint64
	logNumber uint64
	lastSeq   uint64
	fatal     error
	closed    bool
	bgBusy    bool
	stats     Stats

	bgWake chan struct{}
	bgStop chan struct{}
	bgDone chan struct{}

	memSeed atomic.Int64
}

var _ storage.Store = (*DB)(nil)

// ErrCorruption wraps unrecoverable on-disk inconsistencies.
var ErrCorruption = kv.ErrCorruption

const batchFrame uint8 = 1

func batchLimits() codec.BatchLimits {
	return codec.BatchLimits{MaxOps: 1 << 20, MaxKeyLen: sstable.MaxKeyLen, MaxValueLen: sstable.MaxValueLen}
}

// Open opens or creates a DB. A non-empty directory without a MANIFEST, a
// corrupt manifest or a missing/corrupt live table fails closed.
func Open(opts Options) (*DB, error) {
	opts.setDefaults()
	fs, dir := opts.FS, opts.Dir
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	lock, err := fs.Lock(vfs.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	db := &DB{opts: opts, fs: fs, dir: dir, lock: lock}
	db.cond = sync.NewCond(&db.mu)
	db.memSeed.Store(opts.Seed)
	if err := db.recover(); err != nil {
		lock.Close()
		db.closeTables()
		return nil, err
	}
	if !opts.Inline {
		db.bgWake = make(chan struct{}, 1)
		db.bgStop = make(chan struct{})
		db.bgDone = make(chan struct{})
		go db.bgLoop()
		db.wake()
	}
	return db, nil
}

func (db *DB) newMemtable() *memtable.Memtable {
	return memtable.New(0, db.memSeed.Add(1))
}

func (db *DB) recover() error {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	var wals, ssts []uint64
	hasManifest := false
	for _, n := range names {
		switch {
		case n == manifestName:
			hasManifest = true
		case n == manifestName+".tmp":
			// Never authoritative: a crash interrupted a manifest write.
			if err := db.fs.Remove(vfs.Join(db.dir, n)); err != nil {
				return err
			}
		case n == "LOCK":
		default:
			if num, ok := wal.ParseSegmentName(n); ok {
				wals = append(wals, num)
			} else if num, ok := sstable.ParseFileName(n); ok {
				ssts = append(ssts, num)
			} else {
				return fmt.Errorf("%w: unexpected file %q in data directory", ErrCorruption, n)
			}
		}
	}
	var m *manifest
	if !hasManifest {
		if len(wals) > 0 || len(ssts) > 0 {
			return fmt.Errorf("%w: data directory has log/table files but no MANIFEST; refusing to reinitialize", ErrCorruption)
		}
		m = &manifest{nextFile: 1, logNumber: 0}
	} else if m, err = readManifest(db.fs, db.dir); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruption, err)
	}
	db.nextFile = m.nextFile
	db.logNumber = m.logNumber
	live := map[uint64]bool{}
	var tablesMaxSeq uint64
	for _, meta := range m.tables {
		r, err := sstable.Open(db.fs, vfs.Join(db.dir, sstable.FileName(meta.FileNum)))
		if err != nil {
			return fmt.Errorf("%w: live table %d: %v", ErrCorruption, meta.FileNum, err)
		}
		if got := r.Meta(); got.Entries != meta.Entries || got.MaxSeq != meta.MaxSeq || got.Size != meta.Size {
			r.Close()
			return fmt.Errorf("%w: table %d does not match manifest", ErrCorruption, meta.FileNum)
		}
		db.tables = append(db.tables, &table{meta: meta, r: r})
		live[meta.FileNum] = true
		tablesMaxSeq = max(tablesMaxSeq, meta.MaxSeq)
	}
	db.sortTables()
	db.lastSeq = tablesMaxSeq
	// Orphan tables were never published; their data is still covered by
	// WAL segments >= logNumber, so removing them loses nothing.
	for _, num := range ssts {
		db.nextFile = max(db.nextFile, num+1)
		if !live[num] {
			db.opts.Logger.Warn("removing unpublished table", "file", sstable.FileName(num))
			if err := db.fs.Remove(vfs.Join(db.dir, sstable.FileName(num))); err != nil {
				return err
			}
		}
	}
	// Replay WAL segments >= logNumber in order into one memtable.
	sort.Slice(wals, func(i, j int) bool { return wals[i] < wals[j] })
	mem := db.newMemtable()
	var replay []uint64
	for _, num := range wals {
		db.nextFile = max(db.nextFile, num+1)
		if num >= m.logNumber {
			replay = append(replay, num)
		}
	}
	for i, num := range replay {
		res, err := wal.Replay(db.fs, db.dir, num, wal.KindStorage, wal.DefaultMaxPayload, func(typ uint8, p []byte) error {
			if typ != batchFrame {
				return fmt.Errorf("%w: unknown WAL record type %d", ErrCorruption, typ)
			}
			seq, b, err := codec.DecodeBatch(p, batchLimits())
			if err != nil {
				return fmt.Errorf("%w: WAL segment %d: %v", ErrCorruption, num, err)
			}
			if seq <= tablesMaxSeq {
				return nil // already covered by a published table
			}
			if seq <= db.lastSeq {
				return fmt.Errorf("%w: WAL sequence %d not increasing", ErrCorruption, seq)
			}
			mem.Apply(b.Ops(), seq)
			db.lastSeq = seq
			return nil
		})
		if err != nil {
			if errors.Is(err, ErrCorruption) {
				return err
			}
			return fmt.Errorf("%w: %v", ErrCorruption, err)
		}
		if res.Torn != nil && i != len(replay)-1 {
			return fmt.Errorf("%w: torn tail in non-final WAL segment %d", ErrCorruption, num)
		}
		if res.Torn != nil {
			db.opts.Logger.Warn("truncated torn WAL tail", "segment", num, "valid_end", res.ValidEnd)
		}
	}
	// Persist recovered data as a table, start a fresh WAL segment and
	// publish, so recovery never appends after a torn tail.
	if mem.Len() > 0 {
		meta, err := db.writeTable(mem)
		if err != nil {
			return err
		}
		r, err := sstable.Open(db.fs, vfs.Join(db.dir, sstable.FileName(meta.FileNum)))
		if err != nil {
			return err
		}
		db.tables = append(db.tables, &table{meta: meta, r: r})
		db.sortTables()
	}
	logNum := db.allocFile()
	w, err := wal.Create(db.fs, db.dir, logNum, wal.KindStorage)
	if err != nil {
		return err
	}
	db.memLog = w
	db.mem = db.newMemtable()
	db.logNumber = logNum
	if err := writeManifest(db.fs, db.dir, db.manifestLocked()); err != nil {
		return err
	}
	for _, num := range wals {
		if num < logNum {
			if err := db.fs.Remove(vfs.Join(db.dir, wal.SegmentName(num))); err != nil {
				return err
			}
		}
	}
	return db.fs.SyncDir(db.dir)
}

func (db *DB) allocFile() uint64 {
	n := db.nextFile
	db.nextFile++
	return n
}

func (db *DB) sortTables() {
	sort.Slice(db.tables, func(i, j int) bool { return db.tables[i].meta.MaxSeq > db.tables[j].meta.MaxSeq })
}

func (db *DB) manifestLocked() *manifest {
	m := &manifest{nextFile: db.nextFile, logNumber: db.logNumber}
	for _, t := range db.tables {
		m.tables = append(m.tables, t.meta)
	}
	return m
}

// writeTable writes a memtable to a new, synced and directory-synced table.
func (db *DB) writeTable(mem *memtable.Memtable) (sstable.Meta, error) {
	db.mu.Lock()
	num := db.allocFile()
	db.mu.Unlock()
	path := vfs.Join(db.dir, sstable.FileName(num))
	w, err := sstable.NewWriter(db.fs, path, sstable.WriterOptions{BlockSize: db.opts.BlockSize, BitsPerKey: db.opts.BitsPerKey})
	if err != nil {
		return sstable.Meta{}, err
	}
	it := mem.Iterator()
	for it.SeekGE(nil); it.Valid(); it.Next() {
		if err := w.Add(it.Record()); err != nil {
			it.Close()
			w.Abort()
			return sstable.Meta{}, err
		}
	}
	it.Close()
	meta, err := w.Finish()
	if err != nil {
		return sstable.Meta{}, err
	}
	if err := db.fs.SyncDir(db.dir); err != nil {
		return sstable.Meta{}, err
	}
	meta.FileNum = num
	return meta, nil
}

// Get implements storage.Store.
func (db *DB) Get(key []byte) (storage.Record, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return storage.Record{}, false, kv.ErrClosed
	}
	if r, ok := db.mem.Get(key); ok {
		return r, true, nil
	}
	if db.imm != nil {
		if r, ok := db.imm.Get(key); ok {
			return r, true, nil
		}
	}
	var best storage.Record
	found := false
	for i, t := range db.tables {
		if found && best.Seq >= t.meta.MaxSeq {
			break // tables are ordered by MaxSeq; nothing newer remains
		}
		if string(key) < string(t.meta.Smallest) || string(key) > string(t.meta.Largest) {
			continue
		}
		r, ok, err := t.r.Get(key)
		if err != nil {
			return storage.Record{}, false, fmt.Errorf("%w: table %d: %v", ErrCorruption, db.tables[i].meta.FileNum, err)
		}
		if ok && (!found || r.Seq > best.Seq) {
			best, found = r, true
		}
	}
	return best, found, nil
}

// Scan implements storage.Store: a k-way merge of memtables and overlapping
// tables, newest record per key, tombstones masked.
func (db *DB) Scan(start, end []byte, limit int) ([]storage.Record, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, kv.ErrClosed
	}
	srcs := []storage.Iterator{db.mem.Iterator()}
	if db.imm != nil {
		srcs = append(srcs, db.imm.Iterator())
	}
	for _, t := range db.tables {
		if end != nil && string(t.meta.Smallest) >= string(end) {
			continue
		}
		if start != nil && string(t.meta.Largest) < string(start) {
			continue
		}
		srcs = append(srcs, t.r.Iterator())
	}
	it := newMergeIter(srcs)
	defer it.Close()
	var out []storage.Record
	for it.SeekGE(start); it.Valid() && len(out) < limit; it.Next() {
		r := it.Record()
		if end != nil && string(r.Key) >= string(end) {
			break
		}
		if !r.Tombstone {
			out = append(out, r)
		}
	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruption, err)
	}
	return out, nil
}

// LastSeq implements storage.Store.
func (db *DB) LastSeq() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.lastSeq
}

func (db *DB) setFatal(err error) error {
	db.mu.Lock()
	if db.fatal == nil {
		db.fatal = err
		db.opts.Logger.Error("storage entered fatal state; writes rejected until reopen", "err", err)
	}
	db.cond.Broadcast()
	db.mu.Unlock()
	return fmt.Errorf("%w: %v", kv.ErrFatal, err)
}

// Apply implements storage.Store.
func (db *DB) Apply(b *storage.Batch, seq uint64) error {
	db.wmu.Lock()
	defer db.wmu.Unlock()
	db.mu.RLock()
	closed, fatal, last := db.closed, db.fatal, db.lastSeq
	db.mu.RUnlock()
	if closed {
		return kv.ErrClosed
	}
	if fatal != nil {
		return fmt.Errorf("%w: %v", kv.ErrFatal, fatal)
	}
	if err := storage.CheckSeq(last, seq); err != nil {
		return err
	}
	if b.Len() == 0 {
		return fmt.Errorf("%w: empty batch", kv.ErrInvalidArgument)
	}
	if q := db.opts.DiskQuotaBytes; q > 0 && db.footprint() > q {
		return fmt.Errorf("%w: data directory exceeds disk quota of %d bytes", kv.ErrResourceExhausted, q)
	}
	if err := db.makeRoom(); err != nil {
		return err
	}
	ops := b.Ops()
	payload := codec.EncodeBatch(nil, seq, ops)
	if err := db.memLog.Append(batchFrame, payload); err != nil {
		return db.setFatal(err)
	}
	if db.opts.SyncMode == SyncAlways {
		if err := db.memLog.Sync(); err != nil {
			return db.setFatal(err)
		}
	}
	db.mem.Apply(ops, seq)
	db.mu.Lock()
	db.lastSeq = seq
	db.stats.UserBytesWritten += uint64(len(payload))
	db.stats.WALBytesWritten += uint64(len(payload) + codec.FrameHeaderSize)
	db.mu.Unlock()
	return nil
}

// makeRoom rotates a full memtable, waiting for a pending flush first
// (write backpressure: at most one immutable memtable exists).
func (db *DB) makeRoom() error {
	if db.mem.ApproxBytes() < db.opts.MemtableBytes {
		return nil
	}
	db.mu.Lock()
	for db.imm != nil && db.fatal == nil && !db.closed {
		db.stats.WriteStalls++
		db.cond.Wait()
	}
	if db.fatal != nil {
		err := db.fatal
		db.mu.Unlock()
		return fmt.Errorf("%w: %v", kv.ErrFatal, err)
	}
	if db.closed {
		db.mu.Unlock()
		return kv.ErrClosed
	}
	num := db.allocFile()
	db.mu.Unlock()
	// The old segment must be durable before newer segments can hold data,
	// otherwise a torn old tail could precede valid newer records.
	if err := db.memLog.Sync(); err != nil {
		return db.setFatal(err)
	}
	w, err := wal.Create(db.fs, db.dir, num, wal.KindStorage)
	if err != nil {
		return db.setFatal(err)
	}
	old := db.memLog
	db.mu.Lock()
	db.imm = db.mem
	db.mem = db.newMemtable()
	db.memLog = w
	db.mu.Unlock()
	old.Close()
	if db.opts.Inline {
		if err := db.flush(); err != nil {
			return err
		}
		return db.compactIfNeeded(nil)
	}
	db.wake()
	return nil
}

// flush writes the immutable memtable and publishes it (steps 2–4 above).
func (db *DB) flush() error {
	db.mu.RLock()
	imm := db.imm
	db.mu.RUnlock()
	if imm == nil {
		return nil
	}
	meta, err := db.writeTable(imm)
	if err != nil {
		return db.setFatal(err)
	}
	r, err := sstable.Open(db.fs, vfs.Join(db.dir, sstable.FileName(meta.FileNum)))
	if err != nil {
		return db.setFatal(err)
	}
	db.mu.Lock()
	prevLog := db.logNumber
	db.tables = append(db.tables, &table{meta: meta, r: r})
	db.sortTables()
	db.logNumber = db.memLog.Num()
	if err := writeManifest(db.fs, db.dir, db.manifestLocked()); err != nil {
		db.mu.Unlock()
		return db.setFatal(err)
	}
	newLog := db.logNumber
	db.imm = nil
	db.stats.Flushes++
	db.stats.FlushBytesWritten += uint64(meta.Size)
	db.cond.Broadcast()
	db.mu.Unlock()
	for num := prevLog; num < newLog; num++ {
		if err := db.fs.Remove(vfs.Join(db.dir, wal.SegmentName(num))); err != nil && !errors.Is(err, vfs.ErrNotExist) {
			db.opts.Logger.Warn("failed to remove obsolete WAL segment", "segment", num, "err", err)
		}
	}
	_ = db.fs.SyncDir(db.dir)
	return nil
}

func tier(size int64) int {
	const base = 64 << 10
	if size < base {
		return 0
	}
	return int(math.Log(float64(size)/base) / math.Log(4))
}

// pickCompaction chooses inputs: the fullest size tier reaching the trigger,
// bounded by MaxCompactionInputs (oldest tables first).
func (db *DB) pickCompaction() []*table {
	byTier := map[int][]*table{}
	for _, t := range db.tables {
		byTier[tier(t.meta.Size)] = append(byTier[tier(t.meta.Size)], t)
	}
	var best []*table
	debt := 0
	for _, ts := range byTier {
		if len(ts) >= db.opts.CompactionTrigger && len(ts) > len(best) {
			best = ts
		}
		debt = max(debt, len(ts)-db.opts.CompactionTrigger+1)
	}
	db.stats.CompactionDebtTbls = max(0, debt)
	if best == nil {
		return nil
	}
	sort.Slice(best, func(i, j int) bool { return best[i].meta.MaxSeq < best[j].meta.MaxSeq })
	if len(best) > db.opts.MaxCompactionInputs {
		best = best[:db.opts.MaxCompactionInputs]
	}
	return best
}

// CompactAll merges every live table into one sorted run (dropping
// tombstones, which is safe because no older version exists outside the
// inputs). Used by tests and operators.
func (db *DB) CompactAll() error {
	db.mu.Lock()
	for db.bgBusy {
		db.cond.Wait()
	}
	db.bgBusy = true
	inputs := append([]*table(nil), db.tables...)
	db.mu.Unlock()
	defer func() {
		db.mu.Lock()
		db.bgBusy = false
		db.cond.Broadcast()
		db.mu.Unlock()
	}()
	if len(inputs) < 2 {
		return nil
	}
	return db.compact(inputs, nil)
}

func (db *DB) compactIfNeeded(stop <-chan struct{}) error {
	db.mu.Lock()
	inputs := db.pickCompaction()
	db.mu.Unlock()
	if inputs == nil {
		return nil
	}
	return db.compact(inputs, stop)
}

var errCompactionCanceled = errors.New("lsm: compaction canceled")

func (db *DB) compact(inputs []*table, stop <-chan struct{}) error {
	db.mu.RLock()
	full := len(inputs) == len(db.tables)
	var inBytes int64
	for _, t := range inputs {
		inBytes += t.meta.Size
	}
	db.mu.RUnlock()
	if q := db.opts.DiskQuotaBytes; q > 0 && db.footprint()+inBytes > q {
		db.opts.Logger.Warn("skipping compaction: not enough disk quota for outputs", "needed", inBytes)
		return nil
	}
	srcs := make([]storage.Iterator, len(inputs))
	for i, t := range inputs {
		srcs[i] = t.r.Iterator()
	}
	it := newMergeIter(srcs)
	var outputs []sstable.Meta
	var w *sstable.Writer
	var curNum uint64
	var dropped uint64
	abort := func(err error) error {
		it.Close()
		if w != nil {
			w.Abort()
		}
		for _, o := range outputs {
			db.fs.Remove(vfs.Join(db.dir, sstable.FileName(o.FileNum)))
		}
		return err
	}
	finish := func() error {
		meta, err := w.Finish()
		w = nil
		if err != nil {
			return err
		}
		meta.FileNum = curNum
		outputs = append(outputs, meta)
		return nil
	}
	n := 0
	for it.SeekGE(nil); it.Valid(); it.Next() {
		if n++; n%1024 == 0 && stop != nil {
			select {
			case <-stop:
				return abort(errCompactionCanceled)
			default:
			}
		}
		r := it.Record()
		if r.Tombstone && full {
			dropped++
			continue
		}
		if w == nil {
			db.mu.Lock()
			curNum = db.allocFile()
			db.mu.Unlock()
			var err error
			w, err = sstable.NewWriter(db.fs, vfs.Join(db.dir, sstable.FileName(curNum)),
				sstable.WriterOptions{BlockSize: db.opts.BlockSize, BitsPerKey: db.opts.BitsPerKey})
			if err != nil {
				return abort(err)
			}
		}
		if err := w.Add(r); err != nil {
			return abort(err)
		}
		if int64(w.EstimatedSize()) >= db.opts.TargetFileSize {
			if err := finish(); err != nil {
				return abort(err)
			}
		}
	}
	if err := it.Err(); err != nil {
		return abort(fmt.Errorf("%w: compaction input: %v", ErrCorruption, err))
	}
	if w != nil {
		if err := finish(); err != nil {
			return abort(err)
		}
	}
	it.Close()
	if err := db.fs.SyncDir(db.dir); err != nil {
		return abort(err)
	}
	var readers []*table
	for _, o := range outputs {
		r, err := sstable.Open(db.fs, vfs.Join(db.dir, sstable.FileName(o.FileNum)))
		if err != nil {
			for _, t := range readers {
				t.r.Close()
			}
			return abort(err)
		}
		readers = append(readers, &table{meta: o, r: r})
	}
	in := map[uint64]bool{}
	for _, t := range inputs {
		in[t.meta.FileNum] = true
	}
	db.mu.Lock()
	var next []*table
	for _, t := range db.tables {
		if !in[t.meta.FileNum] {
			next = append(next, t)
		}
	}
	prev := db.tables
	db.tables = append(next, readers...)
	db.sortTables()
	if err := writeManifest(db.fs, db.dir, db.manifestLocked()); err != nil {
		db.tables = prev
		db.mu.Unlock()
		for _, t := range readers {
			t.r.Close()
		}
		return db.setFatal(err)
	}
	db.stats.Compactions++
	db.stats.CompactBytesRead += uint64(inBytes)
	for _, o := range outputs {
		db.stats.CompactBytesWrite += uint64(o.Size)
	}
	db.stats.TombstonesDropped += dropped
	db.mu.Unlock()
	// No reader can reference the inputs any more (readers hold mu.RLock
	// for their whole duration and installation took mu.Lock).
	for _, t := range inputs {
		t.r.Close()
		if err := db.fs.Remove(vfs.Join(db.dir, sstable.FileName(t.meta.FileNum))); err != nil {
			db.opts.Logger.Warn("failed to remove compacted table", "file", t.meta.FileNum, "err", err)
		}
	}
	_ = db.fs.SyncDir(db.dir)
	return nil
}

func (db *DB) wake() {
	if db.bgWake == nil {
		return
	}
	select {
	case db.bgWake <- struct{}{}:
	default:
	}
}

func (db *DB) bgLoop() {
	defer close(db.bgDone)
	for {
		select {
		case <-db.bgStop:
			return
		case <-db.bgWake:
		}
		for {
			db.mu.Lock()
			if db.fatal != nil || db.closed {
				db.mu.Unlock()
				return
			}
			for db.bgBusy {
				db.cond.Wait()
			}
			db.bgBusy = true
			hasImm := db.imm != nil
			db.mu.Unlock()
			var err error
			worked := false
			if hasImm {
				err = db.flush()
				worked = true
			} else {
				db.mu.Lock()
				inputs := db.pickCompaction()
				db.mu.Unlock()
				if inputs != nil {
					err = db.compact(inputs, db.bgStop)
					worked = true
				}
			}
			db.mu.Lock()
			db.bgBusy = false
			db.cond.Broadcast()
			db.mu.Unlock()
			if err != nil && !errors.Is(err, errCompactionCanceled) {
				db.opts.Logger.Error("background work failed", "err", err)
			}
			if !worked || err != nil {
				break
			}
		}
	}
}

// Flush forces the mutable memtable to a table (tests, operators).
func (db *DB) Flush() error {
	db.wmu.Lock()
	if db.mem.Len() == 0 {
		db.wmu.Unlock()
		return nil
	}
	saved := db.opts.MemtableBytes
	db.opts.MemtableBytes = 0
	err := db.makeRoom()
	db.opts.MemtableBytes = saved
	db.wmu.Unlock()
	if err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.fatal == nil {
		db.cond.Wait()
	}
	if db.fatal != nil {
		return fmt.Errorf("%w: %v", kv.ErrFatal, db.fatal)
	}
	return nil
}

// Sync implements storage.Store.
func (db *DB) Sync() error {
	db.wmu.Lock()
	defer db.wmu.Unlock()
	if err := db.memLog.Sync(); err != nil {
		return db.setFatal(err)
	}
	return nil
}

func (db *DB) footprint() int64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	var n int64
	for _, t := range db.tables {
		n += t.meta.Size
	}
	return n + db.memLog.Size()
}

// Stats returns a snapshot of counters.
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	s := db.stats
	s.Tables = len(db.tables)
	for _, t := range db.tables {
		s.TableBytes += t.meta.Size
	}
	s.WALBytes = db.memLog.Size()
	s.MemtableBytes = db.mem.ApproxBytes()
	s.ImmutablePending = db.imm != nil
	return s
}

// Fatal returns the sticky fatal error, if any.
func (db *DB) Fatal() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.fatal
}

// Close stops background work, syncs the WAL and releases the directory
// lock. A pending immutable memtable is not flushed: its WAL segment remains
// and is replayed on the next Open.
func (db *DB) Close() error {
	db.wmu.Lock()
	defer db.wmu.Unlock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return kv.ErrClosed
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	if db.bgStop != nil {
		close(db.bgStop)
		<-db.bgDone
	}
	db.mu.Lock()
	for db.bgBusy {
		db.cond.Wait()
	}
	db.mu.Unlock()
	var first error
	if db.Fatal() == nil {
		first = db.memLog.Sync()
	}
	db.memLog.Close()
	db.closeTables()
	if err := db.lock.Close(); err != nil && first == nil {
		first = err
	}
	return first
}

func (db *DB) closeTables() {
	for _, t := range db.tables {
		t.r.Close()
	}
	db.tables = nil
}
