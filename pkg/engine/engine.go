// Package engine is the supported embedded (single-node) key-value API.
//
// It layers the public contract from package kv (validation, namespaces,
// copy semantics, CAS, bounded scans, versions) on top of an ordered
// storage.Store. Open returns an engine backed by the persistent LSM store.
//
// Concurrency: all methods are safe for concurrent use. Writers are
// serialized (one mutation or batch at a time, which also makes CAS atomic);
// readers run concurrently with each other and with writers and observe
// whole batches only.
package engine

import (
	"fmt"
	"sync"

	"github.com/M-amir1998/DistributedKV/internal/keyspace"
	"github.com/M-amir1998/DistributedKV/internal/lsm"
	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

// Engine is an embedded key-value store.
type Engine struct {
	wmu    sync.Mutex // serializes writers
	store  storage.Store
	limits kv.Limits
	closed bool
	lsm    *lsm.DB // set by Open
}

// New wraps an existing store. It is used by Open and by tests that supply the
// reference model.
func New(store storage.Store, limits kv.Limits) *Engine {
	return &Engine{store: store, limits: limits}
}

// Limits returns the configured limits.
func (e *Engine) Limits() kv.Limits { return e.limits }

// Get returns the value and version of key, or kv.ErrNotFound.
func (e *Engine) Get(key []byte) (kv.Item, error) {
	if err := e.limits.ValidateKey(key); err != nil {
		return kv.Item{}, err
	}
	rec, found, err := e.store.Get(keyspace.UserKey(key))
	if err != nil {
		return kv.Item{}, err
	}
	if !found || rec.Tombstone {
		return kv.Item{}, kv.ErrNotFound
	}
	val := rec.Value
	if val == nil {
		val = []byte{}
	}
	return kv.Item{Key: kv.Clone(key), Value: val, Version: rec.Seq}, nil
}

// Put writes key=value and returns the new version.
func (e *Engine) Put(key, value []byte) (uint64, error) {
	if err := e.limits.ValidateKey(key); err != nil {
		return 0, err
	}
	if err := e.limits.ValidateValue(value); err != nil {
		return 0, err
	}
	b := storage.NewBatch()
	b.Put(keyspace.UserKey(key), value)
	e.wmu.Lock()
	defer e.wmu.Unlock()
	return e.applyLocked(b)
}

// Delete removes key. Deleting an absent key succeeds with existed=false.
func (e *Engine) Delete(key []byte) (version uint64, existed bool, err error) {
	if err := e.limits.ValidateKey(key); err != nil {
		return 0, false, err
	}
	ek := keyspace.UserKey(key)
	e.wmu.Lock()
	defer e.wmu.Unlock()
	rec, found, err := e.store.Get(ek)
	if err != nil {
		return 0, false, err
	}
	b := storage.NewBatch()
	b.Delete(ek)
	v, err := e.applyLocked(b)
	return v, found && !rec.Tombstone, err
}

// CompareAndSwap atomically replaces key's value with newValue if cond holds.
func (e *Engine) CompareAndSwap(key []byte, cond kv.CASCondition, newValue []byte) (kv.CASResult, error) {
	if err := e.limits.ValidateKey(key); err != nil {
		return kv.CASResult{}, err
	}
	if err := e.limits.ValidateValue(newValue); err != nil {
		return kv.CASResult{}, err
	}
	ek := keyspace.UserKey(key)
	e.wmu.Lock()
	defer e.wmu.Unlock()
	rec, found, err := e.store.Get(ek)
	if err != nil {
		return kv.CASResult{}, err
	}
	exists := found && !rec.Tombstone
	ok := (cond.ExpectAbsent && !exists) ||
		(!cond.ExpectAbsent && exists && string(rec.Value) == string(cond.ExpectValue))
	if !ok {
		res := kv.CASResult{CurrentExists: exists}
		if exists {
			res.Current = nonNil(rec.Value)
			res.Version = rec.Seq
		}
		return res, nil
	}
	b := storage.NewBatch()
	b.Put(ek, newValue)
	v, err := e.applyLocked(b)
	if err != nil {
		return kv.CASResult{}, err
	}
	return kv.CASResult{Swapped: true, Version: v}, nil
}

// WriteBatch is a bounded atomic group of puts and deletes on user keys.
type WriteBatch struct {
	b   *storage.Batch
	err error
}

// NewWriteBatch returns an empty batch.
func NewWriteBatch() *WriteBatch { return &WriteBatch{b: storage.NewBatch()} }

// Put adds key=value (copied).
func (w *WriteBatch) Put(key, value []byte) {
	w.b.Put(keyspace.UserKey(key), value)
	w.check(key, value)
}

// Delete adds a deletion of key.
func (w *WriteBatch) Delete(key []byte) { w.b.Delete(keyspace.UserKey(key)); w.check(key, nil) }

// Len returns the number of distinct keys.
func (w *WriteBatch) Len() int { return w.b.Len() }

func (w *WriteBatch) check(key, value []byte) {
	if w.err != nil {
		return
	}
	if len(key) == 0 {
		w.err = fmt.Errorf("%w: empty key in batch", kv.ErrInvalidArgument)
	}
	_ = value
}

func (e *Engine) validateBatch(w *WriteBatch) error {
	if w == nil || w.b.Len() == 0 {
		return fmt.Errorf("%w: empty batch", kv.ErrInvalidArgument)
	}
	if w.err != nil {
		return w.err
	}
	if w.b.Len() > e.limits.MaxBatchOps {
		return fmt.Errorf("%w: batch has %d ops, max %d", kv.ErrInvalidArgument, w.b.Len(), e.limits.MaxBatchOps)
	}
	if w.b.Bytes() > e.limits.MaxBatchBytes {
		return fmt.Errorf("%w: batch has %d bytes, max %d", kv.ErrInvalidArgument, w.b.Bytes(), e.limits.MaxBatchBytes)
	}
	for _, op := range w.b.Ops() {
		if err := e.limits.ValidateKey(keyspace.StripUser(op.Key)); err != nil {
			return err
		}
		if err := e.limits.ValidateValue(op.Value); err != nil {
			return err
		}
	}
	return nil
}

// Write applies the batch atomically and returns its version.
func (e *Engine) Write(w *WriteBatch) (uint64, error) {
	if err := e.validateBatch(w); err != nil {
		return 0, err
	}
	e.wmu.Lock()
	defer e.wmu.Unlock()
	return e.applyLocked(w.b)
}

// Scan returns one bounded page of live keys in [start, end).
func (e *Engine) Scan(start, end []byte, limit int) (kv.ScanPage, error) {
	if err := e.limits.ValidateScan(start, end, limit); err != nil {
		return kv.ScanPage{}, err
	}
	lo, hi := keyspace.UserRange(start, end)
	recs, err := e.store.Scan(lo, hi, limit+1)
	if err != nil {
		return kv.ScanPage{}, err
	}
	page := kv.ScanPage{}
	if len(recs) > limit {
		recs = recs[:limit]
		page.More = true
	}
	for _, r := range recs {
		page.Items = append(page.Items, kv.Item{
			Key: kv.Clone(keyspace.StripUser(r.Key)), Value: nonNil(r.Value), Version: r.Seq,
		})
	}
	if page.More {
		page.Next = kv.Successor(page.Items[len(page.Items)-1].Key)
	}
	return page, nil
}

// Sync makes all acknowledged writes durable (relevant for relaxed sync modes).
func (e *Engine) Sync() error { return e.store.Sync() }

// LastVersion returns the highest version written.
func (e *Engine) LastVersion() uint64 { return e.store.LastSeq() }

// Close closes the engine. Pending writers finish first.
func (e *Engine) Close() error {
	e.wmu.Lock()
	defer e.wmu.Unlock()
	if e.closed {
		return kv.ErrClosed
	}
	e.closed = true
	return e.store.Close()
}

func (e *Engine) applyLocked(b *storage.Batch) (uint64, error) {
	if e.closed {
		return 0, kv.ErrClosed
	}
	seq := e.store.LastSeq() + 1
	if err := e.store.Apply(b, seq); err != nil {
		return 0, err
	}
	return seq, nil
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return kv.Clone(b)
}
