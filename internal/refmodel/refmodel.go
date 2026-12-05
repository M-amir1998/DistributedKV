// Package refmodel is a deliberately simple map-based implementation of
// storage.Store. It is the test oracle for the LSM engine, crash recovery and
// batch semantics. It is not durable and not a production backend.
package refmodel

import (
	"bytes"
	"sort"
	"sync"

	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

// Model is an in-memory oracle store.
type Model struct {
	mu     sync.RWMutex
	m      map[string]storage.Record
	last   uint64
	closed bool
}

var _ storage.Store = (*Model)(nil)

// New returns an empty model.
func New() *Model { return &Model{m: map[string]storage.Record{}} }

// Get implements storage.Store.
func (s *Model) Get(key []byte) (storage.Record, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return storage.Record{}, false, kv.ErrClosed
	}
	r, ok := s.m[string(key)]
	if !ok {
		return storage.Record{}, false, nil
	}
	return copyRec(r), true, nil
}

// Apply implements storage.Store.
func (s *Model) Apply(b *storage.Batch, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return kv.ErrClosed
	}
	if err := storage.CheckSeq(s.last, seq); err != nil {
		return err
	}
	for _, op := range b.Ops() {
		s.m[string(op.Key)] = storage.Record{
			Key: kv.Clone(op.Key), Value: kv.Clone(op.Value), Seq: seq, Tombstone: op.Delete,
		}
	}
	s.last = seq
	return nil
}

// Scan implements storage.Store.
func (s *Model) Scan(start, end []byte, limit int) ([]storage.Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, kv.ErrClosed
	}
	keys := make([]string, 0, len(s.m))
	for k, r := range s.m {
		if r.Tombstone || bytes.Compare([]byte(k), start) < 0 || (end != nil && bytes.Compare([]byte(k), end) >= 0) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]storage.Record, 0, len(keys))
	for _, k := range keys {
		out = append(out, copyRec(s.m[k]))
	}
	return out, nil
}

// LastSeq implements storage.Store.
func (s *Model) LastSeq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.last
}

// Sync implements storage.Store (no-op).
func (s *Model) Sync() error { return nil }

// Close implements storage.Store.
func (s *Model) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return kv.ErrClosed
	}
	s.closed = true
	return nil
}

// Snapshot returns a copy of all records including tombstones, sorted by key.
func (s *Model) Snapshot() []storage.Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]storage.Record, 0, len(s.m))
	for _, r := range s.m {
		out = append(out, copyRec(r))
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func copyRec(r storage.Record) storage.Record {
	return storage.Record{Key: kv.Clone(r.Key), Value: kv.Clone(r.Value), Seq: r.Seq, Tombstone: r.Tombstone}
}

// Clone returns an independent deep copy of the model.
func (s *Model) Clone() *Model {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := &Model{m: make(map[string]storage.Record, len(s.m)), last: s.last}
	for k, r := range s.m {
		c.m[k] = copyRec(r)
	}
	return c
}
