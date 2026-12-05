// Package memtable implements the ordered in-memory index of the LSM engine:
// a skip list keyed by engine key that keeps only the newest record per key.
//
// Design
//
//   - Ordering: unsigned lexicographic (bytes.Compare).
//   - Versions: Apply stores (seq, value | tombstone) per key, replacing the
//     previous record. No long-lived snapshots exist in v0.1, so older
//     versions inside one memtable are never needed (see
//     docs/storage/LSM.md). Tombstones are kept so that deletes mask older
//     data in SSTables.
//   - Randomness: node levels come from a seeded math/rand source with
//     p = 1/4, making structure and tests deterministic for a given seed.
//   - Concurrency: an RWMutex. Apply takes the write lock for a whole batch
//     (readers see all or nothing of a batch). Get takes the read lock.
//     An Iterator holds the read lock until Close, so iterators must be
//     short-lived (bounded scans) and closed.
//   - Ownership: keys and values are copied on insert; Get returns copies;
//     iterator records alias internal memory that is never mutated after
//     insertion (updates allocate new value slices), so they stay valid for
//     the iterator's lifetime but callers must copy before mutating.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"

	"github.com/M-amir1998/DistributedKV/internal/storage"
)

const (
	// DefaultMaxLevel supports ~4^12 (16M) keys at expected O(log n) cost.
	DefaultMaxLevel = 12
	// nodeOverhead approximates per-node bookkeeping bytes (struct + slices).
	nodeOverhead = 64
)

type node struct {
	key  []byte
	val  []byte
	seq  uint64
	tomb bool
	next []*node
}

// Memtable is an ordered skip list.
type Memtable struct {
	mu       sync.RWMutex
	head     *node
	level    int
	maxLevel int
	rng      *rand.Rand
	count    int
	bytes    int64
	maxSeq   uint64
	minSeq   uint64
}

// New returns an empty memtable. maxLevel <= 0 selects DefaultMaxLevel.
func New(maxLevel int, seed int64) *Memtable {
	if maxLevel <= 0 {
		maxLevel = DefaultMaxLevel
	}
	return &Memtable{
		head:     &node{next: make([]*node, maxLevel)},
		level:    1,
		maxLevel: maxLevel,
		rng:      rand.New(rand.NewSource(seed)),
	}
}

func (m *Memtable) randomLevel() int {
	l := 1
	for l < m.maxLevel && m.rng.Intn(4) == 0 {
		l++
	}
	return l
}

// findGE returns the first node with key >= key and fills prev (if non-nil)
// with the rightmost node before it on every level.
func (m *Memtable) findGE(key []byte, prev []*node) *node {
	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
		if prev != nil {
			prev[i] = x
		}
	}
	return x.next[0]
}

// Apply inserts every op of a batch with sequence seq, atomically with
// respect to readers. ops must have distinct keys (storage.Batch guarantees
// this). seq must exceed every sequence already stored.
func (m *Memtable) Apply(ops []storage.Op, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := make([]*node, m.maxLevel)
	for _, op := range ops {
		var val []byte
		if !op.Delete {
			val = append(make([]byte, 0, len(op.Value)), op.Value...)
		}
		n := m.findGE(op.Key, prev)
		if n != nil && bytes.Equal(n.key, op.Key) {
			m.bytes += int64(len(val) - len(n.val))
			n.val, n.seq, n.tomb = val, seq, op.Delete
			continue
		}
		lvl := m.randomLevel()
		if lvl > m.level {
			for i := m.level; i < lvl; i++ {
				prev[i] = m.head
			}
			m.level = lvl
		}
		nn := &node{key: append([]byte(nil), op.Key...), val: val, seq: seq, tomb: op.Delete, next: make([]*node, lvl)}
		for i := 0; i < lvl; i++ {
			nn.next[i] = prev[i].next[i]
			prev[i].next[i] = nn
		}
		m.count++
		m.bytes += int64(len(op.Key)+len(val)+nodeOverhead) + int64(8*lvl)
	}
	if m.minSeq == 0 {
		m.minSeq = seq
	}
	if seq > m.maxSeq {
		m.maxSeq = seq
	}
}

// Get returns a copy of the newest record for key.
func (m *Memtable) Get(key []byte) (storage.Record, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := m.findGE(key, nil)
	if n == nil || !bytes.Equal(n.key, key) {
		return storage.Record{}, false
	}
	return storage.Record{
		Key: append([]byte(nil), n.key...), Value: cloneVal(n.val, n.tomb), Seq: n.seq, Tombstone: n.tomb,
	}, true
}

func cloneVal(v []byte, tomb bool) []byte {
	if tomb {
		return nil
	}
	return append(make([]byte, 0, len(v)), v...)
}

// Len returns the number of distinct keys (including tombstones).
func (m *Memtable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// ApproxBytes estimates memory usage (keys, values and node overhead).
func (m *Memtable) ApproxBytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

// SeqRange returns the minimum and maximum sequence stored (0,0 if empty).
func (m *Memtable) SeqRange() (min, max uint64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.minSeq, m.maxSeq
}

// Iterator returns an iterator positioned before the first key. It holds the
// memtable read lock until Close.
func (m *Memtable) Iterator() storage.Iterator {
	m.mu.RLock()
	return &iter{m: m}
}

type iter struct {
	m      *Memtable
	cur    *node
	closed bool
}

func (it *iter) SeekGE(key []byte) {
	if key == nil {
		it.cur = it.m.head.next[0]
		return
	}
	it.cur = it.m.findGE(key, nil)
}

func (it *iter) Valid() bool { return it.cur != nil }
func (it *iter) Next()       { it.cur = it.cur.next[0] }
func (it *iter) Err() error  { return nil }

func (it *iter) Record() storage.Record {
	return storage.Record{Key: it.cur.key, Value: it.cur.val, Seq: it.cur.seq, Tombstone: it.cur.tomb}
}

func (it *iter) Close() error {
	if !it.closed {
		it.closed = true
		it.m.mu.RUnlock()
	}
	return nil
}

// levelHistogram returns the number of nodes per height (tests).
func (m *Memtable) levelHistogram() []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := make([]int, m.maxLevel+1)
	for x := m.head.next[0]; x != nil; x = x.next[0] {
		h[len(x.next)]++
	}
	return h
}
