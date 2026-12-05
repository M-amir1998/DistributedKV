package lsm

import (
	"bytes"
	"container/heap"

	"github.com/M-amir1998/DistributedKV/internal/storage"
)

// mergeIter performs a k-way merge of sorted iterators and yields, for each
// distinct key, only the record with the highest sequence number. Ties on
// sequence cannot occur for one key (a key appears at most once per source
// and every write has a unique sequence). Tombstones are yielded; callers
// decide whether to mask or drop them.
type mergeIter struct {
	srcs []storage.Iterator
	h    iterHeap
	cur  storage.Record
	ok   bool
	err  error
}

type iterHeap []storage.Iterator

func (h iterHeap) Len() int { return len(h) }
func (h iterHeap) Less(i, j int) bool {
	a, b := h[i].Record(), h[j].Record()
	if c := bytes.Compare(a.Key, b.Key); c != 0 {
		return c < 0
	}
	return a.Seq > b.Seq
}
func (h iterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)   { *h = append(*h, x.(storage.Iterator)) }
func (h *iterHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newMergeIter(srcs []storage.Iterator) *mergeIter { return &mergeIter{srcs: srcs} }

func (m *mergeIter) SeekGE(key []byte) {
	m.h = m.h[:0]
	m.err = nil
	for _, s := range m.srcs {
		s.SeekGE(key)
		if err := s.Err(); err != nil {
			m.err = err
			m.ok = false
			return
		}
		if s.Valid() {
			m.h = append(m.h, s)
		}
	}
	heap.Init(&m.h)
	m.advance()
}

// advance pops the newest record of the smallest key and skips every older
// record of that key.
func (m *mergeIter) advance() {
	if m.err != nil || len(m.h) == 0 {
		m.ok = false
		return
	}
	top := m.h[0].Record()
	m.cur = storage.Record{Key: append([]byte(nil), top.Key...), Value: top.Value, Seq: top.Seq, Tombstone: top.Tombstone}
	if m.cur.Value != nil {
		m.cur.Value = append(make([]byte, 0, len(top.Value)), top.Value...)
	}
	m.ok = true
	for len(m.h) > 0 && bytes.Equal(m.h[0].Record().Key, m.cur.Key) {
		it := m.h[0]
		it.Next()
		if err := it.Err(); err != nil {
			m.err = err
			m.ok = false
			return
		}
		if it.Valid() {
			heap.Fix(&m.h, 0)
		} else {
			heap.Pop(&m.h)
		}
	}
}

func (m *mergeIter) Valid() bool            { return m.ok && m.err == nil }
func (m *mergeIter) Next()                  { m.advance() }
func (m *mergeIter) Record() storage.Record { return m.cur }
func (m *mergeIter) Err() error             { return m.err }

func (m *mergeIter) Close() error {
	var first error
	for _, s := range m.srcs {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
