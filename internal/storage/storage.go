// Package storage defines the low-level ordered store contract implemented by
// the LSM engine (internal/lsm) and by the map-based reference model
// (internal/refmodel). It operates on engine keys (see internal/keyspace) and
// explicit sequence numbers; higher layers add namespaces and API semantics.
package storage

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
)

// Record is one stored version of a key.
type Record struct {
	Key       []byte
	Value     []byte
	Seq       uint64
	Tombstone bool
}

// Op is one mutation inside a Batch.
type Op struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// Batch is an atomic group of mutations that share one sequence number.
// Mutations to the same key are collapsed (last one wins) as they are added,
// so a batch never contains two ops for one key. Keys and values are copied.
type Batch struct {
	ops   []Op
	index map[string]int
	bytes int
}

// NewBatch returns an empty batch.
func NewBatch() *Batch { return &Batch{index: map[string]int{}} }

func (b *Batch) add(op Op) {
	if b.index == nil {
		b.index = map[string]int{}
	}
	if i, ok := b.index[string(op.Key)]; ok {
		b.bytes -= len(b.ops[i].Key) + len(b.ops[i].Value)
		b.ops[i] = op
	} else {
		b.index[string(op.Key)] = len(b.ops)
		b.ops = append(b.ops, op)
	}
	b.bytes += len(op.Key) + len(op.Value)
}

// Put adds a write.
func (b *Batch) Put(key, value []byte) {
	v := append(make([]byte, 0, len(value)), value...)
	b.add(Op{Key: append([]byte(nil), key...), Value: v})
}

// Delete adds a tombstone.
func (b *Batch) Delete(key []byte) {
	b.add(Op{Key: append([]byte(nil), key...), Delete: true})
}

// Len returns the number of distinct keys in the batch.
func (b *Batch) Len() int { return len(b.ops) }

// Bytes returns the approximate payload size.
func (b *Batch) Bytes() int { return b.bytes }

// Ops returns the batch operations sorted by key. The returned slice must not
// be modified.
func (b *Batch) Ops() []Op {
	out := append([]Op(nil), b.ops...)
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

// Lookup returns the pending op for key, if any.
func (b *Batch) Lookup(key []byte) (Op, bool) {
	i, ok := b.index[string(key)]
	if !ok {
		return Op{}, false
	}
	return b.ops[i], true
}

// Store is an ordered, versioned key-value store.
//
// Concurrency: all methods are safe for concurrent use. Apply calls are
// serialized internally; readers observe either all or none of a batch.
type Store interface {
	// Get returns the newest record for key. found is false when the key is
	// missing. A deleted key is reported either as a tombstone (found=true,
	// Tombstone=true) or, once compaction has garbage-collected the
	// tombstone, as missing; callers must treat both as absent.
	Get(key []byte) (rec Record, found bool, err error)
	// Apply atomically writes b with sequence seq, which must be greater than
	// LastSeq(). Durability follows the store's sync policy.
	Apply(b *Batch, seq uint64) error
	// Scan returns up to limit live (non-tombstone) records with keys in
	// [start, end) in ascending order. end==nil means unbounded.
	Scan(start, end []byte, limit int) ([]Record, error)
	// LastSeq returns the highest applied sequence number.
	LastSeq() uint64
	// Sync makes all applied batches durable.
	Sync() error
	// Close releases resources. Further calls fail with ErrClosed.
	Close() error
}

// ErrSeqOrder reports a non-increasing sequence number.
var ErrSeqOrder = errors.New("storage: sequence number not increasing")

// CheckSeq validates seq against last.
func CheckSeq(last, seq uint64) error {
	if seq <= last {
		return fmt.Errorf("%w: seq %d <= last %d", ErrSeqOrder, seq, last)
	}
	return nil
}

// Iterator walks records in ascending key order. Implementations are not
// safe for concurrent use. Record slices returned by Record are valid only
// until the next call to Next, SeekGE or Close; callers copy what they keep.
type Iterator interface {
	// SeekGE positions the iterator at the first key >= key (nil = first).
	SeekGE(key []byte)
	// Valid reports whether the iterator is positioned at a record.
	Valid() bool
	// Next advances to the next key.
	Next()
	// Record returns the current record (including tombstones).
	Record() Record
	// Err returns the first error encountered.
	Err() error
	// Close releases resources (locks, file references).
	Close() error
}
