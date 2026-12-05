// Package storagetest is a reusable conformance and differential test suite
// for storage.Store implementations. Every Store (reference model, LSM) runs
// the same checks; the LSM additionally runs randomized differential tests
// against the reference model.
package storagetest

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/refmodel"
	"github.com/M-amir1998/DistributedKV/internal/storage"
)

// Factory opens a fresh empty store. Reopen, if non-nil, closes and reopens
// the same store (used to check persistence).
type Factory struct {
	Open   func(t *testing.T) storage.Store
	Reopen func(t *testing.T, s storage.Store) storage.Store
}

// RunConformance runs the deterministic contract checks.
func RunConformance(t *testing.T, f Factory) {
	t.Run("GetMissing", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		if _, found, err := s.Get([]byte("x")); err != nil || found {
			t.Fatalf("missing key: found=%v err=%v", found, err)
		}
	})
	t.Run("PutGetDeleteTombstone", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		mustApply(t, s, 1, put("k", "v1"))
		mustApply(t, s, 2, put("k", "v2"))
		r, found, _ := s.Get([]byte("k"))
		if !found || r.Tombstone || string(r.Value) != "v2" || r.Seq != 2 {
			t.Fatalf("got %+v found=%v", r, found)
		}
		mustApply(t, s, 3, del("k"))
		r, found, _ = s.Get([]byte("k"))
		if !found || !r.Tombstone || r.Seq != 3 {
			t.Fatalf("expected tombstone, got %+v found=%v", r, found)
		}
	})
	t.Run("EmptyValueDistinctFromMissing", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		mustApply(t, s, 1, put("e", ""))
		r, found, _ := s.Get([]byte("e"))
		if !found || r.Tombstone || len(r.Value) != 0 {
			t.Fatalf("empty value: %+v found=%v", r, found)
		}
	})
	t.Run("SeqMustIncrease", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		mustApply(t, s, 5, put("a", "1"))
		if err := s.Apply(put("b", "2"), 5); !errors.Is(err, storage.ErrSeqOrder) {
			t.Fatalf("expected ErrSeqOrder, got %v", err)
		}
		if s.LastSeq() != 5 {
			t.Fatalf("last seq %d", s.LastSeq())
		}
	})
	t.Run("BinaryOrderingAndRange", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		keys := [][]byte{{0x00}, {0x00, 0x00}, {0x01}, {0x7F}, {0x80}, {0xFF}, {0xFF, 0x00}}
		b := storage.NewBatch()
		for _, k := range keys {
			b.Put(k, k)
		}
		mustApply(t, s, 1, b)
		recs, err := s.Scan([]byte{0x00, 0x00}, []byte{0xFF}, 100)
		if err != nil {
			t.Fatal(err)
		}
		want := [][]byte{{0x00, 0x00}, {0x01}, {0x7F}, {0x80}}
		if len(recs) != len(want) {
			t.Fatalf("scan got %d records", len(recs))
		}
		for i := range want {
			if !bytes.Equal(recs[i].Key, want[i]) {
				t.Fatalf("scan[%d]=%x want %x", i, recs[i].Key, want[i])
			}
		}
		recs, _ = s.Scan(nil, nil, 3)
		if len(recs) != 3 || !bytes.Equal(recs[0].Key, []byte{0x00}) {
			t.Fatalf("limit scan %v", recs)
		}
	})
	t.Run("ScanSkipsTombstones", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		mustApply(t, s, 1, put("a", "1"), put("b", "2"), put("c", "3"))
		mustApply(t, s, 2, del("b"))
		recs, _ := s.Scan(nil, nil, 10)
		if len(recs) != 2 || string(recs[0].Key) != "a" || string(recs[1].Key) != "c" {
			t.Fatalf("scan %v", recs)
		}
	})
	t.Run("ResultsDoNotAlias", func(t *testing.T) {
		s := f.Open(t)
		defer s.Close()
		val := []byte("original")
		b := storage.NewBatch()
		b.Put([]byte("k"), val)
		copy(val, "MUTATED!")
		mustApply(t, s, 1, b)
		r, _, _ := s.Get([]byte("k"))
		if string(r.Value) != "original" {
			t.Fatalf("batch did not copy input: %q", r.Value)
		}
		r.Value[0] = 'X'
		r2, _, _ := s.Get([]byte("k"))
		if string(r2.Value) != "original" {
			t.Fatalf("Get result aliases store memory: %q", r2.Value)
		}
	})
	if f.Reopen != nil {
		t.Run("PersistsAcrossReopen", func(t *testing.T) {
			s := f.Open(t)
			mustApply(t, s, 1, put("a", "1"), put("b", "2"))
			mustApply(t, s, 2, del("a"))
			s = f.Reopen(t, s)
			defer s.Close()
			if s.LastSeq() != 2 {
				t.Fatalf("last seq after reopen %d", s.LastSeq())
			}
			r, found, _ := s.Get([]byte("a"))
			if !found || !r.Tombstone {
				t.Fatalf("tombstone lost: %+v %v", r, found)
			}
			r, _, _ = s.Get([]byte("b"))
			if string(r.Value) != "2" {
				t.Fatalf("value lost: %+v", r)
			}
		})
	}
}

// Workload parameters for differential testing.
type Workload struct {
	Seed     int64
	Ops      int
	KeySpace int // number of distinct keys
	MaxValue int
	// Step, if non-nil, is called after each batch (e.g. to force flushes,
	// compactions or reopen). It may return a replacement store.
	Step func(t *testing.T, i int, s storage.Store) storage.Store
}

// RunDifferential applies a seeded random workload to s and to the reference
// model and compares every Get/Scan result. It returns the final store.
func RunDifferential(t *testing.T, s storage.Store, w Workload) storage.Store {
	t.Helper()
	rng := rand.New(rand.NewSource(w.Seed))
	ref := refmodel.New()
	seq := s.LastSeq()
	key := func() []byte {
		k := rng.Intn(w.KeySpace)
		// Mix of short, binary and long keys.
		switch k % 3 {
		case 0:
			return []byte(fmt.Sprintf("k%05d", k))
		case 1:
			return []byte{byte(k), byte(k >> 8), 0x00, 0xFF}
		default:
			return bytes.Repeat([]byte{byte('a' + k%26)}, 1+k%200)
		}
	}
	for i := 0; i < w.Ops; i++ {
		switch op := rng.Intn(10); {
		case op < 6: // batch write
			b := storage.NewBatch()
			n := 1 + rng.Intn(4)
			for j := 0; j < n; j++ {
				k := key()
				if rng.Intn(4) == 0 {
					b.Delete(k)
				} else {
					v := make([]byte, rng.Intn(w.MaxValue+1))
					rng.Read(v)
					b.Put(k, v)
				}
			}
			seq++
			if err := s.Apply(b, seq); err != nil {
				t.Fatalf("op %d apply: %v", i, err)
			}
			if err := ref.Apply(b, seq); err != nil {
				t.Fatal(err)
			}
		case op < 8: // point read
			k := key()
			got, gf, err := s.Get(k)
			if err != nil {
				t.Fatalf("op %d get: %v", i, err)
			}
			want, wf, _ := ref.Get(k)
			if !sameRec(got, gf, want, wf) {
				t.Fatalf("seed %d op %d Get(%x): got %+v/%v want %+v/%v", w.Seed, i, k, got, gf, want, wf)
			}
		default: // range scan
			a, b := key(), key()
			if bytes.Compare(a, b) > 0 {
				a, b = b, a
			}
			var end []byte
			if rng.Intn(3) > 0 {
				end = b
			}
			limit := 1 + rng.Intn(20)
			got, err := s.Scan(a, end, limit)
			if err != nil {
				t.Fatalf("op %d scan: %v", i, err)
			}
			want, _ := ref.Scan(a, end, limit)
			if len(got) != len(want) {
				t.Fatalf("seed %d op %d Scan len got %d want %d", w.Seed, i, len(got), len(want))
			}
			for j := range got {
				if !sameRec(got[j], true, want[j], true) {
					t.Fatalf("seed %d op %d Scan[%d] got %+v want %+v", w.Seed, i, j, got[j], want[j])
				}
			}
		}
		if w.Step != nil {
			s = w.Step(t, i, s)
		}
	}
	// Final full comparison.
	CompareAll(t, s, ref)
	return s
}

// CompareAll checks that s and ref expose identical live contents and
// identical newest records for every key ref knows about.
func CompareAll(t *testing.T, s storage.Store, ref *refmodel.Model) {
	t.Helper()
	for _, want := range ref.Snapshot() {
		got, found, err := s.Get(want.Key)
		if err != nil || !sameRec(got, found, want, true) {
			t.Fatalf("final Get(%x): got %+v/%v err=%v want %+v", want.Key, got, found, err, want)
		}
	}
	got, err := s.Scan(nil, nil, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := ref.Scan(nil, nil, 1<<30)
	if len(got) != len(want) {
		t.Fatalf("final scan len %d want %d", len(got), len(want))
	}
}

// sameRec compares two lookups under the Store contract: a tombstone and a
// missing key are equivalent (compaction may garbage-collect tombstones);
// live records must agree on key, sequence and value.
func sameRec(a storage.Record, af bool, b storage.Record, bf bool) bool {
	aLive, bLive := af && !a.Tombstone, bf && !b.Tombstone
	if aLive != bLive {
		return false
	}
	if !aLive {
		return true
	}
	return a.Seq == b.Seq && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
}

func put(k, v string) *storage.Batch {
	b := storage.NewBatch()
	b.Put([]byte(k), []byte(v))
	return b
}

func del(k string) *storage.Batch {
	b := storage.NewBatch()
	b.Delete([]byte(k))
	return b
}

func mustApply(t *testing.T, s storage.Store, seq uint64, bs ...*storage.Batch) {
	t.Helper()
	merged := storage.NewBatch()
	for _, b := range bs {
		for _, op := range b.Ops() {
			if op.Delete {
				merged.Delete(op.Key)
			} else {
				merged.Put(op.Key, op.Value)
			}
		}
	}
	if err := s.Apply(merged, seq); err != nil {
		t.Fatalf("apply seq %d: %v", seq, err)
	}
}
