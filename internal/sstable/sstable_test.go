package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

func genRecords(seed int64, n int) []storage.Record {
	rng := rand.New(rand.NewSource(seed))
	set := map[string]bool{}
	var out []storage.Record
	for len(out) < n {
		k := make([]byte, 1+rng.Intn(24))
		rng.Read(k)
		if set[string(k)] {
			continue
		}
		set[string(k)] = true
		r := storage.Record{Key: k, Seq: uint64(1 + rng.Intn(1000))}
		if rng.Intn(5) == 0 {
			r.Tombstone = true
		} else {
			r.Value = make([]byte, rng.Intn(300))
			rng.Read(r.Value)
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func writeTable(t testing.TB, fs vfs.FS, path string, recs []storage.Record, opts WriterOptions) Meta {
	w, err := NewWriter(fs, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if err := w.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	m, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func memFS(t testing.TB) *vfs.Mem {
	m := vfs.NewMem()
	m.MkdirAll("/t")
	return m
}

func TestRoundTripGetAndIterate(t *testing.T) {
	for _, opts := range []WriterOptions{{BitsPerKey: 10}, {BitsPerKey: 0, BlockSize: 128}, {BitsPerKey: 6, BlockSize: 1}} {
		fs := memFS(t)
		recs := genRecords(1, 2000)
		meta := writeTable(t, fs, "/t/a.sst", recs, opts)
		if meta.Entries != 2000 || !bytes.Equal(meta.Smallest, recs[0].Key) || !bytes.Equal(meta.Largest, recs[len(recs)-1].Key) {
			t.Fatalf("meta %+v", meta)
		}
		r, err := Open(fs, "/t/a.sst")
		if err != nil {
			t.Fatal(err)
		}
		if got := r.Meta(); got.Entries != meta.Entries || !bytes.Equal(got.Largest, meta.Largest) || got.MinSeq != meta.MinSeq {
			t.Fatalf("reader meta %+v", got)
		}
		if r.FilterDisabled() != (opts.BitsPerKey == 0) {
			t.Fatal("filter state")
		}
		for _, want := range recs {
			got, found, err := r.Get(want.Key)
			if err != nil || !found || got.Seq != want.Seq || got.Tombstone != want.Tombstone || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("Get(%x) = %+v %v %v", want.Key, got, found, err)
			}
		}
		// Absent keys.
		for i := 0; i < 500; i++ {
			k := []byte(fmt.Sprintf("absent-%d-xxxxxxxxxxxxxxxxxxxxxxxx", i))
			if _, found, err := r.Get(k); found || err != nil {
				t.Fatalf("absent key found: %v", err)
			}
		}
		// Full iteration.
		it := r.Iterator()
		i := 0
		for it.SeekGE(nil); it.Valid(); it.Next() {
			if !bytes.Equal(it.Record().Key, recs[i].Key) {
				t.Fatalf("iter %d", i)
			}
			i++
		}
		if it.Err() != nil || i != len(recs) {
			t.Fatalf("iterated %d err=%v", i, it.Err())
		}
		// SeekGE equals lower bound.
		rng := rand.New(rand.NewSource(9))
		for p := 0; p < 300; p++ {
			probe := make([]byte, 1+rng.Intn(4))
			rng.Read(probe)
			idx := sort.Search(len(recs), func(i int) bool { return bytes.Compare(recs[i].Key, probe) >= 0 })
			it.SeekGE(probe)
			if idx == len(recs) {
				if it.Valid() {
					t.Fatal("seek past end")
				}
				continue
			}
			if !it.Valid() || !bytes.Equal(it.Record().Key, recs[idx].Key) {
				t.Fatalf("seek %x", probe)
			}
		}
		it.Close()
		r.Close()
	}
}

func TestEmptyTable(t *testing.T) {
	fs := memFS(t)
	writeTable(t, fs, "/t/e.sst", nil, WriterOptions{BitsPerKey: 10})
	r, err := Open(fs, "/t/e.sst")
	if err != nil {
		t.Fatal(err)
	}
	if _, found, _ := r.Get([]byte("x")); found {
		t.Fatal("found in empty table")
	}
	it := r.Iterator()
	it.SeekGE(nil)
	if it.Valid() {
		t.Fatal("empty iterator valid")
	}
	r.Close()
}

func TestWriterRejectsUnsortedKeys(t *testing.T) {
	fs := memFS(t)
	w, _ := NewWriter(fs, "/t/u.sst", WriterOptions{})
	w.Add(storage.Record{Key: []byte("b"), Seq: 1})
	if err := w.Add(storage.Record{Key: []byte("a"), Seq: 1}); err == nil {
		t.Fatal("decreasing key accepted")
	}
	if err := w.Add(storage.Record{Key: []byte("b"), Seq: 2}); err == nil {
		t.Fatal("duplicate key accepted")
	}
	w.Abort()
	if _, err := fs.Stat("/t/u.sst"); !errors.Is(err, vfs.ErrNotExist) {
		t.Fatal("abort must remove the file")
	}
}

// TestCorruptionDetectedEverywhere flips every byte of a small table in turn.
// Each flip must produce an error from Open, Get or iteration — or, for flips
// in bytes that are provably irrelevant to results (the reserved header word
// and Bloom bits, which can only add false positives), results identical to
// the original. Wrong data must never be returned silently.
func TestCorruptionDetectedEverywhere(t *testing.T) {
	recs := genRecords(3, 40)
	base := memFS(t)
	writeTable(t, base, "/t/c.sst", recs, WriterOptions{BitsPerKey: 10, BlockSize: 256})
	orig, _ := vfs.ReadFile(base, "/t/c.sst")
	for off := 0; off < len(orig); off++ {
		fs := memFS(t)
		data := append([]byte(nil), orig...)
		data[off] ^= 0x5A
		f, _ := fs.Create("/t/c.sst")
		f.Write(data)
		f.Close()
		r, err := Open(fs, "/t/c.sst")
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("off %d: non-corruption error %v", off, err)
			}
			continue
		}
		detected := false
		for _, want := range recs {
			got, found, err := r.Get(want.Key)
			if err != nil {
				detected = true
				break
			}
			if !found || got.Seq != want.Seq || got.Tombstone != want.Tombstone || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("off %d: silent wrong result for %x", off, want.Key)
			}
		}
		it := r.Iterator()
		n := 0
		for it.SeekGE(nil); it.Valid(); it.Next() {
			n++
		}
		if it.Err() != nil {
			detected = true
		} else if n != len(recs) && !detected {
			t.Fatalf("off %d: iteration returned %d records silently", off, n)
		}
		r.Close()
	}
}

func TestTruncatedFileRejected(t *testing.T) {
	fs := memFS(t)
	writeTable(t, fs, "/t/x.sst", genRecords(4, 100), WriterOptions{BitsPerKey: 10})
	orig, _ := vfs.ReadFile(fs, "/t/x.sst")
	for cut := 0; cut < len(orig); cut += 7 {
		fs2 := memFS(t)
		f, _ := fs2.Create("/t/x.sst")
		f.Write(orig[:cut])
		f.Close()
		if r, err := Open(fs2, "/t/x.sst"); err == nil {
			r.Close()
			t.Fatalf("truncated at %d opened", cut)
		}
	}
}

func TestFileNames(t *testing.T) {
	if n, ok := ParseFileName(FileName(77)); !ok || n != 77 {
		t.Fatal("round trip")
	}
	if _, ok := ParseFileName("0000000000000077.wal"); ok {
		t.Fatal("wal accepted as sst")
	}
}

func FuzzOpen(f *testing.F) {
	fs := memFS(f)
	writeTable(f, fs, "/t/s.sst", genRecords(5, 20), WriterOptions{BitsPerKey: 10, BlockSize: 64})
	seed, _ := vfs.ReadFile(fs, "/t/s.sst")
	f.Add(seed)
	f.Fuzz(func(t *testing.T, data []byte) {
		m := vfs.NewMem()
		m.MkdirAll("/f")
		w, _ := m.Create("/f/x.sst")
		w.Write(data)
		w.Close()
		r, err := Open(m, "/f/x.sst")
		if err != nil {
			return
		}
		defer r.Close()
		it := r.Iterator()
		for it.SeekGE(nil); it.Valid(); it.Next() {
			r.Get(it.Record().Key)
		}
	})
}

func BenchmarkGetHit(b *testing.B) {
	fs := memFS(b)
	recs := genRecords(6, 20000)
	writeTable(b, fs, "/t/b.sst", recs, WriterOptions{BitsPerKey: 10})
	r, _ := Open(fs, "/t/b.sst")
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(recs[i%len(recs)].Key)
	}
}

func BenchmarkGetMissWithBloom(b *testing.B) {
	benchMiss(b, 10)
}

func BenchmarkGetMissNoBloom(b *testing.B) {
	benchMiss(b, 0)
}

func benchMiss(b *testing.B, bpk int) {
	fs := memFS(b)
	recs := genRecords(6, 20000)
	writeTable(b, fs, "/t/b.sst", recs, WriterOptions{BitsPerKey: bpk})
	r, _ := Open(fs, "/t/b.sst")
	defer r.Close()
	probes := make([][]byte, 1024)
	for i := range probes {
		probes[i] = []byte(fmt.Sprintf("miss-%d", i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(probes[i&1023])
	}
}
