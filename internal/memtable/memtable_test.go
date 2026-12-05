package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/storage"
)

func put(k, v string) storage.Op { return storage.Op{Key: []byte(k), Value: []byte(v)} }
func del(k string) storage.Op    { return storage.Op{Key: []byte(k), Delete: true} }

func collect(m *Memtable, start []byte) []storage.Record {
	it := m.Iterator()
	defer it.Close()
	var out []storage.Record
	for it.SeekGE(start); it.Valid(); it.Next() {
		r := it.Record()
		out = append(out, storage.Record{Key: append([]byte(nil), r.Key...), Value: append([]byte(nil), r.Value...), Seq: r.Seq, Tombstone: r.Tombstone})
	}
	return out
}

func TestBasicNewestWinsAndTombstones(t *testing.T) {
	m := New(0, 1)
	m.Apply([]storage.Op{put("b", "1"), put("a", "x")}, 1)
	m.Apply([]storage.Op{put("b", "2")}, 2)
	m.Apply([]storage.Op{del("a")}, 3)
	m.Apply([]storage.Op{put("e", "")}, 4)
	if r, ok := m.Get([]byte("b")); !ok || string(r.Value) != "2" || r.Seq != 2 {
		t.Fatalf("b: %+v %v", r, ok)
	}
	if r, ok := m.Get([]byte("a")); !ok || !r.Tombstone || r.Seq != 3 || r.Value != nil {
		t.Fatalf("a must be a tombstone: %+v %v", r, ok)
	}
	if r, ok := m.Get([]byte("e")); !ok || r.Tombstone || r.Value == nil || len(r.Value) != 0 {
		t.Fatalf("empty value: %+v", r)
	}
	if _, ok := m.Get([]byte("zz")); ok {
		t.Fatal("absent key found")
	}
	if m.Len() != 3 {
		t.Fatalf("len %d", m.Len())
	}
	if lo, hi := m.SeqRange(); lo != 1 || hi != 4 {
		t.Fatalf("seq range %d %d", lo, hi)
	}
}

func TestDifferentialAgainstSortedMap(t *testing.T) {
	for seed := int64(0); seed < 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		m := New(8, seed)
		ref := map[string]storage.Record{}
		for seq := uint64(1); seq <= 3000; seq++ {
			n := 1 + rng.Intn(3)
			ops := map[string]storage.Op{}
			for i := 0; i < n; i++ {
				k := make([]byte, 1+rng.Intn(3))
				for j := range k {
					k[j] = byte(rng.Intn(4) * 85) // includes 0x00 and 0xFF
				}
				if rng.Intn(4) == 0 {
					ops[string(k)] = storage.Op{Key: k, Delete: true}
				} else {
					v := make([]byte, rng.Intn(6))
					rng.Read(v)
					ops[string(k)] = storage.Op{Key: k, Value: v}
				}
			}
			var list []storage.Op
			for k, op := range ops {
				list = append(list, op)
				ref[k] = storage.Record{Key: []byte(k), Value: op.Value, Seq: seq, Tombstone: op.Delete}
			}
			m.Apply(list, seq)
		}
		keys := make([]string, 0, len(ref))
		for k := range ref {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		got := collect(m, nil)
		if len(got) != len(keys) {
			t.Fatalf("seed %d: %d keys, want %d", seed, len(got), len(keys))
		}
		for i, k := range keys {
			w := ref[k]
			g := got[i]
			if string(g.Key) != k || g.Seq != w.Seq || g.Tombstone != w.Tombstone || (!w.Tombstone && !bytes.Equal(g.Value, w.Value)) {
				t.Fatalf("seed %d idx %d: got %+v want %+v", seed, i, g, w)
			}
			if r, ok := m.Get([]byte(k)); !ok || r.Seq != w.Seq {
				t.Fatalf("seed %d Get(%x)", seed, k)
			}
		}
		// SeekGE at random probes equals the sorted-slice lower bound.
		for p := 0; p < 200; p++ {
			probe := []byte{byte(rng.Intn(256)), byte(rng.Intn(256))}[:1+rng.Intn(2)]
			idx := sort.SearchStrings(keys, string(probe))
			it := m.Iterator()
			it.SeekGE(probe)
			if idx == len(keys) {
				if it.Valid() {
					t.Fatalf("seek past end valid")
				}
			} else if !it.Valid() || string(it.Record().Key) != keys[idx] {
				t.Fatalf("seek %x mismatch", probe)
			}
			it.Close()
		}
	}
}

func TestDeterministicStructureForSeed(t *testing.T) {
	build := func() []int {
		m := New(0, 42)
		for i := 0; i < 5000; i++ {
			m.Apply([]storage.Op{put(fmt.Sprintf("k%06d", i), "v")}, uint64(i+1))
		}
		return m.levelHistogram()
	}
	a, b := build(), build()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("level histogram differs for same seed: %v vs %v", a, b)
		}
	}
	// Geometric distribution sanity: about 3/4 of nodes at level 1.
	if a[1] < 3400 || a[1] > 4100 {
		t.Fatalf("level-1 fraction implausible: %v", a)
	}
}

func TestNoAliasingOfCallerOrResultBuffers(t *testing.T) {
	m := New(0, 1)
	k, v := []byte("key"), []byte("value")
	m.Apply([]storage.Op{{Key: k, Value: v}}, 1)
	k[0], v[0] = 'X', 'X'
	r, ok := m.Get([]byte("key"))
	if !ok || string(r.Value) != "value" {
		t.Fatal("memtable aliased caller buffers")
	}
	r.Value[0] = 'Z'
	r2, _ := m.Get([]byte("key"))
	if string(r2.Value) != "value" {
		t.Fatal("Get result aliased internal value")
	}
	// An iterator record stays intact while the key is overwritten after close.
	it := m.Iterator()
	it.SeekGE(nil)
	held := it.Record().Value
	it.Close()
	m.Apply([]storage.Op{put("key", "other")}, 2)
	if string(held) != "value" {
		t.Fatal("overwrite mutated a previously returned value slice")
	}
}

func TestLongKeysAndBinaryOrder(t *testing.T) {
	m := New(0, 1)
	long := bytes.Repeat([]byte{0xAB}, 4096)
	m.Apply([]storage.Op{{Key: long, Value: []byte("L")}, {Key: []byte{0x00}}, {Key: []byte{0xFF}}, {Key: []byte{0x00, 0x00}}}, 1)
	got := collect(m, nil)
	want := [][]byte{{0x00}, {0x00, 0x00}, long, {0xFF}}
	for i := range want {
		if !bytes.Equal(got[i].Key, want[i]) {
			t.Fatalf("order at %d", i)
		}
	}
}

func TestConcurrentReadersAndWriter(t *testing.T) {
	m := New(0, 1)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// A batch writes the same seq to both keys: readers must
				// never observe a mix (batch atomicity).
				it := m.Iterator()
				var seqs []uint64
				for it.SeekGE([]byte("pair")); it.Valid() && bytes.HasPrefix(it.Record().Key, []byte("pair")); it.Next() {
					seqs = append(seqs, it.Record().Seq)
				}
				it.Close()
				if len(seqs) == 2 && seqs[0] != seqs[1] {
					t.Errorf("torn batch visible: %v", seqs)
					return
				}
			}
		}()
	}
	for seq := uint64(1); seq <= 2000; seq++ {
		m.Apply([]storage.Op{put("pairA", "x"), put("pairB", "y"), put(fmt.Sprint(seq), "z")}, seq)
	}
	close(stop)
	wg.Wait()
}

func BenchmarkMemtableInsert(b *testing.B) {
	keys := benchKeys(b.N)
	m := New(0, 1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Apply([]storage.Op{{Key: keys[i], Value: keys[i]}}, uint64(i+1))
	}
}

func BenchmarkMapInsertBaseline(b *testing.B) {
	keys := benchKeys(b.N)
	m := map[string][]byte{}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m[string(keys[i])] = append([]byte(nil), keys[i]...)
	}
}

func BenchmarkMemtableGet(b *testing.B) {
	const n = 100000
	keys := benchKeys(n)
	m := New(0, 1)
	for i, k := range keys {
		m.Apply([]storage.Op{{Key: k, Value: k}}, uint64(i+1))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Get(keys[i%n])
	}
}

func BenchmarkSortedSliceGetBaseline(b *testing.B) {
	const n = 100000
	keys := benchKeys(n)
	sorted := make([]string, n)
	for i, k := range keys {
		sorted[i] = string(k)
	}
	sort.Strings(sorted)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sort.SearchStrings(sorted, string(keys[i%n]))
	}
}

func BenchmarkMemtableScan100(b *testing.B) {
	const n = 100000
	keys := benchKeys(n)
	m := New(0, 1)
	for i, k := range keys {
		m.Apply([]storage.Op{{Key: k, Value: k}}, uint64(i+1))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := m.Iterator()
		c := 0
		for it.SeekGE(keys[i%n]); it.Valid() && c < 100; it.Next() {
			c++
		}
		it.Close()
	}
}

func benchKeys(n int) [][]byte {
	rng := rand.New(rand.NewSource(1))
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("key-%016x", rng.Uint64()))
	}
	return out
}
