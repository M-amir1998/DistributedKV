package engine

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/refmodel"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

// backend selects the store used by newRef: the reference model or the
// persistent LSM on an in-memory filesystem. TestMain runs every test twice.
var backend = "ref"

func newRef() *Engine {
	if backend == "lsm" {
		e, err := Open(Options{Dir: "/e", fs: vfs.NewMem(), MemtableBytes: 4096})
		if err != nil {
			panic(err)
		}
		return e
	}
	return New(refmodel.New(), kv.DefaultLimits())
}

func TestMain(m *testing.M) {
	if code := m.Run(); code != 0 {
		os.Exit(code)
	}
	backend = "lsm"
	os.Exit(m.Run())
}

func TestEngineContract(t *testing.T) {
	e := newRef()
	defer e.Close()

	if _, err := e.Get([]byte("missing")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if _, err := e.Put(nil, []byte("x")); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("empty key must be rejected: %v", err)
	}
	if _, err := e.Put(bytes.Repeat([]byte("k"), kv.DefaultMaxKeyLen+1), nil); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("long key must be rejected: %v", err)
	}
	v1, err := e.Put([]byte("a"), []byte{})
	if err != nil {
		t.Fatal(err)
	}
	it, err := e.Get([]byte("a"))
	if err != nil || it.Value == nil || len(it.Value) != 0 || it.Version != v1 {
		t.Fatalf("empty value must be present and non-nil: %+v %v", it, err)
	}
	v2, existed, err := e.Delete([]byte("a"))
	if err != nil || !existed || v2 <= v1 {
		t.Fatalf("delete existing: %d %v %v", v2, existed, err)
	}
	_, existed, err = e.Delete([]byte("a"))
	if err != nil || existed {
		t.Fatalf("delete absent must succeed with existed=false: %v %v", existed, err)
	}
	if _, err := e.Get([]byte("a")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("deleted key: %v", err)
	}
}

func TestCompareAndSwap(t *testing.T) {
	e := newRef()
	defer e.Close()
	r, err := e.CompareAndSwap([]byte("k"), kv.CASCondition{ExpectAbsent: true}, []byte("one"))
	if err != nil || !r.Swapped {
		t.Fatalf("create-if-absent: %+v %v", r, err)
	}
	r, _ = e.CompareAndSwap([]byte("k"), kv.CASCondition{ExpectAbsent: true}, []byte("x"))
	if r.Swapped || !r.CurrentExists || string(r.Current) != "one" {
		t.Fatalf("absent condition must fail: %+v", r)
	}
	r, _ = e.CompareAndSwap([]byte("k"), kv.CASCondition{ExpectValue: []byte("wrong")}, []byte("x"))
	if r.Swapped || string(r.Current) != "one" {
		t.Fatalf("value mismatch must fail: %+v", r)
	}
	r, _ = e.CompareAndSwap([]byte("k"), kv.CASCondition{ExpectValue: []byte("one")}, []byte("two"))
	if !r.Swapped {
		t.Fatalf("matching CAS: %+v", r)
	}
	// Empty expected value does not match a missing key.
	r, _ = e.CompareAndSwap([]byte("nokey"), kv.CASCondition{ExpectValue: []byte{}}, []byte("x"))
	if r.Swapped || r.CurrentExists {
		t.Fatalf("empty expectation vs missing key: %+v", r)
	}
}

func TestConcurrentCASIncrementsAreAtomic(t *testing.T) {
	e := newRef()
	defer e.Close()
	e.Put([]byte("ctr"), []byte("0"))
	const workers, per = 8, 50
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; {
				cur, _ := e.Get([]byte("ctr"))
				var n int
				fmt.Sscanf(string(cur.Value), "%d", &n)
				r, err := e.CompareAndSwap([]byte("ctr"), kv.CASCondition{ExpectValue: cur.Value}, []byte(fmt.Sprint(n+1)))
				if err != nil {
					t.Error(err)
					return
				}
				if r.Swapped {
					i++
				}
			}
		}()
	}
	wg.Wait()
	got, _ := e.Get([]byte("ctr"))
	if string(got.Value) != fmt.Sprint(workers*per) {
		t.Fatalf("lost update: %s", got.Value)
	}
}

func TestBatchAtomicAndBounded(t *testing.T) {
	e := newRef()
	defer e.Close()
	b := NewWriteBatch()
	b.Put([]byte("x"), []byte("1"))
	b.Put([]byte("y"), []byte("2"))
	b.Put([]byte("x"), []byte("3")) // collapsed, last wins
	b.Delete([]byte("z"))
	v, err := e.Write(b)
	if err != nil {
		t.Fatal(err)
	}
	x, _ := e.Get([]byte("x"))
	y, _ := e.Get([]byte("y"))
	if string(x.Value) != "3" || x.Version != v || y.Version != v {
		t.Fatalf("batch: %+v %+v v=%d", x, y, v)
	}
	if _, err := e.Write(NewWriteBatch()); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("empty batch: %v", err)
	}
	big := NewWriteBatch()
	for i := 0; i <= kv.DefaultMaxBatchOps; i++ {
		big.Put([]byte(fmt.Sprint(i)), nil)
	}
	if _, err := e.Write(big); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("oversized batch: %v", err)
	}
	bad := NewWriteBatch()
	bad.Put(nil, []byte("v"))
	if _, err := e.Write(bad); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("batch with empty key: %v", err)
	}
}

func TestScanPagination(t *testing.T) {
	e := newRef()
	defer e.Close()
	for i := 0; i < 25; i++ {
		e.Put([]byte(fmt.Sprintf("k%02d", i)), []byte{byte(i)})
	}
	e.Delete([]byte("k05"))
	var all []string
	start := []byte("k")
	for {
		p, err := e.Scan(start, []byte("l"), 7)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range p.Items {
			all = append(all, string(it.Key))
		}
		if !p.More {
			break
		}
		start = p.Next
	}
	if len(all) != 24 || all[0] != "k00" || all[5] != "k06" {
		t.Fatalf("paged scan: %v", all)
	}
	if _, err := e.Scan(nil, nil, 0); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("zero limit: %v", err)
	}
	if _, err := e.Scan([]byte("b"), []byte("a"), 1); !errors.Is(err, kv.ErrInvalidArgument) {
		t.Fatalf("inverted range: %v", err)
	}
}

func TestRandomOpsAgainstMap(t *testing.T) {
	// Map oracle at the public API level (key/value semantics, not versions).
	e := newRef()
	defer e.Close()
	rng := rand.New(rand.NewSource(7))
	oracle := map[string][]byte{}
	for i := 0; i < 5000; i++ {
		k := []byte{byte('a' + rng.Intn(8)), byte(rng.Intn(4))}
		switch rng.Intn(4) {
		case 0, 1:
			v := make([]byte, rng.Intn(5))
			rng.Read(v)
			e.Put(k, v)
			oracle[string(k)] = v
		case 2:
			_, existed, _ := e.Delete(k)
			_, had := oracle[string(k)]
			if existed != had {
				t.Fatalf("op %d existed=%v oracle=%v", i, existed, had)
			}
			delete(oracle, string(k))
		case 3:
			it, err := e.Get(k)
			want, ok := oracle[string(k)]
			if ok != (err == nil) || (ok && !bytes.Equal(it.Value, want)) {
				t.Fatalf("op %d get mismatch", i)
			}
		}
	}
}

func TestClosedEngine(t *testing.T) {
	e := newRef()
	e.Close()
	if _, err := e.Put([]byte("a"), nil); !errors.Is(err, kv.ErrClosed) {
		t.Fatalf("put after close: %v", err)
	}
	if err := e.Close(); !errors.Is(err, kv.ErrClosed) {
		t.Fatalf("double close: %v", err)
	}
}

func TestOpenPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(Options{Dir: dir, MemtableBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		e.Put([]byte(fmt.Sprintf("k%03d", i)), bytes.Repeat([]byte{byte(i)}, 20))
	}
	e.Delete([]byte("k007"))
	b := NewWriteBatch()
	b.Put([]byte("batch-a"), []byte("1"))
	b.Put([]byte("batch-b"), []byte("2"))
	bv, _ := e.Write(b)
	last := e.LastVersion()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e.LastVersion() != last {
		t.Fatalf("version %d after reopen, want %d", e.LastVersion(), last)
	}
	if _, err := e.Get([]byte("k007")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("deleted key: %v", err)
	}
	it, err := e.Get([]byte("k150"))
	if err != nil || !bytes.Equal(it.Value, bytes.Repeat([]byte{150}, 20)) {
		t.Fatalf("k150: %v", err)
	}
	a, _ := e.Get([]byte("batch-a"))
	if a.Version != bv {
		t.Fatalf("batch version %d want %d", a.Version, bv)
	}
	if st, ok := e.Stats(); !ok || st.Tables == 0 {
		t.Fatalf("expected flushed tables: %+v", st)
	}
	if _, err := Open(Options{Dir: dir}); err == nil {
		t.Fatal("second open of a locked directory must fail")
	}
}
