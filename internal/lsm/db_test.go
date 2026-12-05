package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/refmodel"
	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/internal/storage/storagetest"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

func memOpts(fs vfs.FS) Options {
	return Options{FS: fs, Dir: "/db", MemtableBytes: 2048, CompactionTrigger: 3, BlockSize: 256, Inline: true, Seed: 1}
}

func mustOpen(t testing.TB, o Options) *DB {
	t.Helper()
	db, err := Open(o)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func TestConformance(t *testing.T) {
	for _, inline := range []bool{true, false} {
		t.Run(fmt.Sprintf("inline=%v", inline), func(t *testing.T) {
			storagetest.RunConformance(t, storagetest.Factory{
				Open: func(t *testing.T) storage.Store {
					o := memOpts(vfs.NewMem())
					o.Inline = inline
					return mustOpen(t, o)
				},
				Reopen: func(t *testing.T, s storage.Store) storage.Store {
					db := s.(*DB)
					o := db.opts
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					return mustOpen(t, o)
				},
			})
		})
	}
}

func TestConformanceOnRealFiles(t *testing.T) {
	storagetest.RunConformance(t, storagetest.Factory{
		Open: func(t *testing.T) storage.Store {
			return mustOpen(t, Options{Dir: t.TempDir(), MemtableBytes: 4096})
		},
		Reopen: func(t *testing.T, s storage.Store) storage.Store {
			db := s.(*DB)
			o := db.opts
			db.Close()
			return mustOpen(t, o)
		},
	})
}

// TestDifferentialWithFlushCompactionReopen runs seeded random workloads
// against the reference model while forcing memtable rotation (tiny
// memtables), size-tiered compaction, explicit full compactions and reopens.
func TestDifferentialWithFlushCompactionReopen(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		fs := vfs.NewMem()
		o := memOpts(fs)
		o.Inline = seed%2 == 0
		db := mustOpen(t, o)
		s := storagetest.RunDifferential(t, db, storagetest.Workload{
			Seed: seed, Ops: 3000, KeySpace: 120, MaxValue: 64,
			Step: func(t *testing.T, i int, s storage.Store) storage.Store {
				d := s.(*DB)
				switch {
				case i%997 == 996:
					if err := d.CompactAll(); err != nil {
						t.Fatal(err)
					}
				case i%641 == 640:
					o := d.opts
					if err := d.Close(); err != nil {
						t.Fatal(err)
					}
					return mustOpen(t, o)
				}
				return s
			},
		})
		st := s.(*DB).Stats()
		if st.Flushes == 0 || (st.Compactions == 0 && seed%2 == 0) {
			t.Fatalf("seed %d: workload did not exercise flush/compaction: %+v", seed, st)
		}
		t.Logf("seed %d: tables=%d flushes=%d compactions=%d WA=%.2f", seed, st.Tables, st.Flushes, st.Compactions, st.WriteAmplification())
		s.Close()
	}
}

func applyPut(t *testing.T, db *DB, seq uint64, k, v string) {
	t.Helper()
	b := storage.NewBatch()
	b.Put([]byte(k), []byte(v))
	if err := db.Apply(b, seq); err != nil {
		t.Fatal(err)
	}
}

func applyDel(t *testing.T, db *DB, seq uint64, k string) {
	t.Helper()
	b := storage.NewBatch()
	b.Delete([]byte(k))
	if err := db.Apply(b, seq); err != nil {
		t.Fatal(err)
	}
}

func TestTombstonesNeverResurrect(t *testing.T) {
	fs := vfs.NewMem()
	o := memOpts(fs)
	o.CompactionTrigger = 100 // only explicit compactions
	db := mustOpen(t, o)
	applyPut(t, db, 1, "victim", "old")
	applyPut(t, db, 2, "other", "x")
	db.Flush()
	applyDel(t, db, 3, "victim")
	db.Flush()
	applyPut(t, db, 4, "filler", "y")
	db.Flush()
	if db.Stats().Tables != 3 {
		t.Fatalf("tables %d", db.Stats().Tables)
	}
	// Partial compaction of the two newest tables must keep the tombstone,
	// because the oldest table still holds the old value.
	db.mu.Lock()
	inputs := append([]*table(nil), db.tables[:2]...)
	db.bgBusy = true
	db.mu.Unlock()
	if err := db.compact(inputs, nil); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	db.bgBusy = false
	db.mu.Unlock()
	if r, ok, _ := db.Get([]byte("victim")); !ok || !r.Tombstone {
		t.Fatalf("tombstone lost in partial compaction: %+v %v", r, ok)
	}
	if st := db.Stats(); st.TombstonesDropped != 0 {
		t.Fatal("partial compaction dropped a tombstone")
	}
	// Reopen and full compaction: tombstone dropped, key still absent.
	db.Close()
	db = mustOpen(t, o)
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	if r, ok, _ := db.Get([]byte("victim")); ok {
		t.Fatalf("victim resurrected or tombstone kept after full compaction: %+v", r)
	}
	if st := db.Stats(); st.TombstonesDropped != 1 || st.Tables != 1 {
		t.Fatalf("stats after full compaction: %+v", st)
	}
	if recs, _ := db.Scan(nil, nil, 10); len(recs) != 2 {
		t.Fatalf("scan after compaction: %v", recs)
	}
	db.Close()
}

// crashWorkload applies seeded batches until the first error. It returns the
// reference states after each acknowledged batch (index 0 = empty).
type crashRun struct {
	states   []*refmodel.Model
	acked    int
	inFlight bool
}

func runBatches(t *testing.T, db *DB, seed int64, n int) crashRun {
	rng := rand.New(rand.NewSource(seed))
	ref := refmodel.New()
	run := crashRun{states: []*refmodel.Model{cloneModel(ref)}}
	for i := 1; i <= n; i++ {
		b := storage.NewBatch()
		for j := 0; j < 1+rng.Intn(3); j++ {
			k := []byte(fmt.Sprintf("k%03d", rng.Intn(60)))
			if rng.Intn(4) == 0 {
				b.Delete(k)
			} else {
				b.Put(k, bytes.Repeat([]byte{byte(i)}, rng.Intn(80)))
			}
		}
		next := cloneModel(ref)
		next.Apply(b, uint64(i))
		if err := db.Apply(b, uint64(i)); err != nil {
			run.inFlight = true
			run.states = append(run.states, next)
			return run
		}
		ref = next
		run.acked = i
		run.states = append(run.states, cloneModel(ref))
	}
	return run
}

func cloneModel(m *refmodel.Model) *refmodel.Model { return m.Clone() }

// matches reports whether db's full contents equal model m (live keys,
// values and versions; tombstones as absent).
func matches(db *DB, m *refmodel.Model) bool {
	got, err := db.Scan(nil, nil, 1<<30)
	if err != nil {
		return false
	}
	want, _ := m.Scan(nil, nil, 1<<30)
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) || got[i].Seq != want[i].Seq {
			return false
		}
	}
	return true
}

// TestCrashAtEveryPersistenceBoundary injects a "process death" at every
// mutating filesystem operation of a workload that rotates memtables,
// flushes, compacts and rewrites the manifest. After a simulated power loss
// (unsynced data and directory entries dropped, torn tails kept at random)
// the reopened store must contain exactly the acknowledged batches, plus
// possibly the single in-flight batch, and never a partial batch.
func TestCrashAtEveryPersistenceBoundary(t *testing.T) {
	const batches = 250
	probe := vfs.NewMem()
	db := mustOpen(t, memOpts(probe))
	start := probe.Ops()
	runBatches(t, db, 11, batches)
	total := probe.Ops() - start
	st := db.Stats()
	t.Logf("probe run: %d mutating ops, flushes=%d compactions=%d", total, st.Flushes, st.Compactions)
	if st.Flushes < 5 || st.Compactions < 2 {
		t.Fatalf("crash workload must cover flushes and compactions: %+v", st)
	}
	db.Close()
	if total < 100 {
		t.Fatalf("workload too small: %d ops", total)
	}
	step := 1
	if testing.Short() {
		step = 7
	}
	checked := 0
	for failAt := 1; failAt <= total; failAt += step {
		fs := vfs.NewMem()
		db := mustOpen(t, memOpts(fs))
		fs.KillAfter(failAt)
		run := runBatches(t, db, 11, batches)
		fs.Revive()
		fs.Crash(vfs.CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(int64(failAt)))})
		db2, err := Open(memOpts(fs))
		if err != nil {
			t.Fatalf("failAt=%d: reopen failed: %v", failAt, err)
		}
		ok := matches(db2, run.states[run.acked])
		if !ok && run.inFlight {
			ok = matches(db2, run.states[run.acked+1])
		}
		if !ok {
			t.Fatalf("failAt=%d: recovered state matches neither %d acked batches nor the in-flight one", failAt, run.acked)
		}
		// The recovered store must accept new writes after its last sequence.
		applyPut(t, db2, db2.LastSeq()+1, "after", "crash")
		db2.Close()
		checked++
	}
	t.Logf("crash points checked: %d (of %d mutating ops)", checked, total)
}

// TestCrashDuringRecovery crashes while recovery itself writes (table,
// manifest, WAL cleanup) and verifies a second recovery still yields the
// acknowledged state.
func TestCrashDuringRecovery(t *testing.T) {
	for failAt := 1; failAt <= 40; failAt++ {
		fs := vfs.NewMem()
		o := memOpts(fs)
		o.MemtableBytes = 1 << 20 // keep data in the WAL so recovery must flush it
		db := mustOpen(t, o)
		run := runBatches(t, db, 5, 30)
		fs.Crash(vfs.CrashOptions{})
		fs.KillAfter(failAt)
		if partial, err := Open(o); err == nil {
			partial.Close() // recovery finished before the kill point
		}
		fs.Revive()
		fs.Crash(vfs.CrashOptions{})
		db2, err := Open(o)
		if err != nil {
			t.Fatalf("failAt=%d: second recovery: %v", failAt, err)
		}
		if !matches(db2, run.states[run.acked]) {
			t.Fatalf("failAt=%d: state lost after crash during recovery", failAt)
		}
		db2.Close()
	}
}

func TestFailClosed(t *testing.T) {
	setup := func() (*vfs.Mem, Options) {
		fs := vfs.NewMem()
		o := memOpts(fs)
		db := mustOpen(t, o)
		for i := 1; i <= 50; i++ {
			applyPut(t, db, uint64(i), fmt.Sprintf("k%02d", i), "vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv")
		}
		db.Flush()
		db.Close()
		return fs, o
	}
	t.Run("CorruptLiveTable", func(t *testing.T) {
		fs, o := setup()
		names, _ := fs.List("/db")
		for _, n := range names {
			if _, ok := parseSST(n); ok {
				fs.Corrupt("/db/"+n, 20)
				break
			}
		}
		db, err := Open(o)
		if err == nil {
			// Corruption in a data block is detected on read instead.
			_, rerr := db.Scan(nil, nil, 1000)
			db.Close()
			if !errors.Is(rerr, kv.ErrCorruption) {
				t.Fatalf("corruption not reported: open ok, scan err=%v", rerr)
			}
			return
		}
		if !errors.Is(err, kv.ErrCorruption) {
			t.Fatalf("expected corruption, got %v", err)
		}
	})
	t.Run("MissingManifestWithData", func(t *testing.T) {
		fs, o := setup()
		fs.Remove("/db/MANIFEST")
		if _, err := Open(o); !errors.Is(err, kv.ErrCorruption) {
			t.Fatalf("must refuse to reinitialize: %v", err)
		}
	})
	t.Run("CorruptManifest", func(t *testing.T) {
		fs, o := setup()
		fs.Corrupt("/db/MANIFEST", 12)
		if _, err := Open(o); !errors.Is(err, kv.ErrCorruption) {
			t.Fatalf("corrupt manifest: %v", err)
		}
	})
	t.Run("MissingLiveTable", func(t *testing.T) {
		fs, o := setup()
		names, _ := fs.List("/db")
		for _, n := range names {
			if _, ok := parseSST(n); ok {
				fs.Remove("/db/" + n)
				break
			}
		}
		if _, err := Open(o); !errors.Is(err, kv.ErrCorruption) {
			t.Fatalf("missing table: %v", err)
		}
	})
	t.Run("UnexpectedFile", func(t *testing.T) {
		fs, o := setup()
		f, _ := fs.Create("/db/notes.txt")
		f.Close()
		if _, err := Open(o); !errors.Is(err, kv.ErrCorruption) {
			t.Fatalf("unexpected file: %v", err)
		}
	})
	t.Run("ExclusiveLock", func(t *testing.T) {
		dir := t.TempDir()
		db := mustOpen(t, Options{Dir: dir})
		defer db.Close()
		if _, err := Open(Options{Dir: dir}); !errors.Is(err, vfs.ErrLocked) {
			t.Fatalf("second open must fail with ErrLocked: %v", err)
		}
	})
}

func parseSST(name string) (uint64, bool) {
	var n uint64
	_, err := fmt.Sscanf(name, "%016d.sst", &n)
	return n, err == nil && len(name) == 20
}

func TestSyncFailureIsFatalAndRecoverable(t *testing.T) {
	fs := vfs.NewMem()
	o := memOpts(fs)
	db := mustOpen(t, o)
	applyPut(t, db, 1, "a", "1")
	fs.SetHook(func(op, _ string) error {
		if op == vfs.OpSync {
			return vfs.ErrInjected
		}
		return nil
	})
	b := storage.NewBatch()
	b.Put([]byte("b"), []byte("2"))
	if err := db.Apply(b, 2); !errors.Is(err, kv.ErrFatal) {
		t.Fatalf("expected fatal: %v", err)
	}
	fs.SetHook(nil)
	if err := db.Apply(b, 3); !errors.Is(err, kv.ErrFatal) {
		t.Fatalf("store must keep rejecting writes after a failed sync: %v", err)
	}
	db.Close()
	fs.Crash(vfs.CrashOptions{})
	db = mustOpen(t, o)
	if r, ok, _ := db.Get([]byte("a")); !ok || string(r.Value) != "1" {
		t.Fatal("acknowledged write lost")
	}
	db.Close()
}

func TestDiskQuota(t *testing.T) {
	fs := vfs.NewMem()
	o := memOpts(fs)
	o.DiskQuotaBytes = 4096
	db := mustOpen(t, o)
	defer db.Close()
	var err error
	for i := 1; i < 1000 && err == nil; i++ {
		b := storage.NewBatch()
		b.Put([]byte(fmt.Sprint(i)), bytes.Repeat([]byte("x"), 100))
		err = db.Apply(b, uint64(i))
	}
	if !errors.Is(err, kv.ErrResourceExhausted) {
		t.Fatalf("expected resource exhausted, got %v", err)
	}
}

func TestSyncNoneLosesOnlyUnsyncedSuffix(t *testing.T) {
	fs := vfs.NewMem()
	o := memOpts(fs)
	o.SyncMode = SyncNone
	o.MemtableBytes = 1 << 20
	db := mustOpen(t, o)
	for i := 1; i <= 10; i++ {
		applyPut(t, db, uint64(i), fmt.Sprint(i), "v")
	}
	db.Sync()
	for i := 11; i <= 20; i++ {
		applyPut(t, db, uint64(i), fmt.Sprint(i), "v")
	}
	fs.Crash(vfs.CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(1))})
	db2 := mustOpen(t, o)
	defer db2.Close()
	last := db2.LastSeq()
	if last < 10 || last > 20 {
		t.Fatalf("recovered last seq %d", last)
	}
	for i := 1; i <= int(last); i++ {
		if _, ok, _ := db2.Get([]byte(fmt.Sprint(i))); !ok {
			t.Fatalf("gap: key %d missing below recovered seq %d", i, last)
		}
	}
}

// TestConcurrentReadersDuringBackgroundWork exercises flush and compaction on
// the background goroutine while readers run (run with -race).
func TestConcurrentReadersDuringBackgroundWork(t *testing.T) {
	fs := vfs.NewMem()
	o := memOpts(fs)
	o.Inline = false
	db := mustOpen(t, o)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(r)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := []byte(fmt.Sprintf("k%03d", rng.Intn(100)))
				rec, ok, err := db.Get(k)
				if err != nil {
					t.Error(err)
					return
				}
				// Every write stores the key's own name as value prefix.
				if ok && !rec.Tombstone && !bytes.HasPrefix(rec.Value, k) {
					t.Errorf("read wrong value for %s", k)
					return
				}
				if _, err := db.Scan(k, nil, 20); err != nil {
					t.Error(err)
					return
				}
			}
		}(r)
	}
	for i := 1; i <= 3000; i++ {
		k := fmt.Sprintf("k%03d", i%100)
		b := storage.NewBatch()
		if i%7 == 0 {
			b.Delete([]byte(k))
		} else {
			b.Put([]byte(k), append([]byte(k), bytes.Repeat([]byte("v"), i%50)...))
		}
		if err := db.Apply(b, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	st := db.Stats()
	if st.Flushes == 0 || st.Compactions == 0 {
		t.Fatalf("background work did not run: %+v", st)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
