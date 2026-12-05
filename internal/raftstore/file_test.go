package raftstore

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/raft"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/internal/wal"
)

const dir = "/raft"

// op is one durable-store operation in a generated workload.
type op struct {
	hs      *raft.HardState
	ents    []raft.Entry
	snap    *raft.SnapshotMeta
	compact *raft.SnapshotMeta
}

// genWorkload produces a valid sequence of operations shaped like a Raft
// node's: rising terms with votes, appends that truncate uncommitted
// suffixes, commit advances, snapshot installs and local compactions.
func genWorkload(seed int64, n int) []op {
	r := rand.New(rand.NewSource(seed))
	var m state
	var out []op
	term := uint64(1)
	for len(out) < n {
		var o op
		switch k := r.Intn(10); {
		case k == 0: // new term, maybe vote
			term++
			hs := raft.HardState{Term: term, Commit: m.hs.Commit}
			if r.Intn(2) == 0 {
				hs.Vote = raft.NodeID(1 + r.Intn(3))
			}
			o.hs = &hs
		case k <= 6: // append (possibly truncating the uncommitted suffix)
			lo := max(m.hs.Commit, m.snap.Index) + 1
			start := lo + uint64(r.Int63n(int64(m.lastIndex()-lo+2)))
			cnt := 1 + r.Intn(4)
			for i := 0; i < cnt; i++ {
				d := make([]byte, r.Intn(40))
				r.Read(d)
				o.ents = append(o.ents, raft.Entry{Index: start + uint64(i), Term: term, Data: d})
			}
			hs := raft.HardState{Term: term, Vote: m.hs.Vote, Commit: m.hs.Commit}
			if m.hs.Term != term {
				hs.Vote = raft.None
			}
			last := start + uint64(cnt) - 1
			if r.Intn(2) == 0 && last > hs.Commit {
				hs.Commit += uint64(r.Int63n(int64(last-hs.Commit))) + 1
			}
			o.hs = &hs
		case k == 7: // snapshot install
			idx := m.lastIndex() + uint64(1+r.Intn(5))
			o.snap = &raft.SnapshotMeta{Index: idx, Term: term}
			hs := raft.HardState{Term: term, Vote: m.hs.Vote, Commit: idx}
			if m.hs.Term != term {
				hs.Vote = raft.None
			}
			o.hs = &hs
		default: // local compaction up to commit
			if m.hs.Commit <= m.snap.Index {
				continue
			}
			idx := m.snap.Index + 1 + uint64(r.Int63n(int64(m.hs.Commit-m.snap.Index)))
			o.compact = &raft.SnapshotMeta{Index: idx, Term: m.ents[idx-m.snap.Index-1].Term}
		}
		if o.compact != nil {
			if err := m.compact(o.compact.Index, o.compact.Term); err != nil {
				panic(err)
			}
		} else {
			if err := m.check(o.hs, o.ents, o.snap); err != nil {
				panic(fmt.Sprintf("generator produced invalid op: %v", err))
			}
			m.apply(o.hs, o.ents, o.snap)
		}
		out = append(out, o)
	}
	return out
}

type store interface {
	Save(*raft.HardState, []raft.Entry, *raft.SnapshotMeta) error
	Compact(index, term uint64) error
	InitialState() raft.InitialState
}

func do(s store, o op) error {
	if o.compact != nil {
		return s.Compact(o.compact.Index, o.compact.Term)
	}
	return s.Save(o.hs, o.ents, o.snap)
}

// prefixStates returns the expected InitialState after each prefix of ops.
func prefixStates(ops []op) []raft.InitialState {
	m := NewMem()
	out := []raft.InitialState{norm(m.InitialState())}
	for _, o := range ops {
		if err := do(m, o); err != nil {
			panic(err)
		}
		out = append(out, norm(m.InitialState()))
	}
	return out
}

func norm(st raft.InitialState) raft.InitialState {
	if len(st.Entries) == 0 {
		st.Entries = nil
	}
	for i := range st.Entries {
		if len(st.Entries[i].Data) == 0 {
			st.Entries[i].Data = nil
		}
	}
	return st
}

func mustOpen(t *testing.T, fs vfs.FS, seg int64) *FileStore {
	t.Helper()
	s, err := Open(Options{FS: fs, Dir: dir, SegmentBytes: seg})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestFileStoreDifferentialWithReopen(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		ops := genWorkload(seed, 400)
		want := prefixStates(ops)
		fs := vfs.NewMem()
		s := mustOpen(t, fs, 2048) // small segments: frequent checkpoints
		r := rand.New(rand.NewSource(seed))
		var ckpts uint64
		for i, o := range ops {
			if err := do(s, o); err != nil {
				t.Fatalf("seed %d op %d: %v", seed, i, err)
			}
			if r.Intn(25) == 0 {
				ckpts += s.Stats().Checkpoints
				s.Close()
				if r.Intn(2) == 0 {
					fs.Crash(vfs.CrashOptions{})
				}
				s = mustOpen(t, fs, 2048)
			}
			if got := norm(s.InitialState()); !reflect.DeepEqual(got, want[i+1]) {
				t.Fatalf("seed %d op %d: state mismatch\n got %+v\nwant %+v", seed, i, got.HardState, want[i+1].HardState)
			}
		}
		st := s.Stats()
		ckpts += st.Checkpoints
		if ckpts < 10 || st.Segments > 2 {
			t.Fatalf("seed %d: checkpoints=%d segments=%d (rotation not exercised or space not reclaimed)", seed, ckpts, st.Segments)
		}
		s.Close()
	}
}

// TestFileStoreCrashAtEveryOperation kills the process at every mutating
// filesystem operation of a workload (including checkpoints and segment
// deletion), simulates power loss with torn tails, and checks recovery:
// every acknowledged operation survives, and the state equals the state
// after either the acknowledged prefix or that prefix plus the in-flight
// operation (whose outcome was unknown to the caller).
func TestFileStoreCrashAtEveryOperation(t *testing.T) {
	ops := genWorkload(42, 120)
	want := prefixStates(ops)
	probe := vfs.NewMem()
	s := mustOpen(t, probe, 1024)
	base := probe.Ops()
	for _, o := range ops {
		if err := do(s, o); err != nil {
			t.Fatal(err)
		}
	}
	total := probe.Ops() - base
	s.Close()
	checked := 0
	for failAt := 1; failAt <= total+1; failAt++ {
		fs := vfs.NewMem()
		s := mustOpen(t, fs, 1024)
		fs.KillAfter(failAt)
		acked := 0
		for _, o := range ops {
			if err := do(s, o); err != nil {
				break
			}
			acked++
		}
		fs.Crash(vfs.CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(int64(failAt)))})
		fs.Revive()
		s2, err := Open(Options{FS: fs, Dir: dir, SegmentBytes: 1024})
		if err != nil {
			t.Fatalf("failAt %d: recovery failed: %v", failAt, err)
		}
		got := norm(s2.InitialState())
		ok := reflect.DeepEqual(got, want[acked])
		if !ok && acked < len(ops) {
			ok = reflect.DeepEqual(got, want[acked+1])
		}
		if !ok {
			t.Fatalf("failAt %d: acked %d ops, recovered state matches neither prefix (hs %+v, last %d)",
				failAt, acked, got.HardState, got.Snapshot.Index+uint64(len(got.Entries)))
		}
		// The recovered store keeps working.
		if acked < len(ops) && reflect.DeepEqual(got, want[acked]) {
			if err := do(s2, ops[acked]); err != nil {
				t.Fatalf("failAt %d: store unusable after recovery: %v", failAt, err)
			}
		}
		s2.Close()
		checked++
	}
	t.Logf("crash points checked: %d (all mutating filesystem operations of %d store operations)", checked, len(ops))
}

// TestFileStoreCrashDuringRecovery: a crash while recovering (writing the
// fresh checkpoint, deleting old segments) never loses state.
func TestFileStoreCrashDuringRecovery(t *testing.T) {
	ops := genWorkload(7, 80)
	want := prefixStates(ops)
	fs := vfs.NewMem()
	s := mustOpen(t, fs, 1<<20)
	for _, o := range ops {
		if err := do(s, o); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	for failAt := 1; failAt < 40; failAt++ {
		fs.KillAfter(failAt)
		if s, err := Open(Options{FS: fs, Dir: dir}); err == nil {
			s.Close()
		}
		fs.Crash(vfs.CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(int64(failAt)))})
		fs.Revive()
		s := mustOpen(t, fs, 1<<20)
		if got := norm(s.InitialState()); !reflect.DeepEqual(got, want[len(ops)]) {
			t.Fatalf("failAt %d: state changed by interrupted recovery", failAt)
		}
		s.Close()
	}
}

// TestFileStoreByteFlips flips every byte of the durable files. Recovery
// must either fail closed or produce a state equal to some prefix of the
// acknowledged history (a flip in the last frame's length field can be
// indistinguishable from a torn tail); it must never invent state.
func TestFileStoreByteFlips(t *testing.T) {
	ops := genWorkload(3, 30)
	want := prefixStates(ops)
	build := func() *vfs.Mem {
		fs := vfs.NewMem()
		s := mustOpen(t, fs, 1<<20)
		for _, o := range ops {
			if err := do(s, o); err != nil {
				t.Fatal(err)
			}
		}
		s.Close()
		return fs
	}
	fs := build()
	names, _ := fs.List(dir)
	failed, prefix := 0, 0
	for _, n := range names {
		if _, ok := wal.ParseSegmentName(n); !ok {
			continue
		}
		size, _ := fs.Stat(vfs.Join(dir, n))
		for off := 0; off < int(size); off++ {
			fs := build()
			if err := fs.Corrupt(vfs.Join(dir, n), off); err != nil {
				t.Fatal(err)
			}
			s, err := Open(Options{FS: fs, Dir: dir})
			if err != nil {
				failed++
				continue
			}
			got := norm(s.InitialState())
			s.Close()
			match := false
			for _, w := range want {
				if reflect.DeepEqual(got, w) {
					match = true
					break
				}
			}
			if !match {
				t.Fatalf("flip at %s+%d produced a state that never existed", n, off)
			}
			prefix++
		}
	}
	t.Logf("byte flips: %d failed closed, %d recovered a valid earlier state", failed, prefix)
	if failed == 0 {
		t.Fatal("no flip was detected")
	}
}

func TestFileStoreStructuralCorruption(t *testing.T) {
	ops := genWorkload(5, 200)
	mk := func() *vfs.Mem {
		fs := vfs.NewMem()
		s := mustOpen(t, fs, 1024)
		for _, o := range ops[:100] {
			do(s, o)
		}
		s.Close()
		return fs
	}
	// Missing middle segment.
	fs := mk()
	s := mustOpen(t, fs, 1<<30)
	s.Close()
	for _, n := range []uint64{100, 101, 102} {
		w, err := wal.Create(fs, dir, n, wal.KindRaft)
		if err != nil {
			t.Fatal(err)
		}
		w.Close()
	}
	fs.Remove(vfs.Join(dir, wal.SegmentName(101)))
	if _, err := Open(Options{FS: fs, Dir: dir}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("segment gap: err=%v", err)
	}
	// Oldest segment without a checkpoint.
	fs = vfs.NewMem()
	fs.MkdirAll(dir)
	w, _ := wal.Create(fs, dir, 7, wal.KindRaft)
	w.Append(frameUpdate, encodeUpdate(nil, &raft.HardState{Term: 1}, nil, nil))
	w.Sync()
	w.Close()
	if _, err := Open(Options{FS: fs, Dir: dir}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("no checkpoint: err=%v", err)
	}
	// A replayed update that regresses the term is corrupt, not ignored.
	fs = vfs.NewMem()
	s = mustOpen(t, fs, 1<<30)
	s.Save(&raft.HardState{Term: 5}, nil, nil)
	s.Close()
	nums, _ := (&FileStore{fs: fs, dir: dir}).segments()
	w, _ = wal.OpenAppend(fs, dir, nums[len(nums)-1], wal.KindRaft, mustSize(t, fs, nums[len(nums)-1]))
	w.Append(frameUpdate, encodeUpdate(nil, &raft.HardState{Term: 3}, nil, nil))
	w.Sync()
	w.Close()
	if _, err := Open(Options{FS: fs, Dir: dir}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("term regression on disk: err=%v", err)
	}
}

func mustSize(t *testing.T, fs vfs.FS, num uint64) int64 {
	n, err := fs.Stat(vfs.Join(dir, wal.SegmentName(num)))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestFileStoreRejectsInvalidUpdates(t *testing.T) {
	s := mustOpen(t, vfs.NewMem(), 1<<20)
	defer s.Close()
	if err := s.Save(&raft.HardState{Term: 3, Vote: 1}, []raft.Entry{{Index: 1, Term: 3}}, nil); err != nil {
		t.Fatal(err)
	}
	bad := []struct {
		name string
		hs   *raft.HardState
		ents []raft.Entry
	}{
		{"term regression", &raft.HardState{Term: 2}, nil},
		{"vote change in term", &raft.HardState{Term: 3, Vote: 2}, nil},
		{"gap", nil, []raft.Entry{{Index: 3, Term: 3}}},
		{"overwrite sentinel", nil, []raft.Entry{{Index: 0, Term: 3}}},
		{"non contiguous batch", nil, []raft.Entry{{Index: 2, Term: 3}, {Index: 4, Term: 3}}},
	}
	for _, b := range bad {
		if err := s.Save(b.hs, b.ents, nil); err == nil {
			t.Errorf("%s accepted", b.name)
		}
	}
	if err := s.Compact(1, 9); err == nil {
		t.Error("compaction with wrong term accepted")
	}
	// Rejected updates are not sticky failures.
	if err := s.Save(nil, []raft.Entry{{Index: 2, Term: 3}}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreSyncFailureIsSticky(t *testing.T) {
	fs := vfs.NewMem()
	s := mustOpen(t, fs, 1<<20)
	fs.SetHook(func(op, name string) error {
		if op == vfs.OpSync {
			return vfs.ErrInjected
		}
		return nil
	})
	if err := s.Save(&raft.HardState{Term: 1}, nil, nil); err == nil {
		t.Fatal("sync failure not reported")
	}
	fs.SetHook(nil)
	if err := s.Save(&raft.HardState{Term: 2}, nil, nil); !errors.Is(err, wal.ErrFatal) {
		t.Fatalf("store accepted writes after a failed fsync: %v", err)
	}
	s.Close()
	// Reopening recovers; the failed update may or may not be present.
	s = mustOpen(t, fs, 1<<20)
	if hs := s.HardState(); hs.Term > 1 {
		t.Fatalf("hard state %+v after failed save", hs)
	}
	s.Close()
}

func TestFileStoreLockAndOSRoundTrip(t *testing.T) {
	d := t.TempDir()
	s, err := Open(Options{Dir: d})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Options{Dir: d}); !errors.Is(err, vfs.ErrLocked) {
		t.Fatalf("second open: %v", err)
	}
	ents := []raft.Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1, Type: raft.EntryNoop}}
	if err := s.Save(&raft.HardState{Term: 1, Vote: 1, Commit: 2}, ents, nil); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(Options{Dir: d})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	st := norm(s.InitialState())
	if st.HardState != (raft.HardState{Term: 1, Vote: 1, Commit: 2}) || len(st.Entries) != 2 || string(st.Entries[0].Data) != "a" {
		t.Fatalf("round trip %+v", st)
	}
}

func FuzzDecodeUpdate(f *testing.F) {
	f.Add(encodeUpdate(nil, &raft.HardState{Term: 1}, []raft.Entry{{Index: 1, Term: 1, Data: []byte("x")}}, &raft.SnapshotMeta{Index: 0}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, p []byte) {
		hs, ents, snap, err := decodeUpdate(p)
		if err != nil {
			return
		}
		again := encodeUpdate(nil, hs, ents, snap)
		hs2, ents2, snap2, err := decodeUpdate(again)
		if err != nil || !reflect.DeepEqual(hs, hs2) || !reflect.DeepEqual(snap, snap2) || len(ents) != len(ents2) {
			t.Fatalf("re-encode mismatch: %v", err)
		}
	})
}
