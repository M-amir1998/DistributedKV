package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

const dir = "/wal"

func newMem(t *testing.T) *vfs.Mem {
	m := vfs.NewMem()
	if err := m.MkdirAll(dir); err != nil {
		t.Fatal(err)
	}
	return m
}

func payload(i int) []byte {
	return []byte(fmt.Sprintf("record-%04d-%s", i, bytes.Repeat([]byte{'x'}, i%17)))
}

func replayAll(t *testing.T, fs vfs.FS, num uint64) ([][]byte, ReplayResult, error) {
	var got [][]byte
	res, err := Replay(fs, dir, num, KindStorage, DefaultMaxPayload, func(typ uint8, p []byte) error {
		if typ != 7 {
			t.Fatalf("type %d", typ)
		}
		got = append(got, p)
		return nil
	})
	return got, res, err
}

func TestSegmentNames(t *testing.T) {
	n, ok := ParseSegmentName(SegmentName(42))
	if !ok || n != 42 {
		t.Fatal("round trip")
	}
	for _, bad := range []string{"42.wal", "00000000000000000042.sst", "MANIFEST", "000000000000004x.wal"} {
		if _, ok := ParseSegmentName(bad); ok {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestAppendReplayReopen(t *testing.T) {
	for _, fs := range []vfs.FS{newMem(t), vfs.OS{}} {
		d := dir
		if _, ok := fs.(vfs.OS); ok {
			d = t.TempDir()
		}
		w, err := Create(fs, d, 1, KindStorage)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 100; i++ {
			if err := w.Append(7, payload(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
		w.Close()
		var got [][]byte
		res, err := Replay(fs, d, 1, KindStorage, DefaultMaxPayload, func(_ uint8, p []byte) error { got = append(got, p); return nil })
		if err != nil || res.Torn != nil || len(got) != 100 {
			t.Fatalf("replay: %d %v %v", len(got), res.Torn, err)
		}
		for i := range got {
			if !bytes.Equal(got[i], payload(i)) {
				t.Fatalf("record %d", i)
			}
		}
		// Reopen and continue appending.
		w, err = OpenAppend(fs, d, 1, KindStorage, res.ValidEnd)
		if err != nil {
			t.Fatal(err)
		}
		w.Append(7, payload(100))
		w.Sync()
		w.Close()
		got = nil
		Replay(fs, d, 1, KindStorage, DefaultMaxPayload, func(_ uint8, p []byte) error { got = append(got, p); return nil })
		if len(got) != 101 {
			t.Fatalf("after reopen %d", len(got))
		}
	}
}

func TestTornTailAtEveryByteIsRecoverable(t *testing.T) {
	m := newMem(t)
	w, _ := Create(m, dir, 1, KindStorage)
	for i := 0; i < 5; i++ {
		w.Append(7, payload(i))
	}
	w.Sync()
	w.Close()
	full, _ := vfs.ReadFile(m, vfs.Join(dir, SegmentName(1)))
	lastStart := len(full) - (codec.FrameHeaderSize + len(payload(4)))
	for cut := lastStart + 1; cut < len(full); cut++ {
		fs := newMem(t)
		f, _ := fs.Create(vfs.Join(dir, SegmentName(1)))
		f.Write(full[:cut])
		f.Close()
		got, res, err := replayAll(t, fs, 1)
		if err != nil || len(got) != 4 || res.Torn == nil || res.ValidEnd != int64(lastStart) {
			t.Fatalf("cut %d: n=%d torn=%v err=%v end=%d", cut, len(got), res.Torn, err, res.ValidEnd)
		}
		// Reopening truncates the torn bytes; new records follow cleanly.
		w, err := OpenAppend(fs, dir, 1, KindStorage, res.ValidEnd)
		if err != nil {
			t.Fatal(err)
		}
		w.Append(7, payload(99))
		w.Sync()
		w.Close()
		got, res, err = replayAll(t, fs, 1)
		if err != nil || res.Torn != nil || len(got) != 5 || !bytes.Equal(got[4], payload(99)) {
			t.Fatalf("cut %d after reopen: n=%d torn=%v err=%v", cut, len(got), res.Torn, err)
		}
	}
	// Torn header (crash during segment creation) => empty segment.
	for cut := 0; cut < HeaderSize; cut++ {
		fs := newMem(t)
		f, _ := fs.Create(vfs.Join(dir, SegmentName(1)))
		f.Write(full[:cut])
		f.Close()
		got, res, err := replayAll(t, fs, 1)
		if err != nil || len(got) != 0 || !errors.Is(res.Torn, ErrTornHeader) {
			t.Fatalf("header cut %d: %v %v", cut, res.Torn, err)
		}
		w, err := OpenAppend(fs, dir, 1, KindStorage, res.ValidEnd)
		if err != nil {
			t.Fatal(err)
		}
		w.Append(7, payload(1))
		w.Sync()
		w.Close()
		if got, _, err := replayAll(t, fs, 1); err != nil || len(got) != 1 {
			t.Fatalf("header cut %d rewrite: %d %v", cut, len(got), err)
		}
	}
}

func TestInteriorCorruptionFailsClosed(t *testing.T) {
	m := newMem(t)
	w, _ := Create(m, dir, 1, KindStorage)
	for i := 0; i < 10; i++ {
		w.Append(7, payload(i))
	}
	w.Sync()
	w.Close()
	m.Corrupt(vfs.Join(dir, SegmentName(1)), HeaderSize+codec.FrameHeaderSize+2)
	got, _, err := replayAll(t, m, 1)
	if !errors.Is(err, codec.ErrCorruptFrame) || len(got) != 0 {
		t.Fatalf("expected corruption at first frame, got %d %v", len(got), err)
	}
	rep := Inspect(m, dir, 1, KindStorage)
	if rep.Corruption == "" || rep.Frames != 0 {
		t.Fatalf("inspect: %+v", rep)
	}
	// Header corruption.
	m2 := newMem(t)
	w, _ = Create(m2, dir, 3, KindStorage)
	w.Close()
	m2.Corrupt(vfs.Join(dir, SegmentName(3)), 1)
	if _, _, err := replayAll(t, m2, 3); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("bad magic: %v", err)
	}
	// Wrong kind.
	m3 := newMem(t)
	w, _ = Create(m3, dir, 4, KindRaft)
	w.Close()
	if _, _, err := replayAll(t, m3, 4); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("wrong kind: %v", err)
	}
}

func TestWriteAndSyncFailuresAreFatalAndSticky(t *testing.T) {
	m := newMem(t)
	w, _ := Create(m, dir, 1, KindStorage)
	w.Append(7, payload(0))
	m.SetHook(func(op, _ string) error {
		if op == vfs.OpSync {
			return vfs.ErrInjected
		}
		return nil
	})
	if err := w.Sync(); !errors.Is(err, ErrFatal) {
		t.Fatalf("sync failure: %v", err)
	}
	m.SetHook(nil)
	if err := w.Append(7, payload(1)); !errors.Is(err, ErrFatal) {
		t.Fatalf("writer must stay failed after a sync error: %v", err)
	}
	if err := w.Sync(); !errors.Is(err, ErrFatal) {
		t.Fatalf("sync must not be retried: %v", err)
	}
	m2 := newMem(t)
	w2, _ := Create(m2, dir, 1, KindStorage)
	m2.SetHook(func(op, _ string) error {
		if op == vfs.OpWrite {
			return errors.New("disk full")
		}
		return nil
	})
	if err := w2.Append(7, payload(0)); !errors.Is(err, ErrFatal) {
		t.Fatalf("write failure: %v", err)
	}
}

func TestCrashKeepsSyncedRecordsAndNeverPartial(t *testing.T) {
	for seed := int64(0); seed < 50; seed++ {
		rng := rand.New(rand.NewSource(seed))
		m := newMem(t)
		w, _ := Create(m, dir, 1, KindStorage)
		synced := 0
		n := 1 + rng.Intn(30)
		for i := 0; i < n; i++ {
			w.Append(7, payload(i))
			if rng.Intn(3) == 0 {
				w.Sync()
				synced = i + 1
			}
		}
		m.Crash(vfs.CrashOptions{TornTail: true, Rand: rng})
		got, _, err := replayAll(t, m, 1)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if len(got) < synced || len(got) > n {
			t.Fatalf("seed %d: recovered %d, synced %d, written %d", seed, len(got), synced, n)
		}
		for i := range got {
			if !bytes.Equal(got[i], payload(i)) {
				t.Fatalf("seed %d: record %d differs (partial frame visible?)", seed, i)
			}
		}
	}
}

func TestOversizedPayloadRejected(t *testing.T) {
	m := newMem(t)
	w, _ := Create(m, dir, 1, KindStorage)
	w.maxP = 10
	if err := w.Append(7, make([]byte, 11)); err == nil || errors.Is(err, ErrFatal) {
		t.Fatalf("oversized payload must be a non-fatal argument error: %v", err)
	}
	if err := w.Append(7, make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
}
