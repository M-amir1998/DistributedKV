package vfs

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"
)

func fsImpls(t *testing.T) map[string]struct {
	fs  FS
	dir string
} {
	return map[string]struct {
		fs  FS
		dir string
	}{
		"os":  {OS{}, t.TempDir()},
		"mem": {NewMem(), "/data"},
	}
}

func TestFSBasicContract(t *testing.T) {
	for name, impl := range fsImpls(t) {
		t.Run(name, func(t *testing.T) {
			fs, dir := impl.fs, impl.dir
			if err := fs.MkdirAll(dir); err != nil {
				t.Fatal(err)
			}
			p := Join(dir, "a.txt")
			f, err := fs.Create(p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write([]byte("hello ")); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write([]byte("world")); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			if sz, _ := f.Size(); sz != 11 {
				t.Fatalf("size %d", sz)
			}
			if err := f.Truncate(5); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := ReadFile(fs, p)
			if err != nil || string(got) != "hello" {
				t.Fatalf("read %q %v", got, err)
			}
			if err := fs.Rename(p, Join(dir, "b.txt")); err != nil {
				t.Fatal(err)
			}
			names, err := fs.List(dir)
			if err != nil || len(names) != 1 || names[0] != "b.txt" {
				t.Fatalf("list %v %v", names, err)
			}
			if _, err := fs.Stat(p); !errors.Is(err, ErrNotExist) {
				t.Fatalf("stat missing: %v", err)
			}
			if _, err := fs.Open(p); !errors.Is(err, ErrNotExist) {
				t.Fatalf("open missing: %v", err)
			}
			if err := WriteFileAtomic(fs, dir, "c", []byte("x")); err != nil {
				t.Fatal(err)
			}
			if got, _ := ReadFile(fs, Join(dir, "c")); string(got) != "x" {
				t.Fatalf("atomic write got %q", got)
			}
			// OpenAppend appends after existing content.
			af, err := fs.OpenAppend(Join(dir, "c"))
			if err != nil {
				t.Fatal(err)
			}
			af.Write([]byte("yz"))
			af.Close()
			if got, _ := ReadFile(fs, Join(dir, "c")); string(got) != "xyz" {
				t.Fatalf("append got %q", got)
			}
			if err := fs.Remove(Join(dir, "c")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLockExclusive(t *testing.T) {
	for name, impl := range fsImpls(t) {
		t.Run(name, func(t *testing.T) {
			fs := impl.fs
			fs.MkdirAll(impl.dir)
			p := Join(impl.dir, "LOCK")
			l1, err := fs.Lock(p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.Lock(p); !errors.Is(err, ErrLocked) {
				t.Fatalf("second lock should fail with ErrLocked, got %v", err)
			}
			l1.Close()
			l2, err := fs.Lock(p)
			if err != nil {
				t.Fatalf("relock after release: %v", err)
			}
			l2.Close()
		})
	}
}

func TestMemCrashDropsUnsyncedData(t *testing.T) {
	m := NewMem()
	m.MkdirAll("/d")
	f, _ := m.Create("/d/f")
	f.Write([]byte("durable"))
	f.Sync()
	m.SyncDir("/d")
	f.Write([]byte("-volatile"))
	m.Crash(CrashOptions{})
	if _, err := f.Write([]byte("x")); !errors.Is(err, ErrCrashed) {
		t.Fatalf("stale handle must fail after crash: %v", err)
	}
	got, _ := ReadFile(m, "/d/f")
	if string(got) != "durable" {
		t.Fatalf("got %q", got)
	}
}

func TestMemCrashDropsUnsyncedDirectoryEntries(t *testing.T) {
	m := NewMem()
	m.MkdirAll("/d")
	f, _ := m.Create("/d/new")
	f.Write([]byte("x"))
	f.Sync() // file content synced, but directory entry is not
	f.Close()
	m.Crash(CrashOptions{})
	if _, err := m.Stat("/d/new"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("file without SyncDir must vanish: %v", err)
	}

	// Rename without SyncDir reverts to the old name.
	WriteFileAtomic(m, "/d", "a", []byte("1"))
	m.Rename("/d/a", "/d/b")
	m.Crash(CrashOptions{})
	if _, err := m.Stat("/d/a"); err != nil {
		t.Fatalf("old name must survive: %v", err)
	}
	if _, err := m.Stat("/d/b"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("new name must vanish: %v", err)
	}
}

func TestMemAtomicReplaceSurvivesCrashAtEveryOp(t *testing.T) {
	// Crash at every mutating operation of WriteFileAtomic: after recovery the
	// file must contain either the old or the new content, never a mix.
	for failAt := 1; failAt <= 8; failAt++ {
		m := NewMem()
		m.MkdirAll("/d")
		if err := WriteFileAtomic(m, "/d", "f", []byte("old-content")); err != nil {
			t.Fatal(err)
		}
		start := m.Ops()
		m.SetHook(func(op, name string) error {
			if m.ops-start >= failAt {
				return ErrInjected
			}
			return nil
		})
		_ = WriteFileAtomic(m, "/d", "f", []byte("new-content!!"))
		m.SetHook(nil)
		m.Crash(CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(int64(failAt)))})
		got, err := ReadFile(m, "/d/f")
		if err != nil {
			t.Fatalf("failAt=%d: %v", failAt, err)
		}
		if !bytes.Equal(got, []byte("old-content")) && !bytes.Equal(got, []byte("new-content!!")) {
			t.Fatalf("failAt=%d: mixed content %q", failAt, got)
		}
	}
}

func TestMemTornTailKeepsPrefix(t *testing.T) {
	m := NewMem()
	m.MkdirAll("/d")
	f, _ := m.Create("/d/log")
	f.Write([]byte("AAAA"))
	f.Sync()
	m.SyncDir("/d")
	f.Write([]byte("BBBBBBBB"))
	m.Crash(CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(3))})
	got, _ := ReadFile(m, "/d/log")
	if !bytes.HasPrefix(got, []byte("AAAA")) || len(got) > 12 {
		t.Fatalf("torn tail invariant violated: %q", got)
	}
	for _, c := range got[4:] {
		if c != 'B' {
			t.Fatalf("torn tail must be a prefix of the unsynced write: %q", got)
		}
	}
}
