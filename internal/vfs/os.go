package vfs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
)

// OS is the real filesystem.
type OS struct{}

var _ FS = OS{}

type osFile struct{ f *os.File }

func (o osFile) Write(p []byte) (int, error)             { return o.f.Write(p) }
func (o osFile) ReadAt(p []byte, off int64) (int, error) { return o.f.ReadAt(p, off) }
func (o osFile) Close() error                            { return o.f.Close() }
func (o osFile) Sync() error                             { return o.f.Sync() }
func (o osFile) Truncate(size int64) error               { return o.f.Truncate(size) }
func (o osFile) Size() (int64, error) {
	st, err := o.f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func mapErr(err error) error {
	if err != nil && errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %v", ErrNotExist, err)
	}
	return err
}

// Create implements FS.
func (OS) Create(name string) (File, error) {
	f, err := os.OpenFile(filepath.FromSlash(name), os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return nil, mapErr(err)
	}
	return osFile{f}, nil
}

// OpenAppend implements FS.
func (OS) OpenAppend(name string) (File, error) {
	f, err := os.OpenFile(filepath.FromSlash(name), os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, mapErr(err)
	}
	return osFile{f}, nil
}

// Open implements FS.
func (OS) Open(name string) (File, error) {
	f, err := os.Open(filepath.FromSlash(name))
	if err != nil {
		return nil, mapErr(err)
	}
	return osFile{f}, nil
}

// Rename implements FS. On Windows os.Rename uses MoveFileEx with
// MOVEFILE_REPLACE_EXISTING; the target must not be open.
func (OS) Rename(oldname, newname string) error {
	return mapErr(os.Rename(filepath.FromSlash(oldname), filepath.FromSlash(newname)))
}

// Remove implements FS.
func (OS) Remove(name string) error { return mapErr(os.Remove(filepath.FromSlash(name))) }

// RemoveAll implements FS.
func (OS) RemoveAll(name string) error { return os.RemoveAll(filepath.FromSlash(name)) }

// MkdirAll implements FS.
func (OS) MkdirAll(dir string) error { return os.MkdirAll(filepath.FromSlash(dir), 0o700) }

// List implements FS.
func (OS) List(dir string) ([]string, error) {
	ents, err := os.ReadDir(filepath.FromSlash(dir))
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]string, 0, len(ents))
	for _, e := range ents {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out, nil
}

// Stat implements FS.
func (OS) Stat(name string) (int64, error) {
	st, err := os.Stat(filepath.FromSlash(name))
	if err != nil {
		return 0, mapErr(err)
	}
	return st.Size(), nil
}

// SyncDir implements FS. Windows does not support fsync on directories, so it
// is a no-op there; NTFS metadata journaling is relied upon instead. This is a
// documented platform limitation, not a validated power-loss guarantee.
func (OS) SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(filepath.FromSlash(dir))
	if err != nil {
		return mapErr(err)
	}
	defer d.Close()
	return d.Sync()
}

// Lock implements FS using an OS-level exclusive lock (see lock_*.go).
func (OS) Lock(name string) (io.Closer, error) { return lockFile(filepath.FromSlash(name)) }
