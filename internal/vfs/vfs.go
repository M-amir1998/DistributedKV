// Package vfs is the filesystem seam used by every persistence component.
//
// Two implementations exist: OS (real files) and Mem (an in-memory crash
// model used by tests and the deterministic simulator). Mem distinguishes
// volatile from durable state the same way a POSIX filesystem does:
//
//   - file contents become durable only after File.Sync;
//   - directory entries (create, rename, remove) become durable only after
//     FS.SyncDir on the parent directory.
//
// Mem.Crash discards everything that was not made durable. This lets tests
// crash a component at every persistence boundary without real power loss.
// Process-kill tests on real files are a weaker model and are reported as such.
package vfs

import (
	"errors"
	"io"
)

// File is an open file handle. Writes always append at the current end of
// file for handles opened with Create or OpenAppend.
type File interface {
	io.Writer
	io.ReaderAt
	io.Closer
	// Sync makes all previously written bytes durable.
	Sync() error
	// Size reports the current (volatile) file size.
	Size() (int64, error)
	// Truncate shrinks the file; durable after the next Sync.
	Truncate(size int64) error
}

// FS abstracts the directory operations the storage engine relies on.
type FS interface {
	// Create creates or truncates a file opened for reading and appending.
	Create(name string) (File, error)
	// OpenAppend opens an existing file for reading and appending.
	OpenAppend(name string) (File, error)
	// Open opens an existing file read-only.
	Open(name string) (File, error)
	// Rename atomically replaces newname with oldname (durable after SyncDir).
	Rename(oldname, newname string) error
	// Remove deletes a file or empty directory (durable after SyncDir).
	Remove(name string) error
	// RemoveAll removes a directory tree.
	RemoveAll(name string) error
	// MkdirAll creates a directory and its parents.
	MkdirAll(dir string) error
	// List returns the sorted base names inside dir.
	List(dir string) ([]string, error)
	// Stat returns the size of a file, or an error wrapping ErrNotExist.
	Stat(name string) (int64, error)
	// SyncDir makes directory entry changes in dir durable.
	SyncDir(dir string) error
	// Lock acquires an exclusive advisory lock file. The returned closer
	// releases it. A second Lock on the same path fails with ErrLocked.
	Lock(name string) (io.Closer, error)
}

var (
	// ErrNotExist reports a missing file.
	ErrNotExist = errors.New("vfs: file does not exist")
	// ErrLocked reports a lock held by another owner.
	ErrLocked = errors.New("vfs: lock held by another process")
	// ErrInjected is the default error returned by failpoints.
	ErrInjected = errors.New("vfs: injected failure")
	// ErrCrashed reports use of a handle that predates a simulated crash.
	ErrCrashed = errors.New("vfs: handle invalidated by simulated crash")
)

// ReadFile reads an entire file through fs.
func ReadFile(fs FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if _, err := f.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf, nil
}

// WriteFileAtomic writes data to name via a synced temporary file, an atomic
// rename and a directory sync. After a crash either the old or the new
// contents are visible, never a mixture (under the FS durability contract).
func WriteFileAtomic(fs FS, dir, name string, data []byte) error {
	tmp := Join(dir, name+".tmp")
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, Join(dir, name)); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}
