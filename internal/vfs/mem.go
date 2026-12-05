package vfs

import (
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
)

// Op names reported to failpoint hooks.
const (
	OpCreate   = "create"
	OpOpen     = "open"
	OpWrite    = "write"
	OpSync     = "sync"
	OpTruncate = "truncate"
	OpRename   = "rename"
	OpRemove   = "remove"
	OpSyncDir  = "syncdir"
	OpMkdir    = "mkdir"
)

// Hook is consulted before every mutating operation. Returning a non-nil
// error makes the operation fail without side effects.
type Hook func(op, name string) error

type memNode struct {
	data   []byte // volatile contents
	synced []byte // contents guaranteed after a crash
}

// Mem is an in-memory FS with an explicit crash model (see package doc).
// It is safe for concurrent use.
type Mem struct {
	mu      sync.Mutex
	files   map[string]*memNode // volatile namespace
	durable map[string]*memNode // namespace after the last SyncDir per dir
	dirs    map[string]bool
	locks   map[string]bool
	hook    Hook
	gen     uint64 // incremented by Crash; stale handles fail
	ops     int    // count of mutating operations (for failpoint ordinals)
	killAt  int    // absolute op ordinal at which the "process" dies (0 = never)
}

var _ FS = (*Mem)(nil)

// NewMem returns an empty in-memory filesystem.
func NewMem() *Mem {
	return &Mem{
		files:   map[string]*memNode{},
		durable: map[string]*memNode{},
		dirs:    map[string]bool{"/": true, ".": true},
		locks:   map[string]bool{},
	}
}

// SetHook installs (or clears, with nil) the failpoint hook.
func (m *Mem) SetHook(h Hook) {
	m.mu.Lock()
	m.hook = h
	m.mu.Unlock()
}

// Ops returns the number of mutating operations attempted so far.
func (m *Mem) Ops() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ops
}

// KillAfter makes the n-th mutating operation from now, and every later
// one, fail with ErrInjected: a deterministic model of process death at an
// exact persistence boundary. Follow with Crash and Revive.
func (m *Mem) KillAfter(n int) {
	m.mu.Lock()
	m.killAt = m.ops + n
	m.mu.Unlock()
}

// Revive clears KillAfter.
func (m *Mem) Revive() {
	m.mu.Lock()
	m.killAt = 0
	m.mu.Unlock()
}

func (m *Mem) check(op, name string) error {
	m.ops++
	if m.killAt > 0 && m.ops >= m.killAt {
		return fmt.Errorf("%s %s: %w (process killed)", op, name, ErrInjected)
	}
	if m.hook != nil {
		if err := m.hook(op, name); err != nil {
			return fmt.Errorf("%s %s: %w", op, name, err)
		}
	}
	return nil
}

// CrashOptions tunes Crash.
type CrashOptions struct {
	// TornTail keeps a random prefix of unsynced appended bytes, modelling a
	// partially persisted write. Requires Rand.
	TornTail bool
	Rand     *rand.Rand
}

// Crash simulates abrupt power loss: unsynced file contents and directory
// entries not covered by SyncDir are lost, locks are released and all
// existing handles become invalid.
func (m *Mem) Crash(opts CrashOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gen++
	m.locks = map[string]bool{}
	files := make(map[string]*memNode, len(m.durable))
	seen := map[*memNode]*memNode{}
	for name, n := range m.durable {
		if nn, ok := seen[n]; ok { // same node under two names cannot happen, but be safe
			files[name] = nn
			continue
		}
		keep := append([]byte(nil), n.synced...)
		if opts.TornTail && opts.Rand != nil && len(n.data) > len(n.synced) &&
			strings.HasPrefix(string(n.data), string(n.synced)) {
			extra := opts.Rand.Intn(len(n.data) - len(n.synced) + 1)
			keep = append(keep, n.data[len(n.synced):len(n.synced)+extra]...)
		}
		nn := &memNode{data: keep, synced: append([]byte(nil), keep...)}
		seen[n] = nn
		files[name] = nn
	}
	m.files = files
	m.durable = make(map[string]*memNode, len(files))
	for k, v := range files {
		m.durable[k] = v
	}
}

// DurableNames lists durable file names (for tests and diagnostics).
func (m *Mem) DurableNames() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.durable))
	for k := range m.durable {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Corrupt flips one byte of a file's durable and volatile contents (tests).
func (m *Mem) Corrupt(name string, off int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[clean(name)]
	if !ok {
		return ErrNotExist
	}
	if off < len(n.data) {
		n.data[off] ^= 0xFF
	}
	if off < len(n.synced) {
		n.synced[off] ^= 0xFF
	}
	return nil
}

type memHandle struct {
	m        *Mem
	n        *memNode
	name     string
	gen      uint64
	writable bool
	closed   bool
}

func (h *memHandle) valid() error {
	if h.closed {
		return fmt.Errorf("vfs: %s: use of closed file", h.name)
	}
	if h.gen != h.m.gen {
		return ErrCrashed
	}
	return nil
}

func (h *memHandle) Write(p []byte) (int, error) {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if err := h.valid(); err != nil {
		return 0, err
	}
	if !h.writable {
		return 0, fmt.Errorf("vfs: %s opened read-only", h.name)
	}
	if err := h.m.check(OpWrite, h.name); err != nil {
		return 0, err
	}
	h.n.data = append(h.n.data, p...)
	return len(p), nil
}

func (h *memHandle) ReadAt(p []byte, off int64) (int, error) {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if err := h.valid(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("vfs: negative offset")
	}
	if off >= int64(len(h.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *memHandle) Sync() error {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if err := h.valid(); err != nil {
		return err
	}
	if err := h.m.check(OpSync, h.name); err != nil {
		return err
	}
	h.n.synced = append(h.n.synced[:0], h.n.data...)
	return nil
}

func (h *memHandle) Size() (int64, error) {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if err := h.valid(); err != nil {
		return 0, err
	}
	return int64(len(h.n.data)), nil
}

func (h *memHandle) Truncate(size int64) error {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if err := h.valid(); err != nil {
		return err
	}
	if err := h.m.check(OpTruncate, h.name); err != nil {
		return err
	}
	if size < 0 || size > int64(len(h.n.data)) {
		return fmt.Errorf("vfs: truncate %s to %d out of range", h.name, size)
	}
	h.n.data = h.n.data[:size:size]
	return nil
}

func (h *memHandle) Close() error {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	if h.closed {
		return fmt.Errorf("vfs: %s: double close", h.name)
	}
	h.closed = true
	return nil
}

func (m *Mem) parentExists(name string) bool {
	return m.dirs[Dir(name)]
}

// Create implements FS.
func (m *Mem) Create(name string) (File, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpCreate, name); err != nil {
		return nil, err
	}
	if !m.parentExists(name) {
		return nil, fmt.Errorf("%w: parent of %s", ErrNotExist, name)
	}
	n := &memNode{}
	if old, ok := m.files[name]; ok {
		// Truncating an existing file keeps its identity (and durable name);
		// the truncation itself is volatile until Sync.
		old.data = nil
		n = old
	}
	m.files[name] = n
	return &memHandle{m: m, n: n, name: name, gen: m.gen, writable: true}, nil
}

func (m *Mem) open(name string, writable bool) (File, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotExist, name)
	}
	return &memHandle{m: m, n: n, name: name, gen: m.gen, writable: writable}, nil
}

// OpenAppend implements FS.
func (m *Mem) OpenAppend(name string) (File, error) { return m.open(name, true) }

// Open implements FS.
func (m *Mem) Open(name string) (File, error) { return m.open(name, false) }

// Rename implements FS.
func (m *Mem) Rename(oldname, newname string) error {
	oldname, newname = clean(oldname), clean(newname)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpRename, oldname+"->"+newname); err != nil {
		return err
	}
	n, ok := m.files[oldname]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotExist, oldname)
	}
	m.files[newname] = n
	delete(m.files, oldname)
	return nil
}

// Remove implements FS.
func (m *Mem) Remove(name string) error {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpRemove, name); err != nil {
		return err
	}
	if _, ok := m.files[name]; ok {
		delete(m.files, name)
		return nil
	}
	if m.dirs[name] {
		for f := range m.files {
			if Dir(f) == name {
				return fmt.Errorf("vfs: directory %s not empty", name)
			}
		}
		delete(m.dirs, name)
		return nil
	}
	return fmt.Errorf("%w: %s", ErrNotExist, name)
}

// RemoveAll implements FS. Removal of files is durable immediately for
// simplicity (it is only used for disposable directories).
func (m *Mem) RemoveAll(name string) error {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpRemove, name); err != nil {
		return err
	}
	prefix := name + "/"
	for f := range m.files {
		if f == name || strings.HasPrefix(f, prefix) {
			delete(m.files, f)
		}
	}
	for f := range m.durable {
		if f == name || strings.HasPrefix(f, prefix) {
			delete(m.durable, f)
		}
	}
	for d := range m.dirs {
		if d == name || strings.HasPrefix(d, prefix) {
			delete(m.dirs, d)
		}
	}
	return nil
}

// MkdirAll implements FS. Directories are treated as durable once created.
func (m *Mem) MkdirAll(dir string) error {
	dir = clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpMkdir, dir); err != nil {
		return err
	}
	for d := dir; ; d = Dir(d) {
		m.dirs[d] = true
		if parent := Dir(d); parent == d {
			break
		}
	}
	return nil
}

// List implements FS.
func (m *Mem) List(dir string) ([]string, error) {
	dir = clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.dirs[dir] {
		return nil, fmt.Errorf("%w: %s", ErrNotExist, dir)
	}
	set := map[string]bool{}
	for f := range m.files {
		if Dir(f) == dir {
			set[Base(f)] = true
		}
	}
	for d := range m.dirs {
		if d != dir && Dir(d) == dir {
			set[Base(d)] = true
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

// Stat implements FS.
func (m *Mem) Stat(name string) (int64, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.files[name]; ok {
		return int64(len(n.data)), nil
	}
	if m.dirs[name] {
		return 0, nil
	}
	return 0, fmt.Errorf("%w: %s", ErrNotExist, name)
}

// SyncDir implements FS: the volatile namespace of dir becomes durable.
func (m *Mem) SyncDir(dir string) error {
	dir = clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(OpSyncDir, dir); err != nil {
		return err
	}
	for name := range m.durable {
		if Dir(name) == dir {
			if _, ok := m.files[name]; !ok {
				delete(m.durable, name)
			}
		}
	}
	for name, n := range m.files {
		if Dir(name) == dir {
			m.durable[name] = n
		}
	}
	return nil
}

type memLock struct {
	m    *Mem
	name string
	gen  uint64
}

func (l memLock) Close() error {
	l.m.mu.Lock()
	defer l.m.mu.Unlock()
	if l.gen == l.m.gen {
		delete(l.m.locks, l.name)
	}
	return nil
}

// Lock implements FS.
func (m *Mem) Lock(name string) (io.Closer, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locks[name] {
		return nil, fmt.Errorf("%w: %s", ErrLocked, name)
	}
	m.locks[name] = true
	return memLock{m: m, name: name, gen: m.gen}, nil
}
