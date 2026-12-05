package raftstore

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/raft"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
	"github.com/M-amir1998/DistributedKV/internal/wal"
)

// Frame types of the Raft log (wal.KindRaft segments).
const (
	frameUpdate     uint8 = 1 // hard state and/or snapshot boundary and/or entries
	frameCkptBegin  uint8 = 2 // checkpoint: hard state, snapshot boundary, entry count
	frameCkptChunk  uint8 = 3 // checkpoint: a run of entries
	frameCkptEnd    uint8 = 4 // checkpoint complete
	frameCompact    uint8 = 5 // local snapshot boundary
	flagHardState   uint8 = 1
	flagSnapshot    uint8 = 2
	ckptChunkBytes        = 4 << 20
	maxEntryDataLen       = wal.DefaultMaxPayload
)

// ErrCorrupt reports durable Raft state that cannot be trusted. Recovery
// fails closed: the node must not start (and must not vote) on it.
var ErrCorrupt = errors.New("raftstore: corrupt durable state")

// Options configures a FileStore.
type Options struct {
	FS  vfs.FS
	Dir string
	// SegmentBytes triggers a checkpoint into a new segment once the active
	// segment exceeds it (default 64 MiB).
	SegmentBytes int64
}

// FileStore is the durable Raft store: hard state, log entries and the
// snapshot boundary in a checksummed, segmented log. Every Save is one frame
// followed by fsync, so a Save is atomic: after a crash it is either fully
// present or absent (a torn final frame is discarded).
//
// Space is reclaimed by checkpoints: the full current state is written to a
// new segment (Begin, chunks, End), synced, and only then are older
// segments deleted. Replay applies a checkpoint only when its End frame is
// present. Recovery always writes a fresh checkpoint, so an incomplete
// checkpoint left by a crash is discarded with its segment.
type FileStore struct {
	mu     sync.Mutex
	opts   Options
	fs     vfs.FS
	dir    string
	lock   io.Closer
	w      *wal.Writer
	st     state
	failed error
	buf    []byte
	stats  Stats
}

// Stats counts store activity.
type Stats struct {
	Saves       uint64
	Syncs       uint64
	BytesSynced uint64
	Checkpoints uint64
	Segments    int
}

type state struct {
	hs   raft.HardState
	snap raft.SnapshotMeta
	ents []raft.Entry
}

func (s *state) lastIndex() uint64 { return s.snap.Index + uint64(len(s.ents)) }

// check validates an update against the current state without mutating it.
func (s *state) check(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error {
	if hs != nil {
		if hs.Term < s.hs.Term || (hs.Term == s.hs.Term && s.hs.Vote != raft.None && hs.Vote != s.hs.Vote) {
			return fmt.Errorf("hard state regression %+v -> %+v", s.hs, *hs)
		}
	}
	base, last := s.snap.Index, s.lastIndex()
	if snap != nil {
		base, last = snap.Index, snap.Index
	}
	for i, e := range ents {
		if i == 0 {
			if e.Index <= base || e.Index > last+1 {
				return fmt.Errorf("append at %d outside (%d,%d]", e.Index, base, last+1)
			}
		} else if e.Index != ents[i-1].Index+1 || e.Term < ents[i-1].Term {
			return fmt.Errorf("entries not contiguous at %d", e.Index)
		}
	}
	return nil
}

func (s *state) apply(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) {
	if snap != nil {
		s.snap, s.ents = *snap, nil
	}
	if len(ents) > 0 {
		first := ents[0].Index
		s.ents = append(s.ents[:first-s.snap.Index-1], cloneEntries(ents)...)
	}
	if hs != nil {
		s.hs = *hs
	}
}

func (s *state) compact(index, term uint64) error {
	if index <= s.snap.Index {
		return nil
	}
	if index > s.lastIndex() {
		return fmt.Errorf("compact %d beyond log %d", index, s.lastIndex())
	}
	if t := s.ents[index-s.snap.Index-1].Term; t != term {
		return fmt.Errorf("compact %d: term %d, log has %d", index, term, t)
	}
	s.ents = append([]raft.Entry(nil), s.ents[index-s.snap.Index:]...)
	s.snap = raft.SnapshotMeta{Index: index, Term: term}
	return nil
}

func cloneEntries(ents []raft.Entry) []raft.Entry {
	out := make([]raft.Entry, len(ents))
	for i, e := range ents {
		e.Data = append([]byte(nil), e.Data...)
		out[i] = e
	}
	return out
}

// Open recovers (or initializes) the store in opts.Dir.
func Open(opts Options) (*FileStore, error) {
	if opts.FS == nil {
		opts.FS = vfs.OS{}
	}
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = 64 << 20
	}
	if err := opts.FS.MkdirAll(opts.Dir); err != nil {
		return nil, err
	}
	lock, err := opts.FS.Lock(vfs.Join(opts.Dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	s := &FileStore{opts: opts, fs: opts.FS, dir: opts.Dir, lock: lock}
	if err := s.recover(); err != nil {
		lock.Close()
		return nil, err
	}
	return s, nil
}

func (s *FileStore) segments() ([]uint64, error) {
	names, err := s.fs.List(s.dir)
	if err != nil {
		return nil, err
	}
	var nums []uint64
	for _, n := range names {
		if num, ok := wal.ParseSegmentName(n); ok {
			nums = append(nums, num)
		}
	}
	return nums, nil
}

func (s *FileStore) recover() error {
	nums, err := s.segments()
	if err != nil {
		return err
	}
	for i := 1; i < len(nums); i++ {
		if nums[i] != nums[i-1]+1 {
			return fmt.Errorf("%w: missing segment between %d and %d", ErrCorrupt, nums[i-1], nums[i])
		}
	}
	var (
		ckpt     *state // checkpoint being read
		ckptLeft int
		sawCkpt  bool
	)
	for i, num := range nums {
		frames := 0
		res, err := wal.Replay(s.fs, s.dir, num, wal.KindRaft, wal.DefaultMaxPayload, func(typ uint8, p []byte) error {
			first := i == 0 && frames == 0
			frames++
			if first && num != 1 && typ != frameCkptBegin {
				return fmt.Errorf("%w: first segment %d does not start with a checkpoint", ErrCorrupt, num)
			}
			if ckpt != nil && typ != frameCkptChunk && typ != frameCkptEnd {
				return fmt.Errorf("%w: frame type %d inside checkpoint", ErrCorrupt, typ)
			}
			switch typ {
			case frameUpdate:
				hs, ents, snap, err := decodeUpdate(p)
				if err != nil {
					return err
				}
				if err := s.st.check(hs, ents, snap); err != nil {
					return fmt.Errorf("%w: replay: %v", ErrCorrupt, err)
				}
				s.st.apply(hs, ents, snap)
			case frameCompact:
				d := codec.NewDecoder(p)
				idx, term := d.U64(), d.U64()
				if err := d.Finish(); err != nil {
					return fmt.Errorf("%w: %v", ErrCorrupt, err)
				}
				if err := s.st.compact(idx, term); err != nil {
					return fmt.Errorf("%w: replay: %v", ErrCorrupt, err)
				}
			case frameCkptBegin:
				d := codec.NewDecoder(p)
				c := &state{hs: raft.HardState{Term: d.U64(), Vote: raft.NodeID(d.U64()), Commit: d.U64()},
					snap: raft.SnapshotMeta{Index: d.U64(), Term: d.U64()}}
				n := d.U64()
				if err := d.Finish(); err != nil {
					return fmt.Errorf("%w: %v", ErrCorrupt, err)
				}
				ckpt, ckptLeft = c, int(n)
			case frameCkptChunk:
				if ckpt == nil {
					return fmt.Errorf("%w: checkpoint chunk without begin", ErrCorrupt)
				}
				_, ents, _, err := decodeUpdate(p)
				if err != nil {
					return err
				}
				if err := ckpt.check(nil, ents, nil); err != nil || len(ents) > ckptLeft {
					return fmt.Errorf("%w: checkpoint chunk invalid: %v", ErrCorrupt, err)
				}
				ckpt.apply(nil, ents, nil)
				ckptLeft -= len(ents)
			case frameCkptEnd:
				if ckpt == nil || ckptLeft != 0 || len(p) != 0 {
					return fmt.Errorf("%w: invalid checkpoint end", ErrCorrupt)
				}
				s.st, ckpt, sawCkpt = *ckpt, nil, true
			default:
				return fmt.Errorf("%w: unknown frame type %d", ErrCorrupt, typ)
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, codec.ErrCorruptFrame) || errors.Is(err, wal.ErrBadHeader) {
				return fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
			return err
		}
		last := i == len(nums)-1
		if res.Torn != nil && !last {
			return fmt.Errorf("%w: torn frame in non-final segment %d", ErrCorrupt, num)
		}
		if ckpt != nil && !last {
			return fmt.Errorf("%w: checkpoint in segment %d not completed", ErrCorrupt, num)
		}
		// Segments other than the very first one only come into existence as
		// checkpoints, and older segments are deleted only after the new
		// checkpoint is durable; so the oldest surviving segment must hold a
		// complete checkpoint unless it is segment 1.
		if i == 0 && num != 1 && !sawCkpt {
			return fmt.Errorf("%w: oldest segment %d has no complete checkpoint", ErrCorrupt, num)
		}
	}
	// An incomplete checkpoint at the tail (crash while writing it) is
	// discarded: the older segments it would have replaced still hold the
	// full state.
	if len(nums) > 0 && s.st.hs.Commit > s.st.lastIndex() {
		return fmt.Errorf("%w: commit %d beyond last index %d", ErrCorrupt, s.st.hs.Commit, s.st.lastIndex())
	}
	next := uint64(1)
	if len(nums) > 0 {
		next = nums[len(nums)-1] + 1
	}
	// Always start from a fresh checkpoint: it discards torn tails and
	// incomplete checkpoints together with the segments that held them.
	return s.checkpoint(next, nums)
}

// checkpoint writes the full state into segment num, syncs it, then deletes
// the segments in old.
func (s *FileStore) checkpoint(num uint64, old []uint64) error {
	w, err := wal.Create(s.fs, s.dir, num, wal.KindRaft)
	if err != nil {
		return err
	}
	b := codec.AppendU64(nil, s.st.hs.Term)
	b = codec.AppendU64(b, uint64(s.st.hs.Vote))
	b = codec.AppendU64(b, s.st.hs.Commit)
	b = codec.AppendU64(b, s.st.snap.Index)
	b = codec.AppendU64(b, s.st.snap.Term)
	b = codec.AppendU64(b, uint64(len(s.st.ents)))
	if err := w.Append(frameCkptBegin, b); err != nil {
		w.Close()
		return err
	}
	for lo := 0; lo < len(s.st.ents); {
		hi, size := lo, 0
		for hi < len(s.st.ents) && (hi == lo || size+len(s.st.ents[hi].Data) <= ckptChunkBytes) {
			size += len(s.st.ents[hi].Data) + 32
			hi++
		}
		if err := w.Append(frameCkptChunk, encodeUpdate(nil, nil, s.st.ents[lo:hi], nil)); err != nil {
			w.Close()
			return err
		}
		lo = hi
	}
	if err := w.Append(frameCkptEnd, nil); err != nil {
		w.Close()
		return err
	}
	if err := w.Sync(); err != nil {
		w.Close()
		return err
	}
	if s.w != nil {
		s.w.Close()
	}
	s.w = w
	for _, n := range old {
		if err := s.fs.Remove(vfs.Join(s.dir, wal.SegmentName(n))); err != nil && !errors.Is(err, vfs.ErrNotExist) {
			return err
		}
	}
	if len(old) > 0 {
		if err := s.fs.SyncDir(s.dir); err != nil {
			return err
		}
	}
	s.stats.Checkpoints++
	return nil
}

func encodeUpdate(dst []byte, hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) []byte {
	var flags uint8
	if hs != nil {
		flags |= flagHardState
	}
	if snap != nil {
		flags |= flagSnapshot
	}
	dst = append(dst, flags)
	if hs != nil {
		dst = codec.AppendU64(dst, hs.Term)
		dst = codec.AppendU64(dst, uint64(hs.Vote))
		dst = codec.AppendU64(dst, hs.Commit)
	}
	if snap != nil {
		dst = codec.AppendU64(dst, snap.Index)
		dst = codec.AppendU64(dst, snap.Term)
	}
	dst = codec.AppendUvarintLen(dst, len(ents))
	for _, e := range ents {
		dst = codec.AppendU64(dst, e.Index)
		dst = codec.AppendU64(dst, e.Term)
		dst = append(dst, byte(e.Type))
		dst = codec.AppendBytes(dst, e.Data)
	}
	return dst
}

func decodeUpdate(p []byte) (*raft.HardState, []raft.Entry, *raft.SnapshotMeta, error) {
	d := codec.NewDecoder(p)
	flags := d.U8()
	var hs *raft.HardState
	var snap *raft.SnapshotMeta
	if flags&^(flagHardState|flagSnapshot) != 0 {
		return nil, nil, nil, fmt.Errorf("%w: unknown update flags %#x", ErrCorrupt, flags)
	}
	if flags&flagHardState != 0 {
		hs = &raft.HardState{Term: d.U64(), Vote: raft.NodeID(d.U64()), Commit: d.U64()}
	}
	if flags&flagSnapshot != 0 {
		snap = &raft.SnapshotMeta{Index: d.U64(), Term: d.U64()}
	}
	n := d.Count(1<<24, 17)
	ents := make([]raft.Entry, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		e := raft.Entry{Index: d.U64(), Term: d.U64(), Type: raft.EntryType(d.U8())}
		e.Data = d.Bytes(maxEntryDataLen)
		if e.Type != raft.EntryNormal && e.Type != raft.EntryNoop {
			return nil, nil, nil, fmt.Errorf("%w: unknown entry type %d", ErrCorrupt, e.Type)
		}
		ents = append(ents, e)
	}
	if err := d.Finish(); err != nil {
		return nil, nil, nil, fmt.Errorf("%w: update frame: %v", ErrCorrupt, err)
	}
	return hs, ents, snap, nil
}

// Save implements node.LogStore: the update is durable when Save returns
// nil. Any write or sync failure is sticky: the store refuses further writes
// and the node must stop (the outcome of a failed fsync is unknown).
func (s *FileStore) Save(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if hs == nil && len(ents) == 0 && snap == nil {
		return nil
	}
	if err := s.st.check(hs, ents, snap); err != nil {
		return fmt.Errorf("raftstore: %w", err)
	}
	s.buf = encodeUpdate(s.buf[:0], hs, ents, snap)
	if err := s.w.Append(frameUpdate, s.buf); err != nil {
		s.failed = err
		return err
	}
	if err := s.w.Sync(); err != nil {
		s.failed = err
		return err
	}
	s.stats.Saves++
	s.stats.Syncs++
	s.stats.BytesSynced += uint64(len(s.buf))
	s.st.apply(hs, ents, snap)
	return s.maybeRotate()
}

func (s *FileStore) maybeRotate() error {
	if s.w.Size() < s.opts.SegmentBytes {
		return nil
	}
	nums, err := s.segments()
	if err != nil {
		s.failed = err
		return err
	}
	if err := s.checkpoint(s.w.Num()+1, nums); err != nil {
		s.failed = fmt.Errorf("raftstore: checkpoint: %w", err)
		return s.failed
	}
	return nil
}

// Compact durably records that entries up to index (with term) are covered
// by a state-machine snapshot and may be discarded. The caller must have
// made that snapshot durable first.
func (s *FileStore) Compact(index, term uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if index <= s.st.snap.Index {
		return nil
	}
	probe := s.st
	probe.ents = append([]raft.Entry(nil), s.st.ents...)
	if err := probe.compact(index, term); err != nil {
		return fmt.Errorf("raftstore: %w", err)
	}
	b := codec.AppendU64(nil, index)
	b = codec.AppendU64(b, term)
	if err := s.w.Append(frameCompact, b); err != nil {
		s.failed = err
		return err
	}
	if err := s.w.Sync(); err != nil {
		s.failed = err
		return err
	}
	s.st = probe
	return s.maybeRotate()
}

// InitialState returns a copy of the durable state.
func (s *FileStore) InitialState() raft.InitialState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return raft.InitialState{HardState: s.st.hs, Snapshot: s.st.snap, Entries: cloneEntries(s.st.ents)}
}

// HardState returns the durable hard state.
func (s *FileStore) HardState() raft.HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.hs
}

// Stats returns activity counters.
func (s *FileStore) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	if nums, err := s.segments(); err == nil {
		st.Segments = len(nums)
	}
	return st
}

// Failed returns the sticky failure, if any.
func (s *FileStore) Failed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed
}

// Close releases the store. It does not sync: every successful Save
// already did.
func (s *FileStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.w != nil {
		err = s.w.Close()
		s.w = nil
	}
	if s.lock != nil {
		if lerr := s.lock.Close(); err == nil {
			err = lerr
		}
		s.lock = nil
	}
	if s.failed == nil {
		s.failed = errors.New("raftstore: closed")
	}
	return err
}
