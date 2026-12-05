// Package raftstore persists Raft consensus state: the hard state (term,
// vote, commit), the log entries and the snapshot boundary. It is separate
// from the storage-engine WAL. Milestone 10 adds the file-backed store.
package raftstore

import (
	"fmt"
	"sync"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

// MemStore is the durable-state model used by the deterministic simulator:
// everything passed to Save is "durable" (survives a simulated crash, which
// only discards the volatile Raft instance), everything else is lost.
type MemStore struct {
	mu   sync.Mutex
	hs   raft.HardState
	snap raft.SnapshotMeta
	ents []raft.Entry
	// FailSave, if set, makes Save fail (fault injection).
	FailSave func() error
}

// NewMem returns an empty store.
func NewMem() *MemStore { return &MemStore{} }

// Save implements node.LogStore. It validates that durable term and vote
// only move forward (a regression would allow double voting).
func (s *MemStore) Save(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailSave != nil {
		if err := s.FailSave(); err != nil {
			return err
		}
	}
	if hs != nil {
		if hs.Term < s.hs.Term || (hs.Term == s.hs.Term && s.hs.Vote != raft.None && hs.Vote != s.hs.Vote) {
			return fmt.Errorf("raftstore: hard state regression %+v -> %+v", s.hs, *hs)
		}
	}
	if snap != nil {
		s.snap = *snap
		s.ents = nil
	}
	if len(ents) > 0 {
		first := ents[0].Index
		last := s.snap.Index + uint64(len(s.ents))
		if first <= s.snap.Index || first > last+1 {
			return fmt.Errorf("raftstore: append at %d outside (%d,%d]", first, s.snap.Index, last+1)
		}
		s.ents = append(s.ents[:first-s.snap.Index-1], ents...)
	}
	if hs != nil {
		s.hs = *hs
	}
	return nil
}

// Compact records a local snapshot at (index, term) and drops covered entries.
func (s *MemStore) Compact(index, term uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.snap.Index {
		return nil
	}
	if index > s.snap.Index+uint64(len(s.ents)) {
		return fmt.Errorf("raftstore: compact %d beyond log", index)
	}
	s.ents = append([]raft.Entry(nil), s.ents[index-s.snap.Index:]...)
	s.snap = raft.SnapshotMeta{Index: index, Term: term}
	return nil
}

// InitialState returns the durable state for a restart.
func (s *MemStore) InitialState() raft.InitialState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return raft.InitialState{HardState: s.hs, Snapshot: s.snap, Entries: append([]raft.Entry(nil), s.ents...)}
}

// HardState returns the durable hard state.
func (s *MemStore) HardState() raft.HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs
}
