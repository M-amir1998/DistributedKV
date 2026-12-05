package raft

import "fmt"

// raftLog holds the in-memory log after the latest snapshot.
//
// Indexing convention: index 0 is a sentinel (term 0) that precedes every
// log; real entries start at 1. After compaction or snapshot installation the
// log begins after (snapIndex, snapTerm), which then plays the sentinel role:
// term(snapIndex) is known, entries ≤ snapIndex are not.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	ents      []Entry // ents[i].Index == snapIndex+1+i
}

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.ents)) }

func (l *raftLog) lastTerm() uint64 {
	if len(l.ents) == 0 {
		return l.snapTerm
	}
	return l.ents[len(l.ents)-1].Term
}

func (l *raftLog) firstIndex() uint64 { return l.snapIndex + 1 }

// term returns the term at index i; ok is false if i is compacted (< snapIndex)
// or beyond the last index.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i < l.snapIndex || i > l.lastIndex():
		return 0, false
	default:
		return l.ents[i-l.snapIndex-1].Term, true
	}
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	got, ok := l.term(i)
	return ok && got == t
}

// slice returns entries [lo, hi) (copied headers, shared data slices).
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo < l.firstIndex() || hi > l.lastIndex()+1 || lo > hi {
		panic(fmt.Sprintf("raft: slice [%d,%d) out of range [%d,%d]", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	return append([]Entry(nil), l.ents[lo-l.snapIndex-1:hi-l.snapIndex-1]...)
}

// truncateAppend removes entries ≥ ents[0].Index and appends ents.
func (l *raftLog) truncateAppend(ents []Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	if first <= l.snapIndex || first > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: append at %d outside (%d, %d]", first, l.snapIndex, l.lastIndex()+1))
	}
	l.ents = append(l.ents[:first-l.snapIndex-1], ents...)
}

// compact discards entries ≤ i (i must be in the log).
func (l *raftLog) compact(i uint64) {
	t, ok := l.term(i)
	if !ok {
		panic(fmt.Sprintf("raft: compact to %d outside log", i))
	}
	l.ents = append([]Entry(nil), l.ents[i-l.snapIndex:]...)
	l.snapIndex, l.snapTerm = i, t
}

// restore replaces the whole log with a snapshot boundary.
func (l *raftLog) restore(index, term uint64) {
	l.snapIndex, l.snapTerm, l.ents = index, term, nil
}
