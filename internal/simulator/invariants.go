package simulator

import (
	"fmt"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

type entryKey struct {
	index uint64
	term  uint64
}

// Invariants continuously checks Raft safety properties during simulation:
//
//   - election safety: at most one leader per term;
//   - log matching (entry level): an (index, term) pair always identifies the
//     same command on every node;
//   - state-machine safety: no two nodes apply different commands at the
//     same index;
//   - leader completeness: a newly elected leader's log contains every entry
//     applied anywhere so far (unless covered by its snapshot);
//   - per-incarnation monotonicity of commit and applied, applied ≤ commit;
//   - durable term/vote monotonicity (checked by the store wrapper).
type Invariants struct {
	s        *Sim
	leaders  map[uint64]raft.NodeID
	entries  map[entryKey]uint64 // (index, term) -> data hash
	applied  map[uint64]entryKey // index -> committed (term), data hash in entries
	appliedH map[uint64]uint64
	Checks   int
}

func newInvariants(s *Sim) *Invariants {
	return &Invariants{s: s, leaders: map[uint64]raft.NodeID{}, entries: map[entryKey]uint64{},
		applied: map[uint64]entryKey{}, appliedH: map[uint64]uint64{}}
}

// OnReady implements node.Observer: record every entry about to be persisted.
func (v *Invariants) OnReady(id raft.NodeID, rd raft.Ready) {
	for _, e := range rd.Entries {
		v.recordEntry(id, e)
	}
	for _, m := range rd.Messages {
		for _, e := range m.Entries {
			v.recordEntry(id, e)
		}
	}
}

func (v *Invariants) recordEntry(id raft.NodeID, e raft.Entry) {
	k := entryKey{e.Index, e.Term}
	h := hashData(append([]byte{byte(e.Type)}, e.Data...))
	if prev, ok := v.entries[k]; ok && prev != h {
		v.s.fail(fmt.Errorf("log matching violated: node %d has a different command at index %d term %d", id, e.Index, e.Term))
		return
	}
	v.entries[k] = h
}

func (v *Invariants) onApply(id raft.NodeID, e raft.Entry) {
	h := hashData(append([]byte{byte(e.Type)}, e.Data...))
	if prev, ok := v.applied[e.Index]; ok {
		if prev.term != e.Term || v.appliedH[e.Index] != h {
			v.s.fail(fmt.Errorf("state machine safety violated: node %d applied (term %d) at index %d, another node applied term %d",
				id, e.Term, e.Index, prev.term))
		}
		return
	}
	v.applied[e.Index] = entryKey{e.Index, e.Term}
	v.appliedH[e.Index] = h
	v.s.Trace.add(v.s.Now, "first-apply", id, e.Term, e.Index, "")
}

func (v *Invariants) onLeader(n *Node) {
	t := n.Raft.Term()
	if other, ok := v.leaders[t]; ok && other != n.ID {
		v.s.fail(fmt.Errorf("election safety violated: nodes %d and %d both leader in term %d", other, n.ID, t))
		return
	}
	v.leaders[t] = n.ID
	snap := n.Raft.SnapshotIndex()
	for idx, k := range v.applied {
		if idx <= snap {
			continue
		}
		if got, ok := n.Raft.LogTerm(idx); !ok || got != k.term {
			v.s.fail(fmt.Errorf("leader completeness violated: leader %d (term %d) lacks committed entry %d/%d", n.ID, t, idx, k.term))
			return
		}
	}
}

func (v *Invariants) check(n *Node) {
	v.Checks++
	st := n.Raft.Status()
	if st.Role == raft.Leader {
		if other, ok := v.leaders[st.Term]; ok && other != n.ID {
			v.s.fail(fmt.Errorf("election safety violated in term %d: %d and %d", st.Term, other, n.ID))
		}
	}
	if st.Applied > st.Commit {
		v.s.fail(fmt.Errorf("node %d applied %d beyond commit %d", n.ID, st.Applied, st.Commit))
	}
	if st.Commit < n.lastCommit || st.Applied < n.lastApplied {
		v.s.fail(fmt.Errorf("node %d commit/applied regressed: %d/%d -> %d/%d", n.ID, n.lastCommit, n.lastApplied, st.Commit, st.Applied))
	}
	if st.Commit > st.LastIndex {
		v.s.fail(fmt.Errorf("node %d commit %d beyond last index %d", n.ID, st.Commit, st.LastIndex))
	}
	n.lastCommit, n.lastApplied = st.Commit, st.Applied
}

// CheckLogPrefixes verifies full log matching between all live nodes: if two
// logs contain an entry with the same index and term, all preceding entries
// (above both snapshot boundaries) are identical.
func (v *Invariants) CheckLogPrefixes() error {
	ids := v.s.SortedIDs()
	for i, a := range ids {
		for _, b := range ids[i+1:] {
			na, nb := v.s.Nodes[a], v.s.Nodes[b]
			if !na.Alive || !nb.Alive {
				continue
			}
			sa, sb := na.Raft.Status(), nb.Raft.Status()
			lo := max(sa.SnapIndex, sb.SnapIndex) + 1
			hi := min(sa.LastIndex, sb.LastIndex)
			match := uint64(0)
			for idx := hi; idx >= lo && idx > 0; idx-- {
				ta, _ := na.Raft.LogTerm(idx)
				tb, _ := nb.Raft.LogTerm(idx)
				if ta == tb {
					match = idx
					break
				}
			}
			if match == 0 {
				continue
			}
			ea, eb := na.Raft.Entries(lo, match+1), nb.Raft.Entries(lo, match+1)
			for k := range ea {
				if ea[k].Term != eb[k].Term || string(ea[k].Data) != string(eb[k].Data) {
					return fmt.Errorf("log matching violated between %d and %d at index %d", a, b, ea[k].Index)
				}
			}
		}
	}
	return nil
}
