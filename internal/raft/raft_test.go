package raft

import (
	"errors"
	"math/rand"
	"testing"
)

// net is a minimal synchronous harness: it processes Ready batches the way
// the node driver does (persist → send → apply → advance) with an in-memory
// "durable" record per node, and delivers messages on demand.
type net struct {
	t       *testing.T
	nodes   map[NodeID]*Raft
	durable map[NodeID]*InitialState
	applied map[NodeID][]Entry
	queue   []Message
	drop    map[[2]NodeID]bool
}

func cfg(id NodeID, peers []NodeID, seed int64) Config {
	return Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 1, CheckQuorum: true,
		Rand: rand.New(rand.NewSource(seed + int64(id)))}
}

func newNet(t *testing.T, n int) *net {
	t.Helper()
	var peers []NodeID
	for i := 1; i <= n; i++ {
		peers = append(peers, NodeID(i))
	}
	nw := &net{t: t, nodes: map[NodeID]*Raft{}, durable: map[NodeID]*InitialState{}, applied: map[NodeID][]Entry{}, drop: map[[2]NodeID]bool{}}
	for _, id := range peers {
		r, err := New(cfg(id, peers, 1), InitialState{})
		if err != nil {
			t.Fatal(err)
		}
		nw.nodes[id] = r
		nw.durable[id] = &InitialState{}
	}
	return nw
}

func (nw *net) process(id NodeID) {
	r := nw.nodes[id]
	for r.HasReady() {
		rd := r.Ready()
		d := nw.durable[id]
		if rd.Snapshot != nil {
			d.Snapshot, d.Entries = *rd.Snapshot, nil
		}
		if rd.HardStateChanged {
			if rd.HardState.Term < d.HardState.Term {
				nw.t.Fatalf("node %d durable term regressed", id)
			}
			d.HardState = rd.HardState
		}
		if len(rd.Entries) > 0 {
			first := rd.Entries[0].Index
			d.Entries = append(d.Entries[:first-d.Snapshot.Index-1], rd.Entries...)
		}
		for _, m := range rd.Messages {
			if !nw.drop[[2]NodeID{m.From, m.To}] {
				nw.queue = append(nw.queue, m)
			}
		}
		nw.applied[id] = append(nw.applied[id], rd.CommittedEntries...)
		r.Advance(rd)
	}
}

// deliverAll delivers queued messages until quiescent.
func (nw *net) deliverAll() {
	for i := 0; i < 10000 && len(nw.queue) > 0; i++ {
		m := nw.queue[0]
		nw.queue = nw.queue[1:]
		if r, ok := nw.nodes[m.To]; ok {
			r.Step(m)
			nw.process(m.To)
		}
	}
}

func (nw *net) campaign(id NodeID) {
	r := nw.nodes[id]
	for r.Role() == Follower {
		r.Tick()
	}
	nw.process(id)
	nw.deliverAll()
}

func (nw *net) leaders() []NodeID {
	var out []NodeID
	for id, r := range nw.nodes {
		if r.Role() == Leader {
			out = append(out, id)
		}
	}
	return out
}

func TestNewValidatesRecoveredState(t *testing.T) {
	peers := []NodeID{1, 2, 3}
	bad := []struct {
		name string
		cfg  Config
		st   InitialState
	}{
		{"no rand", Config{ID: 1, Peers: peers}, InitialState{}},
		{"self missing", cfg(4, peers, 1), InitialState{}},
		{"dup peer", cfg(1, []NodeID{1, 1, 2}, 1), InitialState{}},
		{"non contiguous", cfg(1, peers, 1), InitialState{HardState: HardState{Term: 2}, Entries: []Entry{{Index: 2, Term: 1}}}},
		{"term decrease", cfg(1, peers, 1), InitialState{HardState: HardState{Term: 3}, Entries: []Entry{{Index: 1, Term: 3}, {Index: 2, Term: 2}}}},
		{"log term beyond hs", cfg(1, peers, 1), InitialState{HardState: HardState{Term: 1}, Entries: []Entry{{Index: 1, Term: 2}}}},
		{"commit beyond log", cfg(1, peers, 1), InitialState{HardState: HardState{Term: 1, Commit: 2}, Entries: []Entry{{Index: 1, Term: 1}}}},
		{"applied beyond commit", func() Config { c := cfg(1, peers, 1); c.Applied = 1; return c }(), InitialState{HardState: HardState{Term: 1}, Entries: []Entry{{Index: 1, Term: 1}}}},
		{"heartbeat >= election", func() Config { c := cfg(1, peers, 1); c.HeartbeatTicks = 10; return c }(), InitialState{}},
	}
	for _, b := range bad {
		if _, err := New(b.cfg, b.st); err == nil {
			t.Errorf("%s: expected error", b.name)
		}
	}
	r, err := New(cfg(1, peers, 1), InitialState{HardState: HardState{Term: 5, Vote: 2, Commit: 1},
		Entries: []Entry{{Index: 1, Term: 3}, {Index: 2, Term: 5}}})
	if err != nil {
		t.Fatal(err)
	}
	if st := r.Status(); st.Term != 5 || st.Vote != 2 || st.Commit != 1 || st.LastIndex != 2 || st.Role != Follower {
		t.Fatalf("recovered status %+v", st)
	}
}

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	nw := newNet(t, 1)
	nw.campaign(1)
	if nw.nodes[1].Role() != Leader {
		t.Fatal("single node not leader")
	}
	idx, term, err := nw.nodes[1].Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	nw.process(1)
	got := nw.applied[1]
	if len(got) != 2 || got[1].Index != idx || got[1].Term != term || string(got[1].Data) != "x" {
		t.Fatalf("applied %+v", got)
	}
}

func TestElectionThreeNodes(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	if l := nw.leaders(); len(l) != 1 || l[0] != 1 {
		t.Fatalf("leaders %v", l)
	}
	// Followers learn the commit index from the next append or heartbeat.
	nw.nodes[1].Tick()
	nw.process(1)
	nw.deliverAll()
	for id, r := range nw.nodes {
		if r.Term() != 1 || r.Leader() != 1 {
			t.Fatalf("node %d term %d leader %d", id, r.Term(), r.Leader())
		}
		// The leader's no-op is committed and applied everywhere.
		if len(nw.applied[id]) != 1 || nw.applied[id][0].Type != EntryNoop {
			t.Fatalf("node %d applied %+v", id, nw.applied[id])
		}
	}
}

func TestVoteIsPersistedBeforeResponse(t *testing.T) {
	peers := []NodeID{1, 2, 3}
	r, _ := New(cfg(2, peers, 1), InitialState{})
	r.Step(Message{Type: MsgVote, From: 1, To: 2, Term: 1})
	rd := r.Ready()
	if !rd.HardStateChanged || rd.HardState.Vote != 1 || rd.HardState.Term != 1 {
		t.Fatalf("vote not in hard state of the same Ready: %+v", rd.HardState)
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp || rd.Messages[0].Reject {
		t.Fatalf("messages %+v", rd.Messages)
	}
	if !rd.MustPersist() {
		t.Fatal("ready with vote must be persisted before sending")
	}
}

func TestOneVotePerTerm(t *testing.T) {
	peers := []NodeID{1, 2, 3}
	r, _ := New(cfg(3, peers, 1), InitialState{})
	r.Step(Message{Type: MsgVote, From: 1, To: 3, Term: 1})
	r.Step(Message{Type: MsgVote, From: 2, To: 3, Term: 1})
	rd := r.Ready()
	if len(rd.Messages) != 2 || rd.Messages[0].Reject || !rd.Messages[1].Reject {
		t.Fatalf("expected grant then reject: %+v", rd.Messages)
	}
	// Re-requesting from the same candidate is idempotent.
	r.Advance(rd)
	r.Step(Message{Type: MsgVote, From: 1, To: 3, Term: 1})
	if rd := r.Ready(); rd.Messages[0].Reject {
		t.Fatal("repeat vote request from the same candidate rejected")
	}
}

func TestVoteRejectsStaleLog(t *testing.T) {
	peers := []NodeID{1, 2, 3}
	r, _ := New(cfg(3, peers, 1), InitialState{HardState: HardState{Term: 2},
		Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}})
	cases := []struct {
		logTerm, index uint64
		grant          bool
	}{
		{1, 5, false}, // lower last term loses even with a longer log
		{2, 1, false}, // same term, shorter log
		{2, 2, true},  // equal
	}
	for i, c := range cases {
		term := uint64(3 + i)
		r.Step(Message{Type: MsgVote, From: 1, To: 3, Term: term, LogTerm: c.logTerm, Index: c.index})
		rd := r.Ready()
		r.Advance(rd)
		if got := !rd.Messages[0].Reject; got != c.grant {
			t.Fatalf("case %d: grant=%v want %v", i, got, c.grant)
		}
	}
}

func TestHigherTermStepsDownAndStaleTermRejected(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	l := nw.nodes[1]
	l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 7})
	if l.Role() != Follower || l.Term() != 7 || l.Status().Vote != None {
		t.Fatalf("leader did not step down: %+v", l.Status())
	}
	nw.process(1)
	// A message from an older term is answered with the newer term.
	l.Step(Message{Type: MsgApp, From: 3, To: 1, Term: 1, Index: 1, LogTerm: 1})
	rd := l.Ready()
	if len(rd.Messages) != 1 || !rd.Messages[0].Reject || rd.Messages[0].Term != 7 {
		t.Fatalf("stale message response %+v", rd.Messages)
	}
	l.Advance(rd)
	// Stale responses are ignored entirely.
	l.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 3})
	if l.HasReady() {
		t.Fatal("stale response produced work")
	}
}

func TestMisroutedMessagesIgnored(t *testing.T) {
	r, _ := New(cfg(1, []NodeID{1, 2, 3}, 1), InitialState{})
	r.Step(Message{Type: MsgVote, From: 9, To: 1, Term: 5})
	r.Step(Message{Type: MsgVote, From: 2, To: 3, Term: 5})
	r.Step(Message{Type: MsgVote, From: 1, To: 1, Term: 5})
	if r.Term() != 0 || r.HasReady() {
		t.Fatal("foreign message changed state")
	}
}

func TestProposeOnFollowerReturnsLeaderHint(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(2)
	_, _, err := nw.nodes[1].Propose([]byte("x"))
	var nl *NotLeaderError
	if !errors.As(err, &nl) || nl.Leader != 2 || !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err=%v", err)
	}
}

func TestLeaderCommitsOnlyAfterOwnEntryDurable(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	l := nw.nodes[1]
	idx, _, _ := l.Propose([]byte("a"))
	// Deliver to followers without letting the leader persist: followers ack,
	// quorum = 2 of 3 is reached by followers alone; the leader may commit
	// (quorum of followers durable) but must not *apply* beyond its own
	// stable index.
	rd := l.Ready()
	for _, m := range rd.Messages {
		nw.nodes[m.To].Step(m)
		nw.process(m.To)
	}
	for _, m := range nw.queue {
		l.Step(m)
	}
	nw.queue = nil
	if l.Status().StableIndex >= idx {
		t.Fatal("leader entry should not be stable yet")
	}
	if rd2 := l.Ready(); len(rd2.CommittedEntries) > 0 {
		for _, e := range rd2.CommittedEntries {
			if e.Index >= idx {
				t.Fatalf("leader applied unpersisted entry %d", e.Index)
			}
		}
	}
}

func TestCheckQuorumStepsDownIsolatedLeader(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	nw.drop[[2]NodeID{2, 1}], nw.drop[[2]NodeID{3, 1}] = true, true
	l := nw.nodes[1]
	for i := 0; i < 3*10 && l.Role() == Leader; i++ {
		l.Tick()
		nw.process(1)
		nw.deliverAll()
	}
	if l.Role() == Leader {
		t.Fatal("isolated leader did not step down")
	}
	if _, _, err := l.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("propose after step-down: %v", err)
	}
}

func TestMaxUncommittedBackpressure(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	l := nw.nodes[1]
	l.cfg.MaxUncommitted = 3
	nw.drop[[2]NodeID{1, 2}], nw.drop[[2]NodeID{1, 3}] = true, true
	var err error
	for i := 0; i < 10 && err == nil; i++ {
		_, _, err = l.Propose([]byte("x"))
		nw.process(1)
	}
	if !errors.Is(err, ErrProposalDropped) {
		t.Fatalf("err=%v", err)
	}
}

func TestLogHelpers(t *testing.T) {
	var l raftLog
	l.truncateAppend([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}})
	if l.lastIndex() != 3 || l.lastTerm() != 2 {
		t.Fatal(l)
	}
	l.truncateAppend([]Entry{{Index: 3, Term: 3}})
	if tm, _ := l.term(3); tm != 3 {
		t.Fatal("truncate failed")
	}
	l.compact(2)
	if l.firstIndex() != 3 || !l.matchTerm(2, 1) {
		t.Fatal("compact failed")
	}
	if _, ok := l.term(1); ok {
		t.Fatal("compacted term should be unknown")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("append into compacted range should panic")
		}
	}()
	l.truncateAppend([]Entry{{Index: 2, Term: 9}})
}

// A follower whose log already contains the snapshot point must acknowledge
// only the snapshot index: its suffix beyond it may diverge from the leader.
func TestSnapshotAckDoesNotClaimDivergentSuffix(t *testing.T) {
	var ents []Entry
	for i := uint64(1); i <= 12; i++ {
		ents = append(ents, Entry{Index: i, Term: 1})
	}
	r, err := New(cfg(2, []NodeID{1, 2, 3}, 1), InitialState{HardState: HardState{Term: 1, Commit: 3}, Entries: ents})
	if err != nil {
		t.Fatal(err)
	}
	r.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 3, Snapshot: SnapshotMeta{Index: 5, Term: 1}})
	rd := r.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgAppResp || rd.Messages[0].Reject || rd.Messages[0].Index != 5 {
		t.Fatalf("snapshot ack %+v, want index 5", rd.Messages)
	}
	if r.Status().Commit != 5 || r.Status().LastIndex != 12 {
		t.Fatalf("status %+v", r.Status())
	}
}

// A rejection for the current probe position is honoured even if a newer
// heartbeat re-issued the probe under another request ID.
func TestRejectForCurrentProbeAcceptedAcrossRequestIDs(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	l := nw.nodes[1]
	pr := l.prs[2]
	pr.Next = 10 // pretend we believe follower 2 has a long log
	l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: l.Term(), Reject: true, Index: 9, RejectHint: 1, ReqID: pr.inflightID + 100})
	if pr.Next != 2 {
		t.Fatalf("Next=%d after reject for current probe, want 2", pr.Next)
	}
	// A rejection for some other position with an unknown ID is stale.
	pr.Next = 10
	l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: l.Term(), Reject: true, Index: 4, RejectHint: 1, ReqID: pr.inflightID + 100})
	if pr.Next != 10 {
		t.Fatalf("stale reject moved Next to %d", pr.Next)
	}
}
