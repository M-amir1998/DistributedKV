package raft

import (
	"fmt"
	"testing"
)

// cluster is a controllable harness for replication scenarios: per-message
// delivery filters, crashed (isolated) nodes and a record of everything each
// node ever applied.
type cluster struct {
	*net
	down   map[NodeID]bool
	filter func(*Message) bool // may rewrite the message; false drops it
}

func newCluster(t *testing.T, states map[NodeID]InitialState, tweak func(*Config)) *cluster {
	t.Helper()
	var peers []NodeID
	for i := 1; i <= len(states); i++ {
		peers = append(peers, NodeID(i))
	}
	nw := &net{t: t, nodes: map[NodeID]*Raft{}, durable: map[NodeID]*InitialState{}, applied: map[NodeID][]Entry{}, drop: map[[2]NodeID]bool{}}
	for _, id := range peers {
		c := cfg(id, peers, 11)
		if tweak != nil {
			tweak(&c)
		}
		st := states[id]
		c.Applied = st.HardState.Commit
		r, err := New(c, st)
		if err != nil {
			t.Fatal(err)
		}
		nw.nodes[id] = r
		cp := st
		nw.durable[id] = &cp
	}
	return &cluster{net: nw, down: map[NodeID]bool{}}
}

func (c *cluster) run() {
	for i := 0; i < 100000 && len(c.queue) > 0; i++ {
		m := c.queue[0]
		c.queue = c.queue[1:]
		if c.down[m.From] || c.down[m.To] || (c.filter != nil && !c.filter(&m)) {
			continue
		}
		c.nodes[m.To].Step(m)
		c.process(m.To)
	}
}

// elect ticks id until it is leader (or gives up), delivering messages.
func (c *cluster) elect(id NodeID) bool {
	r := c.nodes[id]
	for i := 0; i < 500 && r.Role() != Leader; i++ {
		r.Tick()
		c.process(id)
		c.run()
	}
	return r.Role() == Leader
}

func (c *cluster) heartbeat(id NodeID) {
	r := c.nodes[id]
	for i := 0; i < r.cfg.HeartbeatTicks; i++ {
		r.Tick()
	}
	c.process(id)
	c.run()
}

func entries(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t, Data: []byte(fmt.Sprintf("i%d-t%d", i+1, t))}
	}
	return out
}

func appliedAt(c *cluster, id NodeID, idx uint64) (Entry, bool) {
	for _, e := range c.applied[id] {
		if e.Index == idx {
			return e, true
		}
	}
	return Entry{}, false
}

// TestFigure8 reproduces Figure 8 of the Raft paper. An entry from an older
// term (index 2, term 2) is stored on a majority by a leader of term 4, but
// must not be committed by counting replicas. A later leader (term 5) whose
// log ends in term 3 can legitimately overwrite it. The current-term commit
// rule is what prevents a committed entry from being lost.
func TestFigure8(t *testing.T) {
	states := map[NodeID]InitialState{
		1: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 2)},
		2: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 2)},
		3: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1)},
		4: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1)},
		5: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 3)},
	}
	c := newCluster(t, states, func(cfg *Config) { cfg.MaxAppendEntries = 1 })

	// (c) S1 becomes leader of term 4 (votes from S2, S3, S4) and pushes
	// index 2 (term 2) to S3 and S4, but its own term-4 no-op (index 3)
	// reaches only S2. Index 2 is now on 4 of 5 nodes.
	c.down[5] = true
	c.filter = func(m *Message) bool {
		if m.Type == MsgApp && m.From == 1 && m.To != 2 {
			// Strip entries beyond index 2 (as if lost), keep the probe.
			var keep []Entry
			for _, e := range m.Entries {
				if e.Index <= 2 {
					keep = append(keep, e)
				}
			}
			m.Entries = keep
		}
		return true
	}
	if !c.elect(1) || c.nodes[1].Term() != 4 {
		t.Fatalf("S1 not leader of term 4: %+v", c.nodes[1].Status())
	}
	for i := 0; i < 5; i++ {
		c.heartbeat(1)
	}
	for _, id := range []NodeID{1, 2, 3, 4} {
		if tm, _ := c.nodes[id].LogTerm(2); tm != 2 {
			t.Fatalf("setup: S%d lacks index 2 term 2", id)
		}
	}
	if got := c.nodes[1].Status().Commit; got >= 2 {
		t.Fatalf("leader of term 4 committed an old-term entry by counting replicas (commit=%d)", got)
	}

	// (d) S1 crashes. S5 (last term 3) wins term 5 with votes from S3, S4
	// and overwrites index 2 everywhere, as the paper shows is legal.
	c.down[1], c.down[5] = true, false
	c.filter = nil
	if !c.elect(5) {
		t.Fatalf("S5 not elected: %+v", c.nodes[5].Status())
	}
	for i := 0; i < 10; i++ {
		c.heartbeat(5)
	}
	c.down[1] = false
	for i := 0; i < 10; i++ {
		c.heartbeat(5)
	}
	for id := NodeID(1); id <= 5; id++ {
		if tm, _ := c.nodes[id].LogTerm(2); tm != 3 {
			t.Fatalf("S%d index 2 has term %d, want 3", id, tm)
		}
		if e, ok := appliedAt(c, id, 2); !ok || e.Term != 3 {
			t.Fatalf("S%d applied %+v at index 2 (ok=%v), want term 3", id, e, ok)
		}
		for _, e := range c.applied[id] {
			if e.Index == 2 && e.Term == 2 {
				t.Fatalf("S%d applied the overwritten entry", id)
			}
		}
	}
}

// TestFigure8CommitThroughCurrentTerm: once the leader's current-term entry
// reaches a majority, the earlier-term prefix commits indirectly.
func TestFigure8CommitThroughCurrentTerm(t *testing.T) {
	states := map[NodeID]InitialState{
		1: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 2)},
		2: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 2)},
		3: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1)},
		4: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1)},
		5: {HardState: HardState{Term: 3, Commit: 1}, Entries: entries(1, 3)},
	}
	c := newCluster(t, states, nil)
	c.down[5] = true
	if !c.elect(1) {
		t.Fatal("S1 not elected")
	}
	c.heartbeat(1)
	if got := c.nodes[1].Status().Commit; got != 3 {
		t.Fatalf("commit=%d, want 3 (no-op of term 4 on a majority)", got)
	}
	if e, ok := appliedAt(c, 1, 2); !ok || e.Term != 2 {
		t.Fatalf("index 2 term 2 not applied indirectly: %+v", e)
	}
	// S5 can no longer win: its log (last term 3) is behind the majority.
	c.down[1], c.down[5] = true, false
	if c.elect(5) {
		t.Fatal("S5 elected despite missing committed entries")
	}
}

// TestDivergentFollowerConverges: a follower with a long conflicting suffix
// from older terms is repaired (truncated and overwritten) and applies the
// leader's history only.
func TestDivergentFollowerConverges(t *testing.T) {
	states := map[NodeID]InitialState{
		1: {HardState: HardState{Term: 6, Commit: 3}, Entries: entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6)},
		2: {HardState: HardState{Term: 6, Commit: 3}, Entries: entries(1, 1, 1, 4, 4, 5, 5, 6, 6)},
		3: {HardState: HardState{Term: 7, Commit: 3}, Entries: entries(1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3)},
	}
	c := newCluster(t, states, func(cfg *Config) { cfg.MaxAppendEntries = 2 })
	c.down[3] = true
	if !c.elect(1) {
		t.Fatal("S1 not elected")
	}
	c.down[3] = false
	for i := 0; i < 30; i++ {
		c.heartbeat(1)
	}
	want := c.nodes[1].Entries(1, c.nodes[1].Status().LastIndex+1)
	got := c.nodes[3].Entries(1, c.nodes[3].Status().LastIndex+1)
	if len(got) != len(want) {
		t.Fatalf("S3 log length %d, leader %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Term != want[i].Term || string(got[i].Data) != string(want[i].Data) {
			t.Fatalf("S3 index %d diverges: %+v vs %+v", i+1, got[i], want[i])
		}
	}
	for _, e := range c.applied[3] {
		if e.Term == 2 || e.Term == 3 {
			t.Fatalf("S3 applied conflicting entry %+v", e)
		}
	}
	// The durable log was truncated too (not just the in-memory one).
	if d := c.durable[3].Entries; len(d) != len(want) || d[3].Term != 4 {
		t.Fatalf("S3 durable log not repaired: len=%d", len(d))
	}
}

// TestStaleAppendDoesNotTruncate: a delayed AppendEntries carrying a prefix
// of what the follower already has must not remove later entries.
func TestStaleAppendDoesNotTruncate(t *testing.T) {
	r, _ := New(cfg(2, []NodeID{1, 2, 3}, 1), InitialState{HardState: HardState{Term: 1, Commit: 1}, Entries: entries(1, 1, 1, 1)})
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 1, LogTerm: 1, Entries: entries(1, 1)[1:], Commit: 1})
	if st := r.Status(); st.LastIndex != 4 {
		t.Fatalf("stale append truncated the log to %d", st.LastIndex)
	}
	rd := r.Ready()
	if m := rd.Messages[0]; m.Reject || m.Index != 2 {
		t.Fatalf("ack %+v, want index 2 (only what the request covered)", m)
	}
	// An append below the commit index is acknowledged at the commit index.
	r.Advance(rd)
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 0, LogTerm: 0, Entries: entries(1), Commit: 1})
	if m := r.Ready().Messages[0]; m.Reject || m.Index != 1 {
		t.Fatalf("ack %+v", m)
	}
}

// TestStaleAndDuplicateResponses: old, duplicated and reordered append
// responses never move Match backwards or commit beyond real replication.
func TestStaleAndDuplicateResponses(t *testing.T) {
	nw := newNet(t, 3)
	nw.campaign(1)
	l := nw.nodes[1]
	for i := 0; i < 3; i++ {
		l.Propose([]byte{byte(i)})
		nw.process(1)
		nw.deliverAll()
	}
	pr := l.prs[2]
	match, commit := pr.Match, l.Status().Commit
	if match < 4 || commit < 4 {
		t.Fatalf("setup: match=%d commit=%d", match, commit)
	}
	// Old success with a lower index, duplicated.
	for i := 0; i < 2; i++ {
		l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: l.Term(), Index: 1, ReqID: 1})
	}
	// Old rejection from an earlier probe.
	l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: l.Term(), Reject: true, Index: 0, RejectHint: 0, ReqID: 1})
	if pr.Match != match || pr.Next < match+1 || l.Status().Commit != commit {
		t.Fatalf("stale responses regressed progress: match %d->%d next %d commit %d->%d", match, pr.Match, pr.Next, commit, l.Status().Commit)
	}
	// A response claiming more than the leader has is ignored.
	l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: l.Term(), Index: 99, ReqID: pr.inflightID})
	if pr.Match != match {
		t.Fatalf("impossible ack accepted: match=%d", pr.Match)
	}
}

// TestDuplicateVoteResponsesCountOnce: a candidate must not reach a quorum by
// counting one voter twice.
func TestDuplicateVoteResponsesCountOnce(t *testing.T) {
	r, _ := New(cfg(1, []NodeID{1, 2, 3, 4, 5}, 1), InitialState{})
	for r.Role() != Candidate {
		r.Tick()
	}
	for i := 0; i < 3; i++ {
		r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: r.Term()})
	}
	if r.Role() == Leader {
		t.Fatal("duplicate votes counted")
	}
	r.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: r.Term()})
	if r.Role() != Leader {
		t.Fatal("three distinct votes of five should elect")
	}
}

// TestAppendBatchesBounded: MaxAppendEntries/MaxAppendBytes bound messages.
func TestAppendBatchesBounded(t *testing.T) {
	c := newCluster(t, map[NodeID]InitialState{1: {}, 2: {}, 3: {}}, func(cfg *Config) {
		cfg.MaxAppendEntries, cfg.MaxAppendBytes = 4, 100
	})
	if !c.elect(1) {
		t.Fatal("no leader")
	}
	c.down[2], c.down[3] = true, true
	for i := 0; i < 20; i++ {
		c.nodes[1].Propose(make([]byte, 40))
		c.process(1)
	}
	c.down[2], c.down[3] = false, false
	maxEnts, maxBytes := 0, 0
	c.filter = func(m *Message) bool {
		if m.Type == MsgApp {
			b := 0
			for _, e := range m.Entries {
				b += len(e.Data)
			}
			maxEnts, maxBytes = max(maxEnts, len(m.Entries)), max(maxBytes, b)
		}
		return true
	}
	for i := 0; i < 30; i++ {
		c.heartbeat(1)
	}
	if maxEnts > 4 || maxBytes > 100 {
		t.Fatalf("append batch %d entries / %d bytes exceeds limits", maxEnts, maxBytes)
	}
	if c.nodes[2].Status().Commit != c.nodes[1].Status().LastIndex {
		t.Fatalf("follower did not catch up: %+v", c.nodes[2].Status())
	}
}
