package raft

import (
	"fmt"
	"sort"
)

// Raft is the consensus state machine for one voter. It is not safe for
// concurrent use: exactly one goroutine (the node's event loop) owns it.
type Raft struct {
	id    NodeID
	peers []NodeID
	cfg   Config

	term uint64
	vote NodeID
	log  raftLog

	commit  uint64
	applied uint64
	stable  uint64 // last durable log index (reported via Advance)

	role Role
	lead NodeID

	electionElapsed   int
	heartbeatElapsed  int
	randomizedTimeout int

	votes map[NodeID]bool
	prs   map[NodeID]*Progress
	reqID uint64

	msgs         []Message
	unstableFrom uint64 // first index not yet handed to the driver for persistence (0 = none)
	hsPersisted  HardState
	pendingSnap  *SnapshotMeta
}

// New creates a Raft instance from durable state. It fails closed if the
// recovered state is internally inconsistent.
func New(cfg Config, st InitialState) (*Raft, error) {
	if cfg.ID == None || cfg.Rand == nil {
		return nil, fmt.Errorf("raft: config needs ID and seeded Rand")
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.HeartbeatTicks >= cfg.ElectionTicks {
		return nil, fmt.Errorf("raft: heartbeat ticks must be < election ticks")
	}
	if cfg.MaxAppendEntries <= 0 {
		cfg.MaxAppendEntries = 256
	}
	if cfg.MaxAppendBytes <= 0 {
		cfg.MaxAppendBytes = 1 << 20
	}
	if cfg.MaxUncommitted <= 0 {
		cfg.MaxUncommitted = 4096
	}
	seen := map[NodeID]bool{}
	self := false
	for _, p := range cfg.Peers {
		if p == None || seen[p] {
			return nil, fmt.Errorf("raft: invalid or duplicate peer %d", p)
		}
		seen[p] = true
		self = self || p == cfg.ID
	}
	if !self {
		return nil, fmt.Errorf("raft: peers must include self")
	}
	peers := append([]NodeID(nil), cfg.Peers...)
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
	r := &Raft{id: cfg.ID, peers: peers, cfg: cfg}
	r.log.restore(st.Snapshot.Index, st.Snapshot.Term)
	for i, e := range st.Entries {
		if e.Index != st.Snapshot.Index+1+uint64(i) {
			return nil, fmt.Errorf("raft: recovered log not contiguous at %d", e.Index)
		}
		if e.Term < r.log.lastTerm() {
			return nil, fmt.Errorf("raft: recovered log terms decrease at %d", e.Index)
		}
		r.log.ents = append(r.log.ents, e)
	}
	hs := st.HardState
	if t := r.log.lastTerm(); t > hs.Term {
		return nil, fmt.Errorf("raft: log term %d exceeds hard state term %d", t, hs.Term)
	}
	if hs.Commit < st.Snapshot.Index || hs.Commit > r.log.lastIndex() {
		return nil, fmt.Errorf("raft: commit %d outside [%d,%d]", hs.Commit, st.Snapshot.Index, r.log.lastIndex())
	}
	if cfg.Applied < st.Snapshot.Index || cfg.Applied > hs.Commit {
		return nil, fmt.Errorf("raft: applied %d outside [snapshot %d, commit %d]", cfg.Applied, st.Snapshot.Index, hs.Commit)
	}
	r.term, r.vote, r.commit = hs.Term, hs.Vote, hs.Commit
	r.hsPersisted = hs
	r.applied = cfg.Applied
	r.stable = r.log.lastIndex()
	r.becomeFollower(r.term, None)
	return r, nil
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *Raft) isPeer(id NodeID) bool {
	for _, p := range r.peers {
		if p == id {
			return true
		}
	}
	return false
}

func (r *Raft) resetElectionTimer() {
	r.electionElapsed = 0
	r.randomizedTimeout = r.cfg.ElectionTicks + r.cfg.Rand.Intn(r.cfg.ElectionTicks)
}

func (r *Raft) becomeFollower(term uint64, lead NodeID) {
	if term > r.term {
		r.term, r.vote = term, None
	}
	r.role, r.lead = Follower, lead
	r.prs, r.votes = nil, nil
	r.resetElectionTimer()
}

func (r *Raft) campaign() {
	r.term++
	r.vote = r.id
	r.role, r.lead = Candidate, None
	r.votes = map[NodeID]bool{r.id: true}
	r.resetElectionTimer()
	if r.countVotes(true) >= r.quorum() {
		r.becomeLeader()
		return
	}
	for _, p := range r.peers {
		if p != r.id {
			r.send(Message{Type: MsgVote, To: p, LogTerm: r.log.lastTerm(), Index: r.log.lastIndex()})
		}
	}
}

func (r *Raft) countVotes(granted bool) int {
	n := 0
	for _, v := range r.votes {
		if v == granted {
			n++
		}
	}
	return n
}

func (r *Raft) becomeLeader() {
	r.role, r.lead = Leader, r.id
	r.heartbeatElapsed, r.electionElapsed = 0, 0
	r.prs = map[NodeID]*Progress{}
	for _, p := range r.peers {
		r.prs[p] = &Progress{Next: r.log.lastIndex() + 1}
	}
	r.prs[r.id].Match = r.stable
	r.prs[r.id].RecentActive = true
	// A no-op in the new term lets earlier-term entries become committed
	// through the current-term commit rule.
	r.appendEntries(Entry{Type: EntryNoop})
	r.bcastAppend()
}

func (r *Raft) appendEntries(ents ...Entry) {
	last := r.log.lastIndex()
	for i := range ents {
		ents[i].Term = r.term
		ents[i].Index = last + 1 + uint64(i)
	}
	r.log.truncateAppend(ents)
	r.markUnstable(last + 1)
}

func (r *Raft) markUnstable(from uint64) {
	if r.unstableFrom == 0 || from < r.unstableFrom {
		r.unstableFrom = from
	}
	if from <= r.stable {
		r.stable = from - 1
	}
}

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// Tick advances logical time by one tick.
func (r *Raft) Tick() {
	switch r.role {
	case Leader:
		r.heartbeatElapsed++
		r.electionElapsed++
		if r.cfg.CheckQuorum && r.electionElapsed >= r.cfg.ElectionTicks {
			r.electionElapsed = 0
			active := 0
			for id, pr := range r.prs {
				if id == r.id || pr.RecentActive {
					active++
				}
				pr.RecentActive = false
			}
			if active < r.quorum() {
				r.becomeFollower(r.term, None)
				return
			}
		}
		if r.heartbeatElapsed >= r.cfg.HeartbeatTicks {
			r.heartbeatElapsed = 0
			r.heartbeat()
		}
	default:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedTimeout {
			r.campaign()
		}
	}
}

// Propose appends a command if this node is the leader. It returns the
// entry's index and term; the command is committed only if an entry with
// exactly this (index, term) is later returned in CommittedEntries.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if r.role != Leader {
		return 0, 0, &NotLeaderError{Leader: r.lead}
	}
	if r.log.lastIndex()-r.commit >= uint64(r.cfg.MaxUncommitted) {
		return 0, 0, ErrProposalDropped
	}
	r.appendEntries(Entry{Type: EntryNormal, Data: data})
	r.bcastAppend()
	return r.log.lastIndex(), r.term, nil
}

func (r *Raft) bcastAppend() {
	for _, p := range r.peers {
		if p != r.id && !r.prs[p].Waiting {
			r.sendAppend(p)
		}
	}
}

// heartbeat sends an AppendEntries to every follower, replacing any
// outstanding request (stale replies are then recognised by ReqID).
func (r *Raft) heartbeat() {
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		pr := r.prs[p]
		if pr.PendingSnapshot != 0 {
			r.send(Message{Type: MsgHeartbeat, To: p})
			continue
		}
		r.sendAppend(p)
	}
}

func (r *Raft) sendAppend(to NodeID) {
	pr := r.prs[to]
	if pr.PendingSnapshot != 0 {
		return
	}
	if pr.Next <= r.log.snapIndex {
		// The entries the follower needs were compacted: send a snapshot.
		pr.PendingSnapshot = r.log.snapIndex
		pr.Waiting = true
		r.send(Message{Type: MsgSnap, To: to, Snapshot: SnapshotMeta{Index: r.log.snapIndex, Term: r.log.snapTerm}, Commit: r.commit})
		return
	}
	prev := pr.Next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		panic(fmt.Sprintf("raft: no term for prev index %d", prev))
	}
	var ents []Entry
	size := 0
	for i := pr.Next; i <= r.log.lastIndex() && len(ents) < r.cfg.MaxAppendEntries; i++ {
		e := r.log.ents[i-r.log.snapIndex-1]
		if len(ents) > 0 && size+len(e.Data) > r.cfg.MaxAppendBytes {
			break
		}
		size += len(e.Data)
		ents = append(ents, e)
	}
	r.reqID++
	pr.inflightID = r.reqID
	pr.Waiting = true
	r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: r.commit, ReqID: r.reqID})
}

// Step processes a received message.
func (r *Raft) Step(m Message) {
	if !r.isPeer(m.From) || m.From == r.id || m.To != r.id {
		return // unknown, self-addressed or misrouted messages are ignored
	}
	switch {
	case m.Term > r.term:
		switch m.Type {
		case MsgApp, MsgSnap, MsgHeartbeat:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, None)
		}
	case m.Term < r.term:
		// Tell a stale leader or candidate about the newer term so it steps
		// down; ignore stale responses.
		switch m.Type {
		case MsgApp, MsgSnap:
			r.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index, ReqID: m.ReqID})
		case MsgVote:
			r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}
	switch m.Type {
	case MsgVote:
		r.handleVote(m)
	case MsgVoteResp:
		if r.role != Candidate {
			return
		}
		if _, dup := r.votes[m.From]; dup {
			return
		}
		r.votes[m.From] = !m.Reject
		if r.countVotes(true) >= r.quorum() {
			r.becomeLeader()
		} else if r.countVotes(false) >= r.quorum() {
			r.becomeFollower(r.term, None)
		}
	case MsgApp:
		r.followLeader(m.From)
		r.handleAppend(m)
	case MsgHeartbeat:
		r.followLeader(m.From)
	case MsgSnap:
		r.followLeader(m.From)
		r.handleSnapshot(m)
	case MsgAppResp:
		if r.role == Leader {
			r.handleAppResp(m)
		}
	}
}

func (r *Raft) followLeader(from NodeID) {
	if r.role == Leader {
		// Two leaders in one term would violate election safety.
		panic(fmt.Sprintf("raft: node %d is leader of term %d and received a leader message from %d", r.id, r.term, from))
	}
	if r.role == Candidate {
		r.becomeFollower(r.term, from)
	}
	r.lead = from
	r.electionElapsed = 0
}

func (r *Raft) handleVote(m Message) {
	upToDate := m.LogTerm > r.log.lastTerm() || (m.LogTerm == r.log.lastTerm() && m.Index >= r.log.lastIndex())
	canVote := r.vote == None || r.vote == m.From
	if canVote && upToDate && r.role != Leader {
		r.vote = m.From
		r.resetElectionTimer() // granting a vote resets the timer; rejecting does not
		r.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
}

func (r *Raft) handleAppend(m Message) {
	if m.Index < r.commit {
		// Everything up to our commit index is known to match the leader.
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.commit, ReqID: m.ReqID})
		return
	}
	if !r.log.matchTerm(m.Index, m.LogTerm) {
		hint := r.log.lastIndex()
		if m.Index <= hint {
			// Skip back over the whole conflicting term.
			t, _ := r.log.term(m.Index)
			hint = m.Index - 1
			for hint > r.commit {
				if ht, ok := r.log.term(hint); !ok || ht != t {
					break
				}
				hint--
			}
		}
		r.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index, RejectHint: hint, ReqID: m.ReqID})
		return
	}
	lastNew := m.Index + uint64(len(m.Entries))
	for i, e := range m.Entries {
		t, ok := r.log.term(e.Index)
		if ok && t == e.Term {
			continue // already present: never truncate matching entries
		}
		if ok && e.Index <= r.commit {
			panic(fmt.Sprintf("raft: node %d asked to overwrite committed entry %d", r.id, e.Index))
		}
		r.log.truncateAppend(append([]Entry(nil), m.Entries[i:]...))
		r.markUnstable(e.Index)
		break
	}
	if c := min(m.Commit, lastNew); c > r.commit {
		r.commit = c
	}
	r.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew, ReqID: m.ReqID})
}

func (r *Raft) handleAppResp(m Message) {
	pr := r.prs[m.From]
	pr.RecentActive = true
	if m.Reject {
		// A rejection is current if it answers the outstanding request, or if
		// it rejects exactly the current probe position (a heartbeat may have
		// re-issued the same probe under a newer request ID while the reply
		// was in flight; requiring an ID match would livelock whenever the
		// round trip exceeds the heartbeat interval). Anything else is stale.
		// Next never drops below Match+1, so even a misjudged rejection
		// cannot undo acknowledged progress.
		if pr.PendingSnapshot != 0 || (m.ReqID != pr.inflightID && m.Index != pr.Next-1) {
			return
		}
		pr.Next = max(pr.Match+1, min(m.RejectHint+1, pr.Next-1))
		pr.Waiting = false
		r.sendAppend(m.From)
		return
	}
	if m.Index > r.log.lastIndex() {
		return // impossible for a correct follower in this term; ignore
	}
	if m.Index > pr.Match {
		pr.Match = m.Index
	}
	if pr.Next < pr.Match+1 {
		pr.Next = pr.Match + 1
	}
	if pr.PendingSnapshot != 0 && pr.Match >= pr.PendingSnapshot {
		pr.PendingSnapshot = 0
	}
	if m.ReqID == pr.inflightID || pr.PendingSnapshot == 0 {
		pr.Waiting = false
	}
	if r.maybeCommit() {
		r.bcastAppend()
	} else if pr.Next <= r.log.lastIndex() && !pr.Waiting {
		r.sendAppend(m.From)
	}
}

// maybeCommit applies the current-term commit rule: the commit index advances
// to the highest index replicated (durably) on a quorum whose entry has the
// current term. Earlier-term entries commit only indirectly.
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.peers))
	for _, p := range r.peers {
		matches = append(matches, r.prs[p].Match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.quorum()-1]
	if n <= r.commit {
		return false
	}
	if t, ok := r.log.term(n); !ok || t != r.term {
		return false
	}
	r.commit = n
	return true
}

func (r *Raft) handleSnapshot(m Message) {
	s := m.Snapshot
	if s.Index <= r.commit {
		// Stale: we already have everything it covers.
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.commit})
		return
	}
	if r.log.matchTerm(s.Index, s.Term) {
		// Our log already contains the snapshot point: keep the suffix and
		// fast-forward the commit index; entries are applied normally. Only
		// the prefix up to the snapshot point is known to match the leader,
		// so acknowledge exactly that (acknowledging our last index could
		// let the leader count a divergent suffix toward a quorum).
		r.commit = s.Index
		r.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
		return
	}
	r.log.restore(s.Index, s.Term)
	r.commit = s.Index
	r.stable = s.Index
	r.unstableFrom = 0
	r.pendingSnap = &SnapshotMeta{Index: s.Index, Term: s.Term}
	r.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
}

// ReportSnapshot tells a leader whether streaming a snapshot to a follower
// failed (retry later) or finished (await the follower's acknowledgement).
func (r *Raft) ReportSnapshot(to NodeID, ok bool) {
	if r.role != Leader {
		return
	}
	pr := r.prs[to]
	if pr == nil || pr.PendingSnapshot == 0 {
		return
	}
	if ok {
		pr.Next = max(pr.Next, pr.PendingSnapshot+1)
	}
	pr.PendingSnapshot = 0
	pr.Waiting = false
}

// Compact discards log entries up to index after the driver durably stored a
// snapshot covering them. index must not exceed the applied index.
func (r *Raft) Compact(index uint64) error {
	if index > r.applied || index <= r.log.snapIndex {
		return fmt.Errorf("raft: cannot compact to %d (snapshot %d, applied %d)", index, r.log.snapIndex, r.applied)
	}
	r.log.compact(index)
	return nil
}

func (r *Raft) hardState() HardState { return HardState{Term: r.term, Vote: r.vote, Commit: r.commit} }

// HasReady reports whether Ready would return work.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || r.unstableFrom != 0 || r.pendingSnap != nil ||
		r.hardState() != r.hsPersisted || r.committedEnd() > r.applied
}

func (r *Raft) committedEnd() uint64 { return min(r.commit, r.stable) }

// Ready returns pending work. The caller must process it and call Advance
// before calling Ready again.
func (r *Raft) Ready() Ready {
	rd := Ready{Messages: r.msgs, Snapshot: r.pendingSnap, Role: r.role, Leader: r.lead}
	r.msgs = nil
	if hs := r.hardState(); hs != r.hsPersisted {
		rd.HardState, rd.HardStateChanged = hs, true
	}
	if r.unstableFrom > r.log.lastIndex() {
		r.unstableFrom = 0 // nothing left to persist (defensive: avoids a Ready livelock)
	}
	if r.unstableFrom != 0 {
		rd.Entries = r.log.slice(r.unstableFrom, r.log.lastIndex()+1)
	}
	if end := r.committedEnd(); end > r.applied && r.pendingSnap == nil {
		rd.CommittedEntries = r.log.slice(r.applied+1, end+1)
	}
	return rd
}

// Advance acknowledges that rd was fully processed: entries and hard state
// are durable, messages sent and committed entries applied.
func (r *Raft) Advance(rd Ready) {
	if rd.HardStateChanged {
		r.hsPersisted = rd.HardState
	}
	if rd.Snapshot != nil {
		r.applied = max(r.applied, rd.Snapshot.Index)
		r.pendingSnap = nil
	}
	if n := len(rd.Entries); n > 0 {
		last := rd.Entries[n-1].Index
		// Entries may have been truncated after this Ready was produced; only
		// the prefix that is still in our log is durable.
		if t, ok := r.log.term(last); ok && t == rd.Entries[n-1].Term && r.unstableFrom >= rd.Entries[0].Index {
			r.stable = max(r.stable, last)
			if r.unstableFrom <= last {
				r.unstableFrom = 0
				if last < r.log.lastIndex() {
					r.unstableFrom = last + 1
				}
			}
		}
	}
	if n := len(rd.CommittedEntries); n > 0 {
		r.applied = rd.CommittedEntries[n-1].Index
	}
	if r.role == Leader {
		r.prs[r.id].Match = r.stable
		if r.maybeCommit() {
			r.bcastAppend()
		}
	}
}

// Status returns a diagnostic snapshot.
func (r *Raft) Status() Status {
	s := Status{ID: r.id, Role: r.role, Term: r.term, Vote: r.vote, Leader: r.lead, Commit: r.commit, Applied: r.applied,
		LastIndex: r.log.lastIndex(), LastTerm: r.log.lastTerm(), SnapIndex: r.log.snapIndex, StableIndex: r.stable}
	if r.role == Leader {
		s.Progress = map[NodeID]Progress{}
		for id, pr := range r.prs {
			s.Progress[id] = *pr
		}
	}
	return s
}

// Term returns the current term.
func (r *Raft) Term() uint64 { return r.term }

// Role returns the current role.
func (r *Raft) Role() Role { return r.role }

// Leader returns the known leader (None if unknown).
func (r *Raft) Leader() NodeID { return r.lead }

// LogTerm returns the term of entry i if known (for tests and invariants).
func (r *Raft) LogTerm(i uint64) (uint64, bool) { return r.log.term(i) }

// Entries returns a copy of the in-memory log entries in [lo, hi).
func (r *Raft) Entries(lo, hi uint64) []Entry { return r.log.slice(lo, hi) }

// SnapshotIndex returns the current log start boundary.
func (r *Raft) SnapshotIndex() uint64 { return r.log.snapIndex }
