// Package simulator is a single-process discrete-event simulator for the
// real Raft core and node driver: virtual time, a seeded RNG, per-link
// delay/drop/duplication/reordering, partitions (including one-way),
// crashes and restarts with a separate durable-state model. Event ordering
// is fully deterministic for a given seed and configuration: ties in time
// are broken by a monotonically increasing sequence number.
//
// Results produced here are simulation evidence, distinct from real-process
// tests.
package simulator

import (
	"container/heap"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"sort"

	"github.com/M-amir1998/DistributedKV/internal/node"
	"github.com/M-amir1998/DistributedKV/internal/raft"
	"github.com/M-amir1998/DistributedKV/internal/raftstore"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

// Config parameterizes a simulation.
type Config struct {
	Nodes          int
	Seed           int64
	TickMs         int64
	ElectionTicks  int
	HeartbeatTicks int
	CheckQuorum    bool
	MinDelayMs     int64
	MaxDelayMs     int64
	DropProb       float64
	DupProb        float64
	MaxUncommitted int
	// NewStateMachine builds a node's state machine; nil uses a recording
	// machine that keeps applied entries in memory (volatile).
	NewStateMachine func(id raft.NodeID) StateMachine
	// FileStore runs every node on the real file-backed raftstore over an
	// in-memory crash-model filesystem; a crash is then a power loss that
	// discards unsynced bytes (with torn tails). False uses MemStore.
	FileStore bool
	// SegmentBytes for FileStore mode (small values exercise checkpoints).
	SegmentBytes int64
	// SaveCrashProb (FileStore mode) kills the node part-way through a
	// persistence call with this probability: the filesystem fails from a
	// random operation onwards, the node stops, and power loss keeps a
	// random prefix of the unsynced bytes.
	SaveCrashProb float64
}

// DurableStore is the durable Raft state of a simulated node.
type DurableStore interface {
	node.LogStore
	InitialState() raft.InitialState
	HardState() raft.HardState
}

// StateMachine is a simulated application. DurableApplied reports the index
// that survives a crash (0 for volatile machines). Reset discards volatile
// state on crash.
type StateMachine interface {
	node.StateMachine
	DurableApplied() uint64
	Crash()
}

// DefaultConfig returns a 3-node configuration with mild network noise.
func DefaultConfig(seed int64) Config {
	return Config{Nodes: 3, Seed: seed, TickMs: 10, ElectionTicks: 10, HeartbeatTicks: 2, CheckQuorum: true,
		MinDelayMs: 1, MaxDelayMs: 8, DropProb: 0.01, DupProb: 0.01}
}

type eventKind uint8

const (
	evTick eventKind = iota
	evDeliver
	evFunc
)

type event struct {
	at   int64
	seq  uint64
	kind eventKind
	node raft.NodeID
	inc  int
	msg  raft.Message
	fn   func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// Node is one simulated voter.
type Node struct {
	ID          raft.NodeID
	Raft        *raft.Raft
	Store       DurableStore
	fs          *vfs.Mem
	file        *raftstore.FileStore
	SM          StateMachine
	Alive       bool
	Incarnation int
	drv         *node.Driver
	lastCommit  uint64
	lastApplied uint64
}

// Sim is a simulation instance.
type Sim struct {
	cfg     Config
	rng     *rand.Rand
	Now     int64
	seq     uint64
	q       eventQueue
	Nodes   map[raft.NodeID]*Node
	IDs     []raft.NodeID
	blocked map[[2]raft.NodeID]bool
	Trace   *Trace
	Inv     *Invariants
	// Err holds the first invariant violation or node failure.
	Err   error
	Steps int
}

// New builds a simulation and schedules initial ticks.
func New(cfg Config) *Sim {
	s := &Sim{cfg: cfg, rng: rand.New(rand.NewSource(cfg.Seed)), Nodes: map[raft.NodeID]*Node{},
		blocked: map[[2]raft.NodeID]bool{}, Trace: &Trace{}}
	s.Inv = newInvariants(s)
	for i := 1; i <= cfg.Nodes; i++ {
		id := raft.NodeID(i)
		s.IDs = append(s.IDs, id)
		n := &Node{ID: id}
		if cfg.FileStore {
			n.fs = vfs.NewMem()
		} else {
			n.Store = raftstore.NewMem()
		}
		if cfg.NewStateMachine != nil {
			n.SM = cfg.NewStateMachine(id)
		} else {
			n.SM = newRecordingSM(s, id)
		}
		s.Nodes[id] = n
	}
	for _, id := range s.IDs {
		s.start(id)
	}
	return s
}

func (s *Sim) start(id raft.NodeID) {
	n := s.Nodes[id]
	if n.fs != nil {
		n.fs.Revive()
		fst, err := raftstore.Open(raftstore.Options{FS: n.fs, Dir: "/raft", SegmentBytes: s.cfg.SegmentBytes})
		if err != nil {
			s.fail(fmt.Errorf("node %d: open raft store: %w", id, err))
			return
		}
		n.file, n.Store = fst, fst
	}
	st := n.Store.InitialState()
	applied := max(n.SM.DurableApplied(), st.Snapshot.Index)
	r, err := raft.New(raft.Config{
		ID: id, Peers: s.IDs, ElectionTicks: s.cfg.ElectionTicks, HeartbeatTicks: s.cfg.HeartbeatTicks,
		CheckQuorum: s.cfg.CheckQuorum, MaxUncommitted: s.cfg.MaxUncommitted, Applied: applied,
		Rand: rand.New(rand.NewSource(s.cfg.Seed*7919 + int64(id)*104729 + int64(n.Incarnation))),
	}, st)
	if err != nil {
		s.fail(fmt.Errorf("restart node %d: %w", id, err))
		return
	}
	n.Raft, n.Alive = r, true
	n.lastCommit, n.lastApplied = st.HardState.Commit, applied
	n.drv = &node.Driver{ID: id, Raft: r, Store: &checkedStore{s: s, id: id, inner: n.Store}, SM: n.SM, Net: simSender{s}, Observer: s.Inv}
	s.Trace.add(s.Now, "start", id, r.Term(), 0, fmt.Sprintf("incarnation=%d applied=%d", n.Incarnation, applied))
	// Stagger first ticks deterministically.
	s.schedule(&event{at: s.Now + 1 + s.rng.Int63n(s.cfg.TickMs), kind: evTick, node: id, inc: n.Incarnation})
}

func (s *Sim) schedule(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.q, e)
}

// After runs fn at virtual time now+ms.
func (s *Sim) After(ms int64, fn func()) { s.schedule(&event{at: s.Now + ms, kind: evFunc, fn: fn}) }

func (s *Sim) fail(err error) {
	if s.Err == nil {
		s.Err = err
		s.Trace.add(s.Now, "violation", 0, 0, 0, err.Error())
	}
}

type simSender struct{ s *Sim }

func (ss simSender) Send(msgs []raft.Message) {
	s := ss.s
	for _, m := range msgs {
		if s.blocked[[2]raft.NodeID{m.From, m.To}] || s.rng.Float64() < s.cfg.DropProb {
			s.Trace.add(s.Now, "drop", m.From, m.Term, m.Index, fmt.Sprintf("%v->%d", m.Type, m.To))
			continue
		}
		copies := 1
		if s.rng.Float64() < s.cfg.DupProb {
			copies = 2
		}
		for c := 0; c < copies; c++ {
			delay := s.cfg.MinDelayMs
			if s.cfg.MaxDelayMs > s.cfg.MinDelayMs {
				delay += s.rng.Int63n(s.cfg.MaxDelayMs - s.cfg.MinDelayMs + 1)
			}
			s.schedule(&event{at: s.Now + delay, kind: evDeliver, node: m.To, msg: cloneMsg(m)})
		}
	}
}

func cloneMsg(m raft.Message) raft.Message {
	m.Entries = append([]raft.Entry(nil), m.Entries...)
	return m
}

// Step processes one event. It returns false when no events remain.
func (s *Sim) Step() bool {
	if s.q.Len() == 0 || s.Err != nil {
		return false
	}
	e := heap.Pop(&s.q).(*event)
	s.Now = e.at
	s.Steps++
	switch e.kind {
	case evTick:
		n := s.Nodes[e.node]
		if !n.Alive || n.Incarnation != e.inc {
			return true
		}
		before := n.Raft.Role()
		n.Raft.Tick()
		s.after(n, before)
		s.schedule(&event{at: s.Now + s.cfg.TickMs, kind: evTick, node: e.node, inc: e.inc})
	case evDeliver:
		n := s.Nodes[e.node]
		if !n.Alive {
			return true
		}
		before := n.Raft.Role()
		n.Raft.Step(e.msg)
		s.after(n, before)
	case evFunc:
		e.fn()
	}
	return true
}

func (s *Sim) after(n *Node, before raft.Role) {
	if err := s.process(n); err != nil {
		return
	}
	if r := n.Raft.Role(); r != before {
		s.Trace.add(s.Now, "role", n.ID, n.Raft.Term(), n.Raft.Status().LastIndex, r.String())
		if r == raft.Leader {
			s.Inv.onLeader(n)
		}
	}
	s.Inv.check(n)
}

func (s *Sim) process(n *Node) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("node %d panicked: %v", n.ID, p)
			s.fail(err)
		}
	}()
	if err = n.drv.Process(); err != nil {
		// A persistence failure stops the node (fail-stop), as in the real server.
		s.Trace.add(s.Now, "node-failed", n.ID, n.Raft.Term(), 0, err.Error())
		s.Crash(n.ID)
	}
	return err
}

// RunFor advances virtual time by ms.
func (s *Sim) RunFor(ms int64) {
	end := s.Now + ms
	for s.q.Len() > 0 && s.q[0].at <= end && s.Err == nil {
		s.Step()
	}
	if s.Now < end {
		s.Now = end
	}
}

// RunUntil runs until cond holds or maxMs of virtual time elapse.
func (s *Sim) RunUntil(cond func() bool, maxMs int64) bool {
	end := s.Now + maxMs
	for s.Err == nil {
		if cond() {
			return true
		}
		if s.q.Len() == 0 || s.q[0].at > end {
			return cond()
		}
		s.Step()
	}
	return false
}

// Leader returns the leader with the highest term among live nodes (None
// if there is none). Under partitions, stale leaders may coexist in older
// terms; LeaderOf reports per-node views.
func (s *Sim) Leader() raft.NodeID {
	var best raft.NodeID
	var term uint64
	for _, id := range s.IDs {
		n := s.Nodes[id]
		if n.Alive && n.Raft.Role() == raft.Leader && n.Raft.Term() >= term {
			best, term = id, n.Raft.Term()
		}
	}
	return best
}

// Propose submits data to node id (which must believe it is leader).
func (s *Sim) Propose(id raft.NodeID, data []byte) (index, term uint64, err error) {
	n := s.Nodes[id]
	if !n.Alive {
		return 0, 0, errors.New("simulator: node down")
	}
	before := n.Raft.Role()
	index, term, err = n.Raft.Propose(data)
	if err == nil {
		s.Trace.add(s.Now, "propose", id, term, index, fmt.Sprintf("hash=%x", hashData(data)))
	}
	s.after(n, before)
	return index, term, err
}

// Partition splits nodes into groups that cannot communicate.
func (s *Sim) Partition(groups ...[]raft.NodeID) {
	s.blocked = map[[2]raft.NodeID]bool{}
	group := map[raft.NodeID]int{}
	for g, ids := range groups {
		for _, id := range ids {
			group[id] = g
		}
	}
	for _, a := range s.IDs {
		for _, b := range s.IDs {
			if a != b && group[a] != group[b] {
				s.blocked[[2]raft.NodeID{a, b}] = true
			}
		}
	}
	s.Trace.add(s.Now, "partition", 0, 0, 0, fmt.Sprint(groups))
}

// BlockLink blocks messages from a to b only (one-way partition).
func (s *Sim) BlockLink(a, b raft.NodeID) {
	s.blocked[[2]raft.NodeID{a, b}] = true
	s.Trace.add(s.Now, "block-link", a, 0, 0, fmt.Sprintf("->%d", b))
}

// Heal removes all partitions.
func (s *Sim) Heal() {
	s.blocked = map[[2]raft.NodeID]bool{}
	s.Trace.add(s.Now, "heal", 0, 0, 0, "")
}

// Crash stops a node: volatile Raft state and its volatile state machine are
// lost; its MemStore (durable state) survives. Messages in flight to it are
// dropped if they arrive while it is down, but delivered to a restarted
// incarnation (old messages reaching a new incarnation is a case Raft must
// tolerate).
func (s *Sim) Crash(id raft.NodeID) {
	n := s.Nodes[id]
	if !n.Alive {
		return
	}
	n.Alive = false
	n.Incarnation++
	n.SM.Crash()
	if n.fs != nil {
		n.fs.Crash(vfs.CrashOptions{TornTail: true, Rand: rand.New(rand.NewSource(s.rng.Int63()))})
		n.file, n.Store = nil, nil
	}
	s.Trace.add(s.Now, "crash", id, n.Raft.Term(), 0, "")
}

// Restart recovers a crashed node from its durable state.
func (s *Sim) Restart(id raft.NodeID) {
	if s.Nodes[id].Alive {
		return
	}
	s.start(id)
}

// SetNetwork changes link noise.
func (s *Sim) SetNetwork(minDelay, maxDelay int64, drop, dup float64) {
	s.cfg.MinDelayMs, s.cfg.MaxDelayMs, s.cfg.DropProb, s.cfg.DupProb = minDelay, maxDelay, drop, dup
}

func hashData(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

// checkedStore wraps the durable store to validate durable-state invariants.
type checkedStore struct {
	s     *Sim
	id    raft.NodeID
	inner DurableStore
}

func (c *checkedStore) Save(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error {
	n := c.s.Nodes[c.id]
	killed := false
	if n.fs != nil && c.s.cfg.SaveCrashProb > 0 && c.s.rng.Float64() < c.s.cfg.SaveCrashProb {
		n.fs.KillAfter(1 + c.s.rng.Intn(3))
		killed = true
	}
	err := c.inner.Save(hs, ents, snap)
	if killed {
		n.fs.Revive()
		if err != nil {
			c.s.Trace.add(c.s.Now, "killed-during-save", c.id, 0, 0, "")
			return err // the driver stops the node; Crash models power loss
		}
	}
	if err != nil {
		c.s.fail(fmt.Errorf("node %d durable state: %w", c.id, err))
		return err
	}
	if hs != nil {
		c.s.Trace.add(c.s.Now, "persist-hs", c.id, hs.Term, hs.Commit, fmt.Sprintf("vote=%d", hs.Vote))
	}
	if len(ents) > 0 {
		c.s.Trace.add(c.s.Now, "persist-entries", c.id, ents[len(ents)-1].Term, ents[len(ents)-1].Index, fmt.Sprintf("from=%d n=%d", ents[0].Index, len(ents)))
	}
	return nil
}

// recordingSM is a volatile state machine that records applied entries.
type recordingSM struct {
	s       *Sim
	id      raft.NodeID
	applied []raft.Entry
	last    uint64
}

func newRecordingSM(s *Sim, id raft.NodeID) *recordingSM { return &recordingSM{s: s, id: id} }

func (m *recordingSM) Apply(ents []raft.Entry) error {
	for _, e := range ents {
		if e.Index != m.last+1 {
			m.s.fail(fmt.Errorf("node %d applied index %d after %d (gap or repeat)", m.id, e.Index, m.last))
			return nil
		}
		m.last = e.Index
		m.applied = append(m.applied, e)
		m.s.Inv.onApply(m.id, e)
	}
	return nil
}

func (m *recordingSM) InstallSnapshot(meta raft.SnapshotMeta) error {
	m.last = meta.Index
	return nil
}
func (m *recordingSM) DurableApplied() uint64 { return 0 }
func (m *recordingSM) Crash()                 { m.applied, m.last = nil, 0 }

// Applied returns the data of entries applied by a node's recording state
// machine (normal entries only).
func (s *Sim) Applied(id raft.NodeID) [][]byte {
	sm, ok := s.Nodes[id].SM.(*recordingSM)
	if !ok {
		return nil
	}
	var out [][]byte
	for _, e := range sm.applied {
		if e.Type == raft.EntryNormal {
			out = append(out, e.Data)
		}
	}
	return out
}

// SortedIDs returns node IDs in order.
func (s *Sim) SortedIDs() []raft.NodeID {
	ids := append([]raft.NodeID(nil), s.IDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
