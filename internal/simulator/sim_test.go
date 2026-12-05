package simulator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

func electedLeader(s *Sim) func() bool {
	return func() bool { return s.Leader() != raft.None }
}

func TestElectionConvergesAcrossSeeds(t *testing.T) {
	var maxElect int64
	for seed := int64(1); seed <= 100; seed++ {
		s := New(DefaultConfig(seed))
		if !s.RunUntil(electedLeader(s), 5000) {
			t.Fatalf("seed %d: no leader after 5s virtual time (err=%v)", seed, s.Err)
		}
		maxElect = max(maxElect, s.Now)
		s.RunFor(2000)
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
		if err := s.Inv.CheckLogPrefixes(); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
	}
	t.Logf("worst first-election time over 100 seeds: %d ms virtual", maxElect)
}

func TestDeterministicReplay(t *testing.T) {
	run := func() []byte {
		s := New(DefaultConfig(42))
		s.RunFor(1000)
		s.Crash(s.Leader())
		s.RunFor(2000)
		var buf bytes.Buffer
		if err := s.Trace.WriteJSONL(&buf); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	a, b := run(), run()
	if !bytes.Equal(a, b) {
		t.Fatal("same seed produced different traces")
	}
	if len(a) == 0 {
		t.Fatal("empty trace")
	}
}

func TestLeaderCrashTriggersReelection(t *testing.T) {
	for seed := int64(1); seed <= 30; seed++ {
		s := New(DefaultConfig(seed))
		s.RunUntil(electedLeader(s), 5000)
		old := s.Leader()
		oldTerm := s.Nodes[old].Raft.Term()
		s.Crash(old)
		ok := s.RunUntil(func() bool {
			l := s.Leader()
			return l != raft.None && l != old
		}, 5000)
		if !ok {
			t.Fatalf("seed %d: no re-election (err=%v)", seed, s.Err)
		}
		if nt := s.Nodes[s.Leader()].Raft.Term(); nt <= oldTerm {
			t.Fatalf("seed %d: new leader term %d not above %d", seed, nt, oldTerm)
		}
		s.Restart(old)
		s.RunFor(3000)
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
		if s.Nodes[old].Raft.Role() == raft.Leader && s.Nodes[old].Raft.Term() <= oldTerm {
			t.Fatalf("seed %d: restarted node resumed stale leadership", seed)
		}
	}
}

func TestPartitionedLeaderStepsDownAndMajorityElects(t *testing.T) {
	for seed := int64(1); seed <= 30; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Nodes = 5
		s := New(cfg)
		s.RunUntil(electedLeader(s), 5000)
		old := s.Leader()
		var rest []raft.NodeID
		for _, id := range s.IDs {
			if id != old {
				rest = append(rest, id)
			}
		}
		s.Partition([]raft.NodeID{old, rest[0]}, rest[1:])
		ok := s.RunUntil(func() bool {
			// The minority side must lose leadership (CheckQuorum) and the
			// majority side must elect a leader in a higher term.
			if s.Nodes[old].Raft.Role() == raft.Leader {
				return false
			}
			for _, id := range rest[1:] {
				if s.Nodes[id].Raft.Role() == raft.Leader {
					return true
				}
			}
			return false
		}, 10000)
		if !ok {
			t.Fatalf("seed %d: partition did not resolve (err=%v)", seed, s.Err)
		}
		s.Heal()
		s.RunFor(3000)
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
		if s.Leader() == raft.None {
			t.Fatalf("seed %d: no leader after heal", seed)
		}
	}
}

func TestDurableTermAndVoteSurviveCrashes(t *testing.T) {
	s := New(DefaultConfig(7))
	s.RunUntil(electedLeader(s), 5000)
	for round := 0; round < 20; round++ {
		before := map[raft.NodeID]raft.HardState{}
		for _, id := range s.IDs {
			before[id] = s.Nodes[id].Store.HardState()
			s.Crash(id)
		}
		for _, id := range s.IDs {
			s.Restart(id)
			if got := s.Nodes[id].Raft.Status(); got.Term != before[id].Term || got.Vote != before[id].Vote {
				t.Fatalf("node %d restarted with %d/%d, durable %d/%d", id, got.Term, got.Vote, before[id].Term, before[id].Vote)
			}
		}
		s.RunUntil(electedLeader(s), 5000)
		if s.Err != nil {
			t.Fatal(s.Err)
		}
	}
}

func TestRandomFaultsKeepElectionSafety(t *testing.T) {
	var terms, applies, crashes, checks int
	defer func() {
		t.Logf("40 seeds: %d leader terms, %d committed entries first-applied, %d crashes, %d invariant checks", terms, applies, crashes, checks)
		// Guard against a vacuous run: the faults must actually exercise
		// re-elections and commits.
		if terms < 200 || applies < 200 || crashes < 100 {
			t.Errorf("scenario too weak: terms=%d applies=%d crashes=%d", terms, applies, crashes)
		}
	}()
	for seed := int64(1); seed <= 40; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Nodes = 5
		cfg.DropProb, cfg.DupProb, cfg.MaxDelayMs = 0.1, 0.05, 40
		s := New(cfg)
		r := s.rng
		for step := 0; step < 150 && s.Err == nil; step++ {
			id := s.IDs[r.Intn(len(s.IDs))]
			switch r.Intn(5) {
			case 0:
				s.Crash(id)
			case 1:
				s.Restart(id)
			case 2:
				a, b := s.IDs[r.Intn(len(s.IDs))], s.IDs[r.Intn(len(s.IDs))]
				if a != b {
					s.BlockLink(a, b)
				}
			case 3:
				s.Heal()
			case 4:
				if l := s.Leader(); l != raft.None {
					_, _, _ = s.Propose(l, []byte(fmt.Sprintf("cmd-%d-%d", seed, step)))
				}
			}
			s.RunFor(int64(50 + r.Intn(400)))
		}
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
		if err := s.Inv.CheckLogPrefixes(); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		terms += len(s.Inv.leaders)
		applies += len(s.Inv.applied)
		crashes += s.Trace.Count("crash")
		checks += s.Inv.Checks
	}
}

func TestInvariantCheckerDetectsViolations(t *testing.T) {
	s := New(DefaultConfig(1))
	s.Inv.recordEntry(1, raft.Entry{Index: 5, Term: 2, Data: []byte("a")})
	s.Inv.recordEntry(2, raft.Entry{Index: 5, Term: 2, Data: []byte("b")})
	if s.Err == nil || !strings.Contains(s.Err.Error(), "log matching") {
		t.Fatalf("conflicting entries not detected: %v", s.Err)
	}

	s = New(DefaultConfig(1))
	s.Inv.onApply(1, raft.Entry{Index: 3, Term: 1, Data: []byte("a")})
	s.Inv.onApply(2, raft.Entry{Index: 3, Term: 2, Data: []byte("a")})
	if s.Err == nil || !strings.Contains(s.Err.Error(), "state machine safety") {
		t.Fatalf("divergent apply not detected: %v", s.Err)
	}

	s = New(DefaultConfig(1))
	s.RunUntil(electedLeader(s), 5000)
	l := s.Nodes[s.Leader()]
	s.Inv.leaders[l.Raft.Term()] = l.ID%3 + 1 // pretend another node led this term
	s.Inv.onLeader(l)
	if s.Err == nil || !strings.Contains(s.Err.Error(), "election safety") {
		t.Fatalf("double leader not detected: %v", s.Err)
	}

	s = New(DefaultConfig(1))
	s.RunUntil(electedLeader(s), 5000)
	l = s.Nodes[s.Leader()]
	s.Inv.applied[999] = entryKey{999, l.Raft.Term()}
	s.Inv.onLeader(l)
	if s.Err == nil || !strings.Contains(s.Err.Error(), "leader completeness") {
		t.Fatalf("missing committed entry not detected: %v", s.Err)
	}
}

func TestDurableStateRegressionRejected(t *testing.T) {
	s := New(DefaultConfig(1))
	s.RunUntil(electedLeader(s), 5000)
	n := s.Nodes[1]
	hs := n.Store.HardState()
	bad := raft.HardState{Term: hs.Term - 1}
	if err := n.Store.Save(&bad, nil, nil); err == nil {
		t.Fatal("term regression accepted")
	}
	if hs.Vote != raft.None {
		other := raft.HardState{Term: hs.Term, Vote: hs.Vote%3 + 1}
		if err := n.Store.Save(&other, nil, nil); err == nil {
			t.Fatal("vote change within a term accepted")
		}
	}
}

func TestTraceIsJSONLWithoutPayloads(t *testing.T) {
	s := New(DefaultConfig(3))
	s.RunUntil(electedLeader(s), 5000)
	secret := "super-secret-value"
	if _, _, err := s.Propose(s.Leader(), []byte(secret)); err != nil {
		t.Fatal(err)
	}
	s.RunFor(500)
	var buf bytes.Buffer
	if err := s.Trace.WriteJSONL(&buf); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), secret) {
		t.Fatal("trace leaked a command payload")
	}
	for i, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var ev TraceEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
	}
	if s.Trace.Count("role") == 0 || s.Trace.Count("first-apply") == 0 {
		t.Fatal("trace lacks role or apply events")
	}
}

// TestSlowNetworkCatchUp covers round trips longer than the heartbeat
// interval: append rejections must still move the follower's Next back
// (a reject for an older request ID that echoes the current probe position
// is not stale).
func TestSlowNetworkCatchUp(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		cfg := DefaultConfig(seed)
		cfg.MinDelayMs, cfg.MaxDelayMs, cfg.DropProb, cfg.DupProb = 15, 25, 0, 0
		cfg.ElectionTicks = 20
		s := New(cfg)
		if !s.RunUntil(electedLeader(s), 10000) {
			t.Fatalf("seed %d: no leader", seed)
		}
		l := s.Leader()
		var lagger raft.NodeID
		for _, id := range s.IDs {
			if id != l {
				lagger = id
				break
			}
		}
		var others []raft.NodeID
		for _, id := range s.IDs {
			if id != lagger {
				others = append(others, id)
			}
		}
		s.Partition([]raft.NodeID{lagger}, others)
		for i := 0; i < 30; i++ {
			_, _, _ = s.Propose(s.Leader(), []byte(fmt.Sprintf("c%d", i)))
			s.RunFor(10)
		}
		s.RunFor(500)
		s.Heal()
		s.RunFor(200)
		target := s.Nodes[l].Raft.Status().Commit
		ok := s.RunUntil(func() bool { return s.Nodes[lagger].Raft.Status().Applied >= target }, 20000)
		if !ok {
			t.Fatalf("seed %d: lagging follower stuck at applied=%d (target %d, next=%+v)", seed,
				s.Nodes[lagger].Raft.Status().Applied, target, s.Nodes[s.Leader()].Raft.Status().Progress[lagger])
		}
		if s.Err != nil {
			t.Fatal(s.Err)
		}
	}
}

type proposal struct {
	index, term uint64
	data        string
}

// committed reports whether (index, term) was applied anywhere: the point at
// which a client would have been told "success".
func committed(s *Sim, p proposal) bool {
	k, ok := s.Inv.applied[p.index]
	return ok && k.term == p.term
}

// quiesce heals the network, restarts every node, removes noise and runs
// until all nodes applied the highest committed index.
func quiesce(t *testing.T, s *Sim, seed int64) {
	t.Helper()
	s.Heal()
	s.SetNetwork(1, 8, 0, 0)
	s.cfg.SaveCrashProb = 0
	for _, id := range s.IDs {
		s.Restart(id)
	}
	ok := s.RunUntil(func() bool {
		l := s.Leader()
		if l == raft.None {
			return false
		}
		c := s.Nodes[l].Raft.Status().Commit
		for _, id := range s.IDs {
			if st := s.Nodes[id].Raft.Status(); st.Applied < c || st.Term != s.Nodes[l].Raft.Term() {
				return false
			}
		}
		return true
	}, 30000)
	if !ok || s.Err != nil {
		for _, id := range s.IDs {
			n := s.Nodes[id]
			if n.Raft != nil {
				t.Logf("node %d alive=%v status=%+v", id, n.Alive, n.Raft.Status())
			}
		}
		t.Fatalf("seed %d: cluster did not converge (err=%v)", seed, s.Err)
	}
}

// commitWorkload runs crashes, restarts, random 2/3 partitions, heals and
// proposals on every self-believed leader, then quiesces and checks that
// every committed proposal is applied, identically, by every node.
func commitWorkload(t *testing.T, cfg Config, steps int) (total, acked int, s *Sim) {
	t.Helper()
	seed := cfg.Seed
	s = New(cfg)
	r := s.rng
	var props []proposal
	for step := 0; step < steps && s.Err == nil; step++ {
		switch r.Intn(6) {
		case 0:
			s.Crash(s.IDs[r.Intn(len(s.IDs))])
		case 1:
			s.Restart(s.IDs[r.Intn(len(s.IDs))])
		case 2:
			perm := r.Perm(len(s.IDs))
			var a, b []raft.NodeID
			for i, p := range perm {
				if i < 2 {
					a = append(a, s.IDs[p])
				} else {
					b = append(b, s.IDs[p])
				}
			}
			s.Partition(a, b)
		case 3:
			s.Heal()
		default:
			for _, id := range s.IDs { // propose on every self-believed leader
				n := s.Nodes[id]
				if n.Alive && n.Raft.Role() == raft.Leader {
					d := fmt.Sprintf("s%d-%d-%d", seed, step, id)
					if idx, term, err := s.Propose(id, []byte(d)); err == nil {
						props = append(props, proposal{idx, term, d})
					}
				}
			}
		}
		s.RunFor(int64(20 + r.Intn(300)))
	}
	if s.Err != nil {
		t.Fatalf("seed %d: %v", seed, s.Err)
	}
	quiesce(t, s, seed)
	for _, p := range props {
		total++
		if !committed(s, p) {
			continue
		}
		acked++
		for _, id := range s.IDs {
			found := false
			for _, d := range s.Applied(id) {
				if string(d) == p.data {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("seed %d: committed %q (index %d term %d) missing on node %d", seed, p.data, p.index, p.term, id)
			}
		}
	}
	ref := s.Applied(s.IDs[0])
	for _, id := range s.IDs[1:] {
		got := s.Applied(id)
		if len(got) != len(ref) {
			t.Fatalf("seed %d: node %d applied %d commands, node %d applied %d", seed, id, len(got), s.IDs[0], len(ref))
		}
		for i := range ref {
			if string(got[i]) != string(ref[i]) {
				t.Fatalf("seed %d: node %d command %d differs", seed, id, i)
			}
		}
	}
	return total, acked, s
}

// TestCommittedEntriesSurviveFaults: every proposal that committed (was
// applied anywhere) under crashes, partitions and message loss is eventually
// applied, identically, by every node; nothing else is.
func TestCommittedEntriesSurviveFaults(t *testing.T) {
	total, acked := 0, 0
	for seed := int64(1); seed <= 30; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Nodes = 5
		cfg.DropProb, cfg.DupProb, cfg.MaxDelayMs = 0.05, 0.05, 30
		tt, a, _ := commitWorkload(t, cfg, 120)
		total, acked = total+tt, acked+a
	}
	t.Logf("30 seeds: %d proposals, %d committed, %d lost before commit (never acknowledged)", total, acked, total-acked)
	if acked < 300 || total == acked {
		t.Errorf("scenario too weak: total=%d acked=%d", total, acked)
	}
}

// TestFileStoreClusterSurvivesPowerLoss runs the same workload with every
// node on the file-backed raftstore (crash-model filesystem, small segments
// so checkpoints happen), crashes modelled as power loss with torn tails,
// and some crashes injected part-way through a persistence call.
func TestFileStoreClusterSurvivesPowerLoss(t *testing.T) {
	total, acked, kills := 0, 0, 0
	for seed := int64(1); seed <= 20; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Nodes = 5
		cfg.DropProb, cfg.DupProb, cfg.MaxDelayMs = 0.05, 0.05, 30
		cfg.FileStore, cfg.SegmentBytes, cfg.SaveCrashProb = true, 2048, 0.01
		tt, a, s := commitWorkload(t, cfg, 120)
		total, acked, kills = total+tt, acked+a, kills+s.Trace.Count("killed-during-save")
	}
	t.Logf("20 seeds (file store): %d proposals, %d committed, %d kills during persistence", total, acked, kills)
	if acked < 200 || kills < 20 {
		t.Errorf("scenario too weak: acked=%d kills=%d", acked, kills)
	}
}

// TestMinorityLeaderProposalsNeverCommit: an isolated old leader accepts
// proposals into its log until CheckQuorum demotes it; none of them may ever
// commit, and they are discarded after the partition heals.
func TestMinorityLeaderProposalsNeverCommit(t *testing.T) {
	for seed := int64(1); seed <= 30; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Nodes = 5
		s := New(cfg)
		s.RunUntil(electedLeader(s), 5000)
		old := s.Leader()
		var other raft.NodeID
		var majority []raft.NodeID
		for _, id := range s.IDs {
			if id == old {
				continue
			}
			if other == raft.None {
				other = id
			} else {
				majority = append(majority, id)
			}
		}
		s.Partition([]raft.NodeID{old, other}, majority)
		var minority []proposal
		for i := 0; i < 5; i++ {
			d := fmt.Sprintf("minority-%d-%d", seed, i)
			idx, term, err := s.Propose(old, []byte(d))
			if err != nil {
				t.Fatalf("seed %d: old leader rejected proposal immediately: %v", seed, err)
			}
			minority = append(minority, proposal{idx, term, d})
			s.RunFor(5)
		}
		s.RunUntil(func() bool {
			for _, id := range majority {
				if s.Nodes[id].Raft.Role() == raft.Leader {
					return true
				}
			}
			return false
		}, 10000)
		for _, id := range majority {
			if s.Nodes[id].Raft.Role() == raft.Leader {
				for i := 0; i < 5; i++ {
					s.Propose(id, []byte(fmt.Sprintf("majority-%d-%d", seed, i)))
					s.RunFor(10)
				}
			}
		}
		quiesce(t, s, seed)
		for _, p := range minority {
			if committed(s, p) {
				t.Fatalf("seed %d: minority proposal %q committed", seed, p.data)
			}
			for _, id := range s.IDs {
				for _, d := range s.Applied(id) {
					if string(d) == p.data {
						t.Fatalf("seed %d: node %d applied minority proposal", seed, id)
					}
				}
			}
		}
		// The old leader converged to the majority's history (which may have
		// lost an uncommitted proposal of its own to a leader change).
		if a, b := len(s.Applied(old)), len(s.Applied(majority[0])); a != b || a == 0 {
			t.Fatalf("seed %d: old leader applied %d commands, majority node %d", seed, a, b)
		}
	}
}
