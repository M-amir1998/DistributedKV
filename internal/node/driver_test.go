package node

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

type recorder struct {
	events  []string
	saveErr error
}

func (r *recorder) Save(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error {
	r.events = append(r.events, "save")
	return r.saveErr
}
func (r *recorder) Send(msgs []raft.Message) { r.events = append(r.events, "send") }
func (r *recorder) Apply(ents []raft.Entry) error {
	r.events = append(r.events, "apply")
	return nil
}
func (r *recorder) InstallSnapshot(raft.SnapshotMeta) error {
	r.events = append(r.events, "install")
	return nil
}

func newRaft(t *testing.T, id raft.NodeID, peers []raft.NodeID) *raft.Raft {
	t.Helper()
	r, err := raft.New(raft.Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 1, Rand: rand.New(rand.NewSource(1))}, raft.InitialState{})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A vote grant must be durable before it is sent.
func TestDriverPersistsBeforeSending(t *testing.T) {
	r := newRaft(t, 2, []raft.NodeID{1, 2, 3})
	rec := &recorder{}
	d := &Driver{ID: 2, Raft: r, Store: rec, SM: rec, Net: rec}
	r.Step(raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 1})
	if err := d.Process(); err != nil {
		t.Fatal(err)
	}
	if len(rec.events) != 2 || rec.events[0] != "save" || rec.events[1] != "send" {
		t.Fatalf("events %v, want [save send]", rec.events)
	}
}

// Persist precedes apply for a single-node leader committing its own entry.
func TestDriverOrderingSingleNode(t *testing.T) {
	r := newRaft(t, 1, []raft.NodeID{1})
	rec := &recorder{}
	d := &Driver{ID: 1, Raft: r, Store: rec, SM: rec, Net: rec}
	for r.Role() != raft.Leader {
		r.Tick()
	}
	if err := d.Process(); err != nil {
		t.Fatal(err)
	}
	firstSave, firstApply := -1, -1
	for i, e := range rec.events {
		if e == "save" && firstSave < 0 {
			firstSave = i
		}
		if e == "apply" && firstApply < 0 {
			firstApply = i
		}
	}
	if firstSave < 0 || firstApply < 0 || firstApply < firstSave {
		t.Fatalf("events %v: apply must follow save", rec.events)
	}
}

// A failed Save must send nothing and must not Advance (the vote stays
// pending, so it is never acknowledged without being durable).
func TestDriverSaveFailureSendsNothing(t *testing.T) {
	r := newRaft(t, 2, []raft.NodeID{1, 2, 3})
	rec := &recorder{saveErr: errors.New("disk full")}
	d := &Driver{ID: 2, Raft: r, Store: rec, SM: rec, Net: rec}
	r.Step(raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 1})
	if err := d.Process(); err == nil {
		t.Fatal("expected error")
	}
	for _, e := range rec.events {
		if e == "send" || e == "apply" {
			t.Fatalf("events %v after failed save", rec.events)
		}
	}
	if !r.HasReady() {
		t.Fatal("failed Ready was advanced")
	}
}
