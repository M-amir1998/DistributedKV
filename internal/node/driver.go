// Package node hosts the Raft driver: the single place where the ordering
// "persist → send → apply → advance" is implemented. The deterministic
// simulator and the real server process both run this exact code, so the
// simulator validates the same loop the production node executes.
package node

import (
	"fmt"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

// LogStore durably persists consensus state. Save must not return until the
// hard state, entries (truncating any suffix from the first entry's index)
// and snapshot metadata are atomically durable.
type LogStore interface {
	Save(hs *raft.HardState, ents []raft.Entry, snap *raft.SnapshotMeta) error
}

// StateMachine applies committed entries. Apply must be deterministic and
// must make results durable (or recoverable by replay) before returning.
// InstallSnapshot replaces state with the snapshot identified by meta (the
// snapshot data was received and verified out of band).
type StateMachine interface {
	Apply(ents []raft.Entry) error
	InstallSnapshot(meta raft.SnapshotMeta) error
}

// Sender transmits messages. It must not block on the network: messages may
// be queued or dropped (Raft tolerates loss).
type Sender interface {
	Send(msgs []raft.Message)
}

// Observer receives notifications for tracing and invariant checking.
type Observer interface {
	OnReady(id raft.NodeID, rd raft.Ready)
}

// Driver couples a Raft instance with its side effects.
type Driver struct {
	ID       raft.NodeID
	Raft     *raft.Raft
	Store    LogStore
	SM       StateMachine
	Net      Sender
	Observer Observer
}

// Process drains all pending Ready batches. Any persistence or apply error
// is fatal for the node (the caller must stop it): continuing after an
// ambiguous persistence failure could violate safety.
func (d *Driver) Process() error {
	for d.Raft.HasReady() {
		rd := d.Raft.Ready()
		if d.Observer != nil {
			d.Observer.OnReady(d.ID, rd)
		}
		// 1. Persist (snapshot installation first, so the state machine and
		//    the log boundary agree before the hard state references it).
		if rd.Snapshot != nil {
			if err := d.SM.InstallSnapshot(*rd.Snapshot); err != nil {
				return fmt.Errorf("node %d: install snapshot %d: %w", d.ID, rd.Snapshot.Index, err)
			}
		}
		if rd.MustPersist() {
			var hs *raft.HardState
			if rd.HardStateChanged {
				h := rd.HardState
				hs = &h
			}
			if err := d.Store.Save(hs, rd.Entries, rd.Snapshot); err != nil {
				return fmt.Errorf("node %d: persist: %w", d.ID, err)
			}
		}
		// 2. Send only after everything the messages depend on is durable.
		if len(rd.Messages) > 0 {
			d.Net.Send(rd.Messages)
		}
		// 3. Apply committed entries in log order.
		if len(rd.CommittedEntries) > 0 {
			if err := d.SM.Apply(rd.CommittedEntries); err != nil {
				return fmt.Errorf("node %d: apply: %w", d.ID, err)
			}
		}
		d.Raft.Advance(rd)
	}
	return nil
}
