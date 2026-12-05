// Package raft is an independent, deterministic implementation of a bounded
// subset of the Raft consensus algorithm (Ongaro & Ousterhout, extended
// paper): leader election, log replication, the current-term commit rule,
// check-quorum and snapshot (InstallSnapshot) metadata, for a fixed set of
// voters. Membership changes, pre-vote, ReadIndex and leader transfer are not
// implemented.
//
// The core is a pure state machine. It never reads clocks, spawns
// goroutines, touches disk or network, or uses global randomness. Inputs are
// Tick, Step (a received message), Propose and ReportSnapshot; outputs are
// collected in a Ready, which the driver MUST process in this order:
//
//  1. persist HardState, Entries (append, truncating any suffix that starts at
//     or after the first entry's index) and Snapshot atomically and durably;
//  2. send Messages;
//  3. apply CommittedEntries in order;
//
// and then call Advance. Messages may depend on the persisted state (a vote
// grant, an append acknowledgement, a candidate's own vote), so they must not
// be sent before step 1 completes. The leader counts its own copy of an entry
// toward the commit quorum only after Advance reports it durable.
package raft

import (
	"errors"
	"fmt"
	"math/rand"
)

// NodeID identifies a voter. 0 means "none".
type NodeID uint64

// None is the zero NodeID.
const None NodeID = 0

// EntryType distinguishes client commands from internal entries.
type EntryType uint8

// Entry types.
const (
	EntryNormal EntryType = 0
	EntryNoop   EntryType = 1 // appended by every new leader
)

// Entry is one log entry.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// HardState is the state that must be durable before dependent messages are
// sent: current term, vote in that term, and a lower bound of the commit
// index.
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// SnapshotMeta identifies a snapshot by the last log entry it covers.
type SnapshotMeta struct {
	Index uint64
	Term  uint64
}

// MessageType enumerates protocol messages.
type MessageType uint8

// Message types.
const (
	MsgVote      MessageType = 1 // RequestVote
	MsgVoteResp  MessageType = 2
	MsgApp       MessageType = 3 // AppendEntries (also the heartbeat)
	MsgAppResp   MessageType = 4
	MsgSnap      MessageType = 5 // InstallSnapshot (metadata; data travels out of band)
	MsgHeartbeat MessageType = 6 // leader contact only, used while a snapshot is in flight
)

func (t MessageType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	case MsgHeartbeat:
		return "Heartbeat"
	}
	return fmt.Sprintf("Msg(%d)", t)
}

// Message is a protocol message. Field use by type:
//
//	Vote:      LogTerm/Index = candidate's last log term/index
//	VoteResp:  Reject
//	App:       Index/LogTerm = prevLogIndex/prevLogTerm, Entries, Commit, ReqID
//	AppResp:   success: Index = last index known to match; reject: Index = the
//	           rejected prevLogIndex, RejectHint = index the leader should retry
//	           after (next = RejectHint+1); ReqID echoes the request
//	Snap:      Snapshot (metadata), Commit
//	Heartbeat: Commit (ignored for safety; only resets the election timer)
type Message struct {
	Type       MessageType
	From       NodeID
	To         NodeID
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Reject     bool
	RejectHint uint64
	ReqID      uint64
	Snapshot   SnapshotMeta
}

// Role is a node's current role.
type Role uint8

// Roles.
const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Config configures a Raft instance.
type Config struct {
	ID    NodeID
	Peers []NodeID // all voters, including ID
	// ElectionTicks is the base election timeout; each election waits a
	// random timeout in [ElectionTicks, 2*ElectionTicks).
	ElectionTicks  int
	HeartbeatTicks int
	// CheckQuorum makes a leader step down when it has not heard from a
	// quorum within an election timeout.
	CheckQuorum bool
	// Rand drives randomized election timeouts. Must be seeded explicitly.
	Rand *rand.Rand
	// MaxAppendEntries / MaxAppendBytes bound one AppendEntries message.
	MaxAppendEntries int
	MaxAppendBytes   int
	// MaxUncommitted bounds proposals appended but not yet committed.
	MaxUncommitted int
	// Applied is the index already applied to the state machine at start.
	Applied uint64
}

// InitialState is the durable state recovered from stable storage.
type InitialState struct {
	HardState HardState
	Snapshot  SnapshotMeta
	Entries   []Entry // entries after Snapshot.Index, contiguous
}

// Errors returned by Propose.
var (
	ErrNotLeader       = errors.New("raft: not leader")
	ErrProposalDropped = errors.New("raft: too many uncommitted proposals")
)

// NotLeaderError carries a leader hint (None if unknown).
type NotLeaderError struct{ Leader NodeID }

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("raft: not leader (leader hint %d)", e.Leader)
}

// Unwrap supports errors.Is(err, ErrNotLeader).
func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// Ready batches the outputs that the driver must process (see package doc).
type Ready struct {
	HardState        HardState
	HardStateChanged bool
	Entries          []Entry
	Snapshot         *SnapshotMeta
	Messages         []Message
	CommittedEntries []Entry
	Role             Role
	Leader           NodeID
}

// MustPersist reports whether the Ready contains durable changes.
func (rd Ready) MustPersist() bool {
	return rd.HardStateChanged || len(rd.Entries) > 0 || rd.Snapshot != nil
}

// Status is a read-only view for diagnostics.
type Status struct {
	ID          NodeID
	Role        Role
	Term        uint64
	Vote        NodeID
	Leader      NodeID
	Commit      uint64
	Applied     uint64
	LastIndex   uint64
	LastTerm    uint64
	SnapIndex   uint64
	StableIndex uint64
	Progress    map[NodeID]Progress
}

// Progress is the leader's view of one follower.
type Progress struct {
	Match           uint64
	Next            uint64
	Waiting         bool
	PendingSnapshot uint64
	RecentActive    bool
	inflightID      uint64
}
