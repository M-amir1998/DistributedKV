package simulator

import (
	"encoding/json"
	"io"

	"github.com/M-amir1998/DistributedKV/internal/raft"
)

// TraceEvent is one recorded simulation event. Command payloads are never
// recorded, only hashes.
type TraceEvent struct {
	TimeMs int64       `json:"t_ms"`
	Kind   string      `json:"kind"`
	Node   raft.NodeID `json:"node,omitempty"`
	Term   uint64      `json:"term,omitempty"`
	Index  uint64      `json:"index,omitempty"`
	Detail string      `json:"detail,omitempty"`
}

// Trace accumulates events. Message drops are counted, not stored, to keep
// traces compact.
type Trace struct {
	Events  []TraceEvent
	Dropped int
	// Verbose records message drops as events too.
	Verbose bool
}

func (t *Trace) add(at int64, kind string, id raft.NodeID, term, index uint64, detail string) {
	if kind == "drop" && !t.Verbose {
		t.Dropped++
		return
	}
	t.Events = append(t.Events, TraceEvent{TimeMs: at, Kind: kind, Node: id, Term: term, Index: index, Detail: detail})
}

// Note records a caller-defined event (client invocations, scenario steps).
func (s *Sim) Note(kind string, id raft.NodeID, detail string) {
	s.Trace.add(s.Now, kind, id, 0, 0, detail)
}

// WriteJSONL writes the trace as JSON lines.
func (t *Trace) WriteJSONL(w io.Writer) error {
	enc := json.NewEncoder(w)
	for _, e := range t.Events {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return nil
}

// Count returns the number of events of a kind.
func (t *Trace) Count(kind string) int {
	n := 0
	for _, e := range t.Events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}
