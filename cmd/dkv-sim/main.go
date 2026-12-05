// Command dkv-sim runs a deterministic Raft simulation scenario and writes a
// JSONL trace. Output is simulation evidence (virtual time, simulated
// network), not a real-process measurement.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"

	"github.com/M-amir1998/DistributedKV/internal/raft"
	"github.com/M-amir1998/DistributedKV/internal/simulator"
)

func main() {
	var (
		seed     = flag.Int64("seed", 1, "simulation seed")
		nodes    = flag.Int("nodes", 3, "number of voters")
		scenario = flag.String("scenario", "leader-crash", "leader-crash | partition | churn")
		out      = flag.String("out", "-", "trace output file (- for stdout)")
	)
	flag.Parse()
	if err := run(*seed, *nodes, *scenario, *out); err != nil {
		fmt.Fprintln(os.Stderr, "dkv-sim:", err)
		os.Exit(1)
	}
}

func run(seed int64, nodes int, scenario, out string) error {
	cfg := simulator.DefaultConfig(seed)
	cfg.Nodes = nodes
	s := simulator.New(cfg)
	leader := func() bool { return s.Leader() != raft.None }
	s.Note("scenario", 0, scenario)
	if !s.RunUntil(leader, 5000) {
		return fmt.Errorf("no initial leader (err=%v)", s.Err)
	}
	propose := func(n int) {
		for i := 0; i < n; i++ {
			if l := s.Leader(); l != raft.None {
				_, _, _ = s.Propose(l, []byte(fmt.Sprintf("cmd-%d", i)))
			}
			s.RunFor(20)
		}
	}
	switch scenario {
	case "leader-crash":
		propose(10)
		old := s.Leader()
		s.Crash(old)
		s.RunUntil(func() bool { l := s.Leader(); return l != raft.None && l != old }, 5000)
		propose(10)
		s.Restart(old)
		s.RunFor(2000)
	case "partition":
		propose(10)
		old := s.Leader()
		// The old leader plus enough nodes to stay a minority: (n-1)/2 total.
		minority := []raft.NodeID{old}
		var majority []raft.NodeID
		for _, id := range s.IDs {
			if id == old {
				continue
			}
			if len(minority) < (nodes-1)/2 {
				minority = append(minority, id)
			} else {
				majority = append(majority, id)
			}
		}
		s.Partition(minority, majority)
		s.RunFor(3000)
		propose(10)
		s.Heal()
		s.RunFor(3000)
	case "churn":
		s.SetNetwork(1, 30, 0.1, 0.05)
		for i := 0; i < 20; i++ {
			propose(5)
			if l := s.Leader(); l != raft.None {
				s.Crash(l)
			}
			s.RunFor(500)
			for _, id := range s.IDs {
				s.Restart(id)
			}
		}
		s.RunFor(3000)
	default:
		return fmt.Errorf("unknown scenario %q", scenario)
	}
	if s.Err != nil {
		return fmt.Errorf("invariant violation: %w", s.Err)
	}
	if err := s.Inv.CheckLogPrefixes(); err != nil {
		return err
	}
	w := os.Stdout
	if out != "-" {
		f, err := os.Create(out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	bw := bufio.NewWriter(w)
	if err := s.Trace.WriteJSONL(bw); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "seed=%d nodes=%d scenario=%s virtual_ms=%d events=%d trace_events=%d dropped_msgs=%d invariant_checks=%d\n",
		seed, nodes, scenario, s.Now, s.Steps, len(s.Trace.Events), s.Trace.Dropped, s.Inv.Checks)
	return nil
}
