package bench

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Target executes one operation. Implementations classify errors with
// Classify: an "unknown" outcome must be reported distinctly from a failure.
type Target interface {
	Do(ctx context.Context, op Op) error
}

// Outcome classes.
const (
	OutcomeOK       = "ok"
	OutcomeFailed   = "failed"
	OutcomeUnknown  = "unknown"
	OutcomeRejected = "rejected"
)

// Classifier maps an error to an outcome class.
type Classifier func(error) string

// RunConfig controls one trial.
type RunConfig struct {
	Concurrency int           `json:"concurrency"`
	Duration    time.Duration `json:"duration_ns"`
	Warmup      time.Duration `json:"warmup_ns"`
	MaxOps      int64         `json:"max_ops"`               // 0 = unbounded (duration-bound)
	OpenLoopRPS float64       `json:"open_loop_rps"`         // 0 = closed loop
	QueueDepth  int           `json:"queue_depth,omitempty"` // open loop backlog bound
	OpTimeout   time.Duration `json:"op_timeout_ns"`
}

// Result aggregates a trial (measurement phase only; warmup excluded).
type Result struct {
	Ops        int64                 `json:"ops"`
	Elapsed    time.Duration         `json:"elapsed_ns"`
	Throughput float64               `json:"throughput_ops_per_s"`
	Outcomes   map[string]int64      `json:"outcomes"`
	Latency    Summary               `json:"latency"`
	PerKind    map[string]Summary    `json:"per_kind"`
	Hist       *Histogram            `json:"-"`
	KindHist   map[string]*Histogram `json:"-"`
}

type workerState struct {
	all      Histogram
	kind     map[string]*Histogram
	outcomes map[string]int64
	ops      int64
}

func (w *workerState) record(kind OpKind, lat time.Duration, outcome string, measuring bool) {
	if !measuring {
		return
	}
	w.ops++
	w.outcomes[outcome]++
	if outcome == OutcomeRejected {
		return
	}
	w.all.Record(lat)
	h := w.kind[kind.String()]
	if h == nil {
		h = &Histogram{}
		w.kind[kind.String()] = h
	}
	h.Record(lat)
}

// Run executes a trial. Closed loop: each worker issues the next operation
// when the previous completes (throughput-oriented; latency excludes queueing
// that would occur under an external arrival process). Open loop: arrivals
// are scheduled at a fixed rate; latency is measured from the *intended*
// start time (avoiding coordinated omission) and arrivals beyond QueueDepth
// outstanding operations are rejected and counted, keeping memory bounded.
func Run(ctx context.Context, cfg RunConfig, wl WorkloadConfig, t Target, classify Classifier) (Result, error) {
	if err := wl.Validate(); err != nil {
		return Result{}, err
	}
	if cfg.Concurrency <= 0 {
		return Result{}, errors.New("bench: concurrency must be > 0")
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 5 * time.Second
	}
	wallStart := time.Now()
	start := Now()
	measureFrom := start.Add(cfg.Warmup)
	ctx, cancel := context.WithDeadline(ctx, wallStart.Add(cfg.Warmup+cfg.Duration))
	defer cancel()
	var issued atomic.Int64
	states := make([]*workerState, cfg.Concurrency)
	var wg sync.WaitGroup

	do := func(w *workerState, g *Generator, intended Instant) {
		op := g.Next()
		octx, ocancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
		err := t.Do(octx, op)
		ocancel()
		now := Now()
		w.record(op.Kind, now.Sub(intended), classify(err), !intended.Before(measureFrom))
	}

	if cfg.OpenLoopRPS <= 0 {
		for i := range states {
			states[i] = &workerState{kind: map[string]*Histogram{}, outcomes: map[string]int64{}}
			wg.Add(1)
			go func(w *workerState, g *Generator) {
				defer wg.Done()
				for ctx.Err() == nil {
					if cfg.MaxOps > 0 && issued.Add(1) > cfg.MaxOps {
						return
					}
					do(w, g, Now())
				}
			}(states[i], NewGenerator(wl, i))
		}
		wg.Wait()
	} else {
		depth := cfg.QueueDepth
		if depth <= 0 {
			depth = 4 * cfg.Concurrency
		}
		queue := make(chan Instant, depth)
		for i := range states {
			states[i] = &workerState{kind: map[string]*Histogram{}, outcomes: map[string]int64{}}
			wg.Add(1)
			go func(w *workerState, g *Generator) {
				defer wg.Done()
				for intended := range queue {
					do(w, g, intended)
				}
			}(states[i], NewGenerator(wl, i))
		}
		rejected := &workerState{kind: map[string]*Histogram{}, outcomes: map[string]int64{}}
		interval := time.Duration(float64(time.Second) / cfg.OpenLoopRPS)
		next := start
		for ctx.Err() == nil {
			if cfg.MaxOps > 0 && issued.Add(1) > cfg.MaxOps {
				break
			}
			if d := next.Sub(Now()); d > 0 {
				select {
				case <-ctx.Done():
				case <-time.After(d):
				}
			}
			select {
			case queue <- next:
			default:
				rejected.record(OpWrite, 0, OutcomeRejected, !next.Before(measureFrom))
			}
			next = next.Add(interval)
		}
		close(queue)
		wg.Wait()
		states = append(states, rejected)
	}
	elapsed := Now().Sub(measureFrom)
	if elapsed > cfg.Duration && cfg.MaxOps == 0 {
		elapsed = cfg.Duration
	}
	res := Result{Outcomes: map[string]int64{}, PerKind: map[string]Summary{}, Hist: &Histogram{}, KindHist: map[string]*Histogram{}}
	for _, w := range states {
		res.Ops += w.ops
		res.Hist.Merge(&w.all)
		for k, v := range w.outcomes {
			res.Outcomes[k] += v
		}
		for k, h := range w.kind {
			if res.KindHist[k] == nil {
				res.KindHist[k] = &Histogram{}
			}
			res.KindHist[k].Merge(h)
		}
	}
	res.Elapsed = elapsed
	if elapsed > 0 {
		res.Throughput = float64(res.Outcomes[OutcomeOK]) / elapsed.Seconds()
	}
	res.Latency = res.Hist.Summarize()
	for k, h := range res.KindHist {
		res.PerKind[k] = h.Summarize()
	}
	return res, nil
}
