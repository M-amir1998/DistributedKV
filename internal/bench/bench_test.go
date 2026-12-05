package bench

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestHistogramQuantilesWithinBucketError(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var h Histogram
	vals := make([]int64, 100000)
	for i := range vals {
		vals[i] = int64(rng.ExpFloat64() * 1e6)
		h.Record(time.Duration(vals[i]))
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		exact := float64(vals[int(math.Ceil(q*float64(len(vals))))-1])
		got := float64(h.Quantile(q))
		if got < exact || got > exact*1.04+1 {
			t.Fatalf("q%.3f: got %.0f exact %.0f", q, got, exact)
		}
	}
	for v := int64(0); v < 1<<20; v += 977 {
		if b := bucketOf(v); bucketUpper(b) < v || (b > 0 && bucketUpper(b-1) >= v) {
			t.Fatalf("bucket bounds wrong for %d", v)
		}
	}
}

func TestGeneratorDeterministicAndMix(t *testing.T) {
	cfg := WorkloadConfig{Seed: 3, Keys: 1000, ValueBytes: 8, Distribution: "zipf", ReadFrac: 0.5, CASFrac: 0.1}
	a, b := NewGenerator(cfg, 0), NewGenerator(cfg, 0)
	reads := 0
	for i := 0; i < 10000; i++ {
		x, y := a.Next(), b.Next()
		if x.Kind != y.Kind || string(x.Key) != string(y.Key) {
			t.Fatal("same seed+worker must generate the same stream")
		}
		if x.Kind == OpRead {
			reads++
		}
	}
	if reads < 4700 || reads > 5300 {
		t.Fatalf("read fraction off: %d", reads)
	}
	if (WorkloadConfig{Keys: 1, Distribution: "x"}).Validate() == nil {
		t.Fatal("bad distribution accepted")
	}
}

type fakeTarget struct {
	mu  sync.Mutex
	n   int
	lat time.Duration
}

func (f *fakeTarget) Do(ctx context.Context, op Op) error {
	time.Sleep(f.lat)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	if f.n%10 == 0 {
		return errors.New("boom")
	}
	return nil
}

func classify(err error) string {
	if err != nil {
		return OutcomeFailed
	}
	return OutcomeOK
}

func TestClosedAndOpenLoop(t *testing.T) {
	wl := WorkloadConfig{Seed: 1, Keys: 10, ValueBytes: 4, Distribution: "uniform", ReadFrac: 0.5}
	res, err := Run(context.Background(), RunConfig{Concurrency: 2, Duration: 200 * time.Millisecond, MaxOps: 500}, wl, &fakeTarget{}, classify)
	if err != nil || res.Ops == 0 || res.Outcomes[OutcomeFailed] == 0 {
		t.Fatalf("closed loop: %+v %v", res, err)
	}
	// Open loop overload: a slow target with a tiny queue must reject.
	res, err = Run(context.Background(), RunConfig{Concurrency: 1, Duration: 300 * time.Millisecond, OpenLoopRPS: 2000, QueueDepth: 2},
		wl, &fakeTarget{lat: 5 * time.Millisecond}, classify)
	if err != nil || res.Outcomes[OutcomeRejected] == 0 {
		t.Fatalf("open loop must report rejections under overload: %+v", res.Outcomes)
	}
	if res.Latency.P50US < 5000 {
		t.Fatalf("open-loop latency must include queueing from intended start: %+v", res.Latency)
	}
}

func TestClockResolution(t *testing.T) {
	// Consecutive readings must resolve well below a millisecond.
	minStep := time.Hour
	for i := 0; i < 1000; i++ {
		a := Now()
		b := Now()
		for b == a {
			b = Now()
		}
		if d := b.Sub(a); d < minStep {
			minStep = d
		}
	}
	if minStep > 50*time.Microsecond {
		t.Fatalf("clock resolution too coarse: %v", minStep)
	}
	t.Logf("%s smallest observed step: %v", ClockName, minStep)
}
