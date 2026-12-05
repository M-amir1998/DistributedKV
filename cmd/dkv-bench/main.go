// Command dkv-bench runs seeded, bounded benchmark workloads against the
// embedded engine (and, from milestone 12, against a cluster) and writes
// results/<run-id>/{manifest,config,summary}.json, metrics.csv and
// histograms.json. Nothing large is started implicitly: profiles are small
// by default and every scenario bounds keys, values, duration and data.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/M-amir1998/DistributedKV/internal/bench"
	"github.com/M-amir1998/DistributedKV/internal/buildinfo"
	"github.com/M-amir1998/DistributedKV/pkg/engine"
	"github.com/M-amir1998/DistributedKV/pkg/kv"
)

type profile struct {
	Keys       int           `json:"keys"`
	ValueBytes int           `json:"value_bytes"`
	Duration   time.Duration `json:"trial_duration_ns"`
	Warmup     time.Duration `json:"warmup_ns"`
	Trials     int           `json:"trials"`
	Concurrent []int         `json:"concurrency"`
	Recovery   []int         `json:"recovery_records"`
}

var profiles = map[string]profile{
	"smoke": {Keys: 1000, ValueBytes: 128, Duration: 500 * time.Millisecond, Warmup: 100 * time.Millisecond, Trials: 1, Concurrent: []int{1, 4}, Recovery: []int{2000}},
	"small": {Keys: 10000, ValueBytes: 128, Duration: 5 * time.Second, Warmup: time.Second, Trials: 3, Concurrent: []int{1, 4, 16}, Recovery: []int{10000, 50000, 100000}},
}

func main() {
	var (
		prof      = flag.String("profile", "small", "workload profile: smoke|small")
		scenarios = flag.String("scenarios", "sync,mix,valuesize,recovery,compaction", "comma-separated standalone scenarios")
		results   = flag.String("results", "results", "results root directory")
		dataRoot  = flag.String("data", filepath.Join("var", "bench"), "scratch data root (removed after each trial)")
		fsLabel   = flag.String("fs-label", "", "filesystem label recorded in the manifest (e.g. NTFS, ext4)")
		version   = flag.Bool("version", false, "print version")
	)
	flag.Parse()
	if *version {
		fmt.Println(buildinfo.String("dkv-bench"))
		return
	}
	p, ok := profiles[*prof]
	if !ok {
		fatal(fmt.Errorf("unknown profile %q", *prof))
	}
	w, err := bench.NewWriter(*results, "standalone-"+*prof)
	if err != nil {
		fatal(err)
	}
	r := &runner{p: p, w: w, dataRoot: *dataRoot}
	for _, s := range strings.Split(*scenarios, ",") {
		fn, ok := map[string]func() error{
			"sync": r.syncPolicy, "mix": r.mix, "valuesize": r.valueSize,
			"recovery": r.recovery, "compaction": r.compaction,
		}[strings.TrimSpace(s)]
		if !ok {
			fatal(fmt.Errorf("unknown scenario %q", s))
		}
		fmt.Printf("== scenario %s\n", s)
		if err := fn(); err != nil {
			fatal(fmt.Errorf("scenario %s: %w", s, err))
		}
	}
	notes := []string{
		"Single-node embedded engine on the local filesystem; not comparable to cluster or production numbers.",
		"Closed-loop runs: latency excludes external queueing; throughput counts successful operations only.",
		"Each trial uses a fresh data directory preloaded with the profile's key count.",
	}
	if err := w.Finish(bench.CaptureEnvironment(*fsLabel), map[string]any{"profile": *prof, "settings": p}, notes); err != nil {
		fatal(err)
	}
	fmt.Println("results:", w.Dir)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "dkv-bench:", err)
	os.Exit(1)
}

type runner struct {
	p        profile
	w        *bench.Writer
	dataRoot string
	seq      int
}

type engineTarget struct{ e *engine.Engine }

func (t engineTarget) Do(_ context.Context, op bench.Op) error {
	var err error
	switch op.Kind {
	case bench.OpRead:
		_, err = t.e.Get(op.Key)
		if errors.Is(err, kv.ErrNotFound) {
			err = nil
		}
	case bench.OpWrite:
		_, err = t.e.Put(op.Key, op.Value)
	case bench.OpCAS:
		var cur kv.Item
		cur, err = t.e.Get(op.Key)
		cond := kv.CASCondition{ExpectAbsent: true}
		if err == nil {
			cond = kv.CASCondition{ExpectValue: cur.Value}
		}
		_, err = t.e.CompareAndSwap(op.Key, cond, op.Value)
	case bench.OpScan:
		_, err = t.e.Scan(op.Key, nil, 20)
	case bench.OpDelete:
		_, _, err = t.e.Delete(op.Key)
	}
	return err
}

func classify(err error) string {
	switch {
	case err == nil:
		return bench.OutcomeOK
	case errors.Is(err, kv.ErrResourceExhausted):
		return bench.OutcomeRejected
	default:
		return bench.OutcomeFailed
	}
}

func (r *runner) freshDir() (string, func(), error) {
	r.seq++
	dir := filepath.Join(r.dataRoot, fmt.Sprintf("trial-%d-%d", os.Getpid(), r.seq))
	if err := os.RemoveAll(dir); err != nil {
		return "", nil, err
	}
	return dir, func() { os.RemoveAll(dir) }, nil
}

func (r *runner) preload(e *engine.Engine, wl bench.WorkloadConfig) error {
	g := bench.NewGenerator(wl, 1_000_000)
	for start := 0; start < wl.Keys; start += 500 {
		b := engine.NewWriteBatch()
		for i := start; i < min(start+500, wl.Keys); i++ {
			b.Put(bench.KeyName(i), g.LoadValue())
		}
		if _, err := e.Write(b); err != nil {
			return err
		}
	}
	return e.Sync()
}

func (r *runner) trial(scenario string, params map[string]any, opts engine.Options, wl bench.WorkloadConfig, rc bench.RunConfig) error {
	for t := 1; t <= r.p.Trials; t++ {
		dir, cleanup, err := r.freshDir()
		if err != nil {
			return err
		}
		opts.Dir = dir
		e, err := engine.Open(opts)
		if err != nil {
			cleanup()
			return err
		}
		wl.Seed = int64(t)
		tr := bench.Trial{Scenario: scenario, Params: params, Trial: t}
		if err := r.preload(e, wl); err != nil {
			tr.Error = err.Error()
		} else if res, err := bench.Run(context.Background(), rc, wl, engineTarget{e}, classify); err != nil {
			tr.Error = err.Error()
		} else {
			tr.Result = res
			if st, ok := e.Stats(); ok {
				tr.Extra = map[string]any{"tables": st.Tables, "flushes": st.Flushes, "compactions": st.Compactions,
					"write_amplification": round2(st.WriteAmplification()), "write_stalls": st.WriteStalls}
			}
		}
		e.Close()
		cleanup()
		r.w.Add(tr)
		fmt.Printf("   %-10s %v trial=%d ops=%d thr=%.0f/s p50=%.1fus p99=%.1fus %s\n", scenario, params, t,
			tr.Result.Ops, tr.Result.Throughput, tr.Result.Latency.P50US, tr.Result.Latency.P99US, tr.Error)
	}
	return nil
}

func round2(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }

func (r *runner) baseWL() bench.WorkloadConfig {
	return bench.WorkloadConfig{Keys: r.p.Keys, ValueBytes: r.p.ValueBytes, Distribution: "uniform"}
}

func (r *runner) rc(conc int) bench.RunConfig {
	return bench.RunConfig{Concurrency: conc, Duration: r.p.Duration, Warmup: r.p.Warmup}
}

// syncPolicy: write-only, fsync per write vs relaxed SyncNone.
func (r *runner) syncPolicy() error {
	for _, mode := range []engine.SyncMode{engine.SyncAlways, engine.SyncNone} {
		name := map[engine.SyncMode]string{engine.SyncAlways: "always", engine.SyncNone: "none"}[mode]
		for _, c := range r.p.Concurrent {
			wl := r.baseWL()
			if err := r.trial("sync", map[string]any{"sync": name, "concurrency": c, "mix": "write-only"},
				engine.Options{SyncMode: mode}, wl, r.rc(c)); err != nil {
				return err
			}
		}
	}
	return nil
}

// mix: read-heavy, balanced and CAS/scan mixes on zipf keys (SyncAlways).
func (r *runner) mix() error {
	mixes := []struct {
		name string
		wl   func(bench.WorkloadConfig) bench.WorkloadConfig
	}{
		{"read-95", func(w bench.WorkloadConfig) bench.WorkloadConfig { w.ReadFrac = 0.95; return w }},
		{"read-50", func(w bench.WorkloadConfig) bench.WorkloadConfig { w.ReadFrac = 0.5; return w }},
		{"cas-20-read-60", func(w bench.WorkloadConfig) bench.WorkloadConfig { w.ReadFrac = 0.6; w.CASFrac = 0.2; return w }},
		{"scan20-10-read-90", func(w bench.WorkloadConfig) bench.WorkloadConfig { w.ReadFrac = 0.8; w.ScanFrac = 0.1; return w }},
	}
	for _, m := range mixes {
		wl := m.wl(r.baseWL())
		wl.Distribution, wl.ZipfS = "zipf", 1.1
		c := r.p.Concurrent[len(r.p.Concurrent)/2]
		if err := r.trial("mix", map[string]any{"mix": m.name, "concurrency": c, "dist": "zipf-1.1"},
			engine.Options{}, wl, r.rc(c)); err != nil {
			return err
		}
	}
	return nil
}

// valueSize: write-only SyncNone (isolates encoding/flush cost from fsync).
func (r *runner) valueSize() error {
	for _, vs := range []int{16, 128, 1024, 8192} {
		wl := r.baseWL()
		wl.ValueBytes = vs
		if err := r.trial("valuesize", map[string]any{"value_bytes": vs, "sync": "none", "concurrency": 1},
			engine.Options{SyncMode: engine.SyncNone}, wl, r.rc(1)); err != nil {
			return err
		}
	}
	return nil
}

// recovery: time to reopen after N records that are only in the WAL.
func (r *runner) recovery() error {
	for _, n := range r.p.Recovery {
		for t := 1; t <= r.p.Trials; t++ {
			dir, cleanup, err := r.freshDir()
			if err != nil {
				return err
			}
			e, err := engine.Open(engine.Options{Dir: dir, MemtableBytes: 1 << 30, SyncMode: engine.SyncNone})
			if err != nil {
				return err
			}
			wl := r.baseWL()
			g := bench.NewGenerator(wl, t)
			for i := 0; i < n; i++ {
				if _, err := e.Put(bench.KeyName(i%wl.Keys), g.LoadValue()); err != nil {
					return err
				}
			}
			e.Close() // Close fsyncs the WAL; data stays unflushed
			start := time.Now()
			e2, err := engine.Open(engine.Options{Dir: dir})
			elapsed := time.Since(start)
			tr := bench.Trial{Scenario: "recovery", Params: map[string]any{"wal_records": n, "value_bytes": wl.ValueBytes}, Trial: t,
				Extra: map[string]any{"open_ms": float64(elapsed.Microseconds()) / 1000}}
			if err != nil {
				tr.Error = err.Error()
			} else {
				if _, err := e2.Get(bench.KeyName(0)); err != nil {
					tr.Error = "recovered store missing data: " + err.Error()
				}
				e2.Close()
			}
			cleanup()
			r.w.Add(tr)
			fmt.Printf("   recovery   records=%d trial=%d open=%.1fms %s\n", n, t, float64(elapsed.Microseconds())/1000, tr.Error)
		}
	}
	return nil
}

// compaction: overwrite/delete-heavy workload; reports amplification and
// verifies no deleted key reappears.
func (r *runner) compaction() error {
	for t := 1; t <= r.p.Trials; t++ {
		dir, cleanup, err := r.freshDir()
		if err != nil {
			return err
		}
		e, err := engine.Open(engine.Options{Dir: dir, MemtableBytes: 256 << 10, SyncMode: engine.SyncNone})
		if err != nil {
			return err
		}
		wl := r.baseWL()
		wl.DeleteFrac, wl.Seed = 0.2, int64(t)
		if err := r.preload(e, wl); err != nil {
			return err
		}
		res, err := bench.Run(context.Background(), r.rc(4), wl, engineTarget{e}, classify)
		if err != nil {
			return err
		}
		before, _ := e.Stats()
		// Verify: a deleted key must not reappear across reopen.
		probe := bench.KeyName(wl.Keys + 1)
		e.Put(probe, []byte("x"))
		e.Delete(probe)
		e.Close()
		e, err = engine.Open(engine.Options{Dir: dir})
		if err != nil {
			return err
		}
		tr := bench.Trial{Scenario: "compaction", Params: map[string]any{"delete_frac": 0.2, "concurrency": 4}, Trial: t, Result: res}
		if _, err := e.Get(probe); !errors.Is(err, kv.ErrNotFound) {
			tr.Error = "deleted key resurrected"
		}
		live, liveBytes := 0, int64(0)
		var next []byte
		for {
			p, err := e.Scan(next, nil, 1000)
			if err != nil {
				return err
			}
			for _, it := range p.Items {
				live++
				liveBytes += int64(len(it.Key) + len(it.Value))
			}
			if !p.More {
				break
			}
			next = p.Next
		}
		after, _ := e.Stats()
		tr.Extra = map[string]any{
			"tables_end": after.Tables, "table_bytes_end": after.TableBytes, "live_keys": live, "live_logical_bytes": liveBytes,
			"space_amplification": round2(float64(after.TableBytes+after.WALBytes) / float64(max(liveBytes, 1))),
			"write_amplification": round2(before.WriteAmplification()), "flushes": before.Flushes, "compactions": before.Compactions,
		}
		e.Close()
		cleanup()
		r.w.Add(tr)
		fmt.Printf("   compaction trial=%d ops=%d thr=%.0f/s extra=%v %s\n", t, res.Ops, res.Throughput, tr.Extra, tr.Error)
	}
	return nil
}
