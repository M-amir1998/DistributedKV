package bench

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

// Environment records reproducibility metadata. It deliberately excludes
// hostnames, user names and absolute paths.
type Environment struct {
	GOOS       string `json:"goos"`
	GOARCH     string `json:"goarch"`
	GoVersion  string `json:"go_version"`
	NumCPU     int    `json:"num_cpu"`
	CPUModel   string `json:"cpu_model,omitempty"`
	Filesystem string `json:"filesystem,omitempty"`
	CommitSHA  string `json:"commit_sha,omitempty"`
	Dirty      bool   `json:"dirty_worktree"`
}

// CaptureEnvironment collects metadata. fsName is a caller-supplied label
// (e.g. "NTFS"), since filesystem detection is platform-specific.
func CaptureEnvironment(fsName string) Environment {
	env := Environment{GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), NumCPU: runtime.NumCPU(), Filesystem: fsName}
	env.CPUModel = cpuModel()
	if out, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
		env.CommitSHA = strings.TrimSpace(string(out))
	}
	if out, err := exec.Command("git", "status", "--porcelain", "--untracked-files=no").Output(); err == nil {
		env.Dirty = len(strings.TrimSpace(string(out))) > 0
	}
	return env
}

func cpuModel() string {
	if runtime.GOOS == "linux" {
		if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			for _, l := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(l, "model name") {
					if i := strings.Index(l, ":"); i >= 0 {
						return strings.TrimSpace(l[i+1:])
					}
				}
			}
		}
	}
	if runtime.GOOS == "windows" {
		out, err := exec.Command("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name").Output()
		if err == nil {
			return strings.TrimSpace(strings.Split(string(out), "\n")[0])
		}
	}
	return ""
}

// Trial is one measured run of one configuration.
type Trial struct {
	Scenario string         `json:"scenario"`
	Params   map[string]any `json:"params"`
	Trial    int            `json:"trial"`
	Result   Result         `json:"result"`
	Extra    map[string]any `json:"extra,omitempty"`
	Error    string         `json:"error,omitempty"`
}

// Writer stores results under results/<run-id>/.
type Writer struct {
	Dir    string
	RunID  string
	trials []Trial
}

// NewWriter creates results/<run-id>/ under root.
func NewWriter(root, prefix string) (*Writer, error) {
	id := fmt.Sprintf("%s-%s", prefix, time.Now().UTC().Format("20060102T150405Z"))
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(filepath.Join(dir, "plots"), 0o755); err != nil {
		return nil, err
	}
	return &Writer{Dir: dir, RunID: id}, nil
}

// Add records a trial.
func (w *Writer) Add(t Trial) { w.trials = append(w.trials, t) }

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// Finish writes manifest.json, config.json, summary.json, metrics.csv and
// histograms.json.
func (w *Writer) Finish(env Environment, config any, notes []string) error {
	if err := writeJSON(filepath.Join(w.Dir, "manifest.json"), map[string]any{
		"run_id": w.RunID, "environment": env, "created_utc": time.Now().UTC().Format(time.RFC3339),
		"trials": len(w.trials), "notes": notes, "latency_clock": ClockName, "kind": "real-process single-node measurement",
	}); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(w.Dir, "config.json"), config); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(w.Dir, "summary.json"), w.trials); err != nil {
		return err
	}
	hists := map[string]any{}
	var b strings.Builder
	b.WriteString("scenario,params,trial,ops,throughput_ops_s,ok,failed,unknown,rejected,mean_us,p50_us,p95_us,p99_us,p999_us,max_us\n")
	for _, t := range w.trials {
		keys := make([]string, 0, len(t.Params))
		for k := range t.Params {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var ps []string
		for _, k := range keys {
			ps = append(ps, fmt.Sprintf("%s=%v", k, t.Params[k]))
		}
		r := t.Result
		fmt.Fprintf(&b, "%s,%s,%d,%d,%.1f,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f\n", t.Scenario, strings.Join(ps, ";"), t.Trial,
			r.Ops, r.Throughput, r.Outcomes[OutcomeOK], r.Outcomes[OutcomeFailed], r.Outcomes[OutcomeUnknown], r.Outcomes[OutcomeRejected],
			r.Latency.MeanUS, r.Latency.P50US, r.Latency.P95US, r.Latency.P99US, r.Latency.P999US, r.Latency.MaxUS)
		if r.Hist != nil {
			hists[fmt.Sprintf("%s|%s|%d", t.Scenario, strings.Join(ps, ";"), t.Trial)] = r.Hist.Buckets()
		}
	}
	if err := os.WriteFile(filepath.Join(w.Dir, "metrics.csv"), []byte(b.String()), 0o644); err != nil {
		return err
	}
	return writeJSON(filepath.Join(w.Dir, "histograms.json"), hists)
}
