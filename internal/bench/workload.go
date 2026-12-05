package bench

import (
	"fmt"
	"math/rand"
)

// OpKind is a benchmark operation type.
type OpKind int

// Operation kinds.
const (
	OpRead OpKind = iota
	OpWrite
	OpCAS
	OpScan
	OpDelete
)

func (k OpKind) String() string {
	return [...]string{"read", "write", "cas", "scan", "delete"}[k]
}

// Op is one generated operation.
type Op struct {
	Kind  OpKind
	Key   []byte
	Value []byte
}

// WorkloadConfig describes a seeded synthetic workload.
type WorkloadConfig struct {
	Seed         int64   `json:"seed"`
	Keys         int     `json:"keys"`
	ValueBytes   int     `json:"value_bytes"`
	Distribution string  `json:"distribution"` // "uniform" or "zipf"
	ZipfS        float64 `json:"zipf_s,omitempty"`
	ReadFrac     float64 `json:"read_frac"`
	CASFrac      float64 `json:"cas_frac"`
	ScanFrac     float64 `json:"scan_frac"`
	DeleteFrac   float64 `json:"delete_frac"`
}

// Validate checks the configuration.
func (c WorkloadConfig) Validate() error {
	if c.Keys <= 0 || c.ValueBytes < 0 {
		return fmt.Errorf("bench: keys must be > 0 and value size >= 0")
	}
	if c.Distribution != "uniform" && c.Distribution != "zipf" {
		return fmt.Errorf("bench: unknown distribution %q", c.Distribution)
	}
	if s := c.ReadFrac + c.CASFrac + c.ScanFrac + c.DeleteFrac; s > 1+1e-9 {
		return fmt.Errorf("bench: operation fractions sum to %.2f > 1", s)
	}
	return nil
}

// Generator produces operations deterministically for one worker.
type Generator struct {
	cfg  WorkloadConfig
	rng  *rand.Rand
	zipf *rand.Zipf
	val  []byte
}

// NewGenerator returns a generator; worker distinguishes per-worker streams.
func NewGenerator(cfg WorkloadConfig, worker int) *Generator {
	rng := rand.New(rand.NewSource(cfg.Seed*1_000_003 + int64(worker)))
	g := &Generator{cfg: cfg, rng: rng, val: make([]byte, cfg.ValueBytes)}
	if cfg.Distribution == "zipf" {
		s := cfg.ZipfS
		if s <= 1 {
			s = 1.1
		}
		g.zipf = rand.NewZipf(rng, s, 1, uint64(cfg.Keys-1))
	}
	return g
}

// KeyName returns the key for index i (fixed width so keys sort by index).
func KeyName(i int) []byte { return []byte(fmt.Sprintf("key-%09d", i)) }

func (g *Generator) keyIndex() int {
	if g.zipf != nil {
		return int(g.zipf.Uint64())
	}
	return g.rng.Intn(g.cfg.Keys)
}

// Next returns the next operation. Value buffers are reused: targets must
// copy (all DistributedKV APIs do).
func (g *Generator) Next() Op {
	k := KeyName(g.keyIndex())
	x := g.rng.Float64()
	c := g.cfg
	switch {
	case x < c.ReadFrac:
		return Op{Kind: OpRead, Key: k}
	case x < c.ReadFrac+c.CASFrac:
		g.rng.Read(g.val)
		return Op{Kind: OpCAS, Key: k, Value: g.val}
	case x < c.ReadFrac+c.CASFrac+c.ScanFrac:
		return Op{Kind: OpScan, Key: k}
	case x < c.ReadFrac+c.CASFrac+c.ScanFrac+c.DeleteFrac:
		return Op{Kind: OpDelete, Key: k}
	default:
		g.rng.Read(g.val)
		return Op{Kind: OpWrite, Key: k, Value: g.val}
	}
}

// LoadValue returns a deterministic value for preloading key i.
func (g *Generator) LoadValue() []byte {
	g.rng.Read(g.val)
	return g.val
}
