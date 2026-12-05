// Package bench provides seeded workload generation, latency histograms,
// closed- and open-loop runners and a results writer shared by the
// standalone and cluster benchmarks.
package bench

import (
	"math"
	"math/bits"
	"time"
)

// Histogram is a log-linear latency histogram: values are grouped by power
// of two and each power is split into 32 linear sub-buckets, giving a worst
// case relative bucket error of about 3%. It covers 1 ns .. ~584 years and
// is not safe for concurrent use (merge per-worker histograms instead).
type Histogram struct {
	counts [64 * subBuckets]uint64
	n      uint64
	sum    float64
	min    int64
	max    int64
}

const subBits = 5
const subBuckets = 1 << subBits

func bucketOf(v int64) int {
	if v < subBuckets {
		return int(v)
	}
	e := 63 - bits.LeadingZeros64(uint64(v)) // floor(log2 v) >= subBits
	sub := int((uint64(v) >> (uint(e) - subBits)) & (subBuckets - 1))
	return (e-subBits+1)*subBuckets + sub
}

// bucketUpper returns the largest value that maps to bucket b.
func bucketUpper(b int) int64 {
	if b < subBuckets {
		return int64(b)
	}
	e := b/subBuckets + subBits - 1
	sub := b % subBuckets
	lo := (int64(1) << uint(e)) | int64(sub)<<(uint(e)-subBits)
	return lo + (int64(1) << (uint(e) - subBits)) - 1
}

// Record adds one observation.
func (h *Histogram) Record(d time.Duration) {
	v := int64(d)
	if v < 0 {
		v = 0
	}
	h.counts[bucketOf(v)]++
	if h.n == 0 || v < h.min {
		h.min = v
	}
	if v > h.max {
		h.max = v
	}
	h.n++
	h.sum += float64(v)
}

// Merge adds o into h.
func (h *Histogram) Merge(o *Histogram) {
	if o.n == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	if h.n == 0 || o.min < h.min {
		h.min = o.min
	}
	if o.max > h.max {
		h.max = o.max
	}
	h.n += o.n
	h.sum += o.sum
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 { return h.n }

// Quantile returns the upper bound of the bucket containing quantile q.
func (h *Histogram) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.n)))
	if rank < 1 {
		rank = 1
	}
	var seen uint64
	for b, c := range h.counts {
		seen += c
		if seen >= rank {
			return time.Duration(min(bucketUpper(b), h.max))
		}
	}
	return time.Duration(h.max)
}

// Mean returns the arithmetic mean.
func (h *Histogram) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum / float64(h.n))
}

// Summary is a JSON-friendly digest (microseconds).
type Summary struct {
	Count  uint64  `json:"count"`
	MeanUS float64 `json:"mean_us"`
	MinUS  float64 `json:"min_us"`
	P50US  float64 `json:"p50_us"`
	P95US  float64 `json:"p95_us"`
	P99US  float64 `json:"p99_us"`
	P999US float64 `json:"p999_us"`
	MaxUS  float64 `json:"max_us"`
}

func us(d time.Duration) float64 { return math.Round(float64(d)/1e3*100) / 100 }

// Summarize digests h.
func (h *Histogram) Summarize() Summary {
	return Summary{
		Count: h.n, MeanUS: us(h.Mean()), MinUS: us(time.Duration(h.min)),
		P50US: us(h.Quantile(0.50)), P95US: us(h.Quantile(0.95)), P99US: us(h.Quantile(0.99)),
		P999US: us(h.Quantile(0.999)), MaxUS: us(time.Duration(h.max)),
	}
}

// Buckets returns non-empty (upper bound ns, count) pairs for export.
func (h *Histogram) Buckets() [][2]int64 {
	var out [][2]int64
	for b, c := range h.counts {
		if c > 0 {
			out = append(out, [2]int64{bucketUpper(b), int64(c)})
		}
	}
	return out
}
