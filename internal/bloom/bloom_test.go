package bloom

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func keys(prefix string, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("%s-%08d", prefix, i))
	}
	return out
}

func build(ks [][]byte, bpk int) *Filter {
	hs := make([]uint64, len(ks))
	for i, k := range ks {
		hs[i] = Hash(k)
	}
	f, err := Decode(Build(hs, bpk))
	if err != nil {
		panic(err)
	}
	return f
}

func TestNoFalseNegatives(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, bpk := range []int{1, 4, 10, 16} {
		var ks [][]byte
		for i := 0; i < 5000; i++ {
			k := make([]byte, rng.Intn(40))
			rng.Read(k)
			ks = append(ks, k)
		}
		f := build(ks, bpk)
		for _, k := range ks {
			if !f.MayContain(k) {
				t.Fatalf("false negative at %d bits/key", bpk)
			}
		}
	}
	// Empty filter: still decodable, rejects (almost) everything.
	f := build(nil, 10)
	if f.MayContain([]byte("x")) && f.MayContain([]byte("y")) && f.MayContain([]byte("z")) {
		t.Fatal("empty filter matched every probe")
	}
}

// TestFalsePositiveRateNearTheory measures the FPR over a defined workload
// (100k inserted keys, 100k disjoint probes) and checks it against the
// theoretical estimate with a generous tolerance.
func TestFalsePositiveRateNearTheory(t *testing.T) {
	ins, probes := keys("in", 100000), keys("out", 100000)
	for _, bpk := range []int{6, 10, 14} {
		f := build(ins, bpk)
		fp := 0
		for _, k := range probes {
			if f.MayContain(k) {
				fp++
			}
		}
		got, want := float64(fp)/float64(len(probes)), TheoreticalFPR(bpk)
		t.Logf("bits/key=%d k=%d observed FPR=%.5f theoretical=%.5f", bpk, OptimalK(bpk), got, want)
		if got > want*1.6+0.0005 || got < want*0.4-0.0005 {
			t.Fatalf("bits/key=%d FPR %.5f far from theory %.5f", bpk, got, want)
		}
	}
}

func TestDecodeValidation(t *testing.T) {
	good := Build([]uint64{Hash([]byte("a"))}, 10)
	if _, err := Decode(good[:3]); err == nil {
		t.Fatal("short header")
	}
	if _, err := Decode(good[:len(good)-1]); err == nil {
		t.Fatal("bit length mismatch")
	}
	bad := append([]byte(nil), good...)
	bad[2] = 0
	if _, err := Decode(bad); err == nil {
		t.Fatal("k=0")
	}
	huge := append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(huge[3:7], math.MaxUint32)
	if _, err := Decode(huge); err == nil {
		t.Fatal("oversized nbits must not be trusted")
	}
	// Unknown versions disable the filter instead of failing or skipping data.
	for _, idx := range []int{0, 1} {
		v := append([]byte(nil), good...)
		v[idx] = 99
		f, err := Decode(v)
		if err != nil || !f.Disabled() || !f.MayContain([]byte("anything")) {
			t.Fatalf("unknown version %d must disable filter: %v", idx, err)
		}
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Build([]uint64{1, 2, 3}, 10))
	f.Fuzz(func(t *testing.T, b []byte) {
		flt, err := Decode(b)
		if err != nil {
			return
		}
		flt.MayContain(b) // must not panic
	})
}

func BenchmarkMayContain(b *testing.B) {
	f := build(keys("in", 100000), 10)
	probes := keys("out", 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.MayContain(probes[i&1023])
	}
}
