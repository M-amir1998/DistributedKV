// Package bloom implements an independent Bloom filter with double hashing.
//
// Encoding (format version 1):
//
//	version u8 (=1) | hashVersion u8 (=1) | k u8 | nbits u32 | bits [ceil(nbits/8)]
//
// Hash version 1: 64-bit FNV-1a over the key followed by the MurmurHash3
// fmix64 finalizer; h1 = low 32 bits, h2 = high 32 bits (forced odd). Probe i
// tests bit (h1 + i*h2) mod nbits (Kirsch–Mitzenmacher double hashing).
//
// Guarantee: MayContain never returns false for a key that was added (no
// false negatives). False positives occur with probability ≈ (1-e^(-kn/m))^k.
// A filter whose version is unknown decodes to an "always maybe" filter, so
// an unsupported filter can only cost extra reads, never skip valid data.
package bloom

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	formatVersion = 1
	hashVersion   = 1
	headerSize    = 7
	// MaxBits bounds decoded filters (512 MiB of bits would be absurd for a
	// single SSTable; this protects against corrupt lengths).
	MaxBits = 1<<32 - 1
)

// ErrMalformed reports an invalid filter encoding.
var ErrMalformed = errors.New("bloom: malformed filter")

// Hash returns the filter hash of a key (hash version 1).
func Hash(key []byte) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	for _, c := range key {
		h ^= uint64(c)
		h *= prime
	}
	// fmix64 finalizer for avalanche.
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// OptimalK returns round(bitsPerKey * ln 2) clamped to [1, 30].
func OptimalK(bitsPerKey int) int {
	k := int(math.Round(float64(bitsPerKey) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return k
}

// TheoreticalFPR returns (1 - e^(-k n / m))^k.
func TheoreticalFPR(bitsPerKey int) float64 {
	k := float64(OptimalK(bitsPerKey))
	return math.Pow(1-math.Exp(-k/float64(bitsPerKey)), k)
}

// Build encodes a filter for the given key hashes.
func Build(hashes []uint64, bitsPerKey int) []byte {
	if bitsPerKey < 1 {
		bitsPerKey = 1
	}
	nbits := uint64(len(hashes)) * uint64(bitsPerKey)
	if nbits < 64 {
		nbits = 64
	}
	if nbits > MaxBits {
		nbits = MaxBits
	}
	k := OptimalK(bitsPerKey)
	out := make([]byte, headerSize+(nbits+7)/8)
	out[0], out[1], out[2] = formatVersion, hashVersion, byte(k)
	binary.LittleEndian.PutUint32(out[3:7], uint32(nbits))
	bits := out[headerSize:]
	for _, h := range hashes {
		h1, h2 := uint32(h), uint32(h>>32)|1
		for i := 0; i < k; i++ {
			pos := (uint64(h1) + uint64(i)*uint64(h2)) % nbits
			bits[pos/8] |= 1 << (pos % 8)
		}
	}
	return out
}

// Filter is a decoded, read-only Bloom filter.
type Filter struct {
	bits     []byte
	nbits    uint64
	k        int
	disabled bool
}

// Decode parses an encoded filter. Unknown format or hash versions yield a
// disabled filter (MayContain always true) and no error.
func Decode(b []byte) (*Filter, error) {
	if len(b) < headerSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrMalformed, len(b))
	}
	if b[0] != formatVersion || b[1] != hashVersion {
		return &Filter{disabled: true}, nil
	}
	k := int(b[2])
	nbits := uint64(binary.LittleEndian.Uint32(b[3:7]))
	if k < 1 || k > 30 || nbits == 0 {
		return nil, fmt.Errorf("%w: k=%d nbits=%d", ErrMalformed, k, nbits)
	}
	if uint64(len(b)-headerSize) != (nbits+7)/8 {
		return nil, fmt.Errorf("%w: %d bit bytes for %d bits", ErrMalformed, len(b)-headerSize, nbits)
	}
	return &Filter{bits: b[headerSize:], nbits: nbits, k: k}, nil
}

// Disabled reports whether the filter is a pass-through.
func (f *Filter) Disabled() bool { return f.disabled }

// MayContain reports whether key may have been added.
func (f *Filter) MayContain(key []byte) bool { return f.MayContainHash(Hash(key)) }

// MayContainHash is MayContain for a precomputed hash.
func (f *Filter) MayContainHash(h uint64) bool {
	if f == nil || f.disabled {
		return true
	}
	h1, h2 := uint32(h), uint32(h>>32)|1
	for i := 0; i < f.k; i++ {
		pos := (uint64(h1) + uint64(i)*uint64(h2)) % f.nbits
		if f.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

// SizeBytes returns the bit-array size.
func (f *Filter) SizeBytes() int { return len(f.bits) }
