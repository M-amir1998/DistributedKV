// Package kv defines the key/value contract shared by the embedded engine,
// the replicated service and the client SDK: limits, errors, result types and
// the precise semantics of every operation.
//
// Contract summary
//
//   - Keys are non-empty byte strings of at most MaxKeyLen bytes, ordered by
//     unsigned lexicographic byte comparison (bytes.Compare). Empty keys are
//     rejected with ErrInvalidArgument.
//   - Values are byte strings of at most MaxValueLen bytes. Empty values are
//     allowed and are distinct from a missing key (Get of a missing key
//     returns ErrNotFound; Get of an empty value returns a zero-length value).
//   - Every successful mutation has a Version. In standalone mode it is the
//     engine sequence number of the atomic batch; in cluster mode it is the
//     Raft log index of the committed command. All writes in one batch share
//     one version. A key's Version is the version of its latest write.
//   - Delete of an absent key succeeds, writes a tombstone and reports
//     Existed=false.
//   - CompareAndSwap evaluates its condition and applies atomically. A failed
//     condition is a successful operation with Swapped=false (not an error);
//     the current value (if any) is returned.
//   - Scans are bounded: Limit in [1, MaxScanLimit]; range is [Start, End)
//     with End==nil meaning unbounded. Each page is an independent read.
//   - All byte slices crossing the API boundary are copied: callers may reuse
//     their buffers and must not expect results to alias engine memory.
//   - A context deadline or RPC error after a write was submitted does NOT
//     imply the write was rolled back (see ErrUnknownOutcome).
package kv

import (
	"errors"
	"fmt"
)

// Default limits. They bound memory per request and the size of every
// on-disk and on-wire record.
const (
	DefaultMaxKeyLen     = 1024
	DefaultMaxValueLen   = 1 << 20 // 1 MiB
	DefaultMaxBatchOps   = 1000
	DefaultMaxBatchBytes = 4 << 20 // 4 MiB
	DefaultMaxScanLimit  = 1000
)

// Sentinel errors. Use errors.Is to test; messages may be wrapped.
var (
	ErrNotFound          = errors.New("not found")
	ErrInvalidArgument   = errors.New("invalid argument")
	ErrClosed            = errors.New("closed")
	ErrCorruption        = errors.New("corruption detected")
	ErrFatal             = errors.New("fatal persistence error; node stopped accepting writes")
	ErrResourceExhausted = errors.New("resource exhausted")
	ErrConflict          = errors.New("conflict")
	ErrNotLeader         = errors.New("not leader")
	ErrUnavailable       = errors.New("unavailable")
	// ErrUnknownOutcome means the request may or may not have been applied.
	// Retry with the SAME request identity to learn the outcome.
	ErrUnknownOutcome = errors.New("unknown outcome")
	// ErrStaleRequest means the request identity is older than the retained
	// dedup result for its session; the original outcome is no longer known.
	ErrStaleRequest = errors.New("stale request identity")
)

// Limits bounds request sizes.
type Limits struct {
	MaxKeyLen     int
	MaxValueLen   int
	MaxBatchOps   int
	MaxBatchBytes int
	MaxScanLimit  int
}

// DefaultLimits returns the default limits.
func DefaultLimits() Limits {
	return Limits{
		MaxKeyLen:     DefaultMaxKeyLen,
		MaxValueLen:   DefaultMaxValueLen,
		MaxBatchOps:   DefaultMaxBatchOps,
		MaxBatchBytes: DefaultMaxBatchBytes,
		MaxScanLimit:  DefaultMaxScanLimit,
	}
}

// ValidateKey checks a user key.
func (l Limits) ValidateKey(k []byte) error {
	if len(k) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidArgument)
	}
	if len(k) > l.MaxKeyLen {
		return fmt.Errorf("%w: key length %d exceeds %d", ErrInvalidArgument, len(k), l.MaxKeyLen)
	}
	return nil
}

// ValidateValue checks a value.
func (l Limits) ValidateValue(v []byte) error {
	if len(v) > l.MaxValueLen {
		return fmt.Errorf("%w: value length %d exceeds %d", ErrInvalidArgument, len(v), l.MaxValueLen)
	}
	return nil
}

// ValidateScan checks scan bounds.
func (l Limits) ValidateScan(start, end []byte, limit int) error {
	if limit <= 0 || limit > l.MaxScanLimit {
		return fmt.Errorf("%w: scan limit %d not in [1,%d]", ErrInvalidArgument, limit, l.MaxScanLimit)
	}
	if len(start) > l.MaxKeyLen || len(end) > l.MaxKeyLen {
		return fmt.Errorf("%w: scan bound longer than %d", ErrInvalidArgument, l.MaxKeyLen)
	}
	if end != nil && string(start) >= string(end) {
		return fmt.Errorf("%w: empty scan range", ErrInvalidArgument)
	}
	return nil
}

// Item is a live key/value pair with its version.
type Item struct {
	Key     []byte
	Value   []byte
	Version uint64
}

// ScanPage is one bounded page of a range scan.
type ScanPage struct {
	Items []Item
	// More is true when more keys may exist in range; continue with Next.
	More bool
	// Next is the inclusive start key for the next page (the smallest key
	// strictly greater than the last returned key).
	Next []byte
}

// CASCondition describes the expected current state for CompareAndSwap.
// Exactly one of ExpectAbsent or ExpectValue must be meaningful: when
// ExpectAbsent is true the key must be missing (or deleted); otherwise its
// current value must equal ExpectValue byte-for-byte (an empty ExpectValue
// matches an existing empty value, not a missing key).
type CASCondition struct {
	ExpectAbsent bool
	ExpectValue  []byte
}

// CASResult reports the outcome of a CompareAndSwap.
type CASResult struct {
	Swapped bool
	// Version is the version of the new value when Swapped, otherwise the
	// version of the current value (0 if absent).
	Version uint64
	// Current is the value observed when the condition failed (nil if absent).
	Current []byte
	// CurrentExists distinguishes an absent key from an empty current value.
	CurrentExists bool
}

// Clone returns a copy of b (nil stays nil, empty stays empty non-nil).
func Clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}

// Successor returns the smallest key strictly greater than k.
func Successor(k []byte) []byte {
	out := make([]byte, len(k)+1)
	copy(out, k)
	return out
}
