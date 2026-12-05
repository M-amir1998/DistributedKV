// Package keyspace maps user keys and internal metadata onto one ordered
// engine keyspace without collisions.
//
// Encoding: engineKey = namespace byte || payload.
//
//	0x01 || userKey                      user data (all public APIs)
//	0x02 || uvarint(len(c1)) || c1 || ... internal metadata components
//
// Because every public API prepends NSUser, no client-supplied key can ever
// produce a key in NSMeta, regardless of its bytes. Metadata components are
// length-prefixed, so ("ab","c") and ("a","bc") encode differently.
package keyspace

import (
	"encoding/binary"
	"errors"
)

// Namespace bytes.
const (
	NSUser byte = 0x01
	NSMeta byte = 0x02
)

// UserKey encodes a user key.
func UserKey(k []byte) []byte {
	out := make([]byte, 1+len(k))
	out[0] = NSUser
	copy(out[1:], k)
	return out
}

// UserRange encodes a user range [start, end); end==nil means the end of the
// user namespace.
func UserRange(start, end []byte) (lo, hi []byte) {
	lo = UserKey(start)
	if end == nil {
		return lo, []byte{NSUser + 1}
	}
	return lo, UserKey(end)
}

// IsUser reports whether an engine key belongs to the user namespace.
func IsUser(ek []byte) bool { return len(ek) >= 1 && ek[0] == NSUser }

// StripUser returns the user key of an engine key in NSUser (aliasing ek).
func StripUser(ek []byte) []byte { return ek[1:] }

// MetaKey encodes an internal metadata key from length-prefixed components.
func MetaKey(parts ...[]byte) []byte {
	n := 1
	for _, p := range parts {
		n += binary.MaxVarintLen64 + len(p)
	}
	out := make([]byte, 1, n)
	out[0] = NSMeta
	for _, p := range parts {
		out = binary.AppendUvarint(out, uint64(len(p)))
		out = append(out, p...)
	}
	return out
}

// ErrMalformed reports an undecodable metadata key.
var ErrMalformed = errors.New("keyspace: malformed metadata key")

// DecodeMeta splits a metadata key into its components.
func DecodeMeta(ek []byte) ([][]byte, error) {
	if len(ek) == 0 || ek[0] != NSMeta {
		return nil, ErrMalformed
	}
	rest := ek[1:]
	var parts [][]byte
	for len(rest) > 0 {
		l, n := binary.Uvarint(rest)
		if n <= 0 || l > uint64(len(rest)-n) {
			return nil, ErrMalformed
		}
		parts = append(parts, rest[n:n+int(l)])
		rest = rest[n+int(l):]
	}
	return parts, nil
}

// MetaPrefix returns the range [lo, hi) of all metadata keys whose first
// component equals first.
func MetaPrefix(first []byte) (lo, hi []byte) {
	lo = MetaKey(first)
	return lo, PrefixEnd(lo)
}

// PrefixEnd returns the smallest key greater than every key with prefix p,
// or nil if no such key exists (p is all 0xFF).
func PrefixEnd(p []byte) []byte {
	end := append([]byte(nil), p...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xFF {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
