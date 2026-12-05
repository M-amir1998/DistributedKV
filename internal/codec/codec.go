// Package codec contains the bounded binary primitives shared by every
// on-disk and on-wire format: CRC32C, a sticky-error bounded decoder, record
// frames and the atomic write-batch encoding.
//
// All integers are little-endian. Variable-length fields are length-prefixed
// and every length is validated against both the remaining input and an
// explicit maximum *before* allocation, so malformed input can never trigger
// an oversized allocation (length bombs).
package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC returns the CRC32C (Castagnoli) checksum of the concatenated parts.
// CRC detects accidental corruption; it is not an authentication mechanism.
func CRC(parts ...[]byte) uint32 {
	var c uint32
	for _, p := range parts {
		c = crc32.Update(c, castagnoli, p)
	}
	return c
}

// ErrMalformed reports undecodable input.
var ErrMalformed = errors.New("codec: malformed input")

// Decoder reads bounded fields from a byte slice. The first error sticks:
// subsequent reads return zero values and Err reports the original failure.
type Decoder struct {
	buf []byte
	off int
	err error
}

// NewDecoder returns a decoder over b (not copied).
func NewDecoder(b []byte) *Decoder { return &Decoder{buf: b} }

// Err returns the first decoding error.
func (d *Decoder) Err() error { return d.err }

// Remaining returns the number of unread bytes.
func (d *Decoder) Remaining() int { return len(d.buf) - d.off }

// Offset returns the number of bytes consumed.
func (d *Decoder) Offset() int { return d.off }

func (d *Decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w at offset %d: %s", ErrMalformed, d.off, fmt.Sprintf(format, args...))
	}
}

func (d *Decoder) need(n int) bool {
	if d.err != nil {
		return false
	}
	if n < 0 || d.Remaining() < n {
		d.fail("need %d bytes, have %d", n, d.Remaining())
		return false
	}
	return true
}

// U8 reads one byte.
func (d *Decoder) U8() uint8 {
	if !d.need(1) {
		return 0
	}
	v := d.buf[d.off]
	d.off++
	return v
}

// U16 reads a little-endian uint16.
func (d *Decoder) U16() uint16 {
	if !d.need(2) {
		return 0
	}
	v := binary.LittleEndian.Uint16(d.buf[d.off:])
	d.off += 2
	return v
}

// U32 reads a little-endian uint32.
func (d *Decoder) U32() uint32 {
	if !d.need(4) {
		return 0
	}
	v := binary.LittleEndian.Uint32(d.buf[d.off:])
	d.off += 4
	return v
}

// U64 reads a little-endian uint64.
func (d *Decoder) U64() uint64 {
	if !d.need(8) {
		return 0
	}
	v := binary.LittleEndian.Uint64(d.buf[d.off:])
	d.off += 8
	return v
}

// Uvarint reads an unsigned varint.
func (d *Decoder) Uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf[d.off:])
	if n <= 0 {
		d.fail("bad uvarint")
		return 0
	}
	d.off += n
	return v
}

// Count reads a uvarint element count bounded by max. It also rejects counts
// that could not possibly fit in the remaining input given minElemSize.
func (d *Decoder) Count(max, minElemSize int) int {
	v := d.Uvarint()
	if d.err != nil {
		return 0
	}
	if v > uint64(max) {
		d.fail("count %d exceeds max %d", v, max)
		return 0
	}
	if minElemSize > 0 && v > uint64(d.Remaining()/minElemSize) {
		d.fail("count %d cannot fit in %d bytes", v, d.Remaining())
		return 0
	}
	return int(v)
}

// Bytes reads a uvarint length-prefixed byte string of at most max bytes.
// The result is a copy and never aliases the input.
func (d *Decoder) Bytes(max int) []byte {
	b := d.BytesRef(max)
	if b == nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}

// BytesRef is like Bytes but returns a sub-slice of the input (no copy).
// A zero-length field returns a non-nil empty slice.
func (d *Decoder) BytesRef(max int) []byte {
	l := d.Uvarint()
	if d.err != nil {
		return nil
	}
	if l > uint64(max) {
		d.fail("length %d exceeds max %d", l, max)
		return nil
	}
	if !d.need(int(l)) {
		return nil
	}
	b := d.buf[d.off : d.off+int(l) : d.off+int(l)]
	d.off += int(l)
	return b
}

// Raw reads exactly n bytes without a length prefix (aliasing the input).
func (d *Decoder) Raw(n int) []byte {
	if !d.need(n) {
		return nil
	}
	b := d.buf[d.off : d.off+n : d.off+n]
	d.off += n
	return b
}

// Finish reports an error if input remains or decoding failed.
func (d *Decoder) Finish() error {
	if d.err == nil && d.Remaining() != 0 {
		d.fail("%d trailing bytes", d.Remaining())
	}
	return d.err
}

// AppendBytes appends a uvarint length-prefixed byte string.
func AppendBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// AppendU64 appends a little-endian uint64.
func AppendU64(dst []byte, v uint64) []byte { return binary.LittleEndian.AppendUint64(dst, v) }

// AppendU32 appends a little-endian uint32.
func AppendU32(dst []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(dst, v) }

// AppendU16 appends a little-endian uint16.
func AppendU16(dst []byte, v uint16) []byte { return binary.LittleEndian.AppendUint16(dst, v) }
