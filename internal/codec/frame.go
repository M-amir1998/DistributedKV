package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Record frame layout (used by the storage WAL and the Raft log):
//
//	+---------------+---------------+--------+-------------------+
//	| length uint32 | crc32c uint32 | type u8| payload [length]  |
//	+---------------+---------------+--------+-------------------+
//
// crc covers the type byte and the payload. Frames are appended with a single
// write; a crash may leave an incomplete final frame (torn tail).
const FrameHeaderSize = 9

// Frame classification errors.
var (
	// ErrTornTail: the final frame is incomplete (fewer bytes than its header
	// or declared length). Under the append-only failure model this is a
	// write interrupted by a crash; recovery may truncate it.
	ErrTornTail = errors.New("codec: incomplete trailing frame")
	// ErrCorruptFrame: a complete frame failed validation (checksum, length
	// bound, type). Recovery must fail closed; it never skips past it.
	ErrCorruptFrame = errors.New("codec: corrupt frame")
)

// FrameError carries the byte offset of a torn or corrupt frame.
type FrameError struct {
	Offset int64
	Kind   error // ErrTornTail or ErrCorruptFrame
	Detail string
}

func (e *FrameError) Error() string {
	return fmt.Sprintf("%v at offset %d: %s", e.Kind, e.Offset, e.Detail)
}

// Unwrap supports errors.Is with ErrTornTail / ErrCorruptFrame.
func (e *FrameError) Unwrap() error { return e.Kind }

// AppendFrame appends a framed record to dst.
func AppendFrame(dst []byte, typ uint8, payload []byte) []byte {
	var hdr [FrameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], CRC([]byte{typ}, payload))
	hdr[8] = typ
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// FrameScanner reads frames sequentially from an io.ReaderAt of known size.
type FrameScanner struct {
	r          io.ReaderAt
	size       int64
	off        int64
	maxPayload uint32
	validTypes func(uint8) bool
	err        error
	typ        uint8
	payload    []byte
}

// NewFrameScanner scans frames in r[start:size]. Payloads longer than
// maxPayload are corruption. validType may be nil to accept any type.
func NewFrameScanner(r io.ReaderAt, start, size int64, maxPayload uint32, validType func(uint8) bool) *FrameScanner {
	return &FrameScanner{r: r, off: start, size: size, maxPayload: maxPayload, validTypes: validType}
}

// Next advances to the next frame. It returns false at clean end of input or
// on error (see Err).
func (s *FrameScanner) Next() bool {
	if s.err != nil || s.off >= s.size {
		return false
	}
	remaining := s.size - s.off
	if remaining < FrameHeaderSize {
		s.err = &FrameError{Offset: s.off, Kind: ErrTornTail, Detail: fmt.Sprintf("%d header bytes", remaining)}
		return false
	}
	var hdr [FrameHeaderSize]byte
	if _, err := s.r.ReadAt(hdr[:], s.off); err != nil && !errors.Is(err, io.EOF) {
		s.err = err
		return false
	}
	length := binary.LittleEndian.Uint32(hdr[0:4])
	crc := binary.LittleEndian.Uint32(hdr[4:8])
	typ := hdr[8]
	if length > s.maxPayload {
		s.err = &FrameError{Offset: s.off, Kind: ErrCorruptFrame, Detail: fmt.Sprintf("length %d exceeds max %d", length, s.maxPayload)}
		return false
	}
	if int64(length) > remaining-FrameHeaderSize {
		s.err = &FrameError{Offset: s.off, Kind: ErrTornTail, Detail: fmt.Sprintf("payload %d bytes, %d available", length, remaining-FrameHeaderSize)}
		return false
	}
	payload := make([]byte, length)
	if length > 0 {
		n, err := s.r.ReadAt(payload, s.off+FrameHeaderSize)
		if n < int(length) {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			s.err = err
			return false
		}
	}
	if CRC([]byte{typ}, payload) != crc {
		s.err = &FrameError{Offset: s.off, Kind: ErrCorruptFrame, Detail: "checksum mismatch"}
		return false
	}
	if s.validTypes != nil && !s.validTypes(typ) {
		s.err = &FrameError{Offset: s.off, Kind: ErrCorruptFrame, Detail: fmt.Sprintf("unknown frame type %d", typ)}
		return false
	}
	s.typ, s.payload = typ, payload
	s.off += FrameHeaderSize + int64(length)
	return true
}

// Type returns the current frame type.
func (s *FrameScanner) Type() uint8 { return s.typ }

// Payload returns the current frame payload (owned by the caller).
func (s *FrameScanner) Payload() []byte { return s.payload }

// Offset returns the offset just past the last valid frame.
func (s *FrameScanner) Offset() int64 { return s.off }

// Err returns the terminating error, nil at a clean end.
func (s *FrameScanner) Err() error { return s.err }
