// Package wal implements an append-only, checksummed, segmented log.
//
// The storage engine uses it as its write-ahead log (one segment per
// memtable); the Raft store uses the same format for consensus history.
// These are different logs with different responsibilities: the Raft log
// protects consensus order, the storage WAL protects state-machine
// persistence. They never share files.
//
// Segment layout:
//
//	header (20 bytes): magic "DKVL" | version u16 | kind u8 | reserved u8 |
//	                   segment number u64 | crc32c(previous 16 bytes) u32
//	frames:            see codec.AppendFrame
//
// Failure model: appends are single writes followed (per policy) by fsync.
// A crash can leave an incomplete trailing frame, which recovery reports as a
// torn tail and truncates when reopening for append. A complete frame with a
// bad checksum, an over-limit length or an unknown type is corruption: replay
// fails closed and never skips over it. Any write or sync error makes the
// writer permanently failed (fsync errors are not retryable: the page cache
// state after a failed fsync is unknown), and the owner must stop accepting
// writes and recover by reopening.
package wal

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

// Kind identifies which subsystem owns a log.
type Kind uint8

// Log kinds.
const (
	KindStorage Kind = 1
	KindRaft    Kind = 2
)

const (
	magic         = "DKVL"
	formatVersion = 1
	// HeaderSize is the segment header length.
	HeaderSize = 20
	// DefaultMaxPayload bounds a single frame payload.
	DefaultMaxPayload = 64 << 20
)

// Errors.
var (
	// ErrFatal wraps any write/sync failure; the writer cannot continue.
	ErrFatal = errors.New("wal: fatal write/sync failure")
	// ErrBadHeader reports a segment header that is complete but invalid.
	ErrBadHeader = errors.New("wal: invalid segment header")
	// ErrTornHeader reports a segment shorter than its header (crash during
	// creation). Recovery treats the segment as empty.
	ErrTornHeader = errors.New("wal: incomplete segment header")
)

// SegmentName returns the file name for a segment number.
func SegmentName(num uint64) string { return fmt.Sprintf("%016d.wal", num) }

// ParseSegmentName extracts a segment number; ok is false for other files.
func ParseSegmentName(name string) (num uint64, ok bool) {
	if !strings.HasSuffix(name, ".wal") || len(name) != 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSuffix(name, ".wal"), 10, 64)
	return n, err == nil
}

func encodeHeader(kind Kind, num uint64) []byte {
	h := make([]byte, 0, HeaderSize)
	h = append(h, magic...)
	h = codec.AppendU16(h, formatVersion)
	h = append(h, byte(kind), 0)
	h = codec.AppendU64(h, num)
	return codec.AppendU32(h, codec.CRC(h))
}

func decodeHeader(b []byte, kind Kind) (num uint64, err error) {
	d := codec.NewDecoder(b)
	m := d.Raw(4)
	ver := d.U16()
	k := Kind(d.U8())
	d.U8()
	num = d.U64()
	crc := d.U32()
	if d.Err() != nil {
		return 0, ErrTornHeader
	}
	if codec.CRC(b[:16]) != crc {
		return 0, fmt.Errorf("%w: header checksum mismatch", ErrBadHeader)
	}
	if string(m) != magic {
		return 0, fmt.Errorf("%w: bad magic", ErrBadHeader)
	}
	if ver != formatVersion {
		return 0, fmt.Errorf("%w: unsupported format version %d", ErrBadHeader, ver)
	}
	if k != kind {
		return 0, fmt.Errorf("%w: log kind %d, expected %d", ErrBadHeader, k, kind)
	}
	return num, nil
}

// Writer appends frames to one segment. It is not safe for concurrent use;
// owners serialize access.
type Writer struct {
	fs     vfs.FS
	f      vfs.File
	path   string
	num    uint64
	size   atomic.Int64
	failed error
	buf    []byte
	maxP   uint32
}

// Create creates a new segment, writes and syncs its header and syncs the
// directory so the segment's existence is durable.
func Create(fs vfs.FS, dir string, num uint64, kind Kind) (*Writer, error) {
	path := vfs.Join(dir, SegmentName(num))
	f, err := fs.Create(path)
	if err != nil {
		return nil, err
	}
	hdr := encodeHeader(kind, num)
	if _, err := f.Write(hdr); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %v", ErrFatal, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %v", ErrFatal, err)
	}
	if err := fs.SyncDir(dir); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %v", ErrFatal, err)
	}
	w := &Writer{fs: fs, f: f, path: path, num: num, maxP: DefaultMaxPayload}
	w.size.Store(int64(len(hdr)))
	return w, nil
}

// OpenAppend reopens an existing segment for appending after recovery. The
// file is truncated to validEnd (as reported by Replay) and synced, so a torn
// tail can never be followed by new frames. If the header itself was torn
// (validEnd < HeaderSize) the header is rewritten.
func OpenAppend(fs vfs.FS, dir string, num uint64, kind Kind, validEnd int64) (*Writer, error) {
	path := vfs.Join(dir, SegmentName(num))
	f, err := fs.OpenAppend(path)
	if err != nil {
		return nil, err
	}
	size, err := f.Size()
	if err != nil {
		f.Close()
		return nil, err
	}
	w := &Writer{fs: fs, f: f, path: path, num: num, maxP: DefaultMaxPayload}
	if validEnd < HeaderSize {
		if err := f.Truncate(0); err != nil {
			f.Close()
			return nil, fmt.Errorf("%w: %v", ErrFatal, err)
		}
		hdr := encodeHeader(kind, num)
		if _, err := f.Write(hdr); err != nil {
			f.Close()
			return nil, fmt.Errorf("%w: %v", ErrFatal, err)
		}
		validEnd = HeaderSize
		size = 0
	}
	if size != validEnd {
		if err := f.Truncate(validEnd); err != nil {
			f.Close()
			return nil, fmt.Errorf("%w: %v", ErrFatal, err)
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %v", ErrFatal, err)
	}
	w.size.Store(validEnd)
	return w, nil
}

// Append writes one frame (not synced). On error the writer is failed.
func (w *Writer) Append(typ uint8, payload []byte) error {
	if w.failed != nil {
		return w.failed
	}
	if uint64(len(payload)) > uint64(w.maxP) {
		return fmt.Errorf("wal: payload %d exceeds max %d", len(payload), w.maxP)
	}
	w.buf = codec.AppendFrame(w.buf[:0], typ, payload)
	n, err := w.f.Write(w.buf)
	w.size.Add(int64(n))
	if err == nil && n != len(w.buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.failed = fmt.Errorf("%w: append to %s: %v", ErrFatal, vfs.Base(w.path), err)
		return w.failed
	}
	return nil
}

// Sync makes all appended frames durable. On error the writer is failed.
func (w *Writer) Sync() error {
	if w.failed != nil {
		return w.failed
	}
	if err := w.f.Sync(); err != nil {
		w.failed = fmt.Errorf("%w: sync %s: %v", ErrFatal, vfs.Base(w.path), err)
		return w.failed
	}
	return nil
}

// Failed returns the sticky failure, if any.
func (w *Writer) Failed() error { return w.failed }

// Size returns the segment size in bytes.
func (w *Writer) Size() int64 { return w.size.Load() }

// Num returns the segment number.
func (w *Writer) Num() uint64 { return w.num }

// Close closes the file without syncing.
func (w *Writer) Close() error { return w.f.Close() }

// ReplayResult summarises a replayed segment.
type ReplayResult struct {
	Segment uint64
	Frames  int
	// ValidEnd is the offset just after the last valid frame.
	ValidEnd int64
	// Torn is non-nil when the segment ended with an incomplete frame or an
	// incomplete header.
	Torn error
}

// Replay reads every valid frame of a segment in order and calls fn. It
// returns an error wrapping codec.ErrCorruptFrame or ErrBadHeader on
// corruption; a torn tail is reported in ReplayResult.Torn (not an error).
func Replay(fs vfs.FS, dir string, num uint64, kind Kind, maxPayload uint32, fn func(typ uint8, payload []byte) error) (ReplayResult, error) {
	res := ReplayResult{Segment: num}
	path := vfs.Join(dir, SegmentName(num))
	f, err := fs.Open(path)
	if err != nil {
		return res, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return res, err
	}
	hdr := make([]byte, HeaderSize)
	if size < HeaderSize {
		res.Torn = ErrTornHeader
		return res, nil
	}
	if _, err := f.ReadAt(hdr, 0); err != nil && !errors.Is(err, io.EOF) {
		return res, err
	}
	got, err := decodeHeader(hdr, kind)
	if err != nil {
		return res, fmt.Errorf("segment %s: %w", SegmentName(num), err)
	}
	if got != num {
		return res, fmt.Errorf("%w: segment number %d in file %s", ErrBadHeader, got, SegmentName(num))
	}
	res.ValidEnd = HeaderSize
	sc := codec.NewFrameScanner(f, HeaderSize, size, maxPayload, nil)
	for sc.Next() {
		if err := fn(sc.Type(), sc.Payload()); err != nil {
			return res, err
		}
		res.Frames++
		res.ValidEnd = sc.Offset()
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, codec.ErrTornTail) {
			res.Torn = err
			return res, nil
		}
		return res, fmt.Errorf("segment %s: %w", SegmentName(num), err)
	}
	return res, nil
}

// InspectReport describes a segment without exposing payload bytes.
type InspectReport struct {
	Segment     uint64
	Kind        Kind
	SizeBytes   int64
	Frames      int
	FrameTypes  map[uint8]int
	ValidEnd    int64
	TornTail    string
	Corruption  string
	HeaderError string
}

// Inspect validates a segment and reports structure and the location of any
// torn tail or corruption. It never returns payload contents.
func Inspect(fs vfs.FS, dir string, num uint64, kind Kind) InspectReport {
	rep := InspectReport{Segment: num, Kind: kind, FrameTypes: map[uint8]int{}}
	rep.SizeBytes, _ = fs.Stat(vfs.Join(dir, SegmentName(num)))
	res, err := Replay(fs, dir, num, kind, DefaultMaxPayload, func(typ uint8, _ []byte) error {
		rep.FrameTypes[typ]++
		return nil
	})
	rep.Frames, rep.ValidEnd = res.Frames, res.ValidEnd
	if res.Torn != nil {
		rep.TornTail = res.Torn.Error()
	}
	if err != nil {
		if errors.Is(err, ErrBadHeader) {
			rep.HeaderError = err.Error()
		} else {
			rep.Corruption = err.Error()
		}
	}
	return rep
}
