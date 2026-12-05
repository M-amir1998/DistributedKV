// Package sstable implements immutable sorted string tables.
//
// File layout (format version 1, little-endian):
//
//	header  (16): magic "DKVSST01" | version u32 | reserved u32
//	data blocks : entries... | crc32c(entries) u32
//	    entry   : key bytes | seq u64 | kind u8 (0 put, 1 tombstone) | value bytes (put only)
//	index block : smallest bytes | count uvarint |
//	              count × { lastKey bytes | offset u64 | length u32 } | crc32c u32
//	bloom block : bloom encoding | crc32c u32
//	footer  (64): indexOff u64 | indexLen u32 | bloomOff u64 | bloomLen u32 |
//	              entries u64 | minSeq u64 | maxSeq u64 | version u32 |
//	              crc32c(previous 52 bytes) u32 | magic "DKVSST01"
//
// "bytes" = uvarint length + raw bytes. Block lengths exclude the trailing CRC.
// Keys are unique within a table and strictly increasing. Every offset and
// length is validated against the file size before use; block contents are
// checksum-verified on every read and their ordering is re-validated, so a
// corrupt table produces an error rather than wrong results.
package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/M-amir1998/DistributedKV/internal/bloom"
	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

const (
	magic         = "DKVSST01"
	formatVersion = 1
	headerSize    = 16
	footerSize    = 64
	// DefaultBlockSize is the target uncompressed data block size.
	DefaultBlockSize = 4096
	// MaxBlockLen bounds one data block (a single large value may exceed the
	// target size; values are limited to 1 MiB by the API).
	MaxBlockLen = 8 << 20
	// MaxKeyLen bounds keys read from tables (engine keys = 1 + user key).
	MaxKeyLen = 4096
	// MaxValueLen bounds values read from tables.
	MaxValueLen = 4 << 20
)

// ErrCorrupt reports a malformed or checksum-failing table.
var ErrCorrupt = errors.New("sstable: corrupt table")

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

// FileName returns the table file name for a file number.
func FileName(num uint64) string { return fmt.Sprintf("%016d.sst", num) }

// ParseFileName extracts a file number from a table file name.
func ParseFileName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, ".sst") || len(name) != 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSuffix(name, ".sst"), 10, 64)
	return n, err == nil
}

// Meta describes a finished table.
type Meta struct {
	FileNum  uint64
	Size     int64
	Entries  uint64
	Smallest []byte
	Largest  []byte
	MinSeq   uint64
	MaxSeq   uint64
}

// WriterOptions tunes table construction.
type WriterOptions struct {
	BlockSize  int
	BitsPerKey int // 0 disables the Bloom filter (an empty filter is still written)
}

type indexEntry struct {
	lastKey []byte
	offset  uint64
	length  uint32
}

// Writer builds a table. Records must be added in strictly increasing key
// order. Finish syncs the file; the caller makes the directory entry durable.
type Writer struct {
	fs       vfs.FS
	f        vfs.File
	path     string
	opts     WriterOptions
	off      uint64
	block    []byte
	blockLen int
	index    []indexEntry
	hashes   []uint64
	lastKey  []byte
	smallest []byte
	entries  uint64
	minSeq   uint64
	maxSeq   uint64
	err      error
}

// NewWriter creates the table file.
func NewWriter(fs vfs.FS, path string, opts WriterOptions) (*Writer, error) {
	if opts.BlockSize <= 0 {
		opts.BlockSize = DefaultBlockSize
	}
	f, err := fs.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{fs: fs, f: f, path: path, opts: opts}
	hdr := append([]byte(magic), 0, 0, 0, 0, 0, 0, 0, 0)
	copy(hdr[8:], codec.AppendU32(nil, formatVersion))
	w.write(hdr)
	return w, w.err
}

func (w *Writer) write(b []byte) {
	if w.err != nil {
		return
	}
	n, err := w.f.Write(b)
	w.off += uint64(n)
	if err == nil && n != len(b) {
		err = fmt.Errorf("sstable: short write")
	}
	w.err = err
}

// Add appends a record.
func (w *Writer) Add(r storage.Record) error {
	if w.err != nil {
		return w.err
	}
	if len(r.Key) > MaxKeyLen || len(r.Value) > MaxValueLen {
		return fmt.Errorf("sstable: record exceeds size limits")
	}
	if w.lastKey != nil && bytes.Compare(r.Key, w.lastKey) <= 0 {
		return fmt.Errorf("sstable: keys not strictly increasing")
	}
	if w.smallest == nil {
		w.smallest = append([]byte(nil), r.Key...)
	}
	w.block = codec.AppendBytes(w.block, r.Key)
	w.block = codec.AppendU64(w.block, r.Seq)
	if r.Tombstone {
		w.block = append(w.block, 1)
	} else {
		w.block = append(w.block, 0)
		w.block = codec.AppendBytes(w.block, r.Value)
	}
	w.lastKey = append(w.lastKey[:0], r.Key...)
	w.hashes = append(w.hashes, bloom.Hash(r.Key))
	w.entries++
	if w.minSeq == 0 || r.Seq < w.minSeq {
		w.minSeq = r.Seq
	}
	if r.Seq > w.maxSeq {
		w.maxSeq = r.Seq
	}
	if len(w.block) >= w.opts.BlockSize {
		w.flushBlock()
	}
	return w.err
}

func (w *Writer) flushBlock() {
	if len(w.block) == 0 {
		return
	}
	if len(w.block) > MaxBlockLen {
		w.err = fmt.Errorf("sstable: block of %d bytes exceeds max", len(w.block))
		return
	}
	w.index = append(w.index, indexEntry{lastKey: append([]byte(nil), w.lastKey...), offset: w.off, length: uint32(len(w.block))})
	w.write(codec.AppendU32(w.block, codec.CRC(w.block)))
	w.block = w.block[:0]
}

// Finish writes the index, filter and footer, syncs and closes the file.
func (w *Writer) Finish() (Meta, error) {
	w.flushBlock()
	if w.err != nil {
		w.Abort()
		return Meta{}, w.err
	}
	idx := codec.AppendBytes(nil, w.smallest)
	idx = codec.AppendUvarintLen(idx, len(w.index))
	for _, e := range w.index {
		idx = codec.AppendBytes(idx, e.lastKey)
		idx = codec.AppendU64(idx, e.offset)
		idx = codec.AppendU32(idx, e.length)
	}
	indexOff := w.off
	w.write(codec.AppendU32(idx, codec.CRC(idx)))
	var flt []byte
	if w.opts.BitsPerKey > 0 {
		flt = bloom.Build(w.hashes, w.opts.BitsPerKey)
	} else {
		// A filter with an unknown version disables filtering safely.
		flt = []byte{0, 0, 0, 0, 0, 0, 0}
	}
	bloomOff := w.off
	w.write(codec.AppendU32(flt, codec.CRC(flt)))
	ft := codec.AppendU64(nil, indexOff)
	ft = codec.AppendU32(ft, uint32(len(idx)))
	ft = codec.AppendU64(ft, bloomOff)
	ft = codec.AppendU32(ft, uint32(len(flt)))
	ft = codec.AppendU64(ft, w.entries)
	ft = codec.AppendU64(ft, w.minSeq)
	ft = codec.AppendU64(ft, w.maxSeq)
	ft = codec.AppendU32(ft, formatVersion)
	ft = codec.AppendU32(ft, codec.CRC(ft))
	ft = append(ft, magic...)
	w.write(ft)
	if w.err == nil {
		w.err = w.f.Sync()
	}
	if w.err != nil {
		w.Abort()
		return Meta{}, w.err
	}
	if err := w.f.Close(); err != nil {
		return Meta{}, err
	}
	return Meta{
		Size: int64(w.off), Entries: w.entries, Smallest: w.smallest,
		Largest: append([]byte(nil), w.lastKey...), MinSeq: w.minSeq, MaxSeq: w.maxSeq,
	}, nil
}

// Abort closes and removes a partially written table.
func (w *Writer) Abort() {
	w.f.Close()
	w.fs.Remove(w.path)
}

// EstimatedSize returns bytes written so far plus the pending block.
func (w *Writer) EstimatedSize() uint64 { return w.off + uint64(len(w.block)) }

// Reader serves point lookups and iteration over one table. It is safe for
// concurrent use (ReadAt is positionless; index and filter are immutable).
type Reader struct {
	f        vfs.File
	size     int64
	index    []indexEntry
	filter   *bloom.Filter
	smallest []byte
	entries  uint64
	minSeq   uint64
	maxSeq   uint64
	dataEnd  uint64
}

// Open validates the header, footer, index and filter of a table.
func Open(fs vfs.FS, path string) (*Reader, error) {
	f, err := fs.Open(path)
	if err != nil {
		return nil, err
	}
	r, err := open(f)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", vfs.Base(path), err)
	}
	return r, nil
}

func readFull(f vfs.File, off uint64, n uint64) ([]byte, error) {
	buf := make([]byte, n)
	got, err := f.ReadAt(buf, int64(off))
	if uint64(got) != n {
		return nil, corrupt("short read at %d (%v)", off, err)
	}
	return buf, nil
}

func open(f vfs.File) (*Reader, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < headerSize+footerSize {
		return nil, corrupt("file too small (%d bytes)", size)
	}
	hdr, err := readFull(f, 0, headerSize)
	if err != nil {
		return nil, err
	}
	if string(hdr[:8]) != magic {
		return nil, corrupt("bad header magic")
	}
	if v := codec.NewDecoder(hdr[8:12]).U32(); v != formatVersion {
		return nil, corrupt("unsupported format version %d", v)
	}
	ft, err := readFull(f, uint64(size-footerSize), footerSize)
	if err != nil {
		return nil, err
	}
	if string(ft[56:]) != magic {
		return nil, corrupt("bad footer magic")
	}
	d := codec.NewDecoder(ft)
	indexOff, indexLen := d.U64(), uint64(d.U32())
	bloomOff, bloomLen := d.U64(), uint64(d.U32())
	entries, minSeq, maxSeq := d.U64(), d.U64(), d.U64()
	ver, crc := d.U32(), d.U32()
	if codec.CRC(ft[:52]) != crc {
		return nil, corrupt("footer checksum mismatch")
	}
	if ver != formatVersion {
		return nil, corrupt("unsupported footer version %d", ver)
	}
	footerOff := uint64(size - footerSize)
	// Layout: header | data | index+crc | bloom+crc | footer, contiguous.
	if indexOff < headerSize || indexOff > footerOff || indexLen+4 > footerOff-indexOff ||
		bloomOff != indexOff+indexLen+4 || bloomLen+4 != footerOff-bloomOff {
		return nil, corrupt("block offsets out of range or overlapping")
	}
	idxBuf, err := readFull(f, indexOff, indexLen+4)
	if err != nil {
		return nil, err
	}
	if codec.CRC(idxBuf[:indexLen]) != codec.NewDecoder(idxBuf[indexLen:]).U32() {
		return nil, corrupt("index checksum mismatch")
	}
	r := &Reader{f: f, size: size, entries: entries, minSeq: minSeq, maxSeq: maxSeq, dataEnd: indexOff}
	id := codec.NewDecoder(idxBuf[:indexLen])
	r.smallest = id.Bytes(MaxKeyLen)
	n := id.Count(int(indexLen), 10)
	next := uint64(headerSize)
	for i := 0; i < n && id.Err() == nil; i++ {
		e := indexEntry{lastKey: id.Bytes(MaxKeyLen), offset: id.U64(), length: id.U32()}
		if id.Err() != nil {
			break
		}
		if e.offset != next || e.length == 0 || uint64(e.length) > MaxBlockLen || e.offset+uint64(e.length)+4 > indexOff {
			return nil, corrupt("index entry %d: block [%d,+%d) invalid", i, e.offset, e.length)
		}
		if i > 0 && bytes.Compare(e.lastKey, r.index[i-1].lastKey) <= 0 {
			return nil, corrupt("index keys not increasing at %d", i)
		}
		next = e.offset + uint64(e.length) + 4
		r.index = append(r.index, e)
	}
	if err := id.Finish(); err != nil {
		return nil, corrupt("index: %v", err)
	}
	if next != indexOff {
		return nil, corrupt("data region not fully covered by index")
	}
	if (entries == 0) != (len(r.index) == 0) {
		return nil, corrupt("entry count inconsistent with index")
	}
	if len(r.index) > 0 && bytes.Compare(r.smallest, r.index[0].lastKey) > 0 {
		return nil, corrupt("smallest key after first block")
	}
	bb, err := readFull(f, bloomOff, bloomLen+4)
	if err != nil {
		return nil, err
	}
	if codec.CRC(bb[:bloomLen]) != codec.NewDecoder(bb[bloomLen:]).U32() {
		return nil, corrupt("filter checksum mismatch")
	}
	flt, err := bloom.Decode(bb[:bloomLen])
	if err != nil {
		return nil, corrupt("filter: %v", err)
	}
	r.filter = flt
	return r, nil
}

// Close releases the file handle.
func (r *Reader) Close() error { return r.f.Close() }

// Meta returns the table's metadata (FileNum is left zero).
func (r *Reader) Meta() Meta {
	m := Meta{Size: r.size, Entries: r.entries, Smallest: r.smallest, MinSeq: r.minSeq, MaxSeq: r.maxSeq}
	if len(r.index) > 0 {
		m.Largest = r.index[len(r.index)-1].lastKey
	}
	return m
}

// FilterDisabled reports whether lookups bypass the Bloom filter.
func (r *Reader) FilterDisabled() bool { return r.filter.Disabled() }

type blockEntry struct {
	key  []byte
	val  []byte
	seq  uint64
	tomb bool
}

// readBlock loads, checksums and decodes block i, validating key order
// within the block and against neighbouring index keys.
func (r *Reader) readBlock(i int) ([]blockEntry, error) {
	e := r.index[i]
	buf, err := readFull(r.f, e.offset, uint64(e.length)+4)
	if err != nil {
		return nil, err
	}
	body := buf[:e.length]
	if codec.CRC(body) != codec.NewDecoder(buf[e.length:]).U32() {
		return nil, corrupt("block %d checksum mismatch", i)
	}
	d := codec.NewDecoder(body)
	var out []blockEntry
	for d.Remaining() > 0 && d.Err() == nil {
		be := blockEntry{key: d.BytesRef(MaxKeyLen), seq: d.U64()}
		switch d.U8() {
		case 0:
			be.val = d.BytesRef(MaxValueLen)
		case 1:
			be.tomb = true
		default:
			return nil, corrupt("block %d: bad entry kind", i)
		}
		if d.Err() != nil {
			break
		}
		if len(out) > 0 && bytes.Compare(be.key, out[len(out)-1].key) <= 0 {
			return nil, corrupt("block %d: keys not increasing", i)
		}
		out = append(out, be)
	}
	if d.Err() != nil {
		return nil, corrupt("block %d: %v", i, d.Err())
	}
	if len(out) == 0 || !bytes.Equal(out[len(out)-1].key, e.lastKey) {
		return nil, corrupt("block %d: last key does not match index", i)
	}
	if i > 0 && bytes.Compare(out[0].key, r.index[i-1].lastKey) <= 0 {
		return nil, corrupt("block %d overlaps previous block", i)
	}
	return out, nil
}

// blockFor returns the first block whose last key >= key.
func (r *Reader) blockFor(key []byte) int {
	return sort.Search(len(r.index), func(i int) bool { return bytes.Compare(r.index[i].lastKey, key) >= 0 })
}

// Get looks up key. found reports presence of a record (possibly a tombstone).
func (r *Reader) Get(key []byte) (rec storage.Record, found bool, err error) {
	if !r.filter.MayContain(key) {
		return storage.Record{}, false, nil
	}
	bi := r.blockFor(key)
	if bi == len(r.index) {
		return storage.Record{}, false, nil
	}
	ents, err := r.readBlock(bi)
	if err != nil {
		return storage.Record{}, false, err
	}
	j := sort.Search(len(ents), func(j int) bool { return bytes.Compare(ents[j].key, key) >= 0 })
	if j == len(ents) || !bytes.Equal(ents[j].key, key) {
		return storage.Record{}, false, nil
	}
	be := ents[j]
	rec = storage.Record{Key: append([]byte(nil), be.key...), Seq: be.seq, Tombstone: be.tomb}
	if !be.tomb {
		rec.Value = append(make([]byte, 0, len(be.val)), be.val...)
	}
	return rec, true, nil
}

// Iterator returns a new iterator (positioned nowhere until SeekGE).
func (r *Reader) Iterator() storage.Iterator { return &iterator{r: r, block: -1} }

type iterator struct {
	r     *Reader
	block int
	ents  []blockEntry
	pos   int
	err   error
}

func (it *iterator) load(i int) bool {
	for ; i < len(it.r.index); i++ {
		ents, err := it.r.readBlock(i)
		if err != nil {
			it.err = err
			it.ents = nil
			return false
		}
		it.block, it.ents, it.pos = i, ents, 0
		if len(ents) > 0 {
			return true
		}
	}
	it.block, it.ents = len(it.r.index), nil
	return false
}

func (it *iterator) SeekGE(key []byte) {
	it.err = nil
	bi := 0
	if key != nil {
		bi = it.r.blockFor(key)
	}
	if !it.load(bi) {
		return
	}
	if key != nil {
		it.pos = sort.Search(len(it.ents), func(j int) bool { return bytes.Compare(it.ents[j].key, key) >= 0 })
		if it.pos == len(it.ents) {
			it.load(it.block + 1)
		}
	}
}

func (it *iterator) Valid() bool { return it.err == nil && it.ents != nil && it.pos < len(it.ents) }

func (it *iterator) Next() {
	it.pos++
	if it.pos >= len(it.ents) {
		it.load(it.block + 1)
	}
}

func (it *iterator) Record() storage.Record {
	be := it.ents[it.pos]
	return storage.Record{Key: be.key, Value: be.val, Seq: be.seq, Tombstone: be.tomb}
}

func (it *iterator) Err() error   { return it.err }
func (it *iterator) Close() error { it.ents = nil; return nil }
