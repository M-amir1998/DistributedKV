package lsm

import (
	"errors"
	"fmt"

	"github.com/M-amir1998/DistributedKV/internal/codec"
	"github.com/M-amir1998/DistributedKV/internal/sstable"
	"github.com/M-amir1998/DistributedKV/internal/vfs"
)

// The manifest is the single authoritative description of the durable LSM
// state: the set of live tables, the oldest WAL segment that may still hold
// unflushed data (logNumber) and the next file number. It is replaced
// atomically (write MANIFEST.tmp, fsync, rename over MANIFEST, fsync dir).
// File enumeration is never used to decide which tables are live.
//
// Encoding: "DKVMAN01" | version u32 | nextFile u64 | logNumber u64 |
// count uvarint | count × table | crc32c u32 (over everything before it)
// where each table is fileNum u64 | size u64 | entries u64 | minSeq u64 |
// maxSeq u64 | smallest bytes | largest bytes.
const (
	manifestName    = "MANIFEST"
	manifestMagic   = "DKVMAN01"
	manifestVersion = 1
	maxTables       = 1 << 16
)

type manifest struct {
	nextFile  uint64
	logNumber uint64
	tables    []sstable.Meta
}

func (m *manifest) encode() []byte {
	b := append([]byte(nil), manifestMagic...)
	b = codec.AppendU32(b, manifestVersion)
	b = codec.AppendU64(b, m.nextFile)
	b = codec.AppendU64(b, m.logNumber)
	b = codec.AppendUvarintLen(b, len(m.tables))
	for _, t := range m.tables {
		b = codec.AppendU64(b, t.FileNum)
		b = codec.AppendU64(b, uint64(t.Size))
		b = codec.AppendU64(b, t.Entries)
		b = codec.AppendU64(b, t.MinSeq)
		b = codec.AppendU64(b, t.MaxSeq)
		b = codec.AppendBytes(b, t.Smallest)
		b = codec.AppendBytes(b, t.Largest)
	}
	return codec.AppendU32(b, codec.CRC(b))
}

var errManifestCorrupt = errors.New("lsm: corrupt manifest")

func decodeManifest(b []byte) (*manifest, error) {
	if len(b) < len(manifestMagic)+8 {
		return nil, fmt.Errorf("%w: %d bytes", errManifestCorrupt, len(b))
	}
	body, sum := b[:len(b)-4], codec.NewDecoder(b[len(b)-4:]).U32()
	if codec.CRC(body) != sum {
		return nil, fmt.Errorf("%w: checksum mismatch", errManifestCorrupt)
	}
	d := codec.NewDecoder(body)
	if string(d.Raw(len(manifestMagic))) != manifestMagic {
		return nil, fmt.Errorf("%w: bad magic", errManifestCorrupt)
	}
	if v := d.U32(); v != manifestVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", errManifestCorrupt, v)
	}
	m := &manifest{nextFile: d.U64(), logNumber: d.U64()}
	n := d.Count(maxTables, 42)
	seen := map[uint64]bool{}
	for i := 0; i < n && d.Err() == nil; i++ {
		t := sstable.Meta{FileNum: d.U64(), Size: int64(d.U64()), Entries: d.U64(), MinSeq: d.U64(), MaxSeq: d.U64()}
		t.Smallest = d.Bytes(sstable.MaxKeyLen)
		t.Largest = d.Bytes(sstable.MaxKeyLen)
		if d.Err() != nil {
			break
		}
		if seen[t.FileNum] || t.FileNum >= m.nextFile || t.MinSeq > t.MaxSeq {
			return nil, fmt.Errorf("%w: invalid table entry %d", errManifestCorrupt, t.FileNum)
		}
		seen[t.FileNum] = true
		m.tables = append(m.tables, t)
	}
	if err := d.Finish(); err != nil {
		return nil, fmt.Errorf("%w: %v", errManifestCorrupt, err)
	}
	if m.logNumber >= m.nextFile && m.nextFile != 0 {
		return nil, fmt.Errorf("%w: logNumber %d >= nextFile %d", errManifestCorrupt, m.logNumber, m.nextFile)
	}
	return m, nil
}

func writeManifest(fs vfs.FS, dir string, m *manifest) error {
	return vfs.WriteFileAtomic(fs, dir, manifestName, m.encode())
}

func readManifest(fs vfs.FS, dir string) (*manifest, error) {
	b, err := vfs.ReadFile(fs, vfs.Join(dir, manifestName))
	if err != nil {
		return nil, err
	}
	return decodeManifest(b)
}
