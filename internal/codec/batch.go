package codec

import (
	"fmt"

	"github.com/M-amir1998/DistributedKV/internal/storage"
)

// Batch encoding (payload of a WAL frame; one frame = one atomic batch):
//
//	version u8 (=1) | seq u64 | count uvarint |
//	count × { kind u8 (0=put,1=delete) | key bytes | value bytes (put only) }
const batchVersion = 1

// BatchLimits bounds decoded batches.
type BatchLimits struct {
	MaxOps      int
	MaxKeyLen   int
	MaxValueLen int
}

// EncodeBatch encodes ops (as returned by storage.Batch.Ops) with seq.
func EncodeBatch(dst []byte, seq uint64, ops []storage.Op) []byte {
	dst = append(dst, batchVersion)
	dst = AppendU64(dst, seq)
	dst = AppendUvarintLen(dst, len(ops))
	for _, op := range ops {
		if op.Delete {
			dst = append(dst, 1)
			dst = AppendBytes(dst, op.Key)
		} else {
			dst = append(dst, 0)
			dst = AppendBytes(dst, op.Key)
			dst = AppendBytes(dst, op.Value)
		}
	}
	return dst
}

// DecodeBatch decodes a batch payload. Keys and values are copied.
func DecodeBatch(p []byte, lim BatchLimits) (seq uint64, b *storage.Batch, err error) {
	d := NewDecoder(p)
	if v := d.U8(); d.Err() == nil && v != batchVersion {
		return 0, nil, fmt.Errorf("%w: unsupported batch version %d", ErrMalformed, v)
	}
	seq = d.U64()
	n := d.Count(lim.MaxOps, 2)
	b = storage.NewBatch()
	for i := 0; i < n && d.Err() == nil; i++ {
		kind := d.U8()
		key := d.BytesRef(lim.MaxKeyLen)
		switch kind {
		case 0:
			val := d.BytesRef(lim.MaxValueLen)
			if d.Err() == nil {
				b.Put(key, val)
			}
		case 1:
			if d.Err() == nil {
				b.Delete(key)
			}
		default:
			return 0, nil, fmt.Errorf("%w: bad op kind %d", ErrMalformed, kind)
		}
	}
	if err := d.Finish(); err != nil {
		return 0, nil, err
	}
	if b.Len() != n {
		return 0, nil, fmt.Errorf("%w: duplicate keys in encoded batch", ErrMalformed)
	}
	return seq, b, nil
}

// AppendUvarintLen appends a non-negative int as a uvarint.
func AppendUvarintLen(dst []byte, n int) []byte {
	if n < 0 {
		panic("codec: negative length")
	}
	for v := uint64(n); ; v >>= 7 {
		if v < 0x80 {
			return append(dst, byte(v))
		}
		dst = append(dst, byte(v)|0x80)
	}
}
