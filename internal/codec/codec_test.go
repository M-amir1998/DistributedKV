package codec

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/storage"
)

var lim = BatchLimits{MaxOps: 1000, MaxKeyLen: 1024, MaxValueLen: 1 << 20}

func TestCRCKnownVector(t *testing.T) {
	// CRC32C("123456789") = 0xE3069283 (standard check value).
	if got := CRC([]byte("123456789")); got != 0xE3069283 {
		t.Fatalf("crc32c check value %08x", got)
	}
	if CRC([]byte("1234"), []byte("56789")) != CRC([]byte("123456789")) {
		t.Fatal("multi-part CRC must equal concatenation")
	}
}

func TestDecoderBoundsAndStickyErrors(t *testing.T) {
	b := AppendBytes(nil, []byte("hello"))
	d := NewDecoder(b)
	if got := d.Bytes(3); got != nil || d.Err() == nil {
		t.Fatal("length over max must fail")
	}
	if d.U64() != 0 {
		t.Fatal("sticky error must return zero")
	}
	// Length bomb: uvarint claiming 2^40 bytes must fail without allocating.
	bomb := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x20}
	d = NewDecoder(bomb)
	if d.Bytes(1<<62) != nil || !errors.Is(d.Err(), ErrMalformed) {
		t.Fatal("bomb must fail")
	}
	d = NewDecoder([]byte{0xFF, 0xFF, 0xFF, 0x0F})
	if d.Count(1<<30, 8); d.Err() == nil {
		t.Fatal("count that cannot fit must fail")
	}
	d = NewDecoder([]byte{1, 2})
	d.U8()
	if d.Finish() == nil {
		t.Fatal("trailing bytes must fail Finish")
	}
}

func TestBatchRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 200; i++ {
		b := storage.NewBatch()
		for j := 0; j < 1+rng.Intn(20); j++ {
			k := make([]byte, 1+rng.Intn(10))
			rng.Read(k)
			if rng.Intn(3) == 0 {
				b.Delete(k)
			} else {
				v := make([]byte, rng.Intn(30))
				rng.Read(v)
				b.Put(k, v)
			}
		}
		enc := EncodeBatch(nil, uint64(i+1), b.Ops())
		seq, got, err := DecodeBatch(enc, lim)
		if err != nil || seq != uint64(i+1) {
			t.Fatalf("decode: %v", err)
		}
		a, c := b.Ops(), got.Ops()
		if len(a) != len(c) {
			t.Fatal("op count")
		}
		for j := range a {
			if !bytes.Equal(a[j].Key, c[j].Key) || !bytes.Equal(a[j].Value, c[j].Value) || a[j].Delete != c[j].Delete {
				t.Fatalf("op %d mismatch", j)
			}
		}
		// Every strict prefix must fail to decode (no partial batch).
		for cut := 0; cut < len(enc); cut += 1 + len(enc)/16 {
			if _, _, err := DecodeBatch(enc[:cut], lim); err == nil {
				t.Fatalf("prefix %d/%d decoded", cut, len(enc))
			}
		}
	}
}

func TestFrameScannerClassification(t *testing.T) {
	var buf []byte
	buf = AppendFrame(buf, 1, []byte("alpha"))
	buf = AppendFrame(buf, 2, []byte{})
	buf = AppendFrame(buf, 3, []byte("gamma"))
	scan := func(b []byte) (int, error) {
		s := NewFrameScanner(bytes.NewReader(b), 0, int64(len(b)), 1024, nil)
		n := 0
		for s.Next() {
			n++
		}
		return n, s.Err()
	}
	if n, err := scan(buf); n != 3 || err != nil {
		t.Fatalf("clean: %d %v", n, err)
	}
	// Every truncation inside the last frame is a torn tail with 2 frames.
	last := len(buf) - (FrameHeaderSize + 5)
	for cut := last + 1; cut < len(buf); cut++ {
		n, err := scan(buf[:cut])
		if n != 2 || !errors.Is(err, ErrTornTail) {
			t.Fatalf("cut %d: n=%d err=%v", cut, n, err)
		}
	}
	// Bit flip in a complete frame payload is corruption, even in the last frame.
	bad := append([]byte(nil), buf...)
	bad[len(bad)-1] ^= 1
	if n, err := scan(bad); n != 2 || !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("flip last: %d %v", n, err)
	}
	bad = append([]byte(nil), buf...)
	bad[FrameHeaderSize] ^= 1 // inside first payload
	if n, err := scan(bad); n != 0 || !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("flip first: %d %v", n, err)
	}
	// Length over the limit is corruption, not a torn tail.
	bomb := AppendFrame(nil, 1, make([]byte, 2000))
	if _, err := scan(bomb); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("over-limit length: %v", err)
	}
	var fe *FrameError
	if _, err := scan(bad); !errors.As(err, &fe) || fe.Offset != 0 {
		t.Fatalf("frame error offset: %v", err)
	}
}

func FuzzDecodeBatch(f *testing.F) {
	b := storage.NewBatch()
	b.Put([]byte("k"), []byte("v"))
	b.Delete([]byte("d"))
	f.Add(EncodeBatch(nil, 7, b.Ops()))
	f.Add([]byte{1})
	f.Add([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F})
	f.Fuzz(func(t *testing.T, data []byte) {
		seq, got, err := DecodeBatch(data, lim)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to the same bytes.
		if re := EncodeBatch(nil, seq, got.Ops()); !bytes.Equal(re, data) {
			// Ops() sorts by key; inputs with unsorted keys are valid but not canonical.
			_, again, err := DecodeBatch(re, lim)
			if err != nil || again.Len() != got.Len() {
				t.Fatalf("re-encode mismatch")
			}
		}
	})
}

func FuzzFrameScanner(f *testing.F) {
	f.Add(AppendFrame(AppendFrame(nil, 1, []byte("a")), 2, []byte("bc")))
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewFrameScanner(bytes.NewReader(data), 0, int64(len(data)), 1<<16, nil)
		total := int64(0)
		for s.Next() {
			total += int64(FrameHeaderSize + len(s.Payload()))
		}
		if s.Offset() != total {
			t.Fatalf("offset %d != consumed %d", s.Offset(), total)
		}
		if s.Err() == nil && total != int64(len(data)) {
			t.Fatalf("clean end must consume all input")
		}
	})
}
