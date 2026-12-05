package keyspace

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestUserKeysNeverCollideWithMeta(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	meta := MetaKey([]byte("applied"))
	for i := 0; i < 10000; i++ {
		k := make([]byte, rng.Intn(16))
		rng.Read(k)
		uk := UserKey(k)
		if uk[0] != NSUser || bytes.Equal(uk, meta) {
			t.Fatalf("collision for %x", k)
		}
		if !bytes.Equal(StripUser(uk), k) {
			t.Fatal("round trip")
		}
	}
	// Even a client key that literally contains the metadata encoding stays
	// in the user namespace.
	if bytes.Equal(UserKey(meta), meta) || !IsUser(UserKey(meta)) {
		t.Fatal("metadata bytes as user key must remain a user key")
	}
}

func TestMetaKeyLengthPrefixUnambiguous(t *testing.T) {
	a := MetaKey([]byte("ab"), []byte("c"))
	b := MetaKey([]byte("a"), []byte("bc"))
	if bytes.Equal(a, b) {
		t.Fatal("ambiguous encoding")
	}
	parts, err := DecodeMeta(a)
	if err != nil || len(parts) != 2 || string(parts[0]) != "ab" || string(parts[1]) != "c" {
		t.Fatalf("decode %q %v", parts, err)
	}
	if _, err := DecodeMeta([]byte{NSMeta, 0x05, 'a'}); err == nil {
		t.Fatal("truncated component must fail")
	}
}

func TestRanges(t *testing.T) {
	lo, hi := UserRange(nil, nil)
	if !bytes.Equal(lo, []byte{NSUser}) || !bytes.Equal(hi, []byte{NSUser + 1}) {
		t.Fatalf("full user range %x %x", lo, hi)
	}
	plo, phi := MetaPrefix([]byte("sess"))
	k := MetaKey([]byte("sess"), bytes.Repeat([]byte{0xFF}, 300))
	if bytes.Compare(k, plo) < 0 || bytes.Compare(k, phi) >= 0 {
		t.Fatal("prefix range must contain all sub-keys")
	}
	other := MetaKey([]byte("sesz"))
	if bytes.Compare(other, plo) >= 0 && bytes.Compare(other, phi) < 0 {
		t.Fatal("prefix range leaked a different first component")
	}
	if PrefixEnd([]byte{0xFF, 0xFF}) != nil {
		t.Fatal("all-0xFF prefix has no end")
	}
	if !bytes.Equal(PrefixEnd([]byte{0x01, 0xFF}), []byte{0x02}) {
		t.Fatal("prefix end carry")
	}
}
