package buildinfo

import (
	"strings"
	"testing"
)

func TestStringContainsVersionAndBinary(t *testing.T) {
	s := String("dkv-server")
	if !strings.HasPrefix(s, "dkv-server "+Version) {
		t.Fatalf("unexpected banner %q", s)
	}
	if Commit() == "" {
		t.Fatal("commit must never be empty")
	}
}
