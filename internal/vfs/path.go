package vfs

import (
	"path"
	"path/filepath"
	"strings"
)

// Join joins path elements with forward slashes. Both OS and Mem accept
// forward-slash paths on every platform.
func Join(elem ...string) string {
	parts := make([]string, len(elem))
	for i, e := range elem {
		parts[i] = filepath.ToSlash(e)
	}
	return path.Join(parts...)
}

// Dir returns the parent directory of p.
func Dir(p string) string { return path.Dir(clean(p)) }

// Base returns the last element of p.
func Base(p string) string { return path.Base(clean(p)) }

func clean(p string) string {
	p = path.Clean(filepath.ToSlash(p))
	return strings.TrimSuffix(p, "/")
}
