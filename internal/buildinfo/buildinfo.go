// Package buildinfo exposes version metadata injected at link time.
package buildinfo

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// Version is overridden with -ldflags "-X .../internal/buildinfo.Version=v0.x.y".
var Version = "v0.1.0-dev"

// Commit returns the VCS revision recorded by the Go toolchain, if any.
func Commit() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	rev, dirty := "unknown", false
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
			if len(rev) > 12 {
				rev = rev[:12]
			}
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if dirty {
		rev += "-dirty"
	}
	return rev
}

// String renders a single-line version banner.
func String(binary string) string {
	return fmt.Sprintf("%s %s (commit %s, %s, %s/%s)", binary, Version, Commit(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
