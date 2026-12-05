//go:build !windows

package bench

import "time"

var epoch = time.Now()

// Now returns a high-resolution monotonic timestamp.
func Now() Instant { return Instant(time.Since(epoch)) }

// ClockName describes the clock source in result manifests.
const ClockName = "go monotonic clock"
