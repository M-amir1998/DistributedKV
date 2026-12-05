package bench

import "time"

// Instant is a monotonic timestamp in nanoseconds from an arbitrary origin.
type Instant int64

// Sub returns i - j.
func (i Instant) Sub(j Instant) time.Duration { return time.Duration(i - j) }

// Add returns i + d.
func (i Instant) Add(d time.Duration) Instant { return i + Instant(d) }

// Before reports i < j.
func (i Instant) Before(j Instant) bool { return i < j }
