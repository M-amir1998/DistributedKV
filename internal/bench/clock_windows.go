//go:build windows

package bench

import (
	"syscall"
	"time"
	"unsafe"
)

// On Windows the Go monotonic clock advances at timer-interrupt granularity
// (often ~0.5 ms), which is too coarse for sub-millisecond latencies, so the
// benchmark clock reads QueryPerformanceCounter directly.
var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	qpc      = kernel32.NewProc("QueryPerformanceCounter")
	qpf      = kernel32.NewProc("QueryPerformanceFrequency")
	qpcFreq  int64
)

func init() {
	qpf.Call(uintptr(unsafe.Pointer(&qpcFreq)))
}

// Now returns a high-resolution monotonic timestamp.
func Now() Instant {
	var c int64
	qpc.Call(uintptr(unsafe.Pointer(&c)))
	sec := c / qpcFreq
	frac := c % qpcFreq
	return Instant(sec*int64(time.Second) + frac*int64(time.Second)/qpcFreq)
}

// ClockName describes the clock source in result manifests.
const ClockName = "QueryPerformanceCounter"
