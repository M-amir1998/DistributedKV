//go:build linux || darwin || freebsd || netbsd || openbsd

package vfs

import (
	"fmt"
	"io"
	"os"
	"syscall"
)

type unixLock struct{ f *os.File }

func (l unixLock) Close() error {
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	return l.f.Close()
}

// lockFile takes a non-blocking flock(2). flock locks are advisory, are
// released when the process exits and may not work on some network
// filesystems (documented limitation).
func lockFile(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if err == syscall.EWOULDBLOCK {
			return nil, fmt.Errorf("%w: %s", ErrLocked, name)
		}
		return nil, err
	}
	return unixLock{f}, nil
}
