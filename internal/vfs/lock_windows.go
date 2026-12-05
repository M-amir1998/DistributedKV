//go:build windows

package vfs

import (
	"fmt"
	"io"
	"syscall"
)

// errSharingViolation is ERROR_SHARING_VIOLATION (Win32 error 32).
const errSharingViolation = syscall.Errno(32)

type winLock struct{ h syscall.Handle }

func (l winLock) Close() error { return syscall.CloseHandle(l.h) }

// lockFile opens the lock file with share mode 0: while the handle is open,
// no other process (or handle) can open it. The OS releases it when the
// process exits, including on abrupt termination.
func lockFile(name string) (io.Closer, error) {
	p, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		if err == errSharingViolation {
			return nil, fmt.Errorf("%w: %s", ErrLocked, name)
		}
		return nil, err
	}
	return winLock{h}, nil
}
