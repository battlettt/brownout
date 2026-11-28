//go:build unix

package vfs

import (
	"errors"
	"io"
	"os"
	"syscall"
)

type fileLock struct{ f *os.File }

func (l fileLock) Close() error {
	syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	return l.f.Close()
}

// lockFile takes a flock on name. The kernel drops the lock when the process
// dies, so a SIGKILLed server never leaves a stale lock behind.
func lockFile(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return fileLock{f}, nil
}
