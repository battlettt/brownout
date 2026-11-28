//go:build unix

package vfs

import "syscall"

// Map returns the whole contents of a file that will never change again,
// and a function that releases it. On the real filesystem this is a
// read-only mmap: no syscall and no copy per read. The catch, shared with
// bbolt and LMDB, is that a disk error while reading becomes SIGBUS rather
// than an error value. brownout only maps table files, which are immutable
// once written and fsynced.
func Map(f File) ([]byte, func() error, error) {
	switch f := f.(type) {
	case osFile:
		size, err := f.Size()
		if err != nil {
			return nil, nil, err
		}
		if size == 0 {
			return []byte{}, func() error { return nil }, nil
		}
		data, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
		if err != nil {
			return nil, nil, err
		}
		return data, func() error { return syscall.Munmap(data) }, nil
	case *crashFile:
		f.fs.mu.Lock()
		defer f.fs.mu.Unlock()
		if f.fs.dead {
			return nil, nil, ErrCrashed
		}
		return append([]byte(nil), f.ino.data...), func() error { return nil }, nil
	}
	return nil, nil, nil
}
