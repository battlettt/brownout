package vfs

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"path/filepath"
	"sort"
	"sync"
)

// ErrCrashed is returned by every operation on a CrashFS after its simulated
// power cut. The process that was using it is, as far as the disk is
// concerned, dead.
var ErrCrashed = errors.New("vfs: simulated power loss")

// CrashFS is an in-memory filesystem that models what a real disk keeps when
// the power goes out. It is deliberately more hostile than ext4 or APFS:
//
//   - File contents are durable only up to the last Sync. Bytes written after
//     that may be lost entirely, kept partially, or kept with a garbage tail
//     (a torn sector).
//   - Directory entries (creates, renames, removes) are durable only after
//     SyncDir on the parent directory. Fsyncing a new file does not make its
//     name survive. Unsynced directory operations survive as an arbitrary
//     subset, applied in order: a later remove can persist while an earlier
//     rename is lost. That is the worst case POSIX allows; a journaling
//     filesystem would keep a prefix instead (MetadataPrefix).
//
// A test runs the database on a CrashFS, cuts the power with CrashAfter or
// Crash, then calls Image to get the disk as a rebooted machine would find it.
type CrashFS struct {
	mu      sync.Mutex
	dead    bool
	ops     int64
	crashAt int64 // die when ops reaches this; 0 = never
	syncErr error // if set, the next Sync or SyncDir fails with it

	names   map[string]*inode // namespace as the running process sees it
	durable map[string]*inode // namespace as of the last SyncDir
	pending []metaOp          // directory operations since the last SyncDir

	// MetadataPrefix makes unsynced directory operations survive as a
	// prefix (journaling filesystem) instead of an arbitrary subset.
	MetadataPrefix bool
	dirs           map[string]bool
	locks          map[string]bool
}

type metaOp struct {
	kind          byte // 'c'reate, 'r'ename, 'd'elete
	name, newname string
	ino           *inode
}

func applyMeta(ns map[string]*inode, op metaOp) {
	switch op.kind {
	case 'c':
		ns[op.name] = op.ino
	case 'r':
		if ns[op.name] == op.ino {
			delete(ns, op.name)
		}
		ns[op.newname] = op.ino
	case 'd':
		if ns[op.name] == op.ino {
			delete(ns, op.name)
		}
	}
}

type inode struct {
	data   []byte
	synced int // data[:synced] is durable
}

// NewCrashFS returns an empty CrashFS.
func NewCrashFS() *CrashFS {
	return &CrashFS{
		names:   map[string]*inode{},
		durable: map[string]*inode{},
		dirs:    map[string]bool{},
		locks:   map[string]bool{},
	}
}

// CrashAfter makes the filesystem die on the n-th operation from now. Every
// call (write, sync, create, rename...) counts as one operation, so a test can
// pick n at random to cut the power at an arbitrary point.
func (fs *CrashFS) CrashAfter(n int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.crashAt = fs.ops + n
}

// Crash cuts the power now.
func (fs *CrashFS) Crash() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.dead = true
}

// Dead reports whether the power has been cut.
func (fs *CrashFS) Dead() bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.dead
}

// InjectSyncError makes the next Sync or SyncDir fail with err without
// crashing, the way a real disk reports EIO.
func (fs *CrashFS) InjectSyncError(err error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.syncErr = err
}

// Ops returns how many operations have run.
func (fs *CrashFS) Ops() int64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.ops
}

// TornStats counts what Image did to unsynced data.
type TornStats struct {
	Files        int // files that had unsynced bytes
	DroppedTails int // unsynced tail lost entirely
	PartialTails int // a prefix of the unsynced tail kept
	TornTails    int // a prefix kept, then garbage bytes
	FullTails    int // whole unsynced tail happened to reach the disk
	LostEntries  int // names that vanished because their directory was not synced
}

// Image returns the disk as it would look after a reboot, and a summary of
// the damage. The receiver must already be crashed. rng decides, per file, how
// much of the unsynced tail survived.
func (fs *CrashFS) Image(rng *rand.Rand) (*CrashFS, TornStats) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if !fs.dead {
		panic("vfs: Image called on a live CrashFS")
	}
	var st TornStats
	ns := map[string]*inode{}
	for k, v := range fs.durable {
		ns[k] = v
	}
	cut := len(fs.pending)
	if fs.MetadataPrefix {
		cut = rng.Intn(len(fs.pending) + 1)
	}
	for i, op := range fs.pending {
		keep := i < cut
		if !fs.MetadataPrefix {
			keep = rng.Intn(2) == 0
		}
		if keep {
			applyMeta(ns, op)
		} else {
			st.LostEntries++
		}
	}
	out := NewCrashFS()
	out.MetadataPrefix = fs.MetadataPrefix
	for d := range fs.dirs {
		out.dirs[d] = true
	}
	// Two names can share an inode (after a rename that was never synced
	// away), so copy each inode once.
	copies := map[*inode]*inode{}
	keys := make([]string, 0, len(ns))
	for k := range ns {
		keys = append(keys, k)
	}
	sort.Strings(keys) // deterministic for a given seed
	for _, name := range keys {
		ino := ns[name]
		c, ok := copies[ino]
		if !ok {
			data := append([]byte(nil), ino.data[:ino.synced]...)
			tail := ino.data[ino.synced:]
			if len(tail) > 0 {
				st.Files++
				switch p := rng.Intn(100); {
				case p < 40:
					st.DroppedTails++
				case p < 70:
					st.PartialTails++
					data = append(data, tail[:rng.Intn(len(tail))]...)
				case p < 90:
					st.TornTails++
					keep := rng.Intn(len(tail) + 1)
					data = append(data, tail[:keep]...)
					junk := make([]byte, 1+rng.Intn(64))
					rng.Read(junk)
					data = append(data, junk...)
				default:
					st.FullTails++
					data = append(data, tail...)
				}
			}
			c = &inode{data: data, synced: len(data)}
			copies[ino] = c
		}
		out.names[name] = c
		out.durable[name] = c
	}
	return out, st
}

// step counts an operation and reports whether the filesystem is dead.
// Callers hold fs.mu.
func (fs *CrashFS) step() error {
	if fs.dead {
		return ErrCrashed
	}
	fs.ops++
	if fs.crashAt > 0 && fs.ops >= fs.crashAt {
		fs.dead = true
		return ErrCrashed
	}
	return nil
}

func (fs *CrashFS) Create(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return nil, err
	}
	if !fs.dirs[filepath.Dir(name)] {
		return nil, fmt.Errorf("create %s: no such directory", name)
	}
	ino := &inode{}
	fs.names[name] = ino
	fs.pending = append(fs.pending, metaOp{kind: 'c', name: name, ino: ino})
	return &crashFile{fs: fs, ino: ino, name: name, writable: true}, nil
}

func (fs *CrashFS) Open(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return nil, err
	}
	ino, ok := fs.names[name]
	if !ok {
		return nil, &notExistError{name}
	}
	return &crashFile{fs: fs, ino: ino, name: name}, nil
}

func (fs *CrashFS) Rename(oldname, newname string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return err
	}
	ino, ok := fs.names[oldname]
	if !ok {
		return &notExistError{oldname}
	}
	delete(fs.names, oldname)
	fs.names[newname] = ino
	fs.pending = append(fs.pending, metaOp{kind: 'r', name: oldname, newname: newname, ino: ino})
	return nil
}

func (fs *CrashFS) Remove(name string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return err
	}
	ino, ok := fs.names[name]
	if !ok {
		return &notExistError{name}
	}
	delete(fs.names, name)
	fs.pending = append(fs.pending, metaOp{kind: 'd', name: name, ino: ino})
	return nil
}

func (fs *CrashFS) List(dir string) ([]string, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return nil, err
	}
	dir = filepath.Clean(dir)
	if !fs.dirs[dir] {
		return nil, &notExistError{dir}
	}
	var out []string
	for name := range fs.names {
		if filepath.Dir(name) == dir {
			out = append(out, filepath.Base(name))
		}
	}
	sort.Strings(out)
	return out, nil
}

// MkdirAll creates the directory. Directories themselves are treated as
// always durable; the model is about the files inside them.
func (fs *CrashFS) MkdirAll(dir string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return err
	}
	fs.dirs[filepath.Clean(dir)] = true
	return nil
}

func (fs *CrashFS) SyncDir(dir string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.step(); err != nil {
		return err
	}
	if fs.syncErr != nil {
		err := fs.syncErr
		fs.syncErr = nil
		return err
	}
	dir = filepath.Clean(dir)
	rest := fs.pending[:0]
	for _, op := range fs.pending {
		if filepath.Dir(op.name) == dir {
			applyMeta(fs.durable, op)
		} else {
			rest = append(rest, op)
		}
	}
	fs.pending = rest
	return nil
}

func (fs *CrashFS) Lock(name string) (io.Closer, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.locks[name] {
		return nil, ErrLocked
	}
	fs.locks[name] = true
	return lockCloser(func() error {
		fs.mu.Lock()
		delete(fs.locks, name)
		fs.mu.Unlock()
		return nil
	}), nil
}

type lockCloser func() error

func (l lockCloser) Close() error { return l() }

type notExistError struct{ name string }

func (e *notExistError) Error() string { return e.name + ": file does not exist" }
func (e *notExistError) Is(target error) bool {
	return target == errNotExist
}

var errNotExist = errors.New("file does not exist")

// IsNotExist reports whether err means a missing file, on either FS.
func IsNotExist(err error) bool {
	return errors.Is(err, errNotExist) || errors.Is(err, osErrNotExist)
}

type crashFile struct {
	fs       *CrashFS
	ino      *inode
	name     string
	writable bool
	closed   bool
}

func (f *crashFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.step(); err != nil {
		return 0, err
	}
	if !f.writable || f.closed {
		return 0, fmt.Errorf("write %s: file not open for writing", f.name)
	}
	f.ino.data = append(f.ino.data, p...)
	return len(p), nil
}

func (f *crashFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.dead {
		return 0, ErrCrashed
	}
	if off >= int64(len(f.ino.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *crashFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.step(); err != nil {
		return err
	}
	if f.fs.syncErr != nil {
		err := f.fs.syncErr
		f.fs.syncErr = nil
		return err
	}
	f.ino.synced = len(f.ino.data)
	return nil
}

func (f *crashFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.dead {
		return 0, ErrCrashed
	}
	return int64(len(f.ino.data)), nil
}

func (f *crashFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.closed = true
	return nil
}

// ReadFile returns a file's current contents. Test helper.
func (fs *CrashFS) ReadFile(name string) ([]byte, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	ino, ok := fs.names[name]
	if !ok {
		return nil, &notExistError{name}
	}
	return append([]byte(nil), ino.data...), nil
}

// WriteFile replaces a file's contents and marks them durable, including the
// name. Test helper for planting corruption.
func (fs *CrashFS) WriteFile(name string, data []byte) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	ino := &inode{data: append([]byte(nil), data...), synced: len(data)}
	fs.names[name] = ino
	fs.durable[name] = ino
	for i := range fs.pending {
		if fs.pending[i].name == name || fs.pending[i].newname == name {
			fs.pending[i].kind = 0 // superseded
		}
	}
}
