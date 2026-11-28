// Package brownout is a small key-value database built to survive having
// its power cut in the middle of a write.
//
// It is a log-structured merge tree. A write is appended to a write-ahead log
// and fsynced before it is acknowledged, then applied to an in-memory sorted
// table (the memtable). When the memtable fills up it is written out as an
// immutable sorted table file, and the log that covered it is deleted. A
// background compaction merges those table files so reads stay fast and
// deleted data is reclaimed.
//
// Concurrent writers share fsyncs: the commit goroutine takes every batch
// waiting in the queue, appends them all to the log, fsyncs once and then
// acknowledges all of them. This is group commit, and it is why throughput
// with many writers is far higher than one fsync per write would allow.
package brownout

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/battlettt/brownout/internal/memtable"
	"github.com/battlettt/brownout/internal/sstable"
	"github.com/battlettt/brownout/internal/wal"
	"github.com/battlettt/brownout/vfs"
)

var (
	// ErrNotFound is returned by Get for a missing key.
	ErrNotFound = errors.New("brownout: not found")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("brownout: database closed")
	// ErrCorrupt marks damage that a crash cannot explain, such as a
	// checksum failure inside a table or inside an older log.
	ErrCorrupt = sstable.ErrCorrupt
)

const (
	maxGroupBatches = 1024
	maxGroupBytes   = 8 << 20
)

// Options configures a database. The zero value is usable.
type Options struct {
	// FS is the filesystem to use. Default: the real one.
	FS vfs.FS
	// MemtableSize is how large the memtable grows before it is flushed to
	// a table file. Default 4 MiB.
	MemtableSize int64
	// TableSize is the target size of a table produced by compaction.
	// Default 2 MiB.
	TableSize uint64
	// L0CompactionTrigger is the number of level-0 tables that starts a
	// compaction. Default 4.
	L0CompactionTrigger int
	// L0StopWritesTrigger is the number of level-0 tables at which writes
	// wait for compaction to catch up. Default 12.
	L0StopWritesTrigger int
	// NoSync skips the fsync after each commit. Acknowledged writes can then
	// be lost in a power cut (though never torn). Default false.
	NoSync bool
}

func (o *Options) withDefaults() Options {
	var out Options
	if o != nil {
		out = *o
	}
	if out.FS == nil {
		out.FS = vfs.Default
	}
	if out.MemtableSize <= 0 {
		out.MemtableSize = 4 << 20
	}
	if out.TableSize == 0 {
		out.TableSize = 2 << 20
	}
	if out.L0CompactionTrigger <= 0 {
		out.L0CompactionTrigger = 4
	}
	if out.L0StopWritesTrigger <= out.L0CompactionTrigger {
		out.L0StopWritesTrigger = 3 * out.L0CompactionTrigger
	}
	return out
}

// RecoveryStats describes what Open found on disk.
type RecoveryStats struct {
	LogsReplayed int
	Records      int    // log records (batches) replayed
	Ops          int    // individual puts and deletes replayed
	TornBytes    int64  // bytes ignored at the tail of the newest log
	TornReason   string // why the reader stopped there
	Duration     time.Duration
}

// Stats is a snapshot of counters.
type Stats struct {
	Ops               int64 // puts and deletes acknowledged
	Batches           int64 // batches committed
	Commits           int64 // log appends (one fsync each)
	UserBytes         int64 // key and value bytes written by callers
	LogBytes          int64 // bytes appended to logs
	TableBytesWritten int64 // bytes written to table files by flush and compaction
	Flushes           int64
	Compactions       int64
	Stalls            int64 // times a writer waited for flush or compaction
	L0Tables          int
	L1Tables          int
	LiveTableBytes    uint64
	MemtableBytes     int64
	Recovery          RecoveryStats
}

// WriteAmplification is bytes written to disk per byte written by callers.
func (s Stats) WriteAmplification() float64 {
	if s.UserBytes == 0 {
		return 0
	}
	return float64(s.LogBytes+s.TableBytesWritten) / float64(s.UserBytes)
}

type writeReq struct {
	rec   []byte
	ops   int
	bytes int
	flush bool
	err   error
	done  chan struct{}
}

// DB is an open database. It is safe for concurrent use.
type DB struct {
	dir  string
	opts Options
	fs   vfs.FS
	lock io.Closer

	// mu guards the fields below it. cond is signalled whenever imm, cur,
	// bgErr or closed change.
	mu        sync.RWMutex
	cond      *sync.Cond
	mem       *memtable.Table
	imm       *memtable.Table
	immLog    uint64 // first log number not covered by imm
	cur       *version
	nextFile  uint64
	logNumber uint64
	bgErr     error
	closed    bool

	// Owned by the commit goroutine.
	wal    *wal.Writer
	walNum uint64

	manifestMu sync.Mutex // serializes manifest writers (flush, compaction)
	compactMu  sync.Mutex // one compaction at a time

	writeCh   chan *writeReq
	flushCh   chan struct{}
	compactCh chan struct{}
	closing   chan struct{}
	wg        sync.WaitGroup

	ops, batches, commits, userBytes, logBytes atomic.Int64
	tableBytes, flushes, compactions, stalls   atomic.Int64
	recovery                                   RecoveryStats
}

// Open opens or creates the database in dir, replaying any writes that were
// acknowledged but not yet in a table file.
func Open(dir string, opts *Options) (*DB, error) {
	start := time.Now()
	o := opts.withDefaults()
	if err := o.FS.MkdirAll(dir); err != nil {
		return nil, err
	}
	lock, err := o.FS.Lock(filepath.Join(dir, lockName))
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:       dir,
		opts:      o,
		fs:        o.FS,
		lock:      lock,
		writeCh:   make(chan *writeReq),
		flushCh:   make(chan struct{}, 1),
		compactCh: make(chan struct{}, 1),
		closing:   make(chan struct{}),
	}
	db.cond = sync.NewCond(&db.mu)
	if err := db.recover(); err != nil {
		lock.Close()
		return nil, err
	}
	db.recovery.Duration = time.Since(start)
	db.wg.Add(3)
	go db.commitLoop()
	go db.flushLoop()
	go db.compactLoop()
	if len(db.cur.l0) >= db.opts.L0CompactionTrigger {
		db.signal(db.compactCh)
	}
	return db, nil
}

func (db *DB) path(name string) string { return filepath.Join(db.dir, name) }

// allocNum hands out the next file number. Callers hold mu.
func (db *DB) allocNum() uint64 {
	n := db.nextFile
	db.nextFile++
	return n
}

func (db *DB) recover() error {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	m, err := readManifest(db.fs, db.dir)
	if err != nil {
		if !vfs.IsNotExist(err) {
			return err
		}
		for _, n := range names {
			if _, _, ok := parseFileName(n); ok {
				return fmt.Errorf("%w: %s holds data files but no MANIFEST", ErrCorrupt, db.dir)
			}
		}
		m = &manifest{NextFile: 1}
	}

	var l0, l1 []*table
	cleanup := func() {
		for _, t := range append(l0, l1...) {
			t.r.Close()
		}
	}
	for _, meta := range m.L0 {
		t, err := db.openTable(meta)
		if err != nil {
			cleanup()
			return fmt.Errorf("opening level-0 table %d: %w", meta.Num, err)
		}
		l0 = append(l0, t)
	}
	for _, meta := range m.L1 {
		t, err := db.openTable(meta)
		if err != nil {
			cleanup()
			return fmt.Errorf("opening level-1 table %d: %w", meta.Num, err)
		}
		l1 = append(l1, t)
	}

	// File numbers on disk can be ahead of the manifest: a log or table
	// may have been created after the manifest was last written.
	db.nextFile = m.NextFile
	var logs []uint64
	for _, n := range names {
		num, kind, ok := parseFileName(n)
		if !ok {
			continue
		}
		if num >= db.nextFile {
			db.nextFile = num + 1
		}
		if kind == "log" && num >= m.LogNumber {
			logs = append(logs, num)
		}
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })

	mem := memtable.New()
	for i, num := range logs {
		f, err := db.fs.Open(db.path(logName(num)))
		if err != nil {
			cleanup()
			return err
		}
		recs, res, err := wal.Read(f)
		f.Close()
		if err != nil {
			cleanup()
			return err
		}
		for _, rec := range recs {
			err := decodeBatch(rec, func(kind byte, key, value []byte) {
				mem.Set(key, value, kind == opDelete)
				db.recovery.Ops++
			})
			if err != nil {
				// The checksum matched, so this is not a torn write.
				cleanup()
				return fmt.Errorf("%w: log %d: %v", ErrCorrupt, num, err)
			}
			db.recovery.Records++
		}
		db.recovery.LogsReplayed++
		if res.TornBytes > 0 {
			// Only the newest log can end in a torn write: an older log
			// was fsynced in full before the next one was created.
			if i != len(logs)-1 {
				cleanup()
				return fmt.Errorf("%w: log %d is not the newest but has %d unreadable bytes (%s)",
					ErrCorrupt, num, res.TornBytes, res.Reason)
			}
			db.recovery.TornBytes = res.TornBytes
			db.recovery.TornReason = res.Reason
		}
	}

	// Move replayed writes into a table so the old logs can go. Then
	// point the manifest past them, and only then create the new log: if
	// we crash in between, the next Open simply has nothing new to replay.
	if mem.Len() > 0 {
		ts, err := db.writeTables(mem.NewIter(), false, 0)
		if err != nil {
			cleanup()
			return err
		}
		l0 = append(l0, ts...)
	}
	newLog := db.allocNum()
	v := newVersion(l0, l1)
	if err := writeManifest(db.fs, db.dir, v.manifest(db.nextFile, newLog)); err != nil {
		v.unref()
		return err
	}
	f, err := db.fs.Create(db.path(logName(newLog)))
	if err == nil {
		err = db.fs.SyncDir(db.dir)
	}
	if err != nil {
		v.unref()
		return err
	}
	db.cur = v
	db.mem = memtable.New()
	db.wal = wal.NewWriter(f)
	db.walNum = newLog
	db.logNumber = newLog

	// Delete whatever the manifest no longer references: replayed logs,
	// tables from a flush or compaction that never got recorded, and a
	// half-written manifest.
	live := map[uint64]bool{}
	for _, t := range append(append([]*table{}, l0...), l1...) {
		live[t.meta.Num] = true
	}
	for _, n := range names {
		num, kind, ok := parseFileName(n)
		switch {
		case n == manifestTmpName:
			db.fs.Remove(db.path(n))
		case ok && kind == "log" && num < newLog:
			db.fs.Remove(db.path(n))
		case ok && kind == "sst" && !live[num]:
			db.fs.Remove(db.path(n))
		}
	}
	return nil
}

func (db *DB) openTable(meta TableMeta) (*table, error) {
	p := db.path(tableName(meta.Num))
	f, err := db.fs.Open(p)
	if err != nil {
		return nil, err
	}
	r, err := sstable.Open(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &table{meta: meta, r: r, fs: db.fs, path: p}, nil
}

// writeTables writes the entries of it into one or more new table files,
// fsyncs them and their directory. If bottom is set, tombstones are dropped:
// there is nothing older left for them to hide. split > 0 starts a new table
// once the current one reaches that size.
func (db *DB) writeTables(it internalIter, bottom bool, split uint64) (out []*table, err error) {
	var (
		w    *sstable.Writer
		f    vfs.File
		num  uint64
		made []uint64
	)
	defer func() {
		if err != nil {
			if f != nil {
				f.Close()
			}
			for _, t := range out {
				t.r.Close()
			}
			for _, n := range made {
				db.fs.Remove(db.path(tableName(n)))
			}
			out = nil
		}
	}()
	finish := func() error {
		meta, err := w.Finish()
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		f, w = nil, nil
		t, err := db.openTable(TableMeta{
			Num: num, Size: meta.Size, Entries: meta.Entries,
			Smallest: meta.Smallest, Largest: meta.Largest,
		})
		if err != nil {
			return err
		}
		out = append(out, t)
		db.tableBytes.Add(int64(meta.Size))
		return nil
	}
	for it.First(); it.Valid(); it.Next() {
		if bottom && it.Tombstone() {
			continue
		}
		if w == nil {
			db.mu.Lock()
			num = db.allocNum()
			db.mu.Unlock()
			if f, err = db.fs.Create(db.path(tableName(num))); err != nil {
				return nil, err
			}
			made = append(made, num)
			w = sstable.NewWriter(f)
		}
		if err = w.Add(it.Key(), it.Value(), it.Tombstone()); err != nil {
			return nil, err
		}
		if split > 0 && w.EstimatedSize() >= split {
			if err = finish(); err != nil {
				return nil, err
			}
		}
	}
	if err = it.Err(); err != nil {
		return nil, err
	}
	if w != nil {
		if err = finish(); err != nil {
			return nil, err
		}
	}
	if len(out) > 0 {
		if err = db.fs.SyncDir(db.dir); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (db *DB) signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// fail records a background error. From then on every write fails: after a
// failed fsync the kernel may already have dropped the dirty pages, so
// retrying could report success for data that is gone (PostgreSQL learned
// this in 2018). Reads keep working.
func (db *DB) fail(err error) {
	db.mu.Lock()
	if db.bgErr == nil {
		db.bgErr = fmt.Errorf("brownout: database is read-only after a write failure: %w", err)
	}
	db.cond.Broadcast()
	db.mu.Unlock()
}

// Put sets key to value, durably.
func (db *DB) Put(key, value []byte) error {
	b := NewBatch()
	b.Put(key, value)
	return db.Write(b)
}

// Delete removes key, durably. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	b := NewBatch()
	b.Delete(key)
	return db.Write(b)
}

// Write applies a batch atomically. When it returns nil the batch is on disk
// (unless Options.NoSync is set). When it returns an error the batch may or
// may not have reached the disk.
func (db *DB) Write(b *Batch) error {
	if b.err != nil {
		return b.err
	}
	if b.count == 0 {
		return nil
	}
	return db.submit(&writeReq{rec: b.encode(), ops: b.count, bytes: len(b.data)})
}

func (db *DB) submit(r *writeReq) error {
	r.done = make(chan struct{})
	select {
	case db.writeCh <- r:
	case <-db.closing:
		return ErrClosed
	}
	<-r.done
	return r.err
}

func (db *DB) commitLoop() {
	defer db.wg.Done()
	var group []*writeReq
	for {
		var first *writeReq
		select {
		case first = <-db.writeCh:
		case <-db.closing:
			return
		}
		group = append(group[:0], first)
		size := len(first.rec)
	drain:
		for !first.flush && len(group) < maxGroupBatches && size < maxGroupBytes {
			select {
			case r := <-db.writeCh:
				if r.flush {
					// Keep a flush request out of a write group; it
					// gets its own turn.
					r.err = db.commit([]*writeReq{r})
					close(r.done)
					continue
				}
				group = append(group, r)
				size += len(r.rec)
			default:
				break drain
			}
		}
		err := db.commit(group)
		for _, r := range group {
			r.err = err
			close(r.done)
		}
	}
}

// commit runs on the commit goroutine.
func (db *DB) commit(group []*writeReq) error {
	if len(group) == 1 && group[0].flush {
		return db.makeRoom(true)
	}
	if err := db.makeRoom(false); err != nil {
		return err
	}
	for _, r := range group {
		if err := db.wal.Append(r.rec); err != nil {
			return err
		}
	}
	before := db.wal.Size()
	if err := db.wal.Commit(!db.opts.NoSync); err != nil {
		db.fail(err)
		db.mu.RLock()
		defer db.mu.RUnlock()
		return db.bgErr
	}
	db.logBytes.Add(db.wal.Size() - before)
	db.commits.Add(1)
	mem := db.mem
	for _, r := range group {
		decodeBatch(r.rec, func(kind byte, key, value []byte) {
			mem.Set(key, value, kind == opDelete)
		})
		db.ops.Add(int64(r.ops))
		db.userBytes.Add(int64(r.bytes))
	}
	db.batches.Add(int64(len(group)))
	return nil
}

// makeRoom makes sure the memtable has space, rotating it to a new log when
// it is full. It waits if the previous memtable is still being flushed or if
// level 0 has too many tables. It runs on the commit goroutine, which is the
// only goroutine that changes mem and wal.
func (db *DB) makeRoom(force bool) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	stalled := false
	for {
		switch {
		case db.bgErr != nil:
			return db.bgErr
		case db.closed:
			return ErrClosed
		case force && db.mem.Len() == 0:
			return nil
		case !force && db.mem.ApproximateSize() < db.opts.MemtableSize:
			return nil
		case db.imm != nil || len(db.cur.l0) >= db.opts.L0StopWritesTrigger:
			if !stalled {
				db.stalls.Add(1)
				stalled = true
			}
			db.cond.Wait()
			continue
		}
		num := db.allocNum()
		db.mu.Unlock()
		f, err := db.fs.Create(db.path(logName(num)))
		if err == nil {
			// The new log's name must be durable before any write in it is
			// acknowledged, or a power cut could take the whole file.
			err = db.fs.SyncDir(db.dir)
		}
		if err == nil {
			err = db.wal.Close()
		}
		db.mu.Lock()
		if err != nil {
			if db.bgErr == nil {
				db.bgErr = fmt.Errorf("brownout: database is read-only after a write failure: %w", err)
			}
			db.cond.Broadcast()
			return db.bgErr
		}
		db.imm = db.mem
		db.immLog = num
		db.mem = memtable.New()
		db.wal = wal.NewWriter(f)
		db.walNum = num
		db.signal(db.flushCh)
		return nil
	}
}

func (db *DB) flushLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.flushCh:
		case <-db.closing:
			return
		}
		if err := db.flush(); err != nil {
			db.fail(err)
		}
	}
}

func (db *DB) flush() error {
	db.mu.RLock()
	imm, logNum := db.imm, db.immLog
	db.mu.RUnlock()
	if imm == nil {
		return nil
	}
	ts, err := db.writeTables(imm.NewIter(), false, 0)
	if err != nil {
		return err
	}

	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	db.mu.Lock()
	old := db.cur
	nv := newVersion(append(append([]*table{}, old.l0...), ts...), old.l1)
	m := nv.manifest(db.nextFile, logNum)
	db.mu.Unlock()
	if err := writeManifest(db.fs, db.dir, m); err != nil {
		nv.unref()
		return err
	}
	db.mu.Lock()
	db.cur = nv
	db.imm = nil
	db.logNumber = logNum
	db.cond.Broadcast()
	db.mu.Unlock()
	old.unref()
	db.flushes.Add(1)
	db.removeLogsBefore(logNum)
	if len(nv.l0) >= db.opts.L0CompactionTrigger {
		db.signal(db.compactCh)
	}
	return nil
}

func (db *DB) removeLogsBefore(num uint64) {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return
	}
	for _, n := range names {
		if k, kind, ok := parseFileName(n); ok && kind == "log" && k < num {
			db.fs.Remove(db.path(n))
		}
	}
}

func (db *DB) compactLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.compactCh:
		case <-db.closing:
			return
		}
		for {
			db.mu.RLock()
			need := len(db.cur.l0) >= db.opts.L0CompactionTrigger && !db.closed && db.bgErr == nil
			db.mu.RUnlock()
			if !need {
				break
			}
			if err := db.compact(); err != nil {
				db.fail(err)
				break
			}
		}
	}
}

// compact merges every level-0 table and the whole of level 1 into a new
// level 1. See docs/adr/0002 for why it is this simple.
func (db *DB) compact() error {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()
	db.mu.RLock()
	v := db.cur
	v.ref()
	db.mu.RUnlock()
	defer v.unref()
	if len(v.l0) == 0 && len(v.l1) <= 1 {
		return nil
	}

	var iters []internalIter
	for i := len(v.l0) - 1; i >= 0; i-- {
		iters = append(iters, v.l0[i].r.NewIter())
	}
	for _, t := range v.l1 {
		iters = append(iters, t.r.NewIter())
	}
	outs, err := db.writeTables(newMergeIter(iters), true, db.opts.TableSize)
	if err != nil {
		return err
	}

	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	db.mu.Lock()
	old := db.cur
	// Flushes may have added level-0 tables while we worked. Ours are the
	// oldest ones, a prefix of the current list.
	for i, t := range v.l0 {
		if old.l0[i] != t {
			db.mu.Unlock()
			panic("brownout: level 0 changed under compaction")
		}
	}
	nv := newVersion(append([]*table{}, old.l0[len(v.l0):]...), outs)
	m := nv.manifest(db.nextFile, db.logNumber)
	db.mu.Unlock()
	if err := writeManifest(db.fs, db.dir, m); err != nil {
		nv.unref()
		return err
	}
	db.mu.Lock()
	db.cur = nv
	db.cond.Broadcast()
	db.mu.Unlock()
	for _, t := range v.l0 {
		t.obsolete.Store(true)
	}
	for _, t := range v.l1 {
		t.obsolete.Store(true)
	}
	old.unref()
	db.compactions.Add(1)
	return nil
}

// Flush writes the memtable to a table file and waits for it.
func (db *DB) Flush() error {
	if err := db.submit(&writeReq{flush: true}); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.bgErr == nil && !db.closed {
		db.cond.Wait()
	}
	return db.bgErr
}

// Compact flushes, then merges everything into level 1.
func (db *DB) Compact() error {
	if err := db.Flush(); err != nil {
		return err
	}
	if err := db.compact(); err != nil {
		db.fail(err)
		return err
	}
	return nil
}

func (db *DB) snapshot() (*memtable.Table, *memtable.Table, *version, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, nil, nil, ErrClosed
	}
	db.cur.ref()
	return db.mem, db.imm, db.cur, nil
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	mem, imm, v, err := db.snapshot()
	if err != nil {
		return nil, err
	}
	defer v.unref()
	for _, m := range []*memtable.Table{mem, imm} {
		if m == nil {
			continue
		}
		if val, tomb, ok := m.Get(key); ok {
			if tomb {
				return nil, ErrNotFound
			}
			return append([]byte(nil), val...), nil
		}
	}
	val, tomb, ok, err := v.get(key)
	if err != nil {
		return nil, err
	}
	if !ok || tomb {
		return nil, ErrNotFound
	}
	return append([]byte(nil), val...), nil
}

// Scan calls fn for each live key in [start, end) in order, until fn returns
// false. A nil start or end means unbounded. The slices passed to fn are only
// valid during the call. Scan sees a consistent set of tables, but writes
// that land in the memtable during the scan may or may not appear.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	mem, imm, v, err := db.snapshot()
	if err != nil {
		return err
	}
	defer v.unref()
	iters := []internalIter{mem.NewIter()}
	if imm != nil {
		iters = append(iters, imm.NewIter())
	}
	for i := len(v.l0) - 1; i >= 0; i-- {
		iters = append(iters, v.l0[i].r.NewIter())
	}
	for _, t := range v.l1 {
		iters = append(iters, t.r.NewIter())
	}
	m := newMergeIter(iters)
	if start == nil {
		m.First()
	} else {
		m.SeekGE(start)
	}
	for ; m.Valid(); m.Next() {
		if end != nil && bytes.Compare(m.Key(), end) >= 0 {
			break
		}
		if m.Tombstone() {
			continue
		}
		if !fn(m.Key(), m.Value()) {
			break
		}
	}
	return m.Err()
}

// Verify reads every table block and checks every checksum. It returns the
// number of table entries checked.
func (db *DB) Verify() (int, error) {
	_, _, v, err := db.snapshot()
	if err != nil {
		return 0, err
	}
	defer v.unref()
	total := 0
	for _, t := range append(append([]*table{}, v.l0...), v.l1...) {
		n, err := t.r.Verify()
		total += n
		if err != nil {
			return total, fmt.Errorf("table %d: %w", t.meta.Num, err)
		}
	}
	return total, nil
}

// Stats returns current counters.
func (db *DB) Stats() Stats {
	db.mu.RLock()
	s := Stats{
		L0Tables:      len(db.cur.l0),
		L1Tables:      len(db.cur.l1),
		MemtableBytes: db.mem.ApproximateSize(),
		Recovery:      db.recovery,
	}
	for _, t := range append(append([]*table{}, db.cur.l0...), db.cur.l1...) {
		s.LiveTableBytes += t.meta.Size
	}
	db.mu.RUnlock()
	s.Ops = db.ops.Load()
	s.Batches = db.batches.Load()
	s.Commits = db.commits.Load()
	s.UserBytes = db.userBytes.Load()
	s.LogBytes = db.logBytes.Load()
	s.TableBytesWritten = db.tableBytes.Load()
	s.Flushes = db.flushes.Load()
	s.Compactions = db.compactions.Load()
	s.Stalls = db.stalls.Load()
	return s
}

// Close stops background work and closes files. Writes already acknowledged
// are on disk; nothing else needs saving.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	close(db.closing)
	db.wg.Wait()
	err := db.wal.Close()
	db.cur.unref()
	if lerr := db.lock.Close(); err == nil {
		err = lerr
	}
	return err
}
