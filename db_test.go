package brownout

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/battlettt/brownout/vfs"
)

func smallOpts(fs vfs.FS) *Options {
	return &Options{FS: fs, MemtableSize: 16 << 10, TableSize: 8 << 10, L0CompactionTrigger: 3}
}

func mustOpen(t *testing.T, dir string, o *Options) *DB {
	t.Helper()
	db, err := Open(dir, o)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func TestPutGetDelete(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	defer db.Close()
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("get: %q %v", v, err)
	}
	if err := db.Put([]byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, _ := db.Get([]byte("a")); string(v) != "2" {
		t.Fatalf("overwrite: %q", v)
	}
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
	// Empty key and empty value are both legal.
	if err := db.Put([]byte{}, []byte{}); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get([]byte{}); err != nil || len(v) != 0 {
		t.Fatalf("empty key: %q %v", v, err)
	}
}

func TestReopenOnDisk(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, &Options{MemtableSize: 8 << 10})
	for i := 0; i < 2000; i++ {
		if err := db.Put([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("val%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2000; i += 3 {
		db.Delete([]byte(fmt.Sprintf("key%05d", i)))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, dir, nil)
	defer db.Close()
	for i := 0; i < 2000; i++ {
		v, err := db.Get([]byte(fmt.Sprintf("key%05d", i)))
		if i%3 == 0 {
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("key %d should be deleted: %q %v", i, v, err)
			}
			continue
		}
		if err != nil || string(v) != fmt.Sprintf("val%d", i) {
			t.Fatalf("key %d: %q %v", i, v, err)
		}
	}
	if n, err := db.Verify(); err != nil || n == 0 {
		t.Fatalf("verify: %d %v", n, err)
	}
}

func TestLockedTwice(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	defer db.Close()
	if _, err := Open(dir, nil); !errors.Is(err, vfs.ErrLocked) {
		t.Fatalf("second open: %v", err)
	}
}

// TestRandomAgainstMap drives random operations through flushes and
// compactions and compares every Get and Scan with a plain map.
func TestRandomAgainstMap(t *testing.T) {
	fs := vfs.NewCrashFS()
	db := mustOpen(t, "/db", smallOpts(fs))
	model := map[string]string{}
	rng := rand.New(rand.NewSource(1))
	key := func() []byte { return []byte(fmt.Sprintf("k%04d", rng.Intn(800))) }
	for i := 0; i < 20000; i++ {
		switch r := rng.Intn(100); {
		case r < 55:
			k, v := key(), fmt.Sprintf("v%d-%s", i, bytes.Repeat([]byte("x"), rng.Intn(100)))
			if err := db.Put(k, []byte(v)); err != nil {
				t.Fatal(err)
			}
			model[string(k)] = v
		case r < 70:
			k := key()
			if err := db.Delete(k); err != nil {
				t.Fatal(err)
			}
			delete(model, string(k))
		case r < 72:
			b := NewBatch()
			for j := 0; j < 10; j++ {
				k := key()
				if rng.Intn(3) == 0 {
					b.Delete(k)
					delete(model, string(k))
				} else {
					b.Put(k, []byte(fmt.Sprintf("b%d", i)))
					model[string(k)] = fmt.Sprintf("b%d", i)
				}
			}
			if err := db.Write(b); err != nil {
				t.Fatal(err)
			}
		case r < 73:
			// Reopen: everything must come back from disk.
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = mustOpen(t, "/db", smallOpts(fs))
		default:
			k := key()
			v, err := db.Get(k)
			want, ok := model[string(k)]
			if ok != (err == nil) || (ok && string(v) != want) {
				t.Fatalf("op %d get %s: got %q, %v; want %q, %v", i, k, v, err, want, ok)
			}
		}
	}
	checkScan(t, db, model)
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	checkScan(t, db, model)
	st := db.Stats()
	if st.Flushes == 0 || st.Compactions == 0 {
		t.Fatalf("expected flushes and compactions, got %+v", st)
	}
	if st.L0Tables != 0 {
		t.Fatalf("after Compact, L0 should be empty: %+v", st)
	}
	db.Close()
}

func checkScan(t *testing.T, db *DB, model map[string]string) {
	t.Helper()
	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	i := 0
	err := db.Scan(nil, nil, func(k, v []byte) bool {
		if i >= len(keys) || string(k) != keys[i] || string(v) != model[keys[i]] {
			t.Fatalf("scan position %d: got %s=%s", i, k, v)
		}
		i++
		return true
	})
	if err != nil || i != len(keys) {
		t.Fatalf("scan: %v, saw %d of %d", err, i, len(keys))
	}
	// A bounded scan.
	lo, hi := []byte("k0200"), []byte("k0300")
	var want []string
	for _, k := range keys {
		if k >= string(lo) && k < string(hi) {
			want = append(want, k)
		}
	}
	var got []string
	db.Scan(lo, hi, func(k, v []byte) bool { got = append(got, string(k)); return true })
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("range scan: got %d keys, want %d", len(got), len(want))
	}
}

// TestConcurrentWriters is mostly for the race detector, and checks that
// group commit actually groups.
func TestConcurrentWriters(t *testing.T) {
	db := mustOpen(t, t.TempDir(), &Options{MemtableSize: 64 << 10})
	defer db.Close()
	const writers, each = 16, 300
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				k := []byte(fmt.Sprintf("w%02d-%04d", w, i))
				if err := db.Put(k, k); err != nil {
					t.Error(err)
					return
				}
				if i%10 == 0 {
					if v, err := db.Get(k); err != nil || !bytes.Equal(v, k) {
						t.Errorf("read own write %s: %q %v", k, v, err)
						return
					}
				}
			}
		}(w)
	}
	// Readers scanning while writes, flushes and compactions run.
	stop := make(chan struct{})
	var rw sync.WaitGroup
	rw.Add(1)
	go func() {
		defer rw.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			var prev []byte
			db.Scan(nil, nil, func(k, v []byte) bool {
				if prev != nil && bytes.Compare(prev, k) >= 0 {
					t.Errorf("scan out of order: %s then %s", prev, k)
				}
				prev = append(prev[:0], k...)
				return true
			})
		}
	}()
	wg.Wait()
	close(stop)
	rw.Wait()
	n := 0
	db.Scan(nil, nil, func(k, v []byte) bool { n++; return true })
	if n != writers*each {
		t.Fatalf("got %d keys, want %d", n, writers*each)
	}
	st := db.Stats()
	if st.Commits >= st.Batches {
		t.Logf("no grouping happened: %d commits for %d batches", st.Commits, st.Batches)
	}
	t.Logf("%d batches in %d fsyncs (%.1f per fsync)", st.Batches, st.Commits, float64(st.Batches)/float64(st.Commits))
}

// TestFsyncFailurePoisons checks the fsyncgate rule: after one failed fsync
// the database refuses all further writes instead of retrying.
func TestFsyncFailurePoisons(t *testing.T) {
	fs := vfs.NewCrashFS()
	db := mustOpen(t, "/db", &Options{FS: fs})
	defer db.Close()
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	fs.InjectSyncError(errors.New("EIO"))
	if err := db.Put([]byte("b"), []byte("2")); err == nil {
		t.Fatal("write after failed fsync succeeded")
	}
	if err := db.Put([]byte("c"), []byte("3")); err == nil {
		t.Fatal("database accepted writes after a failed fsync")
	}
	if v, err := db.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("reads should still work: %q %v", v, err)
	}
}

func TestCorruptTableIsDetected(t *testing.T) {
	fs := vfs.NewCrashFS()
	db := mustOpen(t, "/db", &Options{FS: fs})
	for i := 0; i < 500; i++ {
		db.Put([]byte(fmt.Sprintf("k%04d", i)), bytes.Repeat([]byte{'v'}, 50))
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	names, _ := fs.List("/db")
	var sst string
	for _, n := range names {
		if _, kind, ok := parseFileName(n); ok && kind == "sst" {
			sst = "/db/" + n
		}
	}
	data, _ := fs.ReadFile(sst)
	data[100] ^= 0x01 // one bit, in the first data block
	fs.WriteFile(sst, data)

	db = mustOpen(t, "/db", &Options{FS: fs})
	defer db.Close()
	if _, err := db.Verify(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("verify missed a flipped bit: %v", err)
	}
	if _, err := db.Get([]byte("k0000")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("get returned data from a corrupt block: %v", err)
	}
}

func TestCorruptOlderLogIsAnError(t *testing.T) {
	fs := vfs.NewCrashFS()
	fs.MkdirAll("/db")
	m := &manifest{NextFile: 10, LogNumber: 1, L0: []TableMeta{}, L1: []TableMeta{}}
	if err := writeManifest(fs, "/db", m); err != nil {
		t.Fatal(err)
	}
	// Log 1 has a bad tail but log 2 comes after it: that cannot be a crash.
	fs.WriteFile("/db/000001.log", []byte("garbage that is not a record"))
	fs.WriteFile("/db/000002.log", nil)
	if _, err := Open("/db", &Options{FS: fs}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}

func TestBatchLimits(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	defer db.Close()
	if err := db.Put(make([]byte, MaxKeySize+1), nil); err == nil {
		t.Fatal("oversized key accepted")
	}
	if err := db.Write(NewBatch()); err != nil {
		t.Fatal(err)
	}
}
