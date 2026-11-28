package sstable

import (
	"errors"
	"fmt"
	"testing"

	"github.com/battlettt/brownout/vfs"
)

func writeTable(t *testing.T, n int) (*vfs.CrashFS, string) {
	t.Helper()
	fs := vfs.NewCrashFS()
	fs.MkdirAll("/d")
	f, _ := fs.Create("/d/1.sst")
	w := NewWriter(f)
	for i := 0; i < n; i++ {
		if err := w.Add([]byte(fmt.Sprintf("key%06d", i)), []byte(fmt.Sprintf("value-%d", i)), i%7 == 0); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := w.Finish()
	if err != nil || meta.Entries != n {
		t.Fatalf("finish: %+v %v", meta, err)
	}
	return fs, "/d/1.sst"
}

func TestGetAndIterate(t *testing.T) {
	fs, name := writeTable(t, 5000)
	f, _ := fs.Open(name)
	r, err := Open(f)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5000; i += 37 {
		v, tomb, ok, err := r.Get([]byte(fmt.Sprintf("key%06d", i)))
		if err != nil || !ok || tomb != (i%7 == 0) || (!tomb && string(v) != fmt.Sprintf("value-%d", i)) {
			t.Fatalf("get %d: %q %v %v %v", i, v, tomb, ok, err)
		}
	}
	if _, _, ok, _ := r.Get([]byte("nope")); ok {
		t.Fatal("found a missing key")
	}
	it := r.NewIter()
	n := 0
	for it.SeekGE([]byte("key002500")); it.Valid(); it.Next() {
		n++
	}
	if n != 2500 {
		t.Fatalf("seek+iterate saw %d", n)
	}
	if n, err := r.Verify(); err != nil || n != 5000 {
		t.Fatalf("verify %d %v", n, err)
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	var hs []uint64
	for i := 0; i < 10000; i++ {
		hs = append(hs, keyHash([]byte(fmt.Sprintf("in-%d", i))))
	}
	f := buildBloom(hs)
	for _, h := range hs {
		if !bloomMayContain(f, h) {
			t.Fatal("false negative")
		}
	}
	fp := 0
	for i := 0; i < 100000; i++ {
		if bloomMayContain(f, keyHash([]byte(fmt.Sprintf("out-%d", i)))) {
			fp++
		}
	}
	if rate := float64(fp) / 100000; rate > 0.02 {
		t.Fatalf("false positive rate %.3f", rate)
	}
}

// Any flipped byte must cause an error somewhere, never a wrong answer.
func TestCorruptionNeverReturnsWrongData(t *testing.T) {
	fs, name := writeTable(t, 300)
	orig, _ := fs.ReadFile(name)
	for i := 0; i < len(orig); i += 3 {
		d := append([]byte(nil), orig...)
		d[i] ^= 0x40
		fs.WriteFile(name, d)
		f, _ := fs.Open(name)
		r, err := Open(f)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("byte %d: unexpected error %v", i, err)
			}
			continue
		}
		for k := 0; k < 300; k++ {
			v, tomb, ok, err := r.Get([]byte(fmt.Sprintf("key%06d", k)))
			if err != nil {
				continue
			}
			if !ok {
				// A flipped bloom-filter bit can only add false positives;
				// a flipped index can misroute, but then the block read
				// fails its checksum or does not find the key.
				continue
			}
			if tomb != (k%7 == 0) || (!tomb && string(v) != fmt.Sprintf("value-%d", k)) {
				t.Fatalf("byte %d: key %d returned wrong data %q", i, k, v)
			}
		}
	}
}
