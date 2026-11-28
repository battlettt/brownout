package wal

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/battlettt/brownout/vfs"
)

func build(t *testing.T, recs ...string) []byte {
	t.Helper()
	fs := vfs.NewCrashFS()
	fs.MkdirAll("/d")
	f, _ := fs.Create("/d/x.log")
	w := NewWriter(f)
	for _, r := range recs {
		if err := w.Append([]byte(r)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Commit(true); err != nil {
		t.Fatal(err)
	}
	data, _ := fs.ReadFile("/d/x.log")
	return data
}

func TestRoundTrip(t *testing.T) {
	data := build(t, "one", "", "three")
	recs, res := Parse(data)
	if res.Records != 3 || res.TornBytes != 0 || fmt.Sprintf("%q", recs) != `["one" "" "three"]` {
		t.Fatalf("%q %+v", recs, res)
	}
}

// Every possible truncation point must yield a prefix of whole records and
// report the rest as torn.
func TestEveryTruncation(t *testing.T) {
	data := build(t, "alpha", "bravo-bravo", "c")
	bounds := map[int]int{0: 0, 13: 1, 32: 2, 41: 3}
	for n := 0; n <= len(data); n++ {
		recs, res := Parse(data[:n])
		want := 0
		for b, r := range bounds {
			if b <= n && r > want {
				want = r
			}
		}
		if len(recs) != want || res.Valid+res.TornBytes != int64(n) {
			t.Fatalf("truncated at %d: %d records (want %d), %+v", n, len(recs), want, res)
		}
	}
}

// Flipping any single bit must never produce a record that was not written.
func TestEveryBitFlip(t *testing.T) {
	data := build(t, "alpha", "bravo-bravo", "c")
	good, _ := Parse(data)
	for i := 0; i < len(data)*8; i++ {
		d := bytes.Clone(data)
		d[i/8] ^= 1 << (i % 8)
		recs, _ := Parse(d)
		for j, r := range recs {
			if !bytes.Equal(r, good[j]) {
				t.Fatalf("bit %d: record %d changed to %q", i, j, r)
			}
		}
		if len(recs) == len(good) {
			t.Fatalf("bit %d: flip went unnoticed", i)
		}
	}
}

func TestZeroTail(t *testing.T) {
	data := append(build(t, "x"), make([]byte, 4096)...)
	recs, res := Parse(data)
	if len(recs) != 1 || res.TornBytes != 4096 {
		t.Fatalf("%d records, %+v", len(recs), res)
	}
}
