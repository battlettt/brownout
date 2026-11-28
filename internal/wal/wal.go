// Package wal is the write-ahead log: the only thing that has to be on disk
// before a write is acknowledged.
//
// A log file is a sequence of records:
//
//	+-----------+-----------+----------------+
//	| crc32c(4) | length(4) | payload        |
//	+-----------+-----------+----------------+
//
// Both integers are little-endian. The checksum covers the length field and
// the payload, so a torn length is caught the same way as a torn payload.
// There is no padding and no block structure: on recovery the reader walks
// records from the start and stops at the first one that is short or fails
// its checksum. Everything before that point was written in full; everything
// after it is the torn tail of a write that was never acknowledged.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/battlettt/brownout/vfs"
)

const (
	headerSize = 8
	// MaxRecord bounds a single record. A length field above it is treated
	// as garbage rather than as a reason to allocate gigabytes.
	MaxRecord = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Writer appends records to a log file.
type Writer struct {
	f    vfs.File
	buf  []byte
	size int64
}

// NewWriter wraps a freshly created file.
func NewWriter(f vfs.File) *Writer { return &Writer{f: f} }

// Append stages a record. Nothing reaches the file until Commit.
func (w *Writer) Append(payload []byte) error {
	if len(payload) > MaxRecord {
		return fmt.Errorf("wal: record of %d bytes exceeds limit", len(payload))
	}
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(payload)))
	crc := crc32.Update(0, castagnoli, hdr[4:])
	crc = crc32.Update(crc, castagnoli, payload)
	binary.LittleEndian.PutUint32(hdr[:4], crc)
	w.buf = append(w.buf, hdr[:]...)
	w.buf = append(w.buf, payload...)
	return nil
}

// Commit writes the staged records in one write call and, if sync is set,
// fsyncs. Several callers' records share one fsync: that is group commit.
func (w *Writer) Commit(sync bool) error {
	if len(w.buf) > 0 {
		n, err := w.f.Write(w.buf)
		w.size += int64(n)
		if err != nil {
			return err
		}
		w.buf = w.buf[:0]
	}
	if sync {
		return w.f.Sync()
	}
	return nil
}

// Size is the number of bytes written so far.
func (w *Writer) Size() int64 { return w.size }

// Close syncs and closes the file.
func (w *Writer) Close() error {
	err := w.f.Sync()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Result describes what the reader found in a log file.
type Result struct {
	Records   int
	Valid     int64  // bytes of intact records
	Size      int64  // file size
	TornBytes int64  // Size - Valid: the ignored tail
	Reason    string // why reading stopped early, if it did
}

// ErrCorrupt marks damage that cannot be explained by a crash.
var ErrCorrupt = errors.New("wal: corrupt record")

// Read returns every intact record in f, in order. It never fails because of
// a bad tail; it stops there and says so in the Result. The returned payloads
// alias one buffer and stay valid as long as the caller keeps them.
func Read(f vfs.File) ([][]byte, Result, error) {
	size, err := f.Size()
	if err != nil {
		return nil, Result{}, err
	}
	data := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(data, 0); err != nil && err != io.EOF {
			return nil, Result{}, err
		}
	}
	recs, res := Parse(data)
	return recs, res, nil
}

// Parse is Read on a byte slice.
func Parse(data []byte) ([][]byte, Result) {
	res := Result{Size: int64(len(data))}
	var recs [][]byte
	off := 0
	for {
		rest := data[off:]
		if len(rest) == 0 {
			break
		}
		if len(rest) < headerSize {
			res.Reason = fmt.Sprintf("short header at offset %d (%d bytes)", off, len(rest))
			break
		}
		n := int(binary.LittleEndian.Uint32(rest[4:8]))
		if n > MaxRecord {
			res.Reason = fmt.Sprintf("implausible length %d at offset %d", n, off)
			break
		}
		if len(rest) < headerSize+n {
			res.Reason = fmt.Sprintf("record at offset %d wants %d bytes, %d left", off, n, len(rest)-headerSize)
			break
		}
		crc := crc32.Update(0, castagnoli, rest[4:8])
		crc = crc32.Update(crc, castagnoli, rest[headerSize:headerSize+n])
		if crc != binary.LittleEndian.Uint32(rest[:4]) {
			res.Reason = fmt.Sprintf("checksum mismatch at offset %d", off)
			break
		}
		recs = append(recs, rest[headerSize:headerSize+n])
		off += headerSize + n
		res.Records++
	}
	res.Valid = int64(off)
	res.TornBytes = res.Size - res.Valid
	return recs, res
}
