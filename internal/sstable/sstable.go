// Package sstable reads and writes sorted string tables: immutable files of
// key/value pairs in key order.
//
// Layout:
//
//	[data block][data block]...[index block][bloom block][footer]
//
// A data block is a run of entries followed by a crc32c of the entries:
//
//	entry = kind(1) | uvarint(len key) | uvarint(len value) | key | value
//
// kind 0 is a value, kind 1 is a tombstone (a delete that must shadow older
// tables until compaction drops it). The index block lists, for each data
// block, its last key, offset and length, so a lookup is one binary search in
// memory and one block read from disk. The 48-byte footer holds the index and
// bloom locations, a checksum of the footer itself and a magic number.
//
// Every block is checksummed and checked on every read. A flipped bit in a
// table turns into an error, never into a wrong answer.
package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"

	"github.com/battlettt/brownout/vfs"
)

const (
	kindValue     = 0
	kindTombstone = 1
	footerSize    = 48
	magic         = 0x776f7262 // "brow" little-endian
	// BlockSize is the target size of a data block.
	BlockSize = 4096
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned when a checksum or structural check fails.
var ErrCorrupt = errors.New("sstable: corrupt")

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

type indexEntry struct {
	lastKey []byte
	offset  uint64
	length  uint64 // including the 4-byte checksum
}

// Writer builds a table. Keys must be added in strictly increasing order.
type Writer struct {
	f        vfs.File
	out      []byte // unwritten bytes
	offset   uint64
	block    []byte
	lastKey  []byte
	index    []indexEntry
	hashes   []uint64
	count    int
	smallest []byte
	err      error
}

// NewWriter starts a table in a freshly created file.
func NewWriter(f vfs.File) *Writer { return &Writer{f: f} }

// Add appends an entry.
func (w *Writer) Add(key, value []byte, tombstone bool) error {
	if w.err != nil {
		return w.err
	}
	if w.count > 0 && bytes.Compare(key, w.lastKey) <= 0 {
		w.err = fmt.Errorf("sstable: keys out of order: %q after %q", key, w.lastKey)
		return w.err
	}
	if w.count == 0 {
		w.smallest = append([]byte(nil), key...)
	}
	kind := byte(kindValue)
	if tombstone {
		kind = kindTombstone
		value = nil
	}
	w.block = append(w.block, kind)
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.lastKey = append(w.lastKey[:0], key...)
	w.hashes = append(w.hashes, keyHash(key))
	w.count++
	if len(w.block) >= BlockSize {
		w.finishBlock()
	}
	return w.flushOut(false)
}

func (w *Writer) finishBlock() {
	if len(w.block) == 0 {
		return
	}
	crc := crc32.Checksum(w.block, castagnoli)
	w.block = binary.LittleEndian.AppendUint32(w.block, crc)
	w.index = append(w.index, indexEntry{
		lastKey: append([]byte(nil), w.lastKey...),
		offset:  w.offset,
		length:  uint64(len(w.block)),
	})
	w.out = append(w.out, w.block...)
	w.offset += uint64(len(w.block))
	w.block = w.block[:0]
}

func (w *Writer) flushOut(force bool) error {
	if len(w.out) >= 256<<10 || (force && len(w.out) > 0) {
		if _, err := w.f.Write(w.out); err != nil {
			w.err = err
			return err
		}
		w.out = w.out[:0]
	}
	return nil
}

// EstimatedSize is the bytes written or buffered so far.
func (w *Writer) EstimatedSize() uint64 { return w.offset + uint64(len(w.block)) }

// Count is the number of entries added.
func (w *Writer) Count() int { return w.count }

// Meta describes a finished table.
type Meta struct {
	Size     uint64
	Entries  int
	Smallest []byte
	Largest  []byte
}

// Finish writes the index, bloom filter and footer, then fsyncs. The caller
// still owns the file and must close it.
func (w *Writer) Finish() (Meta, error) {
	if w.err != nil {
		return Meta{}, w.err
	}
	w.finishBlock()

	var idx []byte
	for _, e := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(e.lastKey)))
		idx = append(idx, e.lastKey...)
		idx = binary.AppendUvarint(idx, e.offset)
		idx = binary.AppendUvarint(idx, e.length)
	}
	idx = binary.LittleEndian.AppendUint32(idx, crc32.Checksum(idx, castagnoli))
	indexOff := w.offset
	w.out = append(w.out, idx...)
	w.offset += uint64(len(idx))

	bloom := buildBloom(w.hashes)
	bloom = binary.LittleEndian.AppendUint32(bloom, crc32.Checksum(bloom, castagnoli))
	bloomOff := w.offset
	w.out = append(w.out, bloom...)
	w.offset += uint64(len(bloom))

	var foot [footerSize]byte
	binary.LittleEndian.PutUint64(foot[0:], indexOff)
	binary.LittleEndian.PutUint64(foot[8:], uint64(len(idx)))
	binary.LittleEndian.PutUint64(foot[16:], bloomOff)
	binary.LittleEndian.PutUint64(foot[24:], uint64(len(bloom)))
	binary.LittleEndian.PutUint64(foot[32:], uint64(w.count))
	binary.LittleEndian.PutUint32(foot[40:], crc32.Checksum(foot[:40], castagnoli))
	binary.LittleEndian.PutUint32(foot[44:], magic)
	w.out = append(w.out, foot[:]...)
	w.offset += footerSize

	if err := w.flushOut(true); err != nil {
		return Meta{}, err
	}
	if err := w.f.Sync(); err != nil {
		return Meta{}, err
	}
	return Meta{
		Size:     w.offset,
		Entries:  w.count,
		Smallest: w.smallest,
		Largest:  append([]byte(nil), w.lastKey...),
	}, nil
}

// Reader serves lookups from a table. The index and bloom filter live in
// memory; data blocks are read on demand.
type Reader struct {
	f       vfs.File
	data    []byte // the whole file, memory-mapped
	unmap   func() error
	size    int64
	index   []indexEntry
	bloom   []byte
	entries int
}

func (r *Reader) readChecked(off, length uint64, what string) ([]byte, error) {
	if length < 4 || off+length > uint64(r.size) {
		return nil, corruptf("%s: bad extent %d+%d", what, off, length)
	}
	var buf []byte
	if r.data != nil {
		buf = r.data[off : off+length]
	} else {
		buf = make([]byte, length)
		if _, err := r.f.ReadAt(buf, int64(off)); err != nil && err != io.EOF {
			return nil, err
		} else if err == io.EOF {
			return nil, corruptf("%s: truncated", what)
		}
	}
	body := buf[:length-4]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(buf[length-4:]) {
		return nil, corruptf("%s at offset %d: checksum mismatch", what, off)
	}
	return body, nil
}

// Open reads a table's footer, index and filter.
func Open(f vfs.File) (*Reader, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, corruptf("file of %d bytes is smaller than a footer", size)
	}
	var foot [footerSize]byte
	if _, err := f.ReadAt(foot[:], size-footerSize); err != nil && err != io.EOF {
		return nil, err
	}
	if binary.LittleEndian.Uint32(foot[44:]) != magic {
		return nil, corruptf("bad magic")
	}
	if crc32.Checksum(foot[:40], castagnoli) != binary.LittleEndian.Uint32(foot[40:]) {
		return nil, corruptf("footer checksum mismatch")
	}
	indexOff := binary.LittleEndian.Uint64(foot[0:])
	indexLen := binary.LittleEndian.Uint64(foot[8:])
	bloomOff := binary.LittleEndian.Uint64(foot[16:])
	bloomLen := binary.LittleEndian.Uint64(foot[24:])
	if indexOff+indexLen > uint64(size) || bloomOff+bloomLen > uint64(size) {
		return nil, corruptf("footer points past end of file")
	}
	r := &Reader{f: f, size: size, entries: int(binary.LittleEndian.Uint64(foot[32:]))}
	if r.data, r.unmap, err = vfs.Map(f); err != nil {
		return nil, err
	}
	idx, err := r.readChecked(indexOff, indexLen, "index")
	if err != nil {
		return nil, err
	}
	for len(idx) > 0 {
		kl, n := binary.Uvarint(idx)
		if n <= 0 || uint64(len(idx)-n) < kl {
			return nil, corruptf("index entry")
		}
		idx = idx[n:]
		e := indexEntry{lastKey: idx[:kl]}
		idx = idx[kl:]
		var m int
		if e.offset, m = binary.Uvarint(idx); m <= 0 {
			return nil, corruptf("index offset")
		}
		idx = idx[m:]
		if e.length, m = binary.Uvarint(idx); m <= 0 {
			return nil, corruptf("index length")
		}
		idx = idx[m:]
		r.index = append(r.index, e)
	}
	if r.bloom, err = r.readChecked(bloomOff, bloomLen, "bloom"); err != nil {
		return nil, err
	}
	return r, nil
}

// Entries is the number of entries in the table.
func (r *Reader) Entries() int { return r.entries }

// Close unmaps and closes the underlying file. Slices returned by Get or an
// iterator must not be used afterwards.
func (r *Reader) Close() error {
	if r.unmap != nil {
		r.unmap()
	}
	return r.f.Close()
}

type blockEntry struct {
	key, value []byte
	tombstone  bool
}

func (r *Reader) readBlock(i int) ([]blockEntry, error) {
	e := r.index[i]
	body, err := r.readChecked(e.offset, e.length, "data block")
	if err != nil {
		return nil, err
	}
	var out []blockEntry
	for len(body) > 0 {
		kind := body[0]
		body = body[1:]
		kl, n := binary.Uvarint(body)
		if n <= 0 {
			return nil, corruptf("entry key length")
		}
		body = body[n:]
		vl, m := binary.Uvarint(body)
		if m <= 0 || uint64(len(body)-m) < kl+vl || kind > kindTombstone {
			return nil, corruptf("entry")
		}
		body = body[m:]
		out = append(out, blockEntry{key: body[:kl], value: body[kl : kl+vl], tombstone: kind == kindTombstone})
		body = body[kl+vl:]
	}
	return out, nil
}

// Get looks key up. found is false when the table has no entry for it.
func (r *Reader) Get(key []byte) (value []byte, tombstone, found bool, err error) {
	if !bloomMayContain(r.bloom, keyHash(key)) {
		return nil, false, false, nil
	}
	i := sort.Search(len(r.index), func(i int) bool { return bytes.Compare(r.index[i].lastKey, key) >= 0 })
	if i == len(r.index) {
		return nil, false, false, nil
	}
	e := r.index[i]
	body, err := r.readChecked(e.offset, e.length, "data block")
	if err != nil {
		return nil, false, false, err
	}
	// Walk the block in order; entries are short and a block holds a few
	// dozen, so this beats decoding it into a slice first.
	for len(body) > 0 {
		kind := body[0]
		kl, n := binary.Uvarint(body[1:])
		if n <= 0 {
			return nil, false, false, corruptf("entry key length")
		}
		vl, m := binary.Uvarint(body[1+n:])
		hdr := 1 + n + m
		if m <= 0 || uint64(len(body)-hdr) < kl+vl || kind > kindTombstone {
			return nil, false, false, corruptf("entry")
		}
		k := body[hdr : hdr+int(kl)]
		switch c := bytes.Compare(k, key); {
		case c == 0:
			return body[hdr+int(kl) : hdr+int(kl+vl)], kind == kindTombstone, true, nil
		case c > 0:
			return nil, false, false, nil
		}
		body = body[hdr+int(kl+vl):]
	}
	return nil, false, false, nil
}

// Verify reads every block and checks every checksum.
func (r *Reader) Verify() (int, error) {
	n := 0
	var last []byte
	for i := range r.index {
		ents, err := r.readBlock(i)
		if err != nil {
			return n, err
		}
		for _, e := range ents {
			if n > 0 && bytes.Compare(e.key, last) <= 0 {
				return n, corruptf("keys out of order in block %d", i)
			}
			last = append(last[:0], e.key...)
			n++
		}
	}
	if n != r.entries {
		return n, corruptf("footer says %d entries, found %d", r.entries, n)
	}
	return n, nil
}

// Iter walks a table in key order, one block in memory at a time.
type Iter struct {
	r     *Reader
	block int
	ents  []blockEntry
	pos   int
	err   error
}

// NewIter returns an unpositioned iterator.
func (r *Reader) NewIter() *Iter { return &Iter{r: r} }

func (it *Iter) loadBlock(i int) {
	it.block = i
	it.pos = 0
	it.ents = nil
	if i >= len(it.r.index) {
		return
	}
	it.ents, it.err = it.r.readBlock(i)
	if it.err != nil {
		it.ents = nil
		it.block = len(it.r.index)
	}
}

func (it *Iter) skipEmpty() {
	for it.err == nil && it.pos >= len(it.ents) && it.block < len(it.r.index) {
		it.loadBlock(it.block + 1)
	}
}

func (it *Iter) First() { it.loadBlock(0); it.skipEmpty() }

func (it *Iter) SeekGE(key []byte) {
	i := sort.Search(len(it.r.index), func(i int) bool { return bytes.Compare(it.r.index[i].lastKey, key) >= 0 })
	it.loadBlock(i)
	it.pos = sort.Search(len(it.ents), func(j int) bool { return bytes.Compare(it.ents[j].key, key) >= 0 })
	it.skipEmpty()
}

func (it *Iter) Next()           { it.pos++; it.skipEmpty() }
func (it *Iter) Valid() bool     { return it.err == nil && it.pos < len(it.ents) }
func (it *Iter) Key() []byte     { return it.ents[it.pos].key }
func (it *Iter) Value() []byte   { return it.ents[it.pos].value }
func (it *Iter) Tombstone() bool { return it.ents[it.pos].tombstone }
func (it *Iter) Err() error      { return it.err }
func (it *Iter) Close() error    { return nil }
