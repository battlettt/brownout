package brownout

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	opPut    = 0
	opDelete = 1

	// MaxKeySize and MaxValueSize bound a single entry.
	MaxKeySize   = 64 << 10
	MaxValueSize = 32 << 20
)

// Batch is a group of writes applied atomically: after a crash either all of
// them are present or none are. The encoded form is exactly what goes into a
// write-ahead log record:
//
//	uvarint(count) then count times: kind(1) | uvarint(len key) | key | [uvarint(len value) | value]
type Batch struct {
	data  []byte
	count int
	err   error
}

// NewBatch returns an empty batch.
func NewBatch() *Batch { return &Batch{} }

// Put adds a write of key=value.
func (b *Batch) Put(key, value []byte) {
	if len(key) > MaxKeySize || len(value) > MaxValueSize {
		b.err = fmt.Errorf("brownout: entry too large (key %d bytes, value %d bytes)", len(key), len(value))
		return
	}
	b.data = append(b.data, opPut)
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.data = binary.AppendUvarint(b.data, uint64(len(value)))
	b.data = append(b.data, value...)
	b.count++
}

// Delete adds a delete of key.
func (b *Batch) Delete(key []byte) {
	if len(key) > MaxKeySize {
		b.err = fmt.Errorf("brownout: key of %d bytes too large", len(key))
		return
	}
	b.data = append(b.data, opDelete)
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.count++
}

// Len is the number of operations in the batch.
func (b *Batch) Len() int { return b.count }

// Reset empties the batch for reuse.
func (b *Batch) Reset() { b.data, b.count, b.err = b.data[:0], 0, nil }

func (b *Batch) encode() []byte {
	out := binary.AppendUvarint(make([]byte, 0, len(b.data)+binary.MaxVarintLen64), uint64(b.count))
	return append(out, b.data...)
}

var errBadBatch = errors.New("brownout: malformed batch record")

// decodeBatch calls fn for each operation in an encoded batch. It checks the
// whole structure first, so a record either applies completely or not at all.
func decodeBatch(rec []byte, fn func(kind byte, key, value []byte)) error {
	type op struct {
		kind       byte
		key, value []byte
	}
	count, n := binary.Uvarint(rec)
	if n <= 0 || count == 0 {
		return errBadBatch
	}
	rec = rec[n:]
	ops := make([]op, 0, count)
	for i := uint64(0); i < count; i++ {
		if len(rec) < 1 {
			return errBadBatch
		}
		o := op{kind: rec[0]}
		rec = rec[1:]
		kl, n := binary.Uvarint(rec)
		if n <= 0 || uint64(len(rec)-n) < kl {
			return errBadBatch
		}
		o.key = rec[n : n+int(kl)]
		rec = rec[n+int(kl):]
		switch o.kind {
		case opPut:
			vl, n := binary.Uvarint(rec)
			if n <= 0 || uint64(len(rec)-n) < vl {
				return errBadBatch
			}
			o.value = rec[n : n+int(vl)]
			rec = rec[n+int(vl):]
		case opDelete:
		default:
			return errBadBatch
		}
		ops = append(ops, o)
	}
	if len(rec) != 0 {
		return errBadBatch
	}
	for _, o := range ops {
		fn(o.kind, o.key, o.value)
	}
	return nil
}
