package brownout

import (
	"bytes"
	"container/heap"
)

// internalIter is what the memtable and table iterators share.
type internalIter interface {
	First()
	SeekGE(key []byte)
	Next()
	Valid() bool
	Key() []byte
	Value() []byte
	Tombstone() bool
	Err() error
}

// mergeIter merges sorted sources into one sorted stream. Sources are ranked:
// index 0 is the newest. When several sources hold the same key, only the
// newest entry comes out; the older ones are skipped. Tombstones are passed
// through so that callers can decide what to do with them.
type mergeIter struct {
	iters []internalIter
	h     []int
	key   []byte
}

func newMergeIter(iters []internalIter) *mergeIter { return &mergeIter{iters: iters} }

func (m *mergeIter) Len() int { return len(m.h) }
func (m *mergeIter) Less(i, j int) bool {
	a, b := m.iters[m.h[i]], m.iters[m.h[j]]
	if c := bytes.Compare(a.Key(), b.Key()); c != 0 {
		return c < 0
	}
	return m.h[i] < m.h[j]
}
func (m *mergeIter) Swap(i, j int) { m.h[i], m.h[j] = m.h[j], m.h[i] }
func (m *mergeIter) Push(x any)    { m.h = append(m.h, x.(int)) }
func (m *mergeIter) Pop() any {
	x := m.h[len(m.h)-1]
	m.h = m.h[:len(m.h)-1]
	return x
}

func (m *mergeIter) rebuild() {
	m.h = m.h[:0]
	for i, it := range m.iters {
		if it.Valid() {
			m.h = append(m.h, i)
		}
	}
	heap.Init(m)
}

func (m *mergeIter) First() {
	for _, it := range m.iters {
		it.First()
	}
	m.rebuild()
}

func (m *mergeIter) SeekGE(key []byte) {
	for _, it := range m.iters {
		it.SeekGE(key)
	}
	m.rebuild()
}

func (m *mergeIter) Valid() bool     { return len(m.h) > 0 }
func (m *mergeIter) Key() []byte     { return m.iters[m.h[0]].Key() }
func (m *mergeIter) Value() []byte   { return m.iters[m.h[0]].Value() }
func (m *mergeIter) Tombstone() bool { return m.iters[m.h[0]].Tombstone() }

// Next moves past the current key in every source that has it.
func (m *mergeIter) Next() {
	m.key = append(m.key[:0], m.Key()...)
	for len(m.h) > 0 && bytes.Equal(m.iters[m.h[0]].Key(), m.key) {
		it := m.iters[m.h[0]]
		it.Next()
		if it.Valid() {
			heap.Fix(m, 0)
		} else {
			heap.Pop(m)
		}
	}
}

func (m *mergeIter) Err() error {
	for _, it := range m.iters {
		if err := it.Err(); err != nil {
			return err
		}
	}
	return nil
}
