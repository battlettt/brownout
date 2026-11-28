// Package memtable is the in-memory sorted index of recent writes: a skiplist
// with one writer and any number of lock-free readers.
//
// The single writer is the database's commit goroutine. Readers never take a
// lock: every pointer they follow is an atomic load, and a new node is fully
// built before the one atomic store that links it in. Overwriting a key swaps
// the node's entry pointer, so a reader sees either the old value or the new
// one, never a mix.
package memtable

import (
	"bytes"
	"math/rand"
	"sync/atomic"
)

const maxHeight = 16

type entry struct {
	value     []byte
	tombstone bool
}

type node struct {
	key  []byte
	ent  atomic.Pointer[entry]
	next []atomic.Pointer[node]
}

// Table is a skiplist memtable.
type Table struct {
	head   *node
	height atomic.Int32
	size   atomic.Int64
	count  atomic.Int64
	rnd    *rand.Rand // writer only
	prev   [maxHeight]*node
}

// New returns an empty table.
func New() *Table {
	t := &Table{
		head: &node{next: make([]atomic.Pointer[node], maxHeight)},
		rnd:  rand.New(rand.NewSource(0x5eed)),
	}
	t.height.Store(1)
	return t
}

// ApproximateSize is the bytes of keys and values held, plus overhead.
func (t *Table) ApproximateSize() int64 { return t.size.Load() }

// Len is the number of distinct keys, tombstones included.
func (t *Table) Len() int64 { return t.count.Load() }

func (t *Table) randomHeight() int {
	h := 1
	for h < maxHeight && t.rnd.Intn(4) == 0 {
		h++
	}
	return h
}

// Set inserts or overwrites key. Only one goroutine may call Set. The table
// keeps its own copies of key and value.
func (t *Table) Set(key, value []byte, tombstone bool) {
	e := &entry{tombstone: tombstone}
	if !tombstone {
		e.value = append([]byte(nil), value...)
	}
	h := int(t.height.Load())
	x := t.head
	for level := h - 1; level >= 0; level-- {
		for {
			nx := x.next[level].Load()
			if nx == nil || bytes.Compare(nx.key, key) >= 0 {
				break
			}
			x = nx
		}
		t.prev[level] = x
	}
	if nx := x.next[0].Load(); nx != nil && bytes.Equal(nx.key, key) {
		old := nx.ent.Swap(e)
		t.size.Add(int64(len(e.value)) - int64(len(old.value)))
		return
	}
	nh := t.randomHeight()
	if nh > h {
		for level := h; level < nh; level++ {
			t.prev[level] = t.head
		}
	}
	n := &node{key: append([]byte(nil), key...), next: make([]atomic.Pointer[node], nh)}
	n.ent.Store(e)
	for level := 0; level < nh; level++ {
		n.next[level].Store(t.prev[level].next[level].Load())
	}
	// Publish bottom-up: once level 0 links the node, it is reachable and
	// complete. Higher levels are shortcuts.
	for level := 0; level < nh; level++ {
		t.prev[level].next[level].Store(n)
	}
	if nh > h {
		t.height.Store(int32(nh))
	}
	t.size.Add(int64(len(key)+len(e.value)) + 48 + 8*int64(nh))
	t.count.Add(1)
}

// seekGE returns the first node with key >= target, or nil.
func (t *Table) seekGE(target []byte) *node {
	x := t.head
	for level := int(t.height.Load()) - 1; level >= 0; level-- {
		for {
			nx := x.next[level].Load()
			if nx == nil || bytes.Compare(nx.key, target) >= 0 {
				break
			}
			x = nx
		}
	}
	return x.next[0].Load()
}

// Get looks key up. found is false if the table has no entry for it at all;
// a tombstone is found with tombstone set.
func (t *Table) Get(key []byte) (value []byte, tombstone, found bool) {
	n := t.seekGE(key)
	if n == nil || !bytes.Equal(n.key, key) {
		return nil, false, false
	}
	e := n.ent.Load()
	return e.value, e.tombstone, true
}

// Iter walks the table in key order. It is safe to use while the writer
// keeps inserting; it may or may not see keys added after it passed by.
type Iter struct {
	t   *Table
	n   *node
	ent *entry
}

// NewIter returns an unpositioned iterator.
func (t *Table) NewIter() *Iter { return &Iter{t: t} }

func (it *Iter) load() {
	if it.n != nil {
		it.ent = it.n.ent.Load()
	}
}

func (it *Iter) First()               { it.n = it.t.head.next[0].Load(); it.load() }
func (it *Iter) SeekGE(key []byte)    { it.n = it.t.seekGE(key); it.load() }
func (it *Iter) Next()                { it.n = it.n.next[0].Load(); it.load() }
func (it *Iter) Valid() bool          { return it.n != nil }
func (it *Iter) Key() []byte          { return it.n.key }
func (it *Iter) Value() []byte        { return it.ent.value }
func (it *Iter) Tombstone() bool      { return it.ent.tombstone }
func (it *Iter) Err() error           { return nil }
func (it *Iter) Close() error         { return nil }
