package brownout

import (
	"bytes"
	"sort"
	"sync/atomic"

	"github.com/battlettt/brownout/internal/sstable"
	"github.com/battlettt/brownout/vfs"
)

// table is an open table file shared by every version that lists it. It is
// closed when the last version holding it goes away, and deleted at that
// point if compaction has made it obsolete. That is what lets a reader keep
// using a table that a compaction has just replaced.
type table struct {
	meta     TableMeta
	r        *sstable.Reader
	fs       vfs.FS
	path     string
	refs     atomic.Int32
	obsolete atomic.Bool
}

func (t *table) ref() { t.refs.Add(1) }

func (t *table) unref() {
	if t.refs.Add(-1) == 0 {
		t.r.Close()
		if t.obsolete.Load() {
			// A failed remove only leaves an orphan, which the next Open
			// deletes.
			t.fs.Remove(t.path)
		}
	}
}

// version is an immutable snapshot of the live tables.
type version struct {
	l0   []*table // oldest first, may overlap
	l1   []*table // sorted by key range, no overlap
	refs atomic.Int32
}

func newVersion(l0, l1 []*table) *version {
	v := &version{l0: l0, l1: l1}
	for _, t := range l0 {
		t.ref()
	}
	for _, t := range l1 {
		t.ref()
	}
	v.refs.Store(1)
	return v
}

func (v *version) ref() { v.refs.Add(1) }

func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		for _, t := range v.l0 {
			t.unref()
		}
		for _, t := range v.l1 {
			t.unref()
		}
	}
}

func (v *version) manifest(nextFile, logNumber uint64) *manifest {
	m := &manifest{NextFile: nextFile, LogNumber: logNumber, L0: []TableMeta{}, L1: []TableMeta{}}
	for _, t := range v.l0 {
		m.L0 = append(m.L0, t.meta)
	}
	for _, t := range v.l1 {
		m.L1 = append(m.L1, t.meta)
	}
	return m
}

// get searches the tables newest-first.
func (v *version) get(key []byte) (value []byte, tombstone, found bool, err error) {
	for i := len(v.l0) - 1; i >= 0; i-- {
		t := v.l0[i]
		if bytes.Compare(key, t.meta.Smallest) < 0 || bytes.Compare(key, t.meta.Largest) > 0 {
			continue
		}
		if value, tombstone, found, err = t.r.Get(key); err != nil || found {
			return
		}
	}
	i := sort.Search(len(v.l1), func(i int) bool { return bytes.Compare(v.l1[i].meta.Largest, key) >= 0 })
	if i < len(v.l1) && bytes.Compare(key, v.l1[i].meta.Smallest) >= 0 {
		return v.l1[i].r.Get(key)
	}
	return nil, false, false, nil
}
