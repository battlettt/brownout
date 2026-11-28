// Package workload generates a deterministic write workload and checks a
// recovered database against it. Both crash harnesses use it: the in-process
// power-loss simulation and the out-of-process SIGKILL test.
//
// Every operation is a pure function of (epoch, worker, n). That lets the
// checker regenerate any value byte for byte, so it can tell "this is the
// value of an acknowledged write" from "this is a value that should not
// exist", and spot a single corrupted byte.
//
// Each worker owns its own key range and issues one operation at a time, so
// after a crash at most one operation per worker is in doubt: the one after
// its last acknowledged write.
package workload

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
)

// Op is one put or delete. Value is nil for a delete.
type Op struct {
	Worker int
	N      uint64
	Key    []byte
	Value  []byte
}

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// Key returns worker w's i-th key.
func Key(w, i int) []byte { return []byte(fmt.Sprintf("w%02d/k%06d", w, i)) }

// Gen returns operation n of worker w in an epoch. keys is the number of keys
// each worker cycles over.
func Gen(epoch uint64, w int, n uint64, keys int) Op {
	h := splitmix(epoch<<40 ^ uint64(w)<<32 ^ n)
	op := Op{Worker: w, N: n, Key: Key(w, int(h%uint64(keys)))}
	if (h>>20)%10 == 0 {
		return op // delete
	}
	head := fmt.Sprintf("e=%d w=%d n=%d|", epoch, w, n)
	size := len(head) + 16 + int((h>>32)%400)
	v := make([]byte, 0, size)
	v = append(v, head...)
	s := h
	for len(v) < size {
		s = splitmix(s)
		for i := 0; i < 8 && len(v) < size; i++ {
			v = append(v, 'a'+byte((s>>(8*i))%26))
		}
	}
	op.Value = v
	return op
}

// Model tracks what the database must contain.
type Model struct {
	mu      sync.Mutex
	keys    int
	workers int
	epoch   uint64
	state   map[string][]byte
	acked   []int64 // last acknowledged n per worker in this epoch, -1 if none

	// Totals across epochs.
	TotalAcked    int64
	InDoubtLanded int64 // unacknowledged ops that turned out to be durable
	Checks        int64
	KeysChecked   int64
}

// NewModel returns an empty model.
func NewModel(workers, keys int) *Model {
	m := &Model{keys: keys, workers: workers, state: map[string][]byte{}}
	m.StartEpoch(0)
	return m
}

// Keys is the number of keys per worker.
func (m *Model) Keys() int { return m.keys }

// Workers is the number of workers.
func (m *Model) Workers() int { return m.workers }

// StartEpoch begins a new round of writes.
func (m *Model) StartEpoch(e uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch = e
	m.acked = make([]int64, m.workers)
	for i := range m.acked {
		m.acked[i] = -1
	}
}

// Ack records that worker w's operation n was acknowledged. Acks for one
// worker must arrive in order.
func (m *Model) Ack(w int, n uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if int64(n) != m.acked[w]+1 {
		return fmt.Errorf("worker %d: ack %d after %d", w, n, m.acked[w])
	}
	op := Gen(m.epoch, w, n, m.keys)
	m.apply(op)
	m.acked[w] = int64(n)
	m.TotalAcked++
	return nil
}

func (m *Model) apply(op Op) {
	if op.Value == nil {
		delete(m.state, string(op.Key))
	} else {
		m.state[string(op.Key)] = op.Value
	}
}

// Acked returns the number of acknowledged operations per worker this epoch.
func (m *Model) Acked() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]int64, len(m.acked))
	for i, a := range m.acked {
		out[i] = a + 1
	}
	return out
}

// Check compares a recovered database, presented as a full scan, with the
// model. Each key must hold the result of its last acknowledged operation,
// or the result of the one in-doubt operation of its worker. On success the
// model adopts the recovered state, so in-doubt writes that landed become
// part of what the next round must preserve.
func (m *Model) Check(scan func(fn func(k, v []byte) bool) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	actual := map[string][]byte{}
	err := scan(func(k, v []byte) bool {
		actual[string(k)] = append([]byte(nil), v...)
		return true
	})
	if err != nil {
		return fmt.Errorf("scan: %w", err)
	}
	all := map[string]bool{}
	for k := range m.state {
		all[k] = true
	}
	for k := range actual {
		all[k] = true
	}
	keys := make([]string, 0, len(all))
	for k := range all {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	inDoubt := make([]*Op, m.workers)
	for w := range inDoubt {
		op := Gen(m.epoch, w, uint64(m.acked[w]+1), m.keys)
		inDoubt[w] = &op
	}
	landed := make([]bool, m.workers)
	for _, k := range keys {
		exp, expOK := m.state[k]
		act, actOK := actual[k]
		if expOK == actOK && bytes.Equal(exp, act) {
			continue
		}
		var w int
		if _, err := fmt.Sscanf(k, "w%02d/", &w); err != nil || w < 0 || w >= m.workers {
			return fmt.Errorf("unexpected key %q in database", k)
		}
		op := inDoubt[w]
		if string(op.Key) == k && (op.Value == nil) == !actOK && bytes.Equal(op.Value, act) {
			landed[w] = true
			continue
		}
		return fmt.Errorf("key %q: want %s, got %s (worker %d last acked n=%d in epoch %d)",
			k, describe(exp, expOK), describe(act, actOK), w, m.acked[w], m.epoch)
	}
	for w := range landed {
		if landed[w] {
			m.InDoubtLanded++
		}
	}
	m.state = actual
	m.Checks++
	m.KeysChecked += int64(len(keys))
	return nil
}

func describe(v []byte, ok bool) string {
	if !ok {
		return "<absent>"
	}
	if i := bytes.IndexByte(v, '|'); i >= 0 {
		return fmt.Sprintf("%q (%d bytes)", v[:i], len(v))
	}
	if len(v) > 40 {
		v = v[:40]
	}
	return fmt.Sprintf("garbage %q", v)
}
