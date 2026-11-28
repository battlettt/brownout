package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func TestOrderAndOverwrite(t *testing.T) {
	tb := New()
	model := map[string]string{}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		k := fmt.Sprintf("%05d", rng.Intn(2000))
		v := fmt.Sprint(i)
		tb.Set([]byte(k), []byte(v), false)
		model[k] = v
	}
	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	it := tb.NewIter()
	i := 0
	for it.First(); it.Valid(); it.Next() {
		if string(it.Key()) != keys[i] || string(it.Value()) != model[keys[i]] {
			t.Fatalf("position %d: %s=%s", i, it.Key(), it.Value())
		}
		i++
	}
	if i != len(keys) || tb.Len() != int64(len(keys)) {
		t.Fatalf("iterated %d, Len %d, want %d", i, tb.Len(), len(keys))
	}
	it.SeekGE([]byte("01000"))
	if !it.Valid() || string(it.Key()) < "01000" {
		t.Fatalf("SeekGE landed on %s", it.Key())
	}
	tb.Set([]byte(keys[0]), nil, true)
	if _, tomb, ok := tb.Get([]byte(keys[0])); !ok || !tomb {
		t.Fatal("tombstone not visible")
	}
}

// One writer, many readers, no locks: run with -race.
func TestConcurrentReaders(t *testing.T) {
	tb := New()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				it := tb.NewIter()
				var prev []byte
				for it.First(); it.Valid(); it.Next() {
					if prev != nil && string(prev) >= string(it.Key()) {
						t.Error("out of order")
						return
					}
					prev = it.Key()
				}
				tb.Get([]byte("00042"))
			}
		}()
	}
	for i := 0; i < 20000; i++ {
		tb.Set([]byte(fmt.Sprintf("%05d", i%3000)), []byte(fmt.Sprint(i)), false)
	}
	close(stop)
	wg.Wait()
}
