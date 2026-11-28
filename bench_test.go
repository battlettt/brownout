package brownout

import (
	"fmt"
	"math/rand"
	"testing"
)

func BenchmarkGetParallel(b *testing.B) {
	db, err := Open(b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	const n = 100000
	val := make([]byte, 100)
	for i := 0; i < n; i += 1000 {
		batch := NewBatch()
		for j := i; j < i+1000; j++ {
			batch.Put([]byte(fmt.Sprintf("key%013d", j)), val)
		}
		db.Write(batch)
	}
	db.Flush()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewSource(rand.Int63()))
		for pb.Next() {
			if _, err := db.Get([]byte(fmt.Sprintf("key%013d", r.Intn(n)))); err != nil {
				b.Fatal(err)
			}
		}
	})
}
