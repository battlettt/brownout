// Command bench runs the same durable workloads against brownout, bbolt,
// SQLite and Pebble and prints a table.
//
// Every write is durable in every engine: brownout fsyncs each commit,
// bbolt fsyncs each transaction, SQLite runs in WAL mode with
// synchronous=FULL, and Pebble writes with pebble.Sync. Each engine gets a
// fresh directory per workload set.
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/battlettt/brownout"
	"github.com/cockroachdb/pebble"
	_ "github.com/mattn/go-sqlite3"
	bolt "go.etcd.io/bbolt"
)

type engine interface {
	put(k, v []byte) error
	// putConcurrent is called from many goroutines at once.
	putConcurrent(k, v []byte) error
	putBatch(kvs [][2][]byte) error
	get(k []byte) ([]byte, bool, error)
	scan(fn func(k, v []byte)) error
	close() error
}

// ---- brownout ----

type brownoutEngine struct{ db *brownout.DB }

func openBrownout(dir string) (engine, error) {
	db, err := brownout.Open(dir, nil)
	return &brownoutEngine{db}, err
}
func (e *brownoutEngine) put(k, v []byte) error           { return e.db.Put(k, v) }
func (e *brownoutEngine) putConcurrent(k, v []byte) error { return e.db.Put(k, v) }
func (e *brownoutEngine) putBatch(kvs [][2][]byte) error {
	b := brownout.NewBatch()
	for _, kv := range kvs {
		b.Put(kv[0], kv[1])
	}
	return e.db.Write(b)
}
func (e *brownoutEngine) get(k []byte) ([]byte, bool, error) {
	v, err := e.db.Get(k)
	if errors.Is(err, brownout.ErrNotFound) {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (e *brownoutEngine) scan(fn func(k, v []byte)) error {
	return e.db.Scan(nil, nil, func(k, v []byte) bool { fn(k, v); return true })
}
func (e *brownoutEngine) close() error { return e.db.Close() }

// ---- bbolt ----

var bucket = []byte("b")

type boltEngine struct{ db *bolt.DB }

func openBolt(dir string) (engine, error) {
	os.MkdirAll(dir, 0o755)
	db, err := bolt.Open(filepath.Join(dir, "bolt.db"), 0o644, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists(bucket); return err })
	return &boltEngine{db}, err
}
func (e *boltEngine) put(k, v []byte) error {
	return e.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bucket).Put(k, v) })
}

// bbolt's own group commit: Batch coalesces concurrent callers into one
// transaction and one fsync.
func (e *boltEngine) putConcurrent(k, v []byte) error {
	return e.db.Batch(func(tx *bolt.Tx) error { return tx.Bucket(bucket).Put(k, v) })
}
func (e *boltEngine) putBatch(kvs [][2][]byte) error {
	return e.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		for _, kv := range kvs {
			if err := b.Put(kv[0], kv[1]); err != nil {
				return err
			}
		}
		return nil
	})
}
func (e *boltEngine) get(k []byte) (v []byte, ok bool, err error) {
	err = e.db.View(func(tx *bolt.Tx) error {
		if x := tx.Bucket(bucket).Get(k); x != nil {
			v, ok = append([]byte(nil), x...), true
		}
		return nil
	})
	return
}
func (e *boltEngine) scan(fn func(k, v []byte)) error {
	return e.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).ForEach(func(k, v []byte) error { fn(k, v); return nil })
	})
}
func (e *boltEngine) close() error { return e.db.Close() }

// ---- SQLite ----

type sqliteEngine struct {
	db  *sql.DB
	ins *sql.Stmt
	sel *sql.Stmt
}

func openSQLite(dir string) (engine, error) {
	os.MkdirAll(dir, 0o755)
	dsn := "file:" + filepath.Join(dir, "kv.db") + "?_journal_mode=WAL&_synchronous=FULL&_busy_timeout=10000"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	// SQLite allows one writer at a time; a single connection makes
	// concurrent callers queue instead of failing with SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	// On macOS, synchronous=FULL calls plain fsync, which does not flush the
	// drive cache; the other three engines use F_FULLFSYNC there. This makes
	// SQLite pay the same price. On Linux it is a no-op.
	if _, err := db.Exec(`PRAGMA fullfsync=ON`); err != nil {
		return nil, err
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS kv (k BLOB PRIMARY KEY, v BLOB) WITHOUT ROWID`); err != nil {
		return nil, err
	}
	e := &sqliteEngine{db: db}
	if e.ins, err = db.Prepare(`INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)`); err != nil {
		return nil, err
	}
	if e.sel, err = db.Prepare(`SELECT v FROM kv WHERE k = ?`); err != nil {
		return nil, err
	}
	return e, nil
}
func (e *sqliteEngine) put(k, v []byte) error           { _, err := e.ins.Exec(k, v); return err }
func (e *sqliteEngine) putConcurrent(k, v []byte) error { return e.put(k, v) }
func (e *sqliteEngine) putBatch(kvs [][2][]byte) error {
	tx, err := e.db.Begin()
	if err != nil {
		return err
	}
	st := tx.Stmt(e.ins)
	for _, kv := range kvs {
		if _, err := st.Exec(kv[0], kv[1]); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}
func (e *sqliteEngine) get(k []byte) ([]byte, bool, error) {
	var v []byte
	err := e.sel.QueryRow(k).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	return v, err == nil, err
}
func (e *sqliteEngine) scan(fn func(k, v []byte)) error {
	rows, err := e.db.Query(`SELECT k, v FROM kv ORDER BY k`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k, v []byte
		if err := rows.Scan(&k, &v); err != nil {
			return err
		}
		fn(k, v)
	}
	return rows.Err()
}
func (e *sqliteEngine) close() error { return e.db.Close() }

// ---- Pebble ----

type pebbleEngine struct{ db *pebble.DB }

func openPebble(dir string) (engine, error) {
	db, err := pebble.Open(dir, &pebble.Options{})
	return &pebbleEngine{db}, err
}
func (e *pebbleEngine) put(k, v []byte) error           { return e.db.Set(k, v, pebble.Sync) }
func (e *pebbleEngine) putConcurrent(k, v []byte) error { return e.db.Set(k, v, pebble.Sync) }
func (e *pebbleEngine) putBatch(kvs [][2][]byte) error {
	b := e.db.NewBatch()
	for _, kv := range kvs {
		b.Set(kv[0], kv[1], nil)
	}
	return b.Commit(pebble.Sync)
}
func (e *pebbleEngine) get(k []byte) ([]byte, bool, error) {
	v, c, err := e.db.Get(k)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := append([]byte(nil), v...)
	c.Close()
	return out, true, nil
}
func (e *pebbleEngine) scan(fn func(k, v []byte)) error {
	it, err := e.db.NewIter(nil)
	if err != nil {
		return err
	}
	for it.First(); it.Valid(); it.Next() {
		fn(it.Key(), it.Value())
	}
	return it.Close()
}
func (e *pebbleEngine) close() error { return e.db.Close() }

var openers = map[string]func(string) (engine, error){
	"brownout": openBrownout,
	"bbolt":    openBolt,
	"sqlite":   openSQLite,
	"pebble":   openPebble,
}

// ---- workloads ----

type result struct {
	Engine    string  `json:"engine"`
	Workload  string  `json:"workload"`
	Ops       int     `json:"ops"`
	Seconds   float64 `json:"seconds"`
	OpsPerSec float64 `json:"ops_per_sec"`
	P50us     float64 `json:"p50_us,omitempty"`
	P99us     float64 `json:"p99_us,omitempty"`
	DiskMB    float64 `json:"disk_mb,omitempty"`
	WriteAmp  float64 `json:"write_amplification,omitempty"`
}

func percentile(d []time.Duration, p float64) float64 {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return float64(d[int(float64(len(d)-1)*p)].Microseconds())
}

func dirSize(dir string) float64 {
	var n int64
	filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			n += fi.Size()
		}
		return nil
	})
	return float64(n) / (1 << 20)
}

func key(i int) []byte { return []byte(fmt.Sprintf("key%013d", i)) }

func value(rng *rand.Rand, n int) []byte {
	v := make([]byte, n)
	for i := range v {
		v[i] = 'a' + byte(rng.Intn(26))
	}
	return v
}

type config struct {
	syncOps, concOps, writers, loadKeys, batch, readOps, readers, valueSize int
}

func run(name, root string, cfg config) ([]result, error) {
	open := openers[name]
	var out []result
	rng := rand.New(rand.NewSource(42))
	add := func(r result) {
		r.Engine = name
		if r.Seconds > 0 {
			r.OpsPerSec = float64(r.Ops) / r.Seconds
		}
		out = append(out, r)
		fmt.Fprintf(os.Stderr, "  %-9s %-28s %10.0f ops/s  p50 %7.0fus  p99 %7.0fus\n",
			name, r.Workload, r.OpsPerSec, r.P50us, r.P99us)
	}

	// 1. One writer, every put durable on its own.
	{
		dir := filepath.Join(root, name+"-sync1")
		e, err := open(dir)
		if err != nil {
			return nil, err
		}
		lat := make([]time.Duration, 0, cfg.syncOps)
		start := time.Now()
		for i := 0; i < cfg.syncOps; i++ {
			t := time.Now()
			if err := e.put(key(rng.Intn(1<<30)), value(rng, cfg.valueSize)); err != nil {
				return nil, err
			}
			lat = append(lat, time.Since(t))
		}
		add(result{Workload: "durable put, 1 writer", Ops: cfg.syncOps, Seconds: time.Since(start).Seconds(),
			P50us: percentile(lat, .5), P99us: percentile(lat, .99)})
		e.close()
	}

	// 2. Many writers, every put durable. Group commit territory.
	{
		dir := filepath.Join(root, name+"-conc")
		e, err := open(dir)
		if err != nil {
			return nil, err
		}
		per := cfg.concOps / cfg.writers
		lats := make([][]time.Duration, cfg.writers)
		var wg sync.WaitGroup
		var failed atomic.Value
		start := time.Now()
		for w := 0; w < cfg.writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				r := rand.New(rand.NewSource(int64(w)))
				for i := 0; i < per; i++ {
					t := time.Now()
					if err := e.putConcurrent(key(r.Intn(1<<30)), value(r, cfg.valueSize)); err != nil {
						failed.Store(err)
						return
					}
					lats[w] = append(lats[w], time.Since(t))
				}
			}(w)
		}
		wg.Wait()
		if err, _ := failed.Load().(error); err != nil {
			return nil, err
		}
		var all []time.Duration
		for _, l := range lats {
			all = append(all, l...)
		}
		add(result{Workload: fmt.Sprintf("durable put, %d writers", cfg.writers), Ops: per * cfg.writers,
			Seconds: time.Since(start).Seconds(), P50us: percentile(all, .5), P99us: percentile(all, .99)})
		e.close()
	}

	// 3. Bulk load in random order, one durable batch per cfg.batch keys.
	dir := filepath.Join(root, name+"-load")
	e, err := open(dir)
	if err != nil {
		return nil, err
	}
	perm := rng.Perm(cfg.loadKeys)
	start := time.Now()
	for i := 0; i < len(perm); i += cfg.batch {
		var kvs [][2][]byte
		for _, k := range perm[i:min(i+cfg.batch, len(perm))] {
			kvs = append(kvs, [2][]byte{key(k), value(rng, cfg.valueSize)})
		}
		if err := e.putBatch(kvs); err != nil {
			return nil, err
		}
	}
	add(result{Workload: fmt.Sprintf("bulk load, batches of %d", cfg.batch), Ops: cfg.loadKeys,
		Seconds: time.Since(start).Seconds()})
	if be, ok := e.(*brownoutEngine); ok {
		st := be.db.Stats()
		out = append(out, result{Engine: name, Workload: "write amplification, bulk load", WriteAmp: st.WriteAmplification()})
		fmt.Fprintf(os.Stderr, "  %-9s write amplification %.2f (%d flushes, %d compactions)\n",
			name, st.WriteAmplification(), st.Flushes, st.Compactions)
	}
	e.close()
	// Reopen so reads come from the files, not a warm write path.
	if e, err = open(dir); err != nil {
		return nil, err
	}

	// 4. Random point reads, several readers.
	{
		var wg sync.WaitGroup
		per := cfg.readOps / cfg.readers
		var missing atomic.Int64
		var failed atomic.Value
		start := time.Now()
		for r := 0; r < cfg.readers; r++ {
			wg.Add(1)
			go func(r int) {
				defer wg.Done()
				rr := rand.New(rand.NewSource(int64(100 + r)))
				for i := 0; i < per; i++ {
					_, ok, err := e.get(key(rr.Intn(cfg.loadKeys)))
					if err != nil {
						failed.Store(err)
						return
					}
					if !ok {
						missing.Add(1)
					}
				}
			}(r)
		}
		wg.Wait()
		if err, _ := failed.Load().(error); err != nil {
			return nil, err
		}
		if missing.Load() > 0 {
			return nil, fmt.Errorf("%s: %d loaded keys missing", name, missing.Load())
		}
		add(result{Workload: fmt.Sprintf("random get, %d readers", cfg.readers), Ops: per * cfg.readers,
			Seconds: time.Since(start).Seconds()})
	}

	// 5. Full scan in key order.
	{
		n := 0
		var prev []byte
		start := time.Now()
		var order error
		err := e.scan(func(k, v []byte) {
			if prev != nil && bytes.Compare(prev, k) >= 0 && order == nil {
				order = fmt.Errorf("%s: scan out of order", name)
			}
			prev = append(prev[:0], k...)
			n++
		})
		if err == nil {
			err = order
		}
		if err != nil {
			return nil, err
		}
		if n != cfg.loadKeys {
			return nil, fmt.Errorf("%s: scan saw %d keys, want %d", name, n, cfg.loadKeys)
		}
		add(result{Workload: "full scan", Ops: n, Seconds: time.Since(start).Seconds()})
	}
	e.close()
	out = append(out, result{Engine: name, Workload: "disk after bulk load", DiskMB: dirSize(dir)})
	return out, nil
}

func main() {
	engines := flag.String("engines", "brownout,bbolt,sqlite,pebble", "comma-separated")
	dir := flag.String("dir", "", "scratch directory (default: a temp dir)")
	scale := flag.Float64("scale", 1, "multiply operation counts")
	jsonOut := flag.String("json", "", "write results here")
	mdOut := flag.String("md", "", "write a markdown table here")
	flag.Parse()
	root := *dir
	if root == "" {
		var err error
		if root, err = os.MkdirTemp("", "brownout-bench"); err != nil {
			panic(err)
		}
		defer os.RemoveAll(root)
	}
	s := func(n int) int { return max(1, int(float64(n)**scale)) }
	cfg := config{
		syncOps: s(2000), concOps: s(32000), writers: 32,
		loadKeys: s(500000), batch: 1000, readOps: s(400000), readers: 8, valueSize: 100,
	}
	var all []result
	for _, name := range strings.Split(*engines, ",") {
		if openers[name] == nil {
			fmt.Fprintln(os.Stderr, "unknown engine", name)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "%s\n", name)
		rs, err := run(name, root, cfg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bench:", err)
			os.Exit(1)
		}
		all = append(all, rs...)
	}

	host, _ := os.Hostname()
	meta := map[string]any{
		"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "cpus": runtime.NumCPU(),
		"host": host, "when": time.Now().UTC().Format(time.RFC3339), "value_bytes": cfg.valueSize,
		"key_bytes": len(key(0)),
	}
	md := markdown(all, meta)
	fmt.Print(md)
	if *mdOut != "" {
		os.WriteFile(*mdOut, []byte(md), 0o644)
	}
	if *jsonOut != "" {
		b, _ := json.MarshalIndent(map[string]any{"meta": meta, "results": all}, "", "  ")
		os.WriteFile(*jsonOut, b, 0o644)
	}
}

func markdown(all []result, meta map[string]any) string {
	var engines, workloads []string
	cell := map[[2]string]result{}
	for _, r := range all {
		if !contains(engines, r.Engine) {
			engines = append(engines, r.Engine)
		}
		if !contains(workloads, r.Workload) {
			workloads = append(workloads, r.Workload)
		}
		cell[[2]string{r.Workload, r.Engine}] = r
	}
	var b strings.Builder
	fmt.Fprintf(&b, "| workload | %s |\n|---|%s\n", strings.Join(engines, " | "), strings.Repeat("---:|", len(engines)))
	for _, w := range workloads {
		fmt.Fprintf(&b, "| %s |", w)
		for _, e := range engines {
			r := cell[[2]string{w, e}]
			switch {
			case r.WriteAmp > 0:
				fmt.Fprintf(&b, " %.1fx |", r.WriteAmp)
			case r.Workload == "write amplification, bulk load":
				b.WriteString(" not measured |")
			case r.DiskMB > 0:
				fmt.Fprintf(&b, " %.1f MB |", r.DiskMB)
			case r.P99us > 0:
				fmt.Fprintf(&b, " %s ops/s (p99 %s) |", human(r.OpsPerSec), dur(r.P99us))
			default:
				fmt.Fprintf(&b, " %s ops/s |", human(r.OpsPerSec))
			}
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "\n%v cpus, %s/%s, %s, %d-byte keys, %d-byte values, measured %s\n",
		meta["cpus"], meta["os"], meta["arch"], meta["go"], meta["key_bytes"], meta["value_bytes"], meta["when"])
	return b.String()
}

func human(x float64) string {
	switch {
	case x >= 1e6:
		return fmt.Sprintf("%.2fM", x/1e6)
	case x >= 1e3:
		return fmt.Sprintf("%.1fk", x/1e3)
	}
	return fmt.Sprintf("%.0f", x)
}

func dur(us float64) string {
	if us >= 1000 {
		return fmt.Sprintf("%.1fms", us/1000)
	}
	return fmt.Sprintf("%.0fus", us)
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}
