package brownout

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"

	"github.com/battlettt/brownout/internal/workload"
	"github.com/battlettt/brownout/vfs"
)

// PowerLossConfig controls RunPowerLoss.
type PowerLossConfig struct {
	Seed       int64
	Iterations int
	Workers    int
	Keys       int // per worker
	// MaxOps is the upper bound on filesystem operations before the power
	// is cut in each round.
	MaxOps int64
	// RecoveryCrashPercent is how often the power is also cut during the
	// recovery that follows a crash.
	RecoveryCrashPercent int
}

// PowerLossReport sums up a run.
type PowerLossReport struct {
	Seed               int64 `json:"seed"`
	Iterations         int   `json:"iterations"`
	AckedWrites        int64 `json:"acked_writes"`
	KeysChecked        int64 `json:"keys_checked"`
	InDoubtLanded      int64 `json:"in_doubt_writes_that_landed"`
	CrashesInRecovery  int   `json:"crashes_during_recovery"`
	TornTails          int   `json:"torn_tails"`
	PartialTails       int   `json:"partial_tails"`
	DroppedTails       int   `json:"dropped_tails"`
	LostDirEntries     int   `json:"lost_directory_entries"`
	RecoveriesWithTorn int   `json:"recoveries_that_skipped_a_torn_log_tail"`
	Flushes            int64 `json:"flushes"`
	Compactions        int64 `json:"compactions"`
	TableEntriesVerify int64 `json:"table_entries_checksummed"`
}

// RunPowerLoss runs the database on a simulated disk, cuts the power at a
// random filesystem operation, rebuilds the disk the way a rebooted machine
// would see it (unsynced data dropped, kept, or torn), reopens, and checks
// every acknowledged write. It repeats on the same disk, so damage
// accumulates across rounds. Small memtables make flushes, compactions and
// manifest rewrites frequent, so cuts land inside them too.
func RunPowerLoss(cfg PowerLossConfig) (PowerLossReport, error) {
	rep := PowerLossReport{Seed: cfg.Seed}
	rng := rand.New(rand.NewSource(cfg.Seed))
	fs := vfs.NewCrashFS()
	model := workload.NewModel(cfg.Workers, cfg.Keys)
	opts := func() *Options {
		return &Options{FS: fs, MemtableSize: 24 << 10, TableSize: 16 << 10, L0CompactionTrigger: 3}
	}
	const dir = "/data"
	image := func() {
		fs.Crash()
		var st vfs.TornStats
		fs, st = fs.Image(rng)
		rep.TornTails += st.TornTails
		rep.PartialTails += st.PartialTails
		rep.DroppedTails += st.DroppedTails
		rep.LostDirEntries += st.LostEntries
	}

	for i := 0; i < cfg.Iterations; i++ {
		// Sometimes the power fails again while recovering.
		if rng.Intn(100) < cfg.RecoveryCrashPercent {
			fs.CrashAfter(1 + rng.Int63n(40))
			db, err := Open(dir, opts())
			if err == nil {
				db.Close()
			}
			if fs.Dead() {
				rep.CrashesInRecovery++
				image()
			} else {
				fs.CrashAfter(1 << 62)
			}
		}
		db, err := Open(dir, opts())
		if err != nil {
			return rep, fmt.Errorf("round %d: recovery failed: %w", i, err)
		}
		if db.Stats().Recovery.TornBytes > 0 {
			rep.RecoveriesWithTorn++
		}
		if err := model.Check(func(fn func(k, v []byte) bool) error { return db.Scan(nil, nil, fn) }); err != nil {
			db.Close()
			return rep, fmt.Errorf("round %d (seed %d): %w", i, cfg.Seed, err)
		}
		n, err := db.Verify()
		rep.TableEntriesVerify += int64(n)
		if err != nil {
			db.Close()
			return rep, fmt.Errorf("round %d: %w", i, err)
		}

		model.StartEpoch(uint64(i + 1))
		fs.CrashAfter(1 + rng.Int63n(cfg.MaxOps))
		var wg sync.WaitGroup
		var ackErr error
		var ackMu sync.Mutex
		for w := 0; w < cfg.Workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for n := uint64(0); ; n++ {
					op := workload.Gen(uint64(i+1), w, n, cfg.Keys)
					var err error
					if op.Value == nil {
						err = db.Delete(op.Key)
					} else {
						err = db.Put(op.Key, op.Value)
					}
					if err != nil {
						if !errors.Is(err, vfs.ErrCrashed) && !errors.Is(err, ErrClosed) {
							ackMu.Lock()
							ackErr = fmt.Errorf("worker %d: unexpected error: %w", w, err)
							ackMu.Unlock()
						}
						return
					}
					if err := model.Ack(w, n); err != nil {
						ackMu.Lock()
						ackErr = err
						ackMu.Unlock()
						return
					}
				}
			}(w)
		}
		wg.Wait()
		st := db.Stats()
		rep.Flushes += st.Flushes
		rep.Compactions += st.Compactions
		db.Close()
		if ackErr != nil {
			return rep, ackErr
		}
		image()
		rep.Iterations++
	}
	// One last recovery for the final crash.
	db, err := Open(dir, opts())
	if err != nil {
		return rep, fmt.Errorf("final recovery failed: %w", err)
	}
	defer db.Close()
	if err := model.Check(func(fn func(k, v []byte) bool) error { return db.Scan(nil, nil, fn) }); err != nil {
		return rep, fmt.Errorf("final check: %w", err)
	}
	rep.AckedWrites = model.TotalAcked
	rep.KeysChecked = model.KeysChecked
	rep.InDoubtLanded = model.InDoubtLanded
	return rep, nil
}
