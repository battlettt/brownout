// Command crashtest tries to lose acknowledged writes.
//
//	crashtest sigkill   -dir D -rounds N   real process, real disk, SIGKILL at a random moment
//	crashtest powerloss -rounds N          simulated disk, power cut at a random filesystem call
//
// sigkill starts a child process that writes as fast as it can and prints a
// line for every write the database acknowledged. The parent kills it with
// SIGKILL at a random moment, optionally appends a torn record to the newest
// log (the way a half-finished write would look), reopens the database and
// checks that every acknowledged write is there, byte for byte, and that
// every table checksum is good. Then it does it again on the same directory.
//
// SIGKILL alone cannot lose data the kernel already has, so it tests process
// crashes. The powerloss mode covers the machine losing power: it drops,
// keeps or tears everything that was not fsynced.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/battlettt/brownout"
	"github.com/battlettt/brownout/internal/workload"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: crashtest sigkill|powerloss [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "sigkill":
		err = runSigkill(os.Args[2:])
	case "powerloss":
		err = runPowerLoss(os.Args[2:])
	case "child":
		err = runChild(os.Args[2:])
	default:
		err = fmt.Errorf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "crashtest:", err)
		os.Exit(1)
	}
}

func childOptions() *brownout.Options {
	// A small memtable so kills land during flushes and compactions too.
	return &brownout.Options{MemtableSize: 512 << 10, TableSize: 512 << 10}
}

func runChild(args []string) error {
	fl := flag.NewFlagSet("child", flag.ExitOnError)
	dir := fl.String("dir", "", "database directory")
	epoch := fl.Uint64("epoch", 1, "epoch")
	workers := fl.Int("workers", 8, "writers")
	keys := fl.Int("keys", 2000, "keys per writer")
	fl.Parse(args)

	db, err := brownout.Open(*dir, childOptions())
	if err != nil {
		return err
	}
	var outMu sync.Mutex
	say := func(s string) {
		outMu.Lock()
		os.Stdout.WriteString(s) // unbuffered: one write(2) per line
		outMu.Unlock()
	}
	say("READY\n")
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for n := uint64(0); ; n++ {
				op := workload.Gen(*epoch, w, n, *keys)
				var err error
				if op.Value == nil {
					err = db.Delete(op.Key)
				} else {
					err = db.Put(op.Key, op.Value)
				}
				if err != nil {
					say(fmt.Sprintf("ERR %d %v\n", w, err))
					return
				}
				say(fmt.Sprintf("A %d %d\n", w, n))
			}
		}(w)
	}
	wg.Wait()
	return nil
}

type sigkillReport struct {
	Mode            string         `json:"mode"`
	Seed            int64          `json:"seed"`
	Rounds          int            `json:"rounds"`
	Workers         int            `json:"workers"`
	AckedWrites     int64          `json:"acked_writes"`
	KeysChecked     int64          `json:"keys_checked"`
	InDoubtLanded   int64          `json:"in_doubt_writes_that_landed"`
	TornInjected    map[string]int `json:"torn_tails_injected"`
	TornBytesTotal  int64          `json:"torn_bytes_injected"`
	TableEntries    int64          `json:"table_entries_checksummed"`
	RecoveryMsP50   float64        `json:"recovery_ms_p50"`
	RecoveryMsP99   float64        `json:"recovery_ms_p99"`
	RecoveryMsMax   float64        `json:"recovery_ms_max"`
	LogOpsReplayed  int64          `json:"log_ops_replayed"`
	KillAfterMsMin  int            `json:"kill_after_ms_min"`
	KillAfterMsMax  int            `json:"kill_after_ms_max"`
	ElapsedSeconds  float64        `json:"elapsed_seconds"`
	Failures        int            `json:"failures"`
	FailureMessages []string       `json:"failure_messages,omitempty"`
}

func runSigkill(args []string) error {
	fl := flag.NewFlagSet("sigkill", flag.ExitOnError)
	dir := fl.String("dir", "", "database directory (wiped first)")
	rounds := fl.Int("rounds", 50, "kill/recover rounds")
	workers := fl.Int("workers", 8, "concurrent writers in the child")
	keys := fl.Int("keys", 2000, "keys per writer")
	minMs := fl.Int("min", 20, "earliest kill, ms after the child is ready")
	maxMs := fl.Int("max", 800, "latest kill")
	torn := fl.Float64("torn", 0.4, "fraction of rounds that also get a torn log tail")
	seed := fl.Int64("seed", time.Now().UnixNano(), "random seed")
	out := fl.String("json", "", "write the report here")
	fl.Parse(args)
	if *dir == "" {
		return errors.New("-dir is required")
	}
	if err := os.RemoveAll(*dir); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	rng := rand.New(rand.NewSource(*seed))
	model := workload.NewModel(*workers, *keys)
	rep := sigkillReport{Mode: "sigkill", Seed: *seed, Workers: *workers, TornInjected: map[string]int{},
		KillAfterMsMin: *minMs, KillAfterMsMax: *maxMs}
	var recov []float64
	start := time.Now()

	for r := 0; r < *rounds; r++ {
		epoch := uint64(r + 1)
		model.StartEpoch(epoch)
		cmd := exec.Command(self, "child", "-dir", *dir, "-epoch", strconv.FormatUint(epoch, 10),
			"-workers", strconv.Itoa(*workers), "-keys", strconv.Itoa(*keys))
		cmd.Stderr = os.Stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		ready := make(chan struct{})
		readErr := make(chan error, 1)
		go func() {
			sc := bufio.NewScanner(stdout)
			gotReady := false
			var firstErr error
			for sc.Scan() {
				line := sc.Text()
				switch {
				case line == "READY":
					gotReady = true
					close(ready)
				case strings.HasPrefix(line, "A "):
					var w int
					var n uint64
					fmt.Sscanf(line, "A %d %d", &w, &n)
					if err := model.Ack(w, n); err != nil && firstErr == nil {
						firstErr = err
					}
				case strings.HasPrefix(line, "ERR "):
					if firstErr == nil {
						firstErr = fmt.Errorf("child write failed: %s", line)
					}
				}
			}
			if !gotReady {
				close(ready)
			}
			readErr <- firstErr
		}()
		<-ready
		delay := time.Duration(*minMs+rng.Intn(*maxMs-*minMs+1)) * time.Millisecond
		time.Sleep(delay)
		cmd.Process.Signal(syscall.SIGKILL)
		cmd.Wait()
		if err := <-readErr; err != nil {
			return fmt.Errorf("round %d: %w", r, err)
		}

		var injected int64
		if rng.Float64() < *torn {
			kind, n, err := injectTornTail(*dir, rng)
			if err != nil {
				return fmt.Errorf("round %d: inject: %w", r, err)
			}
			rep.TornInjected[kind]++
			injected = n
			rep.TornBytesTotal += n
		}

		t0 := time.Now()
		db, err := brownout.Open(*dir, childOptions())
		ms := float64(time.Since(t0).Microseconds()) / 1000
		if err != nil {
			return fmt.Errorf("round %d: recovery failed: %w", r, err)
		}
		recov = append(recov, ms)
		st := db.Stats().Recovery
		rep.LogOpsReplayed += int64(st.Ops)
		fail := func(msg string) {
			rep.Failures++
			rep.FailureMessages = append(rep.FailureMessages, fmt.Sprintf("round %d: %s", r, msg))
		}
		if st.TornBytes != injected {
			fail(fmt.Sprintf("injected %d torn bytes, recovery skipped %d (%s)", injected, st.TornBytes, st.TornReason))
		}
		if err := model.Check(func(fn func(k, v []byte) bool) error { return db.Scan(nil, nil, fn) }); err != nil {
			fail(err.Error())
		}
		n, err := db.Verify()
		rep.TableEntries += int64(n)
		if err != nil {
			fail(err.Error())
		}
		db.Close()
		acked := model.Acked()
		var sum int64
		for _, a := range acked {
			sum += a
		}
		fmt.Printf("round %3d: killed after %4dms, %6d acked, recovery %6.1fms replayed %6d ops, torn %4d bytes\n",
			r, delay.Milliseconds(), sum, ms, st.Ops, injected)
		if rep.Failures > 0 {
			break
		}
		rep.Rounds++
	}
	rep.AckedWrites = model.TotalAcked
	rep.KeysChecked = model.KeysChecked
	rep.InDoubtLanded = model.InDoubtLanded
	rep.ElapsedSeconds = time.Since(start).Seconds()
	sort.Float64s(recov)
	if len(recov) > 0 {
		rep.RecoveryMsP50 = recov[len(recov)/2]
		rep.RecoveryMsP99 = recov[(len(recov)*99)/100]
		rep.RecoveryMsMax = recov[len(recov)-1]
	}
	return finish(rep, rep.Failures, *out)
}

// injectTornTail appends what a half-written record looks like to the newest
// log. Recovery must skip exactly those bytes and keep everything before.
func injectTornTail(dir string, rng *rand.Rand) (string, int64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return "", 0, err
	}
	var newest string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".log") && e.Name() > newest {
			newest = e.Name()
		}
	}
	if newest == "" {
		return "", 0, errors.New("no log file")
	}
	var junk []byte
	var kind string
	switch rng.Intn(4) {
	case 0: // random bytes
		kind = "random_bytes"
		junk = make([]byte, 1+rng.Intn(4096))
		rng.Read(junk)
	case 1: // zeros, as when a file's size grew but its data never landed
		kind = "zero_fill"
		junk = make([]byte, 512*(1+rng.Intn(8)))
	case 2: // a header promising more bytes than follow
		kind = "short_record"
		junk = make([]byte, 8+rng.Intn(64))
		junk[4], junk[5] = 0x00, 0x10 // length 4096
		rng.Read(junk[8:])
	default: // a full-length record whose checksum does not match
		kind = "bad_checksum"
		body := make([]byte, 16+rng.Intn(300))
		rng.Read(body)
		junk = make([]byte, 8, 8+len(body))
		junk[4] = byte(len(body))
		junk[5] = byte(len(body) >> 8)
		junk = append(junk, body...)
	}
	f, err := os.OpenFile(filepath.Join(dir, newest), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	if _, err := f.Write(junk); err != nil {
		return "", 0, err
	}
	return kind, int64(len(junk)), f.Sync()
}

func runPowerLoss(args []string) error {
	fl := flag.NewFlagSet("powerloss", flag.ExitOnError)
	rounds := fl.Int("rounds", 1000, "power cuts")
	seed := fl.Int64("seed", time.Now().UnixNano(), "random seed")
	workers := fl.Int("workers", 4, "writers")
	keys := fl.Int("keys", 300, "keys per writer")
	out := fl.String("json", "", "write the report here")
	fl.Parse(args)
	start := time.Now()
	rep, err := brownout.RunPowerLoss(brownout.PowerLossConfig{
		Seed: *seed, Iterations: *rounds, Workers: *workers, Keys: *keys,
		MaxOps: 3000, RecoveryCrashPercent: 15,
	})
	type wrapped struct {
		Mode string `json:"mode"`
		brownout.PowerLossReport
		ElapsedSeconds float64 `json:"elapsed_seconds"`
		Failures       int     `json:"failures"`
		Failure        string  `json:"failure,omitempty"`
	}
	w := wrapped{Mode: "powerloss", PowerLossReport: rep, ElapsedSeconds: time.Since(start).Seconds()}
	if err != nil {
		w.Failures = 1
		w.Failure = err.Error()
	}
	return finish(w, w.Failures, *out)
}

func finish(rep any, failures int, out string) error {
	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
	if out != "" {
		if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	if failures > 0 {
		return fmt.Errorf("%d failures", failures)
	}
	return nil
}
