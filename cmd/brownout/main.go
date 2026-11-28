// Command brownout runs and talks to a brownout database.
//
//	brownout serve   -dir ./data -addr 127.0.0.1:6380   serve the Redis protocol
//	brownout set k v | get k | del k | scan [prefix] | info | ping
//	brownout check   -dir ./data   open (recovering if needed) and verify every checksum
//	brownout inspect -dir ./data   show the manifest and logs without changing anything
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/battlettt/brownout"
	"github.com/battlettt/brownout/internal/resp"
	"github.com/battlettt/brownout/internal/wal"
	"github.com/battlettt/brownout/server"
	"github.com/battlettt/brownout/vfs"
)

const usage = `brownout: a key-value database that survives power loss

usage:
  brownout serve   [-dir DIR] [-addr ADDR] [-nosync]
  brownout set KEY VALUE        [-addr ADDR]
  brownout get KEY              [-addr ADDR]
  brownout del KEY...           [-addr ADDR]
  brownout scan [PATTERN]       [-addr ADDR]
  brownout info | ping          [-addr ADDR]
  brownout check   [-dir DIR]
  brownout inspect [-dir DIR]
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "serve":
		err = serve(args)
	case "check":
		err = check(args)
	case "inspect":
		err = inspect(args)
	case "set", "get", "del", "scan", "info", "ping":
		err = client(cmd, args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "brownout:", err)
		os.Exit(1)
	}
}

func serve(args []string) error {
	fl := flag.NewFlagSet("serve", flag.ExitOnError)
	dir := fl.String("dir", "./brownout-data", "database directory")
	addr := fl.String("addr", "127.0.0.1:6380", "listen address")
	nosync := fl.Bool("nosync", false, "skip fsync on commit (unsafe: acknowledged writes can be lost on power loss)")
	fl.Parse(args)
	logger := log.New(os.Stderr, "brownout ", log.LstdFlags)
	db, err := brownout.Open(*dir, &brownout.Options{NoSync: *nosync})
	if err != nil {
		return err
	}
	rec := db.Stats().Recovery
	logger.Printf("opened %s in %s: replayed %d ops from %d logs, skipped %d torn bytes",
		*dir, rec.Duration.Round(time.Microsecond), rec.Ops, rec.LogsReplayed, rec.TornBytes)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		db.Close()
		return err
	}
	logger.Printf("listening on %s (redis protocol)", ln.Addr())
	s := &server.Server{DB: db, Logger: logger}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	errc := make(chan error, 1)
	go func() { errc <- s.Serve(ln) }()
	select {
	case <-sig:
		logger.Printf("shutting down")
	case err = <-errc:
	}
	s.Close()
	st := db.Stats()
	logger.Printf("%d ops in %d fsyncs, write amplification %.2f", st.Ops, st.Commits, st.WriteAmplification())
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	return err
}

func check(args []string) error {
	fl := flag.NewFlagSet("check", flag.ExitOnError)
	dir := fl.String("dir", "./brownout-data", "database directory")
	fl.Parse(args)
	db, err := brownout.Open(*dir, nil)
	if err != nil {
		return err
	}
	defer db.Close()
	rec := db.Stats().Recovery
	fmt.Printf("recovery: %d ops from %d log records in %d logs, %d torn bytes skipped",
		rec.Ops, rec.Records, rec.LogsReplayed, rec.TornBytes)
	if rec.TornReason != "" {
		fmt.Printf(" (%s)", rec.TornReason)
	}
	fmt.Println()
	n, err := db.Verify()
	if err != nil {
		return fmt.Errorf("verify failed after %d entries: %w", n, err)
	}
	st := db.Stats()
	keys := 0
	db.Scan(nil, nil, func(_, _ []byte) bool { keys++; return true })
	fmt.Printf("ok: %d table entries checksummed, %d live keys, %d level-0 and %d level-1 tables, %d bytes\n",
		n, keys, st.L0Tables, st.L1Tables, st.LiveTableBytes)
	return nil
}

// inspect is read-only: it never runs recovery, so it shows a crashed
// directory exactly as it was left.
func inspect(args []string) error {
	fl := flag.NewFlagSet("inspect", flag.ExitOnError)
	dir := fl.String("dir", "./brownout-data", "database directory")
	fl.Parse(args)
	data, err := os.ReadFile(filepath.Join(*dir, "MANIFEST"))
	if err != nil {
		return err
	}
	nl := bytes.IndexByte(data, '\n')
	fmt.Printf("%s\n", data[:nl])
	var m struct {
		NextFile  uint64 `json:"next_file"`
		LogNumber uint64 `json:"log_number"`
		L0, L1    []brownout.TableMeta
	}
	if err := json.Unmarshal(data[nl+1:], &m); err != nil {
		return err
	}
	fmt.Printf("next file %d, replay logs from %06d.log\n", m.NextFile, m.LogNumber)
	for lvl, ts := range [][]brownout.TableMeta{m.L0, m.L1} {
		for _, t := range ts {
			fmt.Printf("  L%d %06d.sst %8d bytes %7d entries  [%q .. %q]\n",
				lvl, t.Num, t.Size, t.Entries, trunc(t.Smallest), trunc(t.Largest))
		}
	}
	ents, err := os.ReadDir(*dir)
	if err != nil {
		return err
	}
	var logs []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".log") {
			logs = append(logs, e.Name())
		}
	}
	sort.Strings(logs)
	for _, name := range logs {
		f, err := vfs.Default.Open(filepath.Join(*dir, name))
		if err != nil {
			return err
		}
		_, res, err := wal.Read(f)
		f.Close()
		if err != nil {
			return err
		}
		fmt.Printf("  %s %8d bytes %6d records", name, res.Size, res.Records)
		if res.TornBytes > 0 {
			fmt.Printf("  torn tail: %d bytes (%s)", res.TornBytes, res.Reason)
		}
		fmt.Println()
	}
	return nil
}

func trunc(b []byte) string {
	if len(b) > 24 {
		return string(b[:24]) + "..."
	}
	return string(b)
}

func client(cmd string, args []string) error {
	fl := flag.NewFlagSet(cmd, flag.ExitOnError)
	addr := fl.String("addr", "127.0.0.1:6380", "server address")
	// Allow flags after positional arguments.
	var pos []string
	for len(args) > 0 {
		fl.Parse(args)
		args = fl.Args()
		if len(args) > 0 {
			pos = append(pos, args[0])
			args = args[1:]
		}
	}
	nc, err := net.DialTimeout("tcp", *addr, 3*time.Second)
	if err != nil {
		return err
	}
	defer nc.Close()
	c := resp.NewClient(nc)
	var reply any
	switch cmd {
	case "set":
		if len(pos) != 2 {
			return errors.New("usage: brownout set KEY VALUE")
		}
		reply, err = c.Do("SET", pos[0], pos[1])
	case "get":
		if len(pos) != 1 {
			return errors.New("usage: brownout get KEY")
		}
		reply, err = c.Do("GET", pos[0])
	case "del":
		if len(pos) == 0 {
			return errors.New("usage: brownout del KEY...")
		}
		reply, err = c.Do(append([]string{"DEL"}, pos...)...)
	case "info":
		reply, err = c.Do("INFO")
	case "ping":
		reply, err = c.Do("PING")
	case "scan":
		pattern := "*"
		if len(pos) > 0 {
			pattern = pos[0]
		}
		cursor := "0"
		for {
			r, err := c.Do("SCAN", cursor, "MATCH", pattern, "COUNT", "500")
			if err != nil {
				return err
			}
			if e, ok := r.(resp.ReplyError); ok {
				return e
			}
			arr := r.([]any)
			for _, k := range arr[1].([]any) {
				fmt.Printf("%s\n", k)
			}
			if cursor = string(arr[0].([]byte)); cursor == "0" {
				return nil
			}
		}
	}
	if err != nil {
		return err
	}
	switch r := reply.(type) {
	case resp.ReplyError:
		return r
	case []byte:
		if r == nil {
			fmt.Println("(nil)")
		} else {
			fmt.Println(strings.TrimRight(string(r), "\r\n"))
		}
	default:
		fmt.Println(r)
	}
	return nil
}
