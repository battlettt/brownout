// Package server exposes a brownout database over a subset of the Redis
// protocol (RESP2). Supported: PING ECHO GET SET MGET MSET DEL EXISTS SCAN
// KEYS DBSIZE INFO QUIT, plus the handshake commands redis-cli and
// redis-benchmark send (COMMAND, CONFIG GET, CLIENT, SELECT 0).
//
// A SET is acknowledged with +OK only after it is fsynced. When a client
// pipelines several SETs, the ones already sitting in the connection's
// read buffer are committed as one batch with one fsync, and each still gets
// its own +OK in order. Any other command first commits what is pending, so
// a GET after a SET in the same pipeline always sees it.
package server

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/battlettt/brownout"
	"github.com/battlettt/brownout/internal/resp"
)

// Server serves one database.
type Server struct {
	DB     *brownout.DB
	Logger *log.Logger

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
	done  bool
}

// Serve accepts connections until Close.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.conns = map[net.Conn]struct{}{}
	s.mu.Unlock()
	for {
		c, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			done := s.done
			s.mu.Unlock()
			if done {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.done {
			s.mu.Unlock()
			c.Close()
			return nil
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			s.handle(c)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// Close stops accepting, closes every connection and waits for handlers.
func (s *Server) Close() error {
	s.mu.Lock()
	s.done = true
	if s.ln != nil {
		s.ln.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

type conn struct {
	s       *Server
	r       *bufio.Reader
	w       resp.Writer
	pending *brownout.Batch
	nOK     int // replies owed for the pending batch
}

func (s *Server) handle(nc net.Conn) {
	defer nc.Close()
	c := &conn{
		s:       s,
		r:       bufio.NewReaderSize(nc, 64<<10),
		w:       resp.Writer{Writer: bufio.NewWriterSize(nc, 64<<10)},
		pending: brownout.NewBatch(),
	}
	for {
		args, err := resp.ReadCommand(c.r)
		if err != nil {
			c.commit()
			if errors.Is(err, resp.ErrProtocol) {
				c.w.Error("ERR " + err.Error())
			}
			c.w.Flush()
			if err != io.EOF && !errors.Is(err, net.ErrClosed) && !errors.Is(err, resp.ErrProtocol) && s.Logger != nil {
				s.Logger.Printf("connection %s: %v", nc.RemoteAddr(), err)
			}
			return
		}
		quit := c.dispatch(args)
		// Only answer once the client has nothing more queued: that is
		// what makes pipelined SETs share an fsync.
		if c.r.Buffered() == 0 || quit {
			c.commit()
			if err := c.w.Flush(); err != nil || quit {
				return
			}
		}
	}
}

// commit writes the pending batch and owes one reply per SET in it.
func (c *conn) commit() {
	if c.nOK == 0 {
		return
	}
	err := c.s.DB.Write(c.pending)
	for i := 0; i < c.nOK; i++ {
		if err != nil {
			c.w.Error("ERR " + err.Error())
		} else {
			c.w.Simple("OK")
		}
	}
	c.pending.Reset()
	c.nOK = 0
}

func wrongArgs(cmd string) string {
	return fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd))
}

func (c *conn) dispatch(args [][]byte) (quit bool) {
	cmd := strings.ToUpper(string(args[0]))
	w := c.w
	db := c.s.DB

	// SET and MSET join the pending batch; everything else sees a fully
	// committed database.
	switch cmd {
	case "SET":
		if len(args) != 3 {
			c.commit()
			if len(args) < 3 {
				w.Error(wrongArgs(cmd))
			} else {
				w.Error("ERR syntax error (SET options are not supported)")
			}
			return
		}
		c.pending.Put(args[1], args[2])
		c.nOK++
		return
	case "MSET":
		if len(args) < 3 || len(args)%2 != 1 {
			c.commit()
			w.Error(wrongArgs(cmd))
			return
		}
		for i := 1; i < len(args); i += 2 {
			c.pending.Put(args[i], args[i+1])
		}
		c.nOK++
		return
	}
	c.commit()

	switch cmd {
	case "PING":
		switch len(args) {
		case 1:
			w.Simple("PONG")
		case 2:
			w.Bulk(args[1])
		default:
			w.Error(wrongArgs(cmd))
		}
	case "ECHO":
		if len(args) != 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		w.Bulk(args[1])
	case "QUIT":
		w.Simple("OK")
		return true
	case "GET":
		if len(args) != 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		v, err := db.Get(args[1])
		switch {
		case errors.Is(err, brownout.ErrNotFound):
			w.Null()
		case err != nil:
			w.Error("ERR " + err.Error())
		default:
			w.Bulk(v)
		}
	case "MGET":
		if len(args) < 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		w.Array(len(args) - 1)
		for _, k := range args[1:] {
			if v, err := db.Get(k); err == nil {
				w.Bulk(v)
			} else {
				w.Null()
			}
		}
	case "DEL":
		if len(args) < 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		b := brownout.NewBatch()
		n := 0
		for _, k := range args[1:] {
			if _, err := db.Get(k); err == nil {
				n++
			}
			b.Delete(k)
		}
		if err := db.Write(b); err != nil {
			w.Error("ERR " + err.Error())
			return
		}
		w.Int(int64(n))
	case "EXISTS":
		if len(args) < 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		n := 0
		for _, k := range args[1:] {
			if _, err := db.Get(k); err == nil {
				n++
			}
		}
		w.Int(int64(n))
	case "SCAN":
		c.scan(args)
	case "KEYS":
		if len(args) != 2 {
			w.Error(wrongArgs(cmd))
			return
		}
		var keys [][]byte
		err := db.Scan(nil, nil, func(k, _ []byte) bool {
			if Match(args[1], k) {
				keys = append(keys, append([]byte(nil), k...))
			}
			return true
		})
		if err != nil {
			w.Error("ERR " + err.Error())
			return
		}
		w.Array(len(keys))
		for _, k := range keys {
			w.Bulk(k)
		}
	case "DBSIZE":
		n := 0
		if err := db.Scan(nil, nil, func(_, _ []byte) bool { n++; return true }); err != nil {
			w.Error("ERR " + err.Error())
			return
		}
		w.Int(int64(n))
	case "INFO":
		w.Bulk([]byte(info(db.Stats())))
	case "SELECT":
		if len(args) == 2 && string(args[1]) == "0" {
			w.Simple("OK")
		} else {
			w.Error("ERR brownout has a single database (0)")
		}
	case "COMMAND":
		// redis-cli asks for command docs on startup; an empty answer is
		// fine and it falls back to plain completion.
		w.Array(0)
	case "CONFIG":
		// redis-benchmark asks for "save" and "appendonly" on startup.
		// Answer in Redis terms: no snapshots, every write fsynced.
		if len(args) != 3 || !strings.EqualFold(string(args[1]), "GET") {
			w.Error("ERR only CONFIG GET is supported")
			return
		}
		vals := map[string]string{"save": "", "appendonly": "yes", "appendfsync": "always"}
		p := strings.ToLower(string(args[2]))
		if v, ok := vals[p]; ok {
			w.Array(2)
			w.Bulk([]byte(p))
			w.Bulk([]byte(v))
		} else {
			w.Array(0)
		}
	case "CLIENT":
		w.Simple("OK")
	default:
		w.Error(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(string(args[0]))))
	}
	return false
}

// scan implements SCAN cursor [MATCH pattern] [COUNT n]. The cursor is the
// hex encoding of the next key to visit; "0" starts and ends a scan. Unlike
// Redis, the cursor is a position in key order, so a full scan returns each
// key that exists for the whole scan exactly once.
func (c *conn) scan(args [][]byte) {
	w := c.w
	if len(args) < 2 {
		w.Error(wrongArgs("SCAN"))
		return
	}
	var start []byte
	if cur := string(args[1]); cur != "0" {
		var err error
		if start, err = hex.DecodeString(cur); err != nil || len(start) == 0 {
			w.Error("ERR invalid cursor")
			return
		}
	}
	count := 10
	var pattern []byte
	for i := 2; i < len(args); i += 2 {
		if i+1 >= len(args) {
			w.Error("ERR syntax error")
			return
		}
		switch strings.ToUpper(string(args[i])) {
		case "MATCH":
			pattern = args[i+1]
		case "COUNT":
			n, err := strconv.Atoi(string(args[i+1]))
			if err != nil || n < 1 {
				w.Error("ERR value is not an integer or out of range")
				return
			}
			count = n
		default:
			w.Error("ERR syntax error")
			return
		}
	}
	var keys [][]byte
	var next []byte
	seen := 0
	err := c.s.DB.Scan(start, nil, func(k, _ []byte) bool {
		if seen == count {
			next = append([]byte(nil), k...)
			return false
		}
		seen++
		if pattern == nil || Match(pattern, k) {
			keys = append(keys, append([]byte(nil), k...))
		}
		return true
	})
	if err != nil {
		w.Error("ERR " + err.Error())
		return
	}
	cursor := "0"
	if next != nil {
		cursor = hex.EncodeToString(next)
		if len(next) == 0 {
			// The empty key cannot be a cursor; it sorts first, so it was
			// already returned.
			cursor = "0"
		}
	}
	w.Array(2)
	w.Bulk([]byte(cursor))
	w.Array(len(keys))
	for _, k := range keys {
		w.Bulk(k)
	}
}

func info(st brownout.Stats) string {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# Server\r\nredis_version:7.0.0-brownout\r\nbrownout:1\r\n")
	fmt.Fprintf(&b, "# Persistence\r\n")
	fmt.Fprintf(&b, "ops:%d\r\nbatches:%d\r\nfsyncs:%d\r\nbatches_per_fsync:%.2f\r\n",
		st.Ops, st.Batches, st.Commits, ratio(st.Batches, st.Commits))
	fmt.Fprintf(&b, "flushes:%d\r\ncompactions:%d\r\nwrite_stalls:%d\r\n", st.Flushes, st.Compactions, st.Stalls)
	fmt.Fprintf(&b, "l0_tables:%d\r\nl1_tables:%d\r\nlive_table_bytes:%d\r\nmemtable_bytes:%d\r\n",
		st.L0Tables, st.L1Tables, st.LiveTableBytes, st.MemtableBytes)
	fmt.Fprintf(&b, "write_amplification:%.2f\r\n", st.WriteAmplification())
	fmt.Fprintf(&b, "recovery_ops_replayed:%d\r\nrecovery_torn_bytes:%d\r\nrecovery_ms:%.1f\r\n",
		st.Recovery.Ops, st.Recovery.TornBytes, float64(st.Recovery.Duration.Microseconds())/1000)
	return b.String()
}

func ratio(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

// Match is Redis glob matching: * ? [abc] [^a] [a-z] and \ escapes.
func Match(pattern, s []byte) bool {
	for len(pattern) > 0 {
		switch pattern[0] {
		case '*':
			for len(pattern) > 1 && pattern[1] == '*' {
				pattern = pattern[1:]
			}
			if len(pattern) == 1 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if Match(pattern[1:], s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
			s = s[1:]
			pattern = pattern[1:]
		case '[':
			if len(s) == 0 {
				return false
			}
			end := bytes.IndexByte(pattern[1:], ']')
			if end < 0 {
				// Unclosed bracket: match it literally.
				if s[0] != '[' {
					return false
				}
				s, pattern = s[1:], pattern[1:]
				continue
			}
			class := pattern[1 : end+1]
			neg := len(class) > 0 && class[0] == '^'
			if neg {
				class = class[1:]
			}
			hit := false
			for i := 0; i < len(class); i++ {
				if i+2 < len(class) && class[i+1] == '-' {
					lo, hi := class[i], class[i+2]
					if lo > hi {
						lo, hi = hi, lo
					}
					if s[0] >= lo && s[0] <= hi {
						hit = true
					}
					i += 2
				} else if class[i] == s[0] {
					hit = true
				}
			}
			if hit == neg {
				return false
			}
			s = s[1:]
			pattern = pattern[end+2:]
		case '\\':
			if len(pattern) >= 2 {
				pattern = pattern[1:]
			}
			fallthrough
		default:
			if len(s) == 0 || s[0] != pattern[0] {
				return false
			}
			s = s[1:]
			pattern = pattern[1:]
		}
	}
	return len(s) == 0
}
