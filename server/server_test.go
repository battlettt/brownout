package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/battlettt/brownout"
	"github.com/battlettt/brownout/internal/resp"
)

func start(t *testing.T) (string, func()) {
	t.Helper()
	db, err := brownout.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{DB: db}
	go s.Serve(ln)
	return ln.Addr().String(), func() { s.Close(); db.Close() }
}

func dial(t *testing.T, addr string) (*resp.Client, net.Conn) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return resp.NewClient(c), c
}

func TestCommands(t *testing.T) {
	addr, stop := start(t)
	defer stop()
	c, nc := dial(t, addr)
	defer nc.Close()
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "PONG"},
		{[]string{"PING", "hi"}, "[104 105]"},
		{[]string{"SET", "a", "1"}, "OK"},
		{[]string{"GET", "a"}, "[49]"},
		{[]string{"GET", "missing"}, "[]"},
		{[]string{"MSET", "b", "2", "c", "3"}, "OK"},
		{[]string{"MGET", "a", "b", "zz"}, "[[49] [50] []]"},
		{[]string{"EXISTS", "a", "b", "zz"}, "2"},
		{[]string{"DEL", "a", "zz"}, "1"},
		{[]string{"EXISTS", "a"}, "0"},
		{[]string{"DBSIZE"}, "2"},
		{[]string{"KEYS", "*"}, "[[98] [99]]"},
		{[]string{"SET", "a", "1", "EX", "10"}, "ERR syntax error (SET options are not supported)"},
		{[]string{"GET"}, "ERR wrong number of arguments for 'get' command"},
		{[]string{"FLUSHALL"}, "ERR unknown command 'flushall'"},
		{[]string{"CONFIG", "GET", "appendfsync"}, "[[97 112 112 101 110 100 102 115 121 110 99] [97 108 119 97 121 115]]"},
		{[]string{"CONFIG", "GET", "maxmemory"}, "[]"},
	}
	for _, tc := range cases {
		got, err := c.Do(tc.args...)
		if err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if s := fmt.Sprint(got); s != tc.want {
			t.Errorf("%v: got %s, want %s", tc.args, s, tc.want)
		}
	}
}

func TestScanCursor(t *testing.T) {
	addr, stop := start(t)
	defer stop()
	c, nc := dial(t, addr)
	defer nc.Close()
	for i := 0; i < 95; i++ {
		c.Do("SET", fmt.Sprintf("user:%03d", i), "x")
	}
	c.Do("SET", "other", "y")
	seen := map[string]bool{}
	cursor := "0"
	for rounds := 0; ; rounds++ {
		r, _ := c.Do("SCAN", cursor, "MATCH", "user:*", "COUNT", "7")
		arr := r.([]any)
		for _, k := range arr[1].([]any) {
			if seen[string(k.([]byte))] {
				t.Fatalf("key %s returned twice", k)
			}
			seen[string(k.([]byte))] = true
		}
		cursor = string(arr[0].([]byte))
		if cursor == "0" {
			break
		}
		if rounds > 100 {
			t.Fatal("scan never finished")
		}
	}
	if len(seen) != 95 {
		t.Fatalf("scan saw %d keys, want 95", len(seen))
	}
}

// TestPipelinedSetsShareFsyncs sends 500 SETs in one write and checks that
// every reply is +OK, in order, with far fewer fsyncs than SETs.
func TestPipelinedSetsShareFsyncs(t *testing.T) {
	db, err := brownout.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	s := &Server{DB: db}
	go s.Serve(ln)
	defer s.Close()
	nc, _ := net.Dial("tcp", ln.Addr().String())
	defer nc.Close()
	var b strings.Builder
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k%d", i)
		fmt.Fprintf(&b, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$1\r\nv\r\n", len(k), k)
	}
	b.WriteString("*2\r\n$3\r\nGET\r\n$4\r\nk499\r\n")
	nc.Write([]byte(b.String()))
	r := bufio.NewReader(nc)
	for i := 0; i < 500; i++ {
		line, err := r.ReadString('\n')
		if err != nil || line != "+OK\r\n" {
			t.Fatalf("reply %d: %q %v", i, line, err)
		}
	}
	if line, _ := r.ReadString('\n'); line != "$1\r\n" {
		t.Fatalf("GET after pipelined SET: %q", line)
	}
	st := db.Stats()
	t.Logf("500 pipelined SETs took %d fsyncs", st.Commits)
	if st.Commits > 250 {
		t.Fatalf("pipelining did not batch: %d fsyncs", st.Commits)
	}
}

func TestInlineAndProtocolErrors(t *testing.T) {
	addr, stop := start(t)
	defer stop()
	nc, _ := net.Dial("tcp", addr)
	defer nc.Close()
	r := bufio.NewReader(nc)
	nc.Write([]byte("PING\r\n"))
	if l, _ := r.ReadString('\n'); l != "+PONG\r\n" {
		t.Fatalf("inline ping: %q", l)
	}
	nc.Write([]byte("*1\r\n$x\r\n"))
	if l, _ := r.ReadString('\n'); !strings.HasPrefix(l, "-ERR protocol error") {
		t.Fatalf("bad length: %q", l)
	}
}

func TestMatch(t *testing.T) {
	cases := []struct {
		p, s string
		want bool
	}{
		{"*", "anything", true}, {"user:*", "user:1", true}, {"user:*", "usr:1", false},
		{"h?llo", "hello", true}, {"h?llo", "hllo", false}, {"h[ae]llo", "hallo", true},
		{"h[^e]llo", "hello", false}, {"h[a-c]llo", "hbllo", true}, {`h\*llo`, "h*llo", true},
		{"a/b*", "a/bc", true}, {"*x", "", false}, {"", "", true},
	}
	for _, c := range cases {
		if got := Match([]byte(c.p), []byte(c.s)); got != c.want {
			t.Errorf("Match(%q, %q) = %v", c.p, c.s, got)
		}
	}
}
