// Package resp reads and writes RESP2, the Redis wire protocol, so that
// redis-cli, redis-benchmark and any Redis client library can talk to
// brownout.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

const (
	maxArgs   = 1 << 20
	maxBulk   = 64 << 20
	maxInline = 64 << 10
)

// ErrProtocol is a malformed request. The server reports it and closes the
// connection, as Redis does.
var ErrProtocol = errors.New("protocol error")

// ReadCommand reads one request: either a RESP array of bulk strings, or an
// inline command (a plain line of space-separated words, which is what
// telnet users and redis-benchmark's ping_inline send).
func ReadCommand(r *bufio.Reader) ([][]byte, error) {
	for {
		b, err := r.Peek(1)
		if err != nil {
			return nil, err
		}
		if b[0] == '*' {
			return readArray(r)
		}
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		args := splitInline(line)
		if len(args) > 0 {
			return args, nil
		}
		// Empty line: Redis ignores it.
	}
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return nil, fmt.Errorf("%w: line too long", ErrProtocol)
	}
	if err != nil {
		return nil, err
	}
	if len(line) > maxInline {
		return nil, fmt.Errorf("%w: line too long", ErrProtocol)
	}
	n := len(line) - 1
	if n > 0 && line[n-1] == '\r' {
		n--
	}
	return line[:n], nil
}

func readInt(r *bufio.Reader, prefix byte) (int, error) {
	line, err := readLine(r)
	if err != nil {
		return 0, err
	}
	if len(line) < 2 || line[0] != prefix {
		return 0, fmt.Errorf("%w: expected '%c'", ErrProtocol, prefix)
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil {
		return 0, fmt.Errorf("%w: bad length", ErrProtocol)
	}
	return n, nil
}

func readArray(r *bufio.Reader) ([][]byte, error) {
	n, err := readInt(r, '*')
	if err != nil {
		return nil, err
	}
	if n < 0 || n > maxArgs {
		return nil, fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
	}
	args := make([][]byte, n)
	for i := range args {
		l, err := readInt(r, '$')
		if err != nil {
			return nil, err
		}
		if l < 0 || l > maxBulk {
			return nil, fmt.Errorf("%w: invalid bulk length", ErrProtocol)
		}
		buf := make([]byte, l+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[l] != '\r' || buf[l+1] != '\n' {
			return nil, fmt.Errorf("%w: bulk string not terminated", ErrProtocol)
		}
		args[i] = buf[:l]
	}
	return args, nil
}

func splitInline(line []byte) [][]byte {
	var out [][]byte
	start := -1
	for i, c := range line {
		space := c == ' ' || c == '\t'
		if !space && start < 0 {
			start = i
		}
		if space && start >= 0 {
			out = append(out, append([]byte(nil), line[start:i]...))
			start = -1
		}
	}
	if start >= 0 {
		out = append(out, append([]byte(nil), line[start:]...))
	}
	return out
}

// Writer encodes replies.
type Writer struct{ *bufio.Writer }

func (w Writer) Simple(s string) { w.WriteByte('+'); w.WriteString(s); w.WriteString("\r\n") }
func (w Writer) Error(s string)  { w.WriteByte('-'); w.WriteString(s); w.WriteString("\r\n") }
func (w Writer) Int(n int64) {
	w.WriteByte(':')
	w.WriteString(strconv.FormatInt(n, 10))
	w.WriteString("\r\n")
}
func (w Writer) Bulk(b []byte) {
	w.WriteByte('$')
	w.WriteString(strconv.Itoa(len(b)))
	w.WriteString("\r\n")
	w.Write(b)
	w.WriteString("\r\n")
}
func (w Writer) Null() { w.WriteString("$-1\r\n") }
func (w Writer) Array(n int) {
	w.WriteByte('*')
	w.WriteString(strconv.Itoa(n))
	w.WriteString("\r\n")
}

// Client is a minimal RESP client, used by the CLI and tests.
type Client struct {
	r *bufio.Reader
	w *bufio.Writer
}

// NewClient wraps a connection.
func NewClient(rw io.ReadWriter) *Client {
	return &Client{r: bufio.NewReader(rw), w: bufio.NewWriter(rw)}
}

// Do sends a command and returns the reply: string for simple strings,
// []byte for bulk strings (nil for null), int64, []any, or an error value of
// type ReplyError.
func (c *Client) Do(args ...string) (any, error) {
	c.w.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		c.w.WriteString("$" + strconv.Itoa(len(a)) + "\r\n" + a + "\r\n")
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	return c.read()
}

// ReplyError is an error reply from the server.
type ReplyError string

func (e ReplyError) Error() string { return string(e) }

func (c *Client) read() (any, error) {
	line, err := readLine(c.r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, ErrProtocol
	}
	body := string(line[1:])
	switch line[0] {
	case '+':
		return body, nil
	case '-':
		return ReplyError(body), nil
	case ':':
		return strconv.ParseInt(body, 10, 64)
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, ErrProtocol
		}
		if n < 0 {
			return []byte(nil), nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, ErrProtocol
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, n)
		for i := range out {
			if out[i], err = c.read(); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unexpected reply type %q", ErrProtocol, line[0])
}
