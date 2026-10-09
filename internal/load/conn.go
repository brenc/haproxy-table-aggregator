package load

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"syscall"
	"time"
)

// Conn is one keep-alive HTTP/1.1 connection to a lab listener, sending
// one GET at a time. It is deliberately minimal: the generator must not
// spend more CPU per request than the system it measures, and net/http's
// client costs several times as much. A Conn is not safe for concurrent
// use.
type Conn struct {
	addr string
	c    net.Conn
	r    *bufio.Reader
	req  []byte
	// Timeout bounds each request's round trip (default 10 s).
	Timeout time.Duration
}

// ErrResponse is wrapped by errors about a malformed response.
var ErrResponse = errors.New("load: malformed response")

// Dial returns a Conn to addr (host:port) that connects on first use.
func Dial(addr string) *Conn {
	return &Conn{addr: addr, Timeout: 10 * time.Second, req: make([]byte, 0, 256)}
}

// Close closes the connection.
func (c *Conn) Close() error {
	if c.c == nil {
		return nil
	}
	err := c.c.Close()
	c.c, c.r = nil, nil
	return err
}

func (c *Conn) connect(ctx context.Context) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c.c, c.r = conn, bufio.NewReaderSize(conn, 4096)
	return nil
}

// Get sends GET / with header (name: value) and returns the status and
// the values of the response headers named in want (matched without
// regard to case; "" for a missing one). Any error closes the
// connection; the next Get reconnects. A request that failed may or may
// not have reached HAProxy, except in one case Get retries itself, as
// HTTP clients do: a reused keep-alive connection that the server had
// already closed (no byte of a response, the connection at EOF or
// reset), on which HAProxy processed nothing.
func (c *Conn) Get(ctx context.Context, name, value string, want []string) (int, []string, error) {
	reused := c.c != nil
	status, vals, err := c.get(ctx, name, value, want)
	var stale *staleError
	if reused && errors.As(err, &stale) {
		return c.get(ctx, name, value, want)
	}
	return status, vals, err
}

// staleError marks a reused connection the server closed before
// answering: nothing was read.
type staleError struct{ err error }

func (e *staleError) Error() string { return "load: stale keep-alive connection: " + e.err.Error() }
func (e *staleError) Unwrap() error { return e.err }

func (c *Conn) get(ctx context.Context, name, value string, want []string) (int, []string, error) {
	if c.c == nil {
		if err := c.connect(ctx); err != nil {
			return 0, nil, err
		}
	}
	c.req = append(c.req[:0], "GET / HTTP/1.1\r\nHost: lab\r\n"...)
	c.req = append(c.req, name...)
	c.req = append(c.req, ": "...)
	c.req = append(c.req, value...)
	c.req = append(c.req, "\r\n\r\n"...)
	if err := c.c.SetDeadline(time.Now().Add(c.Timeout)); err != nil {
		_ = c.Close()
		return 0, nil, err
	}
	if _, err := c.c.Write(c.req); err != nil {
		_ = c.Close()
		return 0, nil, &staleError{err}
	}
	if _, err := c.r.Peek(1); err != nil {
		_ = c.Close()
		if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
			return 0, nil, &staleError{err}
		}
		return 0, nil, err
	}
	status, vals, closeAfter, err := readResponse(c.r, want)
	if err != nil || closeAfter {
		_ = c.Close()
	}
	return status, vals, err
}

var (
	hdrContentLength = []byte("content-length")
	hdrConnection    = []byte("connection")
)

// readResponse reads one HTTP/1.1 response with a Content-Length body
// (HAProxy's own answers always carry one) and returns its status, the
// wanted header values, and whether the server will close.
func readResponse(r *bufio.Reader, want []string) (int, []string, bool, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return 0, nil, false, err
	}
	// "HTTP/1.1 200 OK\r\n"
	if len(line) < 12 || !bytes.HasPrefix(line, []byte("HTTP/1.")) || line[8] != ' ' {
		return 0, nil, false, fmt.Errorf("%w: status line %q", ErrResponse, line)
	}
	status, err := strconv.Atoi(string(line[9:12]))
	if err != nil {
		return 0, nil, false, fmt.Errorf("%w: status line %q", ErrResponse, line)
	}
	var vals []string
	if len(want) > 0 {
		vals = make([]string, len(want))
	}
	length, closeAfter := -1, false
	for {
		line, err = r.ReadSlice('\n')
		if err != nil {
			return 0, nil, false, err
		}
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			break
		}
		k, v, ok := bytes.Cut(line, []byte(":"))
		if !ok {
			return 0, nil, false, fmt.Errorf("%w: header line %q", ErrResponse, line)
		}
		v = bytes.TrimSpace(v)
		switch {
		case bytes.EqualFold(k, hdrContentLength):
			if length, err = strconv.Atoi(string(v)); err != nil || length < 0 {
				return 0, nil, false, fmt.Errorf("%w: content-length %q", ErrResponse, v)
			}
		case bytes.EqualFold(k, hdrConnection):
			closeAfter = bytes.EqualFold(v, []byte("close"))
		}
		for i, w := range want {
			if vals[i] == "" && len(k) == len(w) && bytes.EqualFold(k, []byte(w)) {
				vals[i] = string(v)
			}
		}
	}
	if length < 0 {
		return 0, nil, false, fmt.Errorf("%w: no content-length", ErrResponse)
	}
	if _, err := r.Discard(length); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, false, err
	}
	return status, vals, closeAfter, nil
}
