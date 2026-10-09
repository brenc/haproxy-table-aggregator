package lab_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
)

// sink accepts connections and hands each to the test.
type sink struct {
	ln    net.Listener
	conns chan net.Conn
}

func startSink(t *testing.T) *sink {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &sink{ln: ln, conns: make(chan net.Conn, 16)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				close(s.conns)
				return
			}
			s.conns <- c
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		for c := range s.conns {
			_ = c.Close()
		}
	})
	return s
}

func (s *sink) next(t *testing.T) net.Conn {
	t.Helper()
	select {
	case c := <-s.conns:
		t.Cleanup(func() { _ = c.Close() })
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no connection reached the target")
		return nil
	}
}

func startRelay(t *testing.T, target string) *lab.Relay {
	t.Helper()
	r, err := lab.StartRelay(target, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	var d net.Dialer
	c, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func readN(t *testing.T, c net.Conn, n int, within time.Duration) ([]byte, int) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(within)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, n)
	reads := 0
	got := 0
	for got < n {
		m, err := c.Read(buf[got:])
		got += m
		if m > 0 {
			reads++
		}
		if err != nil {
			t.Fatalf("read %d of %d bytes: %v", got, n, err)
		}
	}
	return buf, reads
}

// silent requires that nothing, not even an end of stream, arrives on c
// for d.
func silent(t *testing.T, c net.Conn, d time.Duration) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(d)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	n, err := c.Read(b[:])
	if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected silence for %v, got %d bytes, %v", d, n, err)
	}
}

// waitOpen waits until r has n links: the target accepting a connection
// does not mean the relay has finished linking it.
func waitOpen(t *testing.T, r *lab.Relay, n int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); r.Stats().Open != n; {
		if time.Now().After(deadline) {
			t.Fatalf("relay has %+v, want %d open links", r.Stats(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRelayForwardsBothWays(t *testing.T) {
	s := startSink(t)
	r := startRelay(t, s.ln.Addr().String())
	c := dial(t, r.Addr())
	tgt := s.next(t)
	if _, err := c.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if b, _ := readN(t, tgt, 5, 2*time.Second); string(b) != "hello" {
		t.Fatalf("up: %q", b)
	}
	if _, err := tgt.Write([]byte("world")); err != nil {
		t.Fatal(err)
	}
	if b, _ := readN(t, c, 5, 2*time.Second); string(b) != "world" {
		t.Fatalf("down: %q", b)
	}
	// A FIN passes as a FIN.
	tc, ok := c.(*net.TCPConn)
	if !ok {
		t.Fatalf("dialed %T", c)
	}
	if err := tc.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := tgt.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := tgt.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("after CloseWrite: %d, %v", n, err)
	}
	if st := r.Stats(); st.Accepted != 1 || st.Forwarded != [2]int64{5, 5} {
		t.Fatalf("stats %+v", st)
	}
}

func TestRelayHoldDropDelay(t *testing.T) {
	s := startSink(t)
	r := startRelay(t, s.ln.Addr().String())
	c := dial(t, r.Addr())
	tgt := s.next(t)

	r.Set(lab.Up, lab.Fault{Hold: true})
	if _, err := c.Write([]byte("held")); err != nil {
		t.Fatal(err)
	}
	silent(t, tgt, 300*time.Millisecond)
	r.Set(lab.Up, lab.Fault{})
	if b, _ := readN(t, tgt, 4, 2*time.Second); string(b) != "held" {
		t.Fatalf("after the hold: %q", b)
	}

	r.Set(lab.Down, lab.Fault{Drop: true})
	if _, err := tgt.Write([]byte("lost")); err != nil {
		t.Fatal(err)
	}
	silent(t, c, 300*time.Millisecond)
	r.Set(lab.Down, lab.Fault{Delay: 400 * time.Millisecond})
	sent := time.Now()
	if _, err := tgt.Write([]byte("late")); err != nil {
		t.Fatal(err)
	}
	if b, _ := readN(t, c, 4, 2*time.Second); string(b) != "late" {
		t.Fatalf("delayed: %q", b)
	}
	if d := time.Since(sent); d < 400*time.Millisecond {
		t.Fatalf("delivered after %v, want at least 400 ms", d)
	}
	if st := r.Stats(); st.Dropped[lab.Down] != 4 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRelayFragments(t *testing.T) {
	s := startSink(t)
	r := startRelay(t, s.ln.Addr().String())
	r.Set(lab.Up, lab.Fault{Fragment: 3, FragmentGap: time.Millisecond})
	c := dial(t, r.Addr())
	tgt := s.next(t)
	msg := bytes.Repeat([]byte("0123456789"), 10)
	if _, err := c.Write(msg); err != nil {
		t.Fatal(err)
	}
	b, reads := readN(t, tgt, len(msg), 5*time.Second)
	if !bytes.Equal(b, msg) {
		t.Fatalf("fragmented bytes differ: %q", b)
	}
	if reads < len(msg)/3 {
		t.Fatalf("%d reads for %d bytes in pieces of at most 3", reads, len(msg))
	}
}

func TestRelayAbandonAndReset(t *testing.T) {
	s := startSink(t)
	r := startRelay(t, s.ln.Addr().String())
	c := dial(t, r.Addr())
	tgt := s.next(t)

	waitOpen(t, r, 1)
	// Half-open: the target's connection is reset, the dialer's stays
	// established and hears nothing, and what it sends is swallowed.
	r.Abandon(lab.Target)
	if err := tgt.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := tgt.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("target side after Abandon: %v", err)
	}
	if _, err := c.Write([]byte("into the void")); err != nil {
		t.Fatal(err)
	}
	silent(t, c, 300*time.Millisecond)
	if st := r.Stats(); st.Open != 1 {
		t.Fatalf("half-open link not kept: %+v", st)
	}

	// Reset: both ends see an RST.
	c2 := dial(t, r.Addr())
	tgt2 := s.next(t)
	waitOpen(t, r, 2)
	r.Reset()
	for _, conn := range []net.Conn{c, c2, tgt2} {
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) && !errors.Is(err, io.EOF) {
			t.Fatalf("after Reset: %v", err)
		}
	}
}

func TestRelayCutAndRefuse(t *testing.T) {
	s := startSink(t)
	r := startRelay(t, s.ln.Addr().String())
	r.CutNextAfter(lab.Up, 10)
	c := dial(t, r.Addr())
	tgt := s.next(t)
	if _, err := c.Write(bytes.Repeat([]byte("x"), 100)); err != nil {
		t.Fatal(err)
	}
	if err := tgt.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(tgt)
	if len(got) != 10 || err == nil {
		t.Fatalf("cut link delivered %d bytes, then %v; want 10 and a reset", len(got), err)
	}
	// One link only: the next is whole.
	c2 := dial(t, r.Addr())
	tgt2 := s.next(t)
	if _, err := c2.Write(bytes.Repeat([]byte("y"), 100)); err != nil {
		t.Fatal(err)
	}
	if b, _ := readN(t, tgt2, 100, 2*time.Second); len(b) != 100 {
		t.Fatal("second link cut")
	}

	r.Refuse(true)
	var d net.Dialer
	// The reset may beat the dial's return.
	if c3, err := d.DialContext(context.Background(), "tcp", r.Addr()); err == nil {
		defer func() { _ = c3.Close() }()
		if err := c3.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c3.Read(make([]byte, 1)); err == nil {
			t.Fatal("refused connection was linked")
		}
	}
	for deadline := time.Now().Add(2 * time.Second); r.Stats().Refused == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if st := r.Stats(); st.Cut != 1 || st.Refused != 1 || st.Accepted != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRelayCloseEndsLinks(t *testing.T) {
	s := startSink(t)
	r, err := lab.StartRelay(s.ln.Addr().String(), 1)
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	for range 3 {
		conns = append(conns, dial(t, r.Addr()))
		s.next(t)
	}
	r.Set(lab.Up, lab.Fault{Hold: true})
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	for _, c := range conns {
		if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Read(make([]byte, 1)); err == nil {
			t.Fatal("link still open after Close")
		}
	}
}
