package sources

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
)

// acceptLoop accepts inbound connections until the listener closes.
func (m *Manager) acceptLoop() {
	delay := time.Duration(0)
	for {
		nc, err := m.ln.Accept()
		if err != nil {
			if m.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			// Resource errors such as EMFILE are retried after a pause
			// rather than spinning.
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			m.log.Warn("accept failed", "err", err, "retry_in", delay)
			if !sleep(m.ctx, delay) {
				return
			}
			continue
		}
		delay = 0
		from := remoteIP(nc.RemoteAddr())
		if !m.takePending(from) {
			m.refusePending(nc)
			continue
		}
		m.wg.Go(func() {
			var once sync.Once
			done := func() { once.Do(func() { m.releasePending(from) }) }
			defer done()
			m.serveInbound(nc, done)
		})
	}
}

// remoteIP returns the IP address part of a connection's remote address.
func remoteIP(a net.Addr) string {
	if ta, ok := a.(*net.TCPAddr); ok {
		return ta.IP.String()
	}
	host, _, err := net.SplitHostPort(a.String())
	if err != nil {
		return a.String()
	}
	return host
}

// takePending takes a place among the connections in handshake for one
// from the remote IP from, if there is one in total and for that
// address.
func (m *Manager) takePending(from string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pendingFrom[from] >= m.perAddress {
		return false
	}
	select {
	case m.pending <- struct{}{}:
	default:
		return false
	}
	m.pendingFrom[from]++
	return true
}

// releasePending gives back a place takePending took.
func (m *Manager) releasePending(from string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	<-m.pending
	if m.pendingFrom[from]--; m.pendingFrom[from] == 0 {
		delete(m.pendingFrom, from)
	}
}

// refusePending closes a connection that found no place in handshake. It
// logs at most once a second, with the number refused, so a flood of
// connections cannot flood the log as well.
func (m *Manager) refusePending(nc net.Conn) {
	_ = nc.Close()
	m.mu.Lock()
	m.refusedPending++
	n, now := m.refusedPending, time.Now()
	logIt := now.Sub(m.refusedLogged) >= time.Second
	if logIt {
		m.refusedLogged = now
	}
	m.mu.Unlock()
	if logIt {
		m.log.Warn("too many connections in handshake; closing", "remote", nc.RemoteAddr().String(),
			"per_address", m.perAddress, "total", maxPendingInbound, "refused_so_far", n)
	}
}

// serveInbound authenticates the connection (with TLS), validates the
// source's hello, makes the connection the source's session, and runs it.
// One handshake timeout, from acceptance, bounds the TLS handshake and
// the hello together. handshakeDone releases the connection's place among
// the connections in handshake.
func (m *Manager) serveInbound(nc net.Conn, handshakeDone func()) {
	defer func() { _ = nc.Close() }()
	deadline := time.Now().Add(m.cfg.HandshakeTimeout)
	remote := nc.RemoteAddr().String()
	authorize := m.known
	conn := nc
	var expiry time.Time
	if m.tls != nil {
		tc, err := m.serverHandshake(nc, deadline)
		if err != nil {
			if m.ctx.Err() == nil {
				m.log.Warn("inbound TLS handshake refused", "remote", remote, "err", err)
			}
			return
		}
		state := tc.ConnectionState()
		expiry = m.tls.SessionExpiry(state)
		authorize = func(name string) error {
			if err := m.known(name); err != nil {
				return err
			}
			if err := m.tls.Authorize(state, name); err != nil {
				return err
			}
			return checkExpiry(expiry)
		}
		conn = tlsConn{tc, nc}
	}
	opts := m.sessOpts
	if opts.HandshakeTimeout = time.Until(deadline); opts.HandshakeTimeout <= 0 {
		m.log.Warn("inbound handshake timed out", "remote", remote)
		return
	}
	pc, err := peersession.NewConn(conn, opts)
	if err != nil {
		m.log.Error("session setup", "err", err)
		return
	}
	hello, err := pc.ReadHello(m.ctx, authorize)
	if err != nil {
		if m.ctx.Err() == nil {
			m.log.Warn("inbound hello refused", "remote", remote, "err", err)
		}
		return
	}
	sl := m.slots[hello.LocalPeer]
	a, err := m.claim(sl, peersession.Inbound, pc)
	if err != nil {
		if !errors.Is(err, errClosing) {
			m.log.Info("inbound connection refused", "source", sl.name, "remote", remote, "err", err)
		}
		if errors.Is(err, ErrOutboundCurrent) {
			_ = nc.Close()
			m.nudge(sl)
		}
		return
	}
	defer m.release(sl, a)
	a.expiry = expiry
	if err := pc.AcceptHello(a.ctx); err != nil {
		m.log.Info("inbound handshake failed", "source", sl.name, "remote", remote, "err", err)
		return
	}
	handshakeDone()
	m.run(sl, a, peersession.SessionUp{
		Direction: peersession.Inbound, RemotePID: hello.PID, RemoteRelativePID: hello.RelativePID,
		RemoteAddr: remote, At: time.Now(),
	})
}

// dialLoop keeps one outbound session to a source while it has no other
// session, backing off between attempts.
func (m *Manager) dialLoop(sl *slot, address string) {
	backoff := m.cfg.ReconnectMin
	for {
		if !m.waitIdle(sl) {
			return
		}
		start := time.Now()
		up := m.dialOnce(sl, address)
		if up && time.Since(start) > m.cfg.ReconnectMax {
			backoff = m.cfg.ReconnectMin
		}
		if !sleep(m.ctx, jitter(backoff)) {
			return
		}
		backoff = min(2*backoff, m.cfg.ReconnectMax)
	}
}

// waitIdle waits until the source has no current session. It returns
// false when the manager closes.
func (m *Manager) waitIdle(sl *slot) bool {
	for {
		m.mu.Lock()
		cur, changed := sl.cur, sl.changed
		m.mu.Unlock()
		if cur == nil {
			return m.ctx.Err() == nil
		}
		select {
		case <-changed:
		case <-m.ctx.Done():
			return false
		}
	}
}

// dialOnce makes one outbound attempt and runs the session if it is
// established. It reports whether the session came up.
func (m *Manager) dialOnce(sl *slot, address string) bool {
	ctx, cancel := context.WithTimeout(m.ctx, m.cfg.HandshakeTimeout)
	defer cancel()
	nc, err := m.dial(ctx, address)
	if err != nil {
		if m.ctx.Err() == nil {
			m.log.Debug("dial failed", "source", sl.name, "address", address, "err", err)
			m.fault(sl, err)
		}
		return false
	}
	defer func() { _ = nc.Close() }()
	conn := nc
	var expiry time.Time
	if m.tls != nil {
		tc, terr := m.clientHandshake(ctx, nc, sl.name)
		if terr != nil {
			if m.ctx.Err() == nil {
				m.log.Warn("outbound TLS handshake failed", "source", sl.name, "address", address, "err", terr)
				m.fault(sl, terr)
			}
			return false
		}
		conn = tlsConn{tc, nc}
		expiry = m.tls.SessionExpiry(tc.ConnectionState())
	}
	pc, err := peersession.NewConn(conn, m.sessOpts)
	if err != nil {
		m.log.Error("session setup", "err", err)
		return false
	}
	if gerr := pc.Greet(ctx, sl.name); gerr != nil {
		if m.ctx.Err() == nil {
			m.log.Warn("outbound handshake failed", "source", sl.name, "address", address, "err", gerr)
			m.fault(sl, gerr)
		}
		return false
	}
	if m.tls != nil {
		if eerr := checkExpiry(expiry); eerr != nil {
			m.log.Warn("outbound session refused", "source", sl.name, "address", address, "err", eerr)
			m.fault(sl, eerr)
			return false
		}
	}
	a, err := m.claim(sl, peersession.Outbound, pc)
	if err != nil {
		return false
	}
	defer m.release(sl, a)
	a.expiry = expiry
	m.run(sl, a, peersession.SessionUp{
		Direction: peersession.Outbound, RemoteAddr: nc.RemoteAddr().String(), At: time.Now(),
	})
	return true
}

// ErrTLS wraps every failed TLS handshake and the end of a session whose
// certificate validity ended.
var ErrTLS = errors.New("sources: TLS")

// serverHandshake completes the TLS handshake of an accepted connection
// before deadline.
func (m *Manager) serverHandshake(nc net.Conn, deadline time.Time) (*tls.Conn, error) {
	ctx, cancel := context.WithDeadline(m.ctx, deadline)
	defer cancel()
	tc := tls.Server(nc, m.tls.ServerConfig())
	if err := tc.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("%w: handshake: %w", ErrTLS, err)
	}
	return tc, nil
}

// clientHandshake completes the TLS handshake of a connection dialed to
// the named source; ctx bounds it.
func (m *Manager) clientHandshake(ctx context.Context, nc net.Conn, source string) (*tls.Conn, error) {
	cfg, err := m.tls.ClientConfig(source)
	if err != nil {
		return nil, err
	}
	tc := tls.Client(nc, cfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("%w: handshake: %w", ErrTLS, err)
	}
	return tc, nil
}

// checkExpiry refuses a session whose certificates' validity (expiry, from
// peertls.Peers.SessionExpiry) has already ended: a peer may complete the
// TLS handshake just before its certificate expires and send or answer
// the hello after, and such a session must not claim the source's slot.
// The session timer covers expiry after that point.
func checkExpiry(expiry time.Time) error {
	if !time.Now().Before(expiry) {
		return fmt.Errorf("%w: a certificate's validity ended at %s, before the hello completed", ErrTLS,
			expiry.UTC().Format(time.RFC3339))
	}
	return nil
}

// tlsConn is a session's TLS connection. Close closes the underlying
// connection without sending a close_notify alert: crypto/tls would wait
// up to 5 s to write it to a peer that is not reading, and the peers
// protocol frames its own messages, so a truncated stream is detected
// regardless.
type tlsConn struct {
	*tls.Conn
	raw net.Conn
}

func (c tlsConn) Close() error { return c.raw.Close() }

// jitter returns a duration uniformly distributed in [d/2, d], so that
// sources and this daemon do not retry in lockstep.
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	half := d / 2
	n, err := rand.Int(rand.Reader, big.NewInt(int64(d-half)+1))
	if err != nil {
		return d
	}
	return half + time.Duration(n.Int64())
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
