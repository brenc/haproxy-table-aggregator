package sources_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// tlsSetup is a disposable PKI for sources a and b and the aggregator
// agg (package peertlstest), and a TLS configuration using it.
type tlsSetup struct {
	set *peertlstest.Set
	cfg config.Config
}

func newTLSSetup(t *testing.T, srcs ...config.Source) *tlsSetup {
	t.Helper()
	set, err := peertlstest.NewLabSet(t.TempDir(), "agg", "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	for i := range srcs {
		srcs[i].Identity = set.Identities[srcs[i].Name]
	}
	cfg := fastConfig(srcs...)
	cfg.InsecurePlaintextLoopbackLab = false
	cfg.TLS = &config.TLS{CertFile: set.AggCert(), KeyFile: set.AggKey(), CAFile: set.SourcesCA()}
	return &tlsSetup{set: set, cfg: cfg}
}

func (s *tlsSetup) leaf(t *testing.T, source string) *peertlstest.Leaf {
	t.Helper()
	l, err := s.set.IssueSource(source)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (s *tlsSetup) issue(t *testing.T, ca *peertlstest.Authority, names ...string) *peertlstest.Leaf {
	t.Helper()
	l, err := ca.Issue(names, peertlstest.LeafOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func keyPair(t *testing.T, l *peertlstest.Leaf) tls.Certificate {
	t.Helper()
	c, err := tls.X509KeyPair(l.CertPEM, l.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func pool(cas ...*peertlstest.Authority) *x509.CertPool {
	p := x509.NewCertPool()
	for _, ca := range cas {
		p.AddCert(ca.Cert)
	}
	return p
}

// dialTLS connects to the daemon as a source presenting cert (none if
// nil) with the given TLS client configuration adjustments. The handshake
// may fail on either side; with TLS 1.3 a refused client certificate
// shows only when reading.
func (s *tlsSetup) dialTLS(t *testing.T, addr string, cert *peertlstest.Leaf, adjust func(*tls.Config)) *fakePeer {
	t.Helper()
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12, RootCAs: pool(s.set.AggCA), ServerName: s.set.AggIdentity,
	}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{keyPair(t, cert)}
	}
	if adjust != nil {
		adjust(cfg)
	}
	f := dialFake(t, addr)
	f.conn = tls.Client(f.conn, cfg)
	return f
}

// refused requires the connection to fail its TLS handshake or end
// without a status line.
func (f *fakePeer) refused(what string) {
	f.t.Helper()
	if tc, ok := f.conn.(*tls.Conn); ok {
		if err := tc.HandshakeContext(context.Background()); err != nil {
			f.t.Logf("%s: handshake: %v", what, err)
			return
		}
	}
	b, err := peerwire.AppendHello(nil, peerwire.Hello{
		Version: peerwire.ProtocolVersion, RemotePeer: "agg",
		LocalPeer: "a", PID: 42, RelativePID: 1,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	_ = f.conn.SetWriteDeadline(time.Now().Add(fakeTimeout))
	if _, err := f.conn.Write(b); err != nil {
		f.t.Logf("%s: write: %v", what, err)
		return
	}
	if l, ok := f.line(); ok {
		f.t.Fatalf("%s: got %q, want the connection refused", what, l)
	}
}

// TestTLSInbound checks the inbound identity policy: a source must
// present a certificate from the trusted CAs that identifies exactly one
// source, and name that source in its hello. Refusals never disturb the
// current session of the source a certificate tried to claim.
func TestTLSInbound(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a"}, config.Source{Name: "b"})
	ln := listen(t)
	m, r := startManager(t, sources.Options{Config: s.cfg, Listener: ln})
	addr := ln.Addr().String()

	fa := s.dialTLS(t, addr, s.leaf(t, "a"), nil)
	fa.hello(peerwire.ProtocolVersion, "a")
	if code := fa.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("authorized a: status %d", code)
	}
	fa.established()
	r.waitFor("a up", fakeTimeout, upCount("a", 1))

	// b's valid certificate claiming a (replacing a's session), and a's
	// claiming b: refused with 504 after the hello.
	for _, c := range []struct{ cert, claim string }{{"b", "a"}, {"a", "b"}} {
		f := s.dialTLS(t, addr, s.leaf(t, c.cert), nil)
		f.hello(peerwire.ProtocolVersion, c.claim)
		if code := f.status(); code != peerwire.StatusUnknownPeer {
			t.Fatalf("%s's certificate claiming %s: status %d, want 504", c.cert, c.claim, code)
		}
		if fr := f.expectClose(); len(fr) != 0 {
			t.Fatalf("frames after a refused hello: %v", fr)
		}
	}

	rogue, err := peertlstest.NewAuthority("rogue")
	if err != nil {
		t.Fatal(err)
	}
	expired, err := s.set.SourceCA["a"].Expired([]string{s.set.Identities["a"]})
	if err != nil {
		t.Fatal(err)
	}
	cnOnly, err := s.set.SourceCA["a"].Issue([]string{s.set.Identities["a"]},
		peertlstest.LeafOptions{CommonNameOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	clientOnly := func(eku x509.ExtKeyUsage) *peertlstest.Leaf {
		l, err := s.set.SourceCA["a"].Issue([]string{s.set.Identities["a"]},
			peertlstest.LeafOptions{ExtKeyUsage: []x509.ExtKeyUsage{eku}})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	for name, c := range map[string]struct {
		cert   *peertlstest.Leaf
		adjust func(*tls.Config)
	}{
		"no certificate":        {},
		"untrusted CA":          {cert: s.issue(t, rogue, s.set.Identities["a"])},
		"aggregator CA":         {cert: s.issue(t, s.set.AggCA, s.set.Identities["a"])},
		"expired":               {cert: expired},
		"server-only usage":     {cert: clientOnly(x509.ExtKeyUsageServerAuth)},
		"no source identity":    {cert: s.issue(t, s.set.SourceCA["a"], "c."+peertlstest.Domain)},
		"identity in a CN only": {cert: cnOnly},
		"wildcard for a and b":  {cert: s.issue(t, s.set.SourceCA["a"], "*."+peertlstest.Domain)},
		"both identities":       {cert: s.issue(t, s.set.SourceCA["a"], s.set.Identities["a"], s.set.Identities["b"])},
		"TLS 1.2":               {cert: s.leaf(t, "a"), adjust: func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 }},
	} {
		t.Run(name, func(t *testing.T) {
			f := s.dialTLS(t, addr, c.cert, c.adjust)
			f.t = t
			f.refused(name)
		})
	}
	t.Run("plaintext", func(t *testing.T) {
		f := dialFake(t, addr)
		f.refused("plaintext")
	})

	// a's session survived every attempt; b still connects normally.
	if st := status(t, m, "a"); !st.Up || st.Session != 1 {
		t.Fatalf("a after the refusals: %+v", st)
	}
	fb := s.dialTLS(t, addr, s.leaf(t, "b"), nil)
	fb.hello(peerwire.ProtocolVersion, "b")
	if code := fb.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("authorized b: status %d", code)
	}
	fb.established()
	evs := r.waitFor("b up", fakeTimeout, upCount("b", 1))
	if n := len(ups(evs, "a")); n != 1 || len(downs(evs, "a")) != 0 {
		t.Fatalf("a's sessions disturbed:\n%s", describe(evs))
	}
}

// tlsServer accepts the daemon's outbound sessions over TLS as a source's
// HAProxy would, presenting whichever certificate cert holds and
// requiring a client certificate from the aggregator CA. Connections
// whose handshake fails are closed; the others are queued.
type tlsServer struct {
	*fakeServer
	cert atomic.Pointer[tls.Certificate]
}

func startTLSServer(t *testing.T, s *tlsSetup, cert *peertlstest.Leaf) *tlsServer {
	t.Helper()
	srv := &tlsServer{fakeServer: &fakeServer{ln: listen(t), conns: make(chan *fakePeer, 16)}}
	srv.set(t, cert)
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pool(s.set.AggCA),
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return srv.cert.Load(), nil
		},
	}
	go func() {
		for {
			c, err := srv.ln.Accept()
			if err != nil {
				return
			}
			go func() {
				tc := tls.Server(c, cfg)
				ctx, cancel := context.WithTimeout(context.Background(), fakeTimeout)
				defer cancel()
				if err := tc.HandshakeContext(ctx); err != nil {
					_ = c.Close()
					return
				}
				srv.conns <- newFake(t, tc)
			}()
		}
	}()
	return srv
}

func (srv *tlsServer) set(t *testing.T, cert *peertlstest.Leaf) {
	t.Helper()
	kp := keyPair(t, cert)
	srv.cert.Store(&kp)
}

// TestTLSOutbound checks that the daemon accepts only the dialed source's
// certificate, presents its own, and that a source whose certificate is
// replaced is reached again through the ordinary reconnect path.
func TestTLSOutbound(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a"})
	rogue, err := peertlstest.NewAuthority("rogue")
	if err != nil {
		t.Fatal(err)
	}
	expired, err := s.set.SourceCA["a"].Expired([]string{s.set.Identities["a"]})
	if err != nil {
		t.Fatal(err)
	}
	clientOnly, err := s.set.SourceCA["a"].Issue([]string{s.set.Identities["a"]},
		peertlstest.LeafOptions{ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		cert *peertlstest.Leaf
		want error
	}{
		{"another source's certificate", s.leaf(t, "b"), nil},
		{"untrusted CA", s.issue(t, rogue, s.set.Identities["a"]), nil},
		{"expired", expired, nil},
		{"client-only usage", clientOnly, nil},
		{"wildcard naming a and b", s.issue(t, s.set.SourceCA["a"], "*."+peertlstest.Domain), peertls.ErrUnauthorized},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := startTLSServer(t, s, c.cert)
			cfg := s.cfg
			cfg.Sources = []config.Source{
				{Name: "a", Address: srv.addr(), Identity: s.set.Identities["a"]},
				{Name: "b", Address: closedAddr(t), Identity: s.set.Identities["b"]},
			}
			m, r := startManager(t, sources.Options{Config: cfg})
			deadline := time.Now().Add(fakeTimeout)
			for {
				err := status(t, m, "a").LastErr
				if errors.Is(err, sources.ErrTLS) && (c.want == nil || errors.Is(err, c.want)) &&
					strings.Contains(err.Error(), "certificate") {
					t.Logf("%v", err)
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("last error %v, want the server certificate refused", err)
				}
				time.Sleep(5 * time.Millisecond)
			}
			// Replacing the source's certificate: the next ordinary
			// attempt succeeds.
			srv.set(t, s.leaf(t, "a"))
			f := srv.next(t)
			f.accept("a", peerwire.StatusSucceeded)
			f.established()
			evs := r.waitFor("a up", fakeTimeout, upCount("a", 1))
			if d := direction(ups(evs, "a")[0]); d != peersession.Outbound {
				t.Fatalf("direction %v", d)
			}
			tc, _ := f.conn.(*tls.Conn)
			if pc := tc.ConnectionState().PeerCertificates; len(pc) == 0 || pc[0].VerifyHostname(s.set.AggIdentity) != nil {
				t.Fatal("the daemon did not present its certificate")
			}
		})
	}
}

// TestTLSStartRefusals checks that Start refuses unusable credentials
// and a transport configuration that bypassed validation.
func TestTLSStartRefusals(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a", Address: "192.0.2.1:1"})
	dial := func(context.Context, string) (net.Conn, error) { return nil, errors.New("no network in this test") }
	expired, err := s.set.AggCA.Expired([]string{s.set.AggIdentity})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, parts ...[]byte) string {
		p := dir + "/" + name
		if werr := peertlstest.WriteFile(p, parts...); werr != nil {
			t.Fatal(werr)
		}
		return p
	}
	other := s.leaf(t, "a")
	cases := map[string]func(c *config.Config){
		"plaintext switch with TLS": func(c *config.Config) { c.InsecurePlaintextLoopbackLab = true },
		"missing identity":          func(c *config.Config) { c.Sources[0].Identity = "" },
		"missing certificate":       func(c *config.Config) { c.TLS.CertFile = dir + "/none.crt" },
		"key of another certificate": func(c *config.Config) {
			c.TLS.KeyFile = write("other.key", other.KeyPEM)
		},
		"expired own certificate": func(c *config.Config) {
			c.TLS.CertFile, c.TLS.KeyFile = write("exp.crt", expired.CertPEM), write("exp.key", expired.KeyPEM)
		},
		"CA file holding a key": func(c *config.Config) {
			c.TLS.CAFile = write("ca-key.pem", s.set.SourceCA["a"].PEM, other.KeyPEM)
		},
		"CA file holding a leaf": func(c *config.Config) { c.TLS.CAFile = write("leaf.pem", other.CertPEM) },
		"empty CA file":          func(c *config.Config) { c.TLS.CAFile = write("empty.pem") },
		"client-only own certificate as server": func(c *config.Config) {
			l, ierr := s.set.AggCA.Issue([]string{s.set.AggIdentity},
				peertlstest.LeafOptions{ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
			if ierr != nil {
				t.Fatal(ierr)
			}
			c.TLS.CertFile, c.TLS.KeyFile = write("co.crt", l.CertPEM), write("co.key", l.KeyPEM)
			c.Listen = "127.0.0.1:0"
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := s.cfg
			tc := *cfg.TLS
			cfg.TLS = &tc
			cfg.Sources = append([]config.Source(nil), cfg.Sources...)
			mutate(&cfg)
			m, serr := sources.Start(context.Background(), sources.Options{Config: cfg, Dial: dial})
			if serr == nil {
				_ = m.Close()
				t.Fatal("started")
			}
			if strings.Contains(serr.Error(), "PRIVATE KEY-----") || strings.Contains(serr.Error(), string(other.KeyPEM[30:60])) {
				t.Fatalf("error carries key material: %v", serr)
			}
			t.Logf("%v", serr)
		})
	}
	// With TLS, addresses off loopback are permitted.
	m, err := sources.Start(context.Background(), sources.Options{
		Config: s.cfg, Dial: dial,
		Listener: offHostListener{listen(t)},
	})
	if err != nil {
		t.Fatalf("TLS off loopback: %v", err)
	}
	_ = m.Close()
}

// TestTLSSessionExpiry checks that a session ends when the certificate it
// was authenticated with expires, and that the source cannot reconnect
// with it.
func TestTLSSessionExpiry(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a"})
	s.cfg.IdleTimeout = 10 * time.Second // the fake sends no heartbeats
	ln := listen(t)
	m, r := startManager(t, sources.Options{Config: s.cfg, Listener: ln})
	now := time.Now()
	short, err := s.set.SourceCA["a"].Issue([]string{s.set.Identities["a"]},
		peertlstest.LeafOptions{NotBefore: now.Add(-time.Minute), NotAfter: now.Add(1500 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	f := s.dialTLS(t, ln.Addr().String(), short, nil)
	f.hello(peerwire.ProtocolVersion, "a")
	if code := f.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("status %d", code)
	}
	f.established()
	r.waitFor("a up", fakeTimeout, upCount("a", 1))
	evs := r.waitFor("a down at expiry", fakeTimeout, downWith(sources.ErrTLS))
	at := downs(evs, "a")[0].At
	if at.Before(short.Cert.NotAfter) || at.After(short.Cert.NotAfter.Add(time.Second)) {
		t.Fatalf("session ended at %v, certificate expired at %v", at, short.Cert.NotAfter)
	}
	t.Logf("session ended %v after the certificate expired: %v", at.Sub(short.Cert.NotAfter), downs(evs, "a")[0].Err)
	s.dialTLS(t, ln.Addr().String(), short, nil).refused("expired certificate")
	if st := status(t, m, "a"); st.Up {
		t.Fatalf("a up after expiry: %+v", st)
	}
}

// TestTLSHandshakeBound checks that one handshake timeout, from
// acceptance, bounds the TLS handshake and the hello together: a client
// that completes TLS late and then sends no hello is dropped at the
// bound, not a full timeout after its TLS handshake.
func TestTLSHandshakeBound(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a"})
	ln := listen(t)
	startManager(t, sources.Options{Config: s.cfg, Listener: ln})
	bound := s.cfg.HandshakeTimeout
	f := s.dialTLS(t, ln.Addr().String(), s.leaf(t, "a"), nil)
	start := time.Now()
	time.Sleep(bound * 7 / 10)
	tc, _ := f.conn.(*tls.Conn)
	if err := tc.HandshakeContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if l, ok := f.line(); ok {
		t.Fatalf("got %q without a hello", l)
	}
	if d := time.Since(start); d > bound+bound/4 {
		t.Fatalf("connection held %v after accept; bound %v", d, bound)
	} else {
		t.Logf("dropped %v after connecting (bound %v)", d.Round(time.Millisecond), bound)
	}
}

// TestTLSExpiryWhileQueueFull checks that a session whose SessionUp is
// still waiting for room in a full event queue is closed when its
// certificate expires, instead of staying current until the queue drains.
func TestTLSExpiryWhileQueueFull(t *testing.T) {
	s := newTLSSetup(t, config.Source{Name: "a"}, config.Source{Name: "b"})
	s.cfg.IdleTimeout = 10 * time.Second // the fakes send no heartbeats
	s.cfg.EventQueue = 1
	// SessionUp waits sources.LifecycleWait (5 s) for room: longer than
	// a's certificate lasts.
	s.cfg.HandshakeTimeout = 10 * time.Second
	ln := listen(t)
	m, err := sources.Start(context.Background(), sources.Options{Config: s.cfg, Listener: ln})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	addr := ln.Addr().String()
	// b's SessionUp fills the queue; nothing reads it yet.
	fb := s.dialTLS(t, addr, s.leaf(t, "b"), nil)
	fb.hello(peerwire.ProtocolVersion, "b")
	if code := fb.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("b: status %d", code)
	}
	now := time.Now()
	short, err := s.set.SourceCA["a"].Issue([]string{s.set.Identities["a"]},
		peertlstest.LeafOptions{NotBefore: now.Add(-time.Minute), NotAfter: now.Add(1500 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	fa := s.dialTLS(t, addr, short, nil)
	fa.hello(peerwire.ProtocolVersion, "a")
	if code := fa.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("a: status %d", code)
	}
	// a's SessionUp is blocked; the daemon must still close a at expiry.
	deadline := short.Cert.NotAfter.Add(time.Second)
	for !fa.eof {
		if err := fa.fill(deadline); err != nil {
			t.Fatalf("a still open %v after its certificate expired: %v", time.Since(short.Cert.NotAfter), err)
		}
	}
	t.Logf("a closed %v after its certificate expired, SessionUp still queued behind b's",
		time.Since(short.Cert.NotAfter).Round(time.Millisecond))
	// Draining the queue delivers a's SessionUp and its SessionDown, with
	// the expiry as the cause.
	timeout := time.After(fakeTimeout)
	for {
		select {
		case ev := <-m.Events():
			if d, ok := ev.Body.(peersession.SessionDown); ok && ev.Source == "a" {
				if !errors.Is(d.Err, sources.ErrTLS) {
					t.Fatalf("a's session ended with %v, want ErrTLS", d.Err)
				}
				return
			}
		case <-timeout:
			t.Fatal("no SessionDown for a")
		}
	}
}

// expiringLeaf issues a certificate for source's identity that expires at
// the next whole second at least 1.5 s ahead.
func expiringLeaf(t *testing.T, s *tlsSetup, source string) *peertlstest.Leaf {
	t.Helper()
	end := time.Now().Add(1500 * time.Millisecond).Truncate(time.Second).Add(time.Second)
	l, err := s.set.SourceCA[source].Issue([]string{s.set.Identities[source]},
		peertlstest.LeafOptions{NotBefore: time.Now().Add(-time.Minute), NotAfter: end})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// TestTLSExpiredBeforeHello checks that a certificate valid at the TLS
// handshake but expired by the time the hello completes cannot claim the
// source: inbound, the late hello is refused with 504 and the source's
// current session (with a renewed certificate) is untouched; outbound, a
// status that arrives after the source's certificate expired is not
// accepted, and the attempt is attributed to ErrTLS.
func TestTLSExpiredBeforeHello(t *testing.T) {
	t.Run("inbound", func(t *testing.T) {
		s := newTLSSetup(t, config.Source{Name: "a"})
		s.cfg.IdleTimeout, s.cfg.HandshakeTimeout = 10*time.Second, 5*time.Second
		ln := listen(t)
		m, r := startManager(t, sources.Options{Config: s.cfg, Listener: ln})
		addr := ln.Addr().String()
		renewed := s.dialTLS(t, addr, s.leaf(t, "a"), nil)
		renewed.hello(peerwire.ProtocolVersion, "a")
		if code := renewed.status(); code != peerwire.StatusSucceeded {
			t.Fatalf("renewed: status %d", code)
		}
		r.waitFor("a up", fakeTimeout, upCount("a", 1))

		short := expiringLeaf(t, s, "a")
		late := s.dialTLS(t, addr, short, nil)
		tc, _ := late.conn.(*tls.Conn)
		if err := tc.HandshakeContext(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(short.Cert.NotAfter) + 100*time.Millisecond)
		late.hello(peerwire.ProtocolVersion, "a")
		if code := late.status(); code != peerwire.StatusUnknownPeer {
			t.Fatalf("hello after expiry: status %d, want 504", code)
		}
		if st := status(t, m, "a"); !st.Up || st.Session != 1 {
			t.Fatalf("a's renewed session disturbed: %+v", st)
		}
	})
	t.Run("outbound", func(t *testing.T) {
		s := newTLSSetup(t, config.Source{Name: "a"})
		s.cfg.IdleTimeout, s.cfg.HandshakeTimeout = 10*time.Second, 5*time.Second
		s.cfg.ReconnectMin, s.cfg.ReconnectMax = time.Second, time.Second
		short := expiringLeaf(t, s, "a")
		srv := startTLSServer(t, s, short)
		s.cfg.Sources[0].Address = srv.addr()
		m, r := startManager(t, sources.Options{Config: s.cfg})
		f := srv.next(t)
		srv.set(t, s.leaf(t, "a")) // later attempts would succeed
		time.Sleep(time.Until(short.Cert.NotAfter) + 100*time.Millisecond)
		f.accept("a", peerwire.StatusSucceeded)
		deadline := time.Now().Add(fakeTimeout)
		for {
			err := status(t, m, "a").LastErr
			if errors.Is(err, sources.ErrTLS) && strings.Contains(err.Error(), "before the hello completed") {
				t.Logf("%v", err)
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("last error %v, want the expired session refused", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		// The refused attempt never became a session (the next attempt,
		// with the renewed certificate, waits for the 1 s backoff).
		if n := len(ups(r.snapshot(), "a")); n != 0 {
			t.Fatalf("the expired attempt came up: %d sessions", n)
		}
	})
}
