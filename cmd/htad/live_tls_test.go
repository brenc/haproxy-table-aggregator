package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// tlsMode says which side opens the sessions of a mutual TLS lab.
type tlsMode int

const (
	// tlsDial: the daemon dials every node; the nodes' aggregator address
	// has no listener.
	tlsDial tlsMode = iota + 1
	// tlsListen: every node dials the daemon, which dials nobody.
	tlsListen
	// tlsBoth: both, as in a deployment where either side may connect.
	tlsBoth
)

// tlsE2E is the complete path over mutual TLS: a stock HAProxy lab whose
// aggregator peers sections use TLS with credentials generated in a
// temporary directory (package peertlstest), and the daemon (runWith).
type tlsE2E struct {
	*e2e
	set   *peertlstest.Set
	nodes []*lab.Node
	mode  tlsMode
	addr  string // the daemon's listen address, reserved up front
	// held keeps addr bound while no daemon listens on it, accepting and
	// closing connections, so that no lab listener can take the port.
	held net.Listener
}

// hold keeps ln (bound to e.addr) until release; connections are closed
// at once, as a refused dial would be.
func (e *tlsE2E) hold(ln net.Listener) {
	e.held = ln
	e.t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
}

// release frees e.addr for the daemon, immediately before it binds.
func (e *tlsE2E) release() {
	if e.held != nil {
		_ = e.held.Close()
		e.held = nil
	}
}

// launchTLS launches the daemon on its current configuration, first
// releasing the reserved address if it listens there.
func (e *tlsE2E) launchTLS() {
	if e.mode != tlsDial {
		e.release()
	}
	e.launch(hooks{})
}

// startTLSE2E generates the credentials, starts the lab with opts (its
// aggregator and TLS filled in; nodes a and b unless opts.Nodes names
// others), and returns before launching any daemon. adjust, if non-nil,
// may replace credential files before the nodes start.
func startTLSE2E(t *testing.T, opts lab.Options, mode tlsMode, adjust func(*peertlstest.Set)) *tlsE2E {
	t.Helper()
	labtest.HAProxy(t) // skip before generating anything
	if len(opts.Nodes) == 0 {
		opts.Nodes = []string{"a", "b"}
	}
	set, err := peertlstest.NewLabSet(t.TempDir(), "agg", opts.Nodes...)
	if err != nil {
		t.Fatal(err)
	}
	if adjust != nil {
		adjust(set)
	}
	// The daemon's address is reserved before the lab allocates its own
	// ports and stays bound until the daemon takes it over.
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	e := &tlsE2E{e2e: &e2e{t: t, errOut: &syncBuffer{}}, set: set, mode: mode, addr: addr}
	e.hold(ln)
	opts.Aggregator = &lab.Aggregator{Name: "agg", Addr: addr, Limit: limit, TLS: labtest.PeerTLS(set)}
	e.l = labtest.Start(t, opts)
	l := e.l
	for _, name := range opts.Nodes {
		e.nodes = append(e.nodes, l.Node(name))
	}
	e.a, e.b = l.Node("a"), l.Node("b")
	// The e2e helpers (waitLeased, tableDiff) cover a and b only, as
	// before; the TLS tests track every node in tlsE2E.nodes.
	e.e2e.nodes = []*lab.Node{e.a, e.b}
	if e.c, err = lab.NewClient(nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.c.CloseIdle)
	return e
}

// writeDaemonConfig writes the daemon's configuration for e's mode with
// the given certificate and key files.
func (e *tlsE2E) writeDaemonConfig(cert, key string) {
	type src struct {
		Name     string `json:"name"`
		Identity string `json:"identity"`
		Address  string `json:"address,omitempty"`
	}
	var srcs []src
	for _, n := range e.nodes {
		s := src{Name: n.Name, Identity: e.set.Identities[n.Name]}
		if e.mode != tlsListen {
			s.Address = n.PeersAddr
		}
		srcs = append(srcs, s)
	}
	b, err := json.Marshal(srcs)
	if err != nil {
		e.t.Fatal(err)
	}
	listen := ""
	if e.mode != tlsDial {
		listen = fmt.Sprintf(`"listen": %q,`, e.addr)
	}
	e.cfg = writeConfig(e.t, fmt.Sprintf(`{"local_peer": "agg",
		"tls": {"cert_file": %q, "key_file": %q, "ca_file": %q}, %s
		"sources": %s, "tables": [{"name": %q, "period": "10s"}],
		"outputs": [{"name": %q, "kind": "aggregate", "input": %q, "expire": "30s"},
		            {"name": %q, "kind": "metadata", "expire": "2s"}],
		"reconnect_min": "50ms", "reconnect_max": "500ms"}`,
		cert, key, e.set.SourcesCA(), listen, b, lab.LabTable, lab.OutputTable, lab.LabTable, lab.MetaTable))
}

// start launches the daemon with the set's aggregator credentials.
func (e *tlsE2E) start() {
	e.writeDaemonConfig(e.set.AggCert(), e.set.AggKey())
	e.launchTLS()
}

// waitAllLeased waits until the publisher holds a lease and every node
// holds a live marker.
func (e *tlsE2E) waitAllLeased() {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ok := e.d.pub.Stats().Leased
		for _, n := range e.nodes {
			p, err := e.c.Probe(context.Background(), n.ProbeAddr, "2001:db8:ffff::1")
			ok = ok && err == nil && liveMarker(p)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("no authority within 30 s: %+v\n%s", e.d.pub.Stats(), e.errOut.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// checkCounts waits until the daemon's store holds exactly every node's
// lab_in table and the total of client's key equals the responder's.
func (e *tlsE2E) checkCounts(what, client string) {
	e.t.Helper()
	k := key(e.t, client)
	deadline := time.Now().Add(5 * time.Second)
	for {
		diff := ""
		for _, n := range e.nodes {
			tb, err := n.ShowTable(context.Background(), lab.LabTable)
			if err != nil {
				e.t.Fatal(err)
			}
			rep, _ := e.d.snap.Source(n.Name)
			en, ok := tb.Entry(k.String())
			got, gok := e.d.snap.Lookup(n.Name, lab.LabTable, k)
			if rep.Entries != len(tb.Entries) || ok != gok || ok && int64(got.Count) != en.Data["http_req_cnt"] {
				diff = fmt.Sprintf("node %s: store %d entries (key %d), HAProxy %d (key %d)", n.Name, rep.Entries,
					got.Count, len(tb.Entries), en.Data["http_req_cnt"])
				break
			}
		}
		want := 0
		for _, n := range e.nodes {
			want += e.l.Responder.Count(lab.Observation{Node: n.Name, Listener: "lab", Key: k.String()})
		}
		tot, err := aggregate.Count(e.d.snap, lab.LabTable, k)
		if diff == "" && (err != nil || tot.Sum != uint64(want)) {
			diff = fmt.Sprintf("total %d (%v), responder %d", tot.Sum, err, want)
		}
		if diff == "" {
			e.t.Logf("%s: store equals HAProxy on every node; %s total %d = responder", what, client, tot.Sum)
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: %s", what, diff)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// sessionsOf returns each node's current session number.
func (e *tlsE2E) sessionsOf() map[string]uint64 {
	out := map[string]uint64{}
	for _, st := range e.d.m.Status() {
		out[st.Name] = st.Session
	}
	return out
}

// TestLiveTLSSmoke runs the narrow end-to-end path over mutual TLS on
// stock HAProxy, once with the daemon dialing the nodes and once with the
// nodes dialing the daemon: input counts reach the daemon exactly, the
// aggregate output and lease reach both nodes and enforce, quiet sessions
// stay up on heartbeats alone across more than the idle timeout, and a
// dropped session reconnects, resynchronizes, and regains authority.
func TestLiveTLSSmoke(t *testing.T) {
	for _, c := range []struct {
		name string
		mode tlsMode
		dir  peersession.Direction
	}{{"daemon dials", tlsDial, peersession.Outbound}, {"nodes dial", tlsListen, peersession.Inbound}} {
		t.Run(c.name, func(t *testing.T) {
			e := startTLSE2E(t, lab.Options{}, c.mode, nil)
			e.start()
			e.waitAllLeased()
			for _, st := range e.d.m.Status() {
				if !st.Up || st.Direction != c.dir {
					t.Fatalf("source %s: %+v, want an established %v session", st.Name, st, c.dir)
				}
			}
			const client = "2001:db8:7a5::1"
			e.sendTo(e.a, client, 7)
			e.sendTo(e.b, client, 5)
			e.checkCounts("input", client)
			// Output: both nodes read the aggregate of both inputs under
			// the lease.
			deadline := time.Now().Add(5 * time.Second)
			for {
				pa, pb := e.probe(e.a, client), e.probe(e.b, client)
				if pa.Aggregate() && pb.Aggregate() && pa.Rate == 12 && pb.Rate == 12 {
					t.Logf("output: aggregate rate 12 under authority on both nodes")
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("output never reached both nodes: %+v %+v", pa, pb)
				}
				time.Sleep(20 * time.Millisecond)
			}

			// Heartbeats: quiet for longer than the idle timeout (10 s)
			// and HAProxy's 5 s liveness window; every session and the
			// lease survive.
			before := e.sessionsOf()
			quietUntil := time.Now().Add(12 * time.Second)
			checks := 0
			for time.Now().Before(quietUntil) {
				if r := e.d.snap.Roster(); !r.Ready || !e.d.pub.Stats().Leased {
					t.Fatalf("quiet sessions lost readiness or the lease: %+v", r)
				}
				checks++
				time.Sleep(100 * time.Millisecond)
			}
			if after := e.sessionsOf(); fmt.Sprint(after) != fmt.Sprint(before) {
				t.Fatalf("sessions changed while quiet: %v -> %v", before, after)
			}
			for _, st := range e.d.m.Status() {
				if st.Stats.RxHeartbeats == 0 {
					t.Errorf("source %s: no heartbeat read: %+v", st.Name, st.Stats)
				}
			}
			t.Logf("quiet 12 s: sessions %v unchanged, roster ready and lease held at %d checks", before, checks)

			// Reconnect: the dropped session comes back through the
			// ordinary path and resynchronizes without double counting.
			if !e.d.m.Disconnect("a") {
				t.Fatal("a had no session")
			}
			e.sendTo(e.a, client, 1)
			e.waitSource("a", "a new ready session", 10*time.Second, func(r snapshot.SourceReport) bool {
				return r.Session > before["a"] && r.State == snapshot.Ready
			})
			e.checkCounts("after reconnecting", client)
			e.waitAllLeased()
			if st := status(t, e.e2e, "a"); st.Direction != c.dir {
				t.Errorf("reconnected a: %+v", st)
			}
		})
	}
}

// TestLiveTLSRejection runs four nodes over mutual TLS in both
// directions, three of them with a certificate the daemon must refuse: b
// presents a's valid certificate (a trusted certificate claiming another
// source), c one from an untrusted CA, and d an expired one. The daemon
// refuses each in both directions while a stays ready and the roster and
// lease stay unavailable; a trusted certificate cannot take over a's
// session. Replacing the three certificates and restarting those nodes
// brings them up through the ordinary recovery path.
func TestLiveTLSRejection(t *testing.T) {
	var aLeaf *peertlstest.Leaf
	e := startTLSE2E(t, lab.Options{Nodes: []string{"a", "b", "c", "d"}, Restartable: true}, tlsBoth,
		func(set *peertlstest.Set) {
			var err error
			if aLeaf, err = set.IssueSource("a"); err != nil {
				t.Fatal(err)
			}
			rogue, err := peertlstest.NewAuthority("rogue")
			if err != nil {
				t.Fatal(err)
			}
			cLeaf, err := rogue.Issue([]string{set.Identities["c"]}, peertlstest.LeafOptions{})
			if err != nil {
				t.Fatal(err)
			}
			dLeaf, err := set.SourceCA["d"].Expired([]string{set.Identities["d"]})
			if err != nil {
				t.Fatal(err)
			}
			for name, l := range map[string]*peertlstest.Leaf{"b": aLeaf, "c": cLeaf, "d": dLeaf} {
				if err := set.WriteSource(name, l); err != nil {
					t.Fatal(err)
				}
			}
		})
	e.start()
	e.waitSource("a", "ready", 15*time.Second, func(r snapshot.SourceReport) bool { return r.State == snapshot.Ready })
	aSession := e.sessionsOf()["a"]

	// For 6 s: a stays up in one session and ready, the others never get
	// a session, the roster is not ready, and no lease or authority
	// appears anywhere.
	const client = "2001:db8:7a6::1"
	e.sendTo(e.a, client, 3)
	until := time.Now().Add(6 * time.Second)
	checks := 0
	for time.Now().Before(until) {
		r := e.d.snap.Roster()
		if r.Ready || e.d.pub.Stats().Leased || e.d.pub.Stats().Leases != 0 {
			t.Fatalf("authority with refused sources: %+v %+v", r, e.d.pub.Stats())
		}
		for _, src := range r.Sources {
			switch {
			case src.Name == "a" && (src.State != snapshot.Ready || src.Session != aSession):
				t.Fatalf("a disturbed: %+v", src)
			case src.Name != "a" && src.Session != 0:
				t.Fatalf("source %s got a session: %+v", src.Name, src)
			}
		}
		if p := e.probe(e.a, client); liveMarker(p) || p.Aggregate() {
			t.Fatalf("node a saw authority: %+v", p)
		}
		checks++
		time.Sleep(100 * time.Millisecond)
	}
	e.checkCounts("a alone", client)

	// The daemon's reasons, outbound (its last error per source) and
	// inbound (its log).
	for name, want := range map[string]string{
		"b": "certificate is valid for " + e.set.Identities["a"] + ", not " + e.set.Identities["b"],
		"c": "certificate signed by unknown authority",
		"d": "certificate has expired",
	} {
		err := status(t, e.e2e, name).LastErr
		if !errors.Is(err, sources.ErrTLS) || !strings.Contains(err.Error(), want) {
			t.Errorf("source %s: last error %v, want a refused TLS handshake (%s)", name, err, want)
		}
	}
	logs := e.errOut.String()
	for _, want := range []string{
		`certificate identifies source \"a\", not \"b\"`,
		"certificate signed by unknown authority",
		"certificate has expired",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("daemon log lacks an inbound refusal %q", want)
		}
	}
	t.Logf("6 s with b, c, d refused (%d checks): a ready in session %d throughout, roster not ready, no lease",
		checks, aSession)

	// A trusted certificate (a valid one for b, from b's CA) cannot
	// replace a's session by naming a in its hello.
	bLeaf, err := e.set.IssueSource("b")
	if err != nil {
		t.Fatal(err)
	}
	if code, err := daemonHello(e.addr, e.set, bLeaf, "a"); code != peerwire.StatusUnknownPeer {
		t.Fatalf("b's certificate claiming a: status %d, %v; want 504", code, err)
	}
	if code, err := daemonHello(e.addr, e.set, aLeaf, "b"); code != peerwire.StatusUnknownPeer {
		t.Fatalf("a's certificate claiming b: status %d, %v; want 504", code, err)
	}
	if st := status(t, e.e2e, "a"); !st.Up || st.Session != aSession {
		t.Fatalf("a after impersonation attempts: %+v", st)
	}

	// Certificate replacement: valid certificates for b, c, d, picked up
	// by restarting those nodes; the ordinary path brings them up.
	for _, name := range []string{"b", "c", "d"} {
		l, err := e.set.IssueSource(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.set.WriteSource(name, l); err != nil {
			t.Fatal(err)
		}
		if err := e.l.Node(name).Restart(context.Background(), false); err != nil {
			t.Fatal(err)
		}
	}
	replaced := time.Now()
	e.waitAllLeased()
	t.Logf("after replacing b, c, d and restarting them: authority on every node %v later",
		time.Since(replaced).Round(time.Millisecond))
	for _, n := range e.nodes[1:] {
		e.sendTo(n, client, 2)
	}
	e.checkCounts("after replacement", client)
	if st := status(t, e.e2e, "a"); st.Session != aSession {
		t.Errorf("a's session changed: %+v", st)
	}
	for _, src := range e.d.snap.Roster().Sources {
		if src.Loss.Absent+src.Loss.Recreated != 0 {
			t.Errorf("source %s reports lost history: %+v", src.Name, src.Loss)
		}
	}
}

// daemonHello connects to the daemon at addr as a source presenting cert,
// sends a hello naming sender, and returns the status code (0 if none).
func daemonHello(addr string, set *peertlstest.Set, cert *peertlstest.Leaf, sender string) (peerwire.StatusCode, error) {
	kp, err := tls.X509KeyPair(cert.CertPEM, cert.KeyPEM)
	if err != nil {
		return 0, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(set.AggCA.Cert)
	return peersHello(addr, &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: set.AggIdentity, Certificates: []tls.Certificate{kp},
	}, "agg", sender)
}

// peersHello dials addr (over TLS unless cfg is nil), sends a peers hello
// from sender to remote, and returns the status the peer answers, or 0
// and the error when the connection ends without one.
func peersHello(addr string, cfg *tls.Config, remote, sender string) (peerwire.StatusCode, error) {
	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if cfg != nil {
		tc := tls.Client(conn, cfg)
		if herr := tc.HandshakeContext(context.Background()); herr != nil {
			return 0, herr
		}
		conn = tc
	}
	b, err := peerwire.AppendHello(nil, peerwire.Hello{
		Version: peerwire.ProtocolVersion, RemotePeer: remote,
		LocalPeer: sender, PID: 1, RelativePID: 1,
	})
	if err != nil {
		return 0, err
	}
	if _, werr := conn.Write(b); werr != nil {
		return 0, werr
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return 0, err
	}
	return peerwire.ParseStatusLine([]byte(strings.TrimSuffix(line, "\n")))
}

// TestLiveTLSHAProxyRejects checks the HAProxy side of the policy on
// stock HAProxy: a node's peers bind accepts an "agg" hello only over TLS
// with a client certificate from a CA it trusts (the aggregator's, or its
// own); a node refuses a daemon whose certificate is from no CA it trusts
// in both directions, and one with the wrong name when the node dials it
// ("verifyhost"). Two outcomes are measured, not refused: a node's own
// CA vouches for the aggregator to that node alone, and a node's bind
// checks the CA, not the name.
func TestLiveTLSHAProxyRejects(t *testing.T) {
	e := startTLSE2E(t, lab.Options{}, tlsDial, nil)
	aRoots := x509.NewCertPool()
	aRoots.AddCert(e.set.SourceCA["a"].Cert)
	clientCfg := func(l *peertlstest.Leaf) *tls.Config {
		cfg := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: aRoots, ServerName: e.set.Identities["a"]}
		if l != nil {
			kp, err := tls.X509KeyPair(l.CertPEM, l.KeyPEM)
			if err != nil {
				t.Fatal(err)
			}
			cfg.Certificates = []tls.Certificate{kp}
		}
		return cfg
	}
	issue := func(ca *peertlstest.Authority, name string) *peertlstest.Leaf {
		l, err := ca.Issue([]string{name}, peertlstest.LeafOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	rogue, err := peertlstest.NewAuthority("rogue")
	if err != nil {
		t.Fatal(err)
	}
	expired, err := e.set.AggCA.Expired([]string{e.set.AggIdentity})
	if err != nil {
		t.Fatal(err)
	}
	// Go clients claiming to be the aggregator at node a's bind.
	for _, c := range []struct {
		name string
		cfg  *tls.Config
		ok   bool
	}{
		{"plaintext", nil, false},
		{"no client certificate", clientCfg(nil), false},
		{"b's certificate (b's CA)", clientCfg(issue(e.set.SourceCA["b"], e.set.Identities["b"])), false},
		{"b's CA, aggregator name", clientCfg(issue(e.set.SourceCA["b"], e.set.AggIdentity)), false},
		{"untrusted CA", clientCfg(issue(rogue, e.set.AggIdentity)), false},
		{"expired aggregator certificate", clientCfg(expired), false},
		{"valid aggregator certificate", clientCfg(issue(e.set.AggCA, e.set.AggIdentity)), true},
	} {
		code, err := peersHello(e.a.PeersAddr, c.cfg, "a", "agg")
		if got := code == peerwire.StatusSucceeded; got != c.ok {
			t.Errorf("hello as agg to node a, %s: status %d, %v; want accepted %v", c.name, code, err, c.ok)
		}
		t.Logf("node a's bind, %s: status %d, %v", c.name, code, err)
	}

	// The daemon with a certificate HAProxy must refuse, in both
	// directions.
	e.mode = tlsBoth
	dir := t.TempDir()
	write := func(name string, l *peertlstest.Leaf) (string, string) {
		cert, key := dir+"/"+name+".crt", dir+"/"+name+".key"
		if err := peertlstest.WriteFile(cert, l.CertPEM); err != nil {
			t.Fatal(err)
		}
		if err := peertlstest.WriteFile(key, l.KeyPEM); err != nil {
			t.Fatal(err)
		}
		return cert, key
	}
	// run launches the daemon with cert and key for 4 s and requires
	// exactly the sources in wantUp to have had a session.
	run := func(what string, cert, key string, mode tlsMode, wantUp ...string) {
		t.Helper()
		e.mode = mode
		e.writeDaemonConfig(cert, key)
		logFrom := len(e.errOut.String())
		e.launchTLS()
		time.Sleep(4 * time.Second)
		if mode == tlsListen {
			// Positive evidence that the nodes dialed and refused the
			// daemon, rather than never trying.
			if n := strings.Count(e.errOut.String()[logFrom:], "inbound TLS handshake refused"); n == 0 {
				t.Errorf("%s: no refused inbound handshake logged", what)
			} else {
				t.Logf("%s: %d inbound handshakes refused by the nodes", what, n)
			}
		}
		var up []string
		for _, st := range e.d.m.Status() {
			if st.Session > 0 {
				up = append(up, st.Name)
			}
			t.Logf("%s: source %s sessions %d, last error %v", what, st.Name, st.Session, st.LastErr)
		}
		if !slices.Equal(up, wantUp) {
			t.Errorf("%s: sources with a session %q, want %q", what, up, wantUp)
		}
		e.stop()
		if e.held == nil {
			// Take the address back from the stopped daemon, so that a
			// dial-only run's nodes keep being refused there.
			var lc net.ListenConfig
			ln, err := lc.Listen(context.Background(), "tcp4", e.addr)
			if err != nil {
				t.Fatal(err)
			}
			e.hold(ln)
		}
	}
	cert, key := write("rogue", issue(rogue, e.set.AggIdentity))
	run("daemon certificate from an untrusted CA, both directions", cert, key, tlsBoth)
	// A node trusts its own CA (for its reload handover), so a
	// certificate from a's CA is accepted by node a only: one source's
	// CA can never vouch for the aggregator to another source.
	cert, key = write("a-ca", issue(e.set.SourceCA["a"], e.set.AggIdentity))
	run("daemon certificate from a's CA, both directions", cert, key, tlsBoth, "a")
	cert, key = write("wrong-name", issue(e.set.AggCA, "other."+peertlstest.Domain))
	run("aggregator CA, wrong name, nodes dial", cert, key, tlsListen)
	run("aggregator CA, wrong name, daemon dials (bind checks the CA only)", cert, key, tlsDial, "a", "b")
}

// TestLiveTLSReplacement replaces certificates on a running deployment
// with nodes in master-worker mode dialing the daemon: a node's new
// certificate is picked up by a stock reload, whose handover between the
// old and new worker also runs over TLS, without losing input continuity;
// the daemon's new certificate is picked up by restarting it, which
// recovers every source from a full resync (phase 11).
func TestLiveTLSReplacement(t *testing.T) {
	e := startTLSE2E(t, lab.Options{MasterWorker: true}, tlsListen, nil)
	e.start()
	e.waitAllLeased()
	const client = "2001:db8:7a7::1"
	e.sendTo(e.a, client, 4)
	e.sendTo(e.b, client, 6)
	e.checkCounts("before replacement", client)

	// Node a: new certificate, stock reload.
	newA, err := e.set.IssueSource("a")
	if err != nil {
		t.Fatal(err)
	}
	if werr := e.set.WriteSource("a", newA); werr != nil {
		t.Fatal(werr)
	}
	before := e.sessionsOf()
	if rerr := e.a.Reload(context.Background()); rerr != nil {
		t.Fatal(rerr)
	}
	e.waitSource("a", "a new ready session", 15*time.Second, func(r snapshot.SourceReport) bool {
		return r.Session > before["a"] && r.State == snapshot.Ready
	})
	if got := loadedSerial(t, e.a, e.set.SourceCert("a")); got.Cmp(newA.Cert.SerialNumber) != 0 {
		t.Fatalf("node a's new worker serves serial %X, want the new certificate's %X", got, newA.Cert.SerialNumber)
	}
	e.checkCounts("after node a's reload with a new certificate", client)
	if r, _ := e.d.snap.Source("a"); r.Loss.Absent+r.Loss.Recreated != 0 || r.Released != 0 {
		t.Fatalf("node a's reload lost history: %+v", r)
	}
	e.waitAllLeased()
	t.Logf("node a reloaded with serial %X: session %d -> %d, counts kept", newA.Cert.SerialNumber, before["a"],
		e.sessionsOf()["a"])

	// The daemon: new certificate, restart.
	newAgg, err := e.set.AggCA.Issue([]string{e.set.AggIdentity}, peertlstest.LeafOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if werr := e.set.WriteAgg(newAgg); werr != nil {
		t.Fatal(werr)
	}
	e.stop()
	restarted := time.Now()
	e.start()
	e.waitAllLeased()
	e.checkCounts("after the daemon's restart with a new certificate", client)
	bLeaf, err := e.set.IssueSource("b")
	if err != nil {
		t.Fatal(err)
	}
	served := daemonCertificate(t, e.addr, e.set, bLeaf)
	if served.SerialNumber.Cmp(newAgg.Cert.SerialNumber) != 0 {
		t.Fatalf("daemon serves serial %X, want %X", served.SerialNumber, newAgg.Cert.SerialNumber)
	}
	t.Logf("daemon restarted with serial %X: authority back %v after the restart", newAgg.Cert.SerialNumber,
		time.Since(restarted).Round(time.Millisecond))
	for _, n := range []*lab.Node{e.a, e.b} {
		if s := e.send(n, client); s.r.Status != http.StatusOK {
			t.Fatalf("node %s: %+v", n.Name, s.r)
		}
	}
	e.checkCounts("final", client)
}

// loadedSerial returns the serial number of the certificate file path as
// node n's current process loaded it ("show ssl cert").
func loadedSerial(t *testing.T, n *lab.Node, path string) *big.Int {
	t.Helper()
	out, err := n.Runtime(context.Background(), "show ssl cert "+path)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(out, "\n") {
		if v, ok := strings.CutPrefix(line, "Serial: "); ok {
			s, ok := new(big.Int).SetString(strings.TrimSpace(v), 16)
			if !ok {
				t.Fatalf("serial %q", v)
			}
			return s
		}
	}
	t.Fatalf("no serial in:\n%s", out)
	return nil
}

// daemonCertificate completes a TLS handshake with the daemon as a source
// and returns the certificate it served; it sends no hello.
func daemonCertificate(t *testing.T, addr string, set *peertlstest.Set, cert *peertlstest.Leaf) *x509.Certificate {
	t.Helper()
	kp, err := tls.X509KeyPair(cert.CertPEM, cert.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(set.AggCA.Cert)
	d := tls.Dialer{Config: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: set.AggIdentity, Certificates: []tls.Certificate{kp},
	}}
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	tc, ok := conn.(*tls.Conn)
	if !ok {
		t.Fatalf("connection %T", conn)
	}
	certs := tc.ConnectionState().PeerCertificates
	if !slices.ContainsFunc(certs, func(c *x509.Certificate) bool { return c.VerifyHostname(set.AggIdentity) == nil }) {
		t.Fatal("daemon certificate lacks its identity")
	}
	return certs[0]
}
