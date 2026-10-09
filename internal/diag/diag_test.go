package diag_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/diag"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

const labConfig = `{"local_peer": "agg", "insecure_plaintext_loopback_lab": true, "listen": "127.0.0.1:0",
	"sources": [{"name": "a"}, {"name": "b"}],
	"tables": [{"name": "t_in", "period": "10s"}],
	"outputs": [{"name": "t_out", "kind": "aggregate", "input": "t_in", "expire": "30s"},
		{"name": "t_meta", "kind": "metadata", "expire": "2s"}]}`

// fakeSource is what the fake manager reports for one source.
type fakeSource struct {
	session uint64
	up      bool
	// beat makes every read report a message just read (heartbeats);
	// renew makes it report a live marker renewed now.
	beat, renew bool
	lastRx      time.Time
	leaseUntil  time.Time
	queued      int64
	lastErr     error
}

// rig drives a real snapshot store, publisher, and collector with a fake
// clock and a fake session manager.
type rig struct {
	t     *testing.T
	cfg   config.Config
	mu    sync.Mutex
	now   time.Time
	srcs  map[string]*fakeSource
	snap  *snapshot.Store
	pub   *publish.Publisher
	c     *diag.Collector
	apply func(sources.Event) error
}

var inDef = peermsg.Definition{
	Name: "t_in", KeyType: peermsg.KeyTypeIPv6, Expiry: 30000,
	Fields: []peermsg.Field{{Type: peermsg.DataHTTPReqCnt}, {Type: peermsg.DataHTTPReqRate, Period: 10000}},
}

func newRig(t *testing.T, doc string) *rig {
	t.Helper()
	return newRigWith(t, doc, nil)
}

// newRigWith is newRig with the publisher's options adjusted.
func newRigWith(t *testing.T, doc string, adjust func(*publish.Options)) *rig {
	t.Helper()
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, cfg: cfg, now: time.Now(), srcs: map[string]*fakeSource{}}
	for _, s := range cfg.Sources {
		r.srcs[s.Name] = &fakeSource{}
	}
	opts := snapshot.OptionsFrom(cfg)
	opts.Now = r.clock
	if r.snap, err = snapshot.New(opts); err != nil {
		t.Fatal(err)
	}
	out, err := output.NewStore(cfg.OutputTables(), output.StoreOptions{MaxKeys: cfg.MaxPublishedKeys})
	if err != nil {
		t.Fatal(err)
	}
	var routes []publish.Route
	for _, o := range cfg.Outputs {
		if o.Kind == output.KindAggregate {
			routes = append(routes, publish.Route{Input: o.Input, Output: o.Name})
		}
	}
	apply := r.snap.Apply
	if len(routes) > 0 {
		popts := publish.Options{Snapshot: r.snap, Output: out, Routes: routes, Status: r.status, Now: r.clock}
		if adjust != nil {
			adjust(&popts)
		}
		r.pub, err = publish.New(popts)
		if err != nil {
			t.Fatal(err)
		}
		apply = r.pub.Apply
	}
	r.c = diag.New(diag.Options{
		Config: cfg, Snapshot: r.snap, Publisher: r.pub, Sources: r.status, Now: r.clock,
		Refused:    func() sources.Refused { return sources.Refused{TLS: 3} },
		EventQueue: func() (int, int) { return 2, cfg.EventQueue },
	})
	r.apply = r.c.Apply(apply)
	r.c.Tick()
	return r
}

func (r *rig) clock() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

func (r *rig) advance(d time.Duration) {
	r.mu.Lock()
	r.now = r.now.Add(d)
	r.mu.Unlock()
	r.c.Tick()
}

// status is the fake sources.Manager.Status.
func (r *rig) status() []sources.SourceStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []sources.SourceStatus
	for _, s := range r.cfg.Sources {
		f := r.srcs[s.Name]
		if f.beat {
			f.lastRx = r.now
		}
		if f.renew {
			f.leaseUntil = r.now.Add(2 * time.Second)
		}
		st := sources.SourceStatus{Name: s.Name, Session: f.session, Up: f.up, LastErr: f.lastErr}
		if f.up {
			st.Direction = peersession.Inbound
			st.Stats = peersession.Stats{
				LastRx: f.lastRx, LiveMarker: !f.leaseUntil.IsZero(), LeaseUntil: f.leaseUntil, OutQueued: f.queued,
				MaxOutQueued: f.queued,
			}
			for i, o := range r.cfg.Outputs {
				st.Stats.Outputs = append(st.Stats.Outputs, peersession.OutputStats{
					Table: o.Name, SourceID: peermsg.RemoteTableID(i + 1),
				})
			}
		}
		out = append(out, st)
	}
	return out
}

func (r *rig) send(src string, body peersession.Event) error {
	r.mu.Lock()
	n := r.srcs[src].session
	r.mu.Unlock()
	return r.apply(sources.Event{Source: src, Session: n, Body: body})
}

func (r *rig) must(src string, body peersession.Event) {
	r.t.Helper()
	if err := r.send(src, body); err != nil {
		r.t.Fatalf("%s %T: %v", src, body, err)
	}
}

// up starts a new session of src that heartbeats and receives markers.
func (r *rig) up(src string) {
	r.t.Helper()
	r.mu.Lock()
	f := r.srcs[src]
	f.session++
	f.up, f.beat, f.renew, f.queued = true, true, true, 0
	r.mu.Unlock()
	r.must(src, peersession.SessionUp{Direction: peersession.Inbound, At: r.clock()})
}

// down ends src's session with err.
func (r *rig) down(src string, err error) {
	r.t.Helper()
	r.mu.Lock()
	f := r.srcs[src]
	f.up, f.beat, f.renew, f.lastErr, f.leaseUntil = false, false, false, err, time.Time{}
	r.mu.Unlock()
	r.must(src, peersession.SessionDown{Err: err, At: r.clock()})
}

func (r *rig) define(src string, def peermsg.Definition) error {
	return r.send(src, peersession.TableDefined{ID: 1, Definition: def, Received: r.clock()})
}

// finish answers src's resync "finished" and lets the settle window
// pass.
func (r *rig) finish(src string) {
	r.t.Helper()
	r.must(src, peersession.SyncFinished{Received: r.clock()})
	r.advance(snapshot.TeachSettle)
}

func key(i int) peermsg.Key {
	k, _ := peermsg.KeyFromAddr(netip.AddrFrom16([16]byte{
		0x20, 0x01, 0x0d, 0xb8, 12: byte(i >> 24), byte(i >> 16),
		byte(i >> 8), byte(i),
	}))
	return k
}

// update delivers source a's count for k in its current session.
func (r *rig) update(k peermsg.Key, count uint32) {
	r.t.Helper()
	r.must("a", peersession.EntryUpdated{ID: 1, Table: "t_in", Expiry: inDef.Expiry, Update: peermsg.Update{
		ID: 1, ExplicitID: true, Key: k, Received: r.clock(), Values: []peermsg.Value{
			{Type: peermsg.DataHTTPReqCnt, Uint: count},
			{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Curr: count}},
		},
	}})
}

// ready brings every source up, defined, and synchronized, and runs a
// publisher pass.
func (r *rig) ready() {
	r.t.Helper()
	for _, s := range r.cfg.Sources {
		r.up(s.Name)
		if err := r.define(s.Name, inDef); err != nil {
			r.t.Fatal(err)
		}
		r.finish(s.Name)
	}
	r.pass()
}

func (r *rig) pass() {
	if r.pub != nil {
		r.pub.Pass()
	}
}

func (r *rig) source(st diag.Status, name string) diag.SourceStatus {
	r.t.Helper()
	for _, s := range st.Sources {
		if s.Name == name {
			return s
		}
	}
	r.t.Fatalf("no source %s in status", name)
	return diag.SourceStatus{}
}

// TestIdleHealthyStaysReady: sources that only heartbeat for a minute
// (twelve health timeouts) stay Ready and healthy with zero entry
// updates, and every destination stays ready under a held lease.
func TestIdleHealthyStaysReady(t *testing.T) {
	r := newRig(t, labConfig)
	r.ready()
	for range 60 {
		r.advance(time.Second)
		r.pass()
	}
	st := r.c.Status()
	if !st.Live || !st.RosterReady || st.Authority == nil || !st.Authority.Leased ||
		st.Authority.Reason != publish.ReasonLeased {
		t.Fatalf("idle roster: %+v authority %+v", st, st.Authority)
	}
	for _, s := range st.Sources {
		if s.State != "ready" || s.Reason != snapshot.CauseReady || !s.Healthy || s.Counters.Accepted != 0 ||
			s.Entries != 0 || s.Destination == nil || !s.Destination.Ready ||
			s.Destination.Reason != diag.DestReady {
			t.Errorf("idle source %s: %+v destination %+v", s.Name, s, s.Destination)
		}
	}
	m := metricsText(t, r.c)
	for _, want := range []string{
		`htad_source_state{source="a",state="ready"} 1`,
		`htad_source_healthy{source="b"} 1`,
		`htad_source_updates_total{source="a",result="accepted"} 0`,
		`htad_destination_ready{source="a"} 1`,
		`htad_authority_leased 1`,
		`htad_roster_ready 1`,
		`htad_live 1`,
	} {
		if !strings.Contains(m, want+"\n") {
			t.Errorf("metrics lack %q", want)
		}
	}
}

// TestDistinctReasons drives a source through a restart, a partition,
// a bad schema, and a slow destination, and requires each to leave a
// different reason code combination, while the other source and (for a
// slow destination) authority stay unaffected.
func TestDistinctReasons(t *testing.T) {
	type codes struct {
		state snapshot.Cause
		end   diag.Reason
		dest  diag.Reason
	}
	seen := map[codes]string{}
	record := func(t *testing.T, r *rig, what string) codes {
		t.Helper()
		s := r.source(r.c.Status(), "a")
		c := codes{state: s.Reason, dest: s.Destination.Reason, end: diag.EndNone}
		if s.LastError != nil {
			c.end = s.LastError.Reason
		}
		if prev, dup := seen[c]; dup {
			t.Fatalf("%s and %s have the same reasons %+v", what, prev, c)
		}
		seen[c] = what
		t.Logf("%s: %+v (%s)", what, c, s.Detail)
		return c
	}

	t.Run("restart", func(t *testing.T) {
		r := newRig(t, labConfig)
		r.ready()
		r.update(key(1), 10)
		r.down("a", fmt.Errorf("%w: end of stream", peersession.ErrClosed))
		r.pass()
		st := r.c.Status()
		a, b := r.source(st, "a"), r.source(st, "b")
		if a.Reason != snapshot.CauseNoSession || a.SessionEnds[diag.EndClosed] != 1 ||
			a.Destination.Reason != diag.DestNoSession || b.Destination.Reason != diag.DestRevoked ||
			st.Authority.Reason != publish.ReasonSourcesNotReady {
			t.Fatalf("after the source closed: a %+v b %+v authority %+v", a, b.Destination, st.Authority)
		}
		record(t, r, "restart: down")
		// The restarted source no longer has the key: lost history.
		r.advance(time.Second)
		r.up("a")
		if err := r.define("a", inDef); err != nil {
			t.Fatal(err)
		}
		r.finish("a")
		r.pass()
		if c := record(t, r, "restart: reconnected"); c.state != snapshot.CauseHistoryLost {
			t.Fatalf("reconnected empty: %+v", c)
		}
		m := metricsText(t, r.c)
		for _, want := range []string{
			`htad_source_sessions_total{source="a"} 2`,
			`htad_source_session_ends_total{source="a",reason="closed"} 1`,
			`htad_source_lost_history_total{source="a",kind="absent"} 1`,
			`htad_source_reason{source="a",reason="history_lost"} 1`,
		} {
			if !strings.Contains(m, want+"\n") {
				t.Errorf("metrics lack %q", want)
			}
		}
	})

	t.Run("partition", func(t *testing.T) {
		r := newRig(t, labConfig)
		r.ready()
		r.mu.Lock()
		r.srcs["a"].beat, r.srcs["a"].renew = false, false
		r.mu.Unlock()
		r.advance(6 * time.Second)
		r.pass()
		a := r.source(r.c.Status(), "a")
		if a.Reason != snapshot.CauseUnhealthy || a.Healthy {
			t.Fatalf("silent source: %+v", a)
		}
		record(t, r, "partition: silent")
		r.down("a", fmt.Errorf("%w: no message for 10s", peersession.ErrIdle))
		if c := record(t, r, "partition: idle timeout"); c.end != diag.EndIdle {
			t.Fatalf("idle end: %+v", c)
		}
	})

	t.Run("bad schema", func(t *testing.T) {
		r := newRig(t, labConfig)
		r.ready()
		r.down("a", fmt.Errorf("%w: end of stream", peersession.ErrClosed))
		r.up("a")
		bad := inDef
		bad.Fields = []peermsg.Field{{Type: peermsg.DataHTTPReqCnt}, {Type: peermsg.DataHTTPReqRate, Period: 60000}}
		err := r.define("a", bad)
		if err == nil {
			t.Fatal("mismatched definition accepted")
		}
		r.down("a", fmt.Errorf("%w: definition of t_in: %w", peersession.ErrEventRejected, err))
		r.pass()
		st := r.c.Status()
		a := r.source(st, "a")
		if a.Reason != snapshot.CauseSchema || a.Rejected[diag.RejectSchema] != 1 || !a.Tables[0].Rejected {
			t.Fatalf("bad schema: %+v", a)
		}
		if c := record(t, r, "bad schema"); c.end != diag.EndSchema {
			t.Fatalf("schema end: %+v", c)
		}
		if m := metricsText(t, r.c); !strings.Contains(m,
			`htad_source_rejected_events_total{source="a",reason="schema"} 1`+"\n") ||
			!strings.Contains(m, `htad_source_table_rejected{source="a",table="t_in"} 1`+"\n") {
			t.Errorf("schema rejection not in metrics:\n%s", m)
		}
	})

	t.Run("slow destination", func(t *testing.T) {
		r := newRig(t, labConfig)
		r.ready()
		// a stops reading: its queue grows past the soft backlog and its
		// markers stop being renewed, so its last marker runs out.
		r.mu.Lock()
		r.srcs["a"].renew, r.srcs["a"].queued = false, peersession.SoftBacklog+1
		r.mu.Unlock()
		r.advance(3 * time.Second)
		r.pass()
		st := r.c.Status()
		a, b := r.source(st, "a"), r.source(st, "b")
		if a.Reason != snapshot.CauseReady || a.Destination.Ready || a.Destination.Reason != diag.DestBacklog ||
			a.Destination.LeaseRemainingMS != 0 || a.Destination.OutputQueuedBytes <= peersession.SoftBacklog {
			t.Fatalf("slow destination: %+v %+v", a, a.Destination)
		}
		if !b.Destination.Ready || !st.Authority.Leased {
			t.Fatalf("a slow destination affected b %+v or authority %+v", b.Destination, st.Authority)
		}
		record(t, r, "slow destination")
		// Once drained, the expired lease is the remaining reason.
		r.mu.Lock()
		r.srcs["a"].queued = 0
		r.mu.Unlock()
		if a := r.source(r.c.Status(), "a"); a.Destination.Reason != diag.DestExpired {
			t.Fatalf("drained without a new marker: %+v", a.Destination)
		}
		m := metricsText(t, r.c)
		for _, want := range []string{
			`htad_destination_reason{source="a",reason="lease_expired"} 1`,
			`htad_destination_lease_remaining_seconds{source="a"} 0`,
			`htad_destination_ready{source="b"} 1`,
		} {
			if !strings.Contains(m, want+"\n") {
				t.Errorf("metrics lack %q", want)
			}
		}
	})
}

// TestLeaseLapse: a pass that outlasts the lease cannot renew it, so the
// lease held before has run out; authority is reported lost (readiness
// 503, metric 0, revocation logged and counted), and the next renewal
// is logged as a new grant.
func TestLeaseLapse(t *testing.T) {
	var logs syncLog
	var slow atomic.Bool
	r := newRigWith(t, labConfig, func(o *publish.Options) {
		o.Lease, o.Renew = 20*time.Millisecond, 5*time.Millisecond
		o.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		inner := o.Status
		o.Status = func() []sources.SourceStatus {
			if slow.Load() {
				time.Sleep(60 * time.Millisecond)
			}
			return inner()
		}
	})
	h := r.c.Handler()
	r.ready()
	if w := get(t, h, http.MethodGet, diag.PathReady); w.Code != http.StatusOK {
		t.Fatalf("readyz when leased: %d %s", w.Code, w.Body)
	}
	revocations := r.pub.Stats().Revocations
	time.Sleep(10 * time.Millisecond) // the renewal is due; the lease still runs
	slow.Store(true)
	r.pass() // reads the sources for 60 ms: the 20 ms lease cannot be renewed
	slow.Store(false)
	st := r.pub.Stats()
	if st.Leased || st.Reason != publish.ReasonLeaseError || st.LeaseErrors != 1 ||
		st.Revocations != revocations+1 {
		t.Fatalf("publisher after the lapse: %+v", st)
	}
	w := get(t, h, http.MethodGet, diag.PathReady)
	var rd diag.Readiness
	if err := json.Unmarshal(w.Body.Bytes(), &rd); err != nil || w.Code != http.StatusServiceUnavailable ||
		rd.Ready || rd.Reason != string(publish.ReasonLeaseError) || !rd.RosterReady {
		t.Fatalf("readyz after the lapse: %d %s", w.Code, w.Body)
	}
	m := metricsText(t, r.c)
	for _, want := range []string{
		"htad_authority_leased 0", `htad_authority_reason{reason="lease_error"} 1`,
		"htad_authority_lease_remaining_seconds 0",
	} {
		if !strings.Contains(m, want+"\n") {
			t.Errorf("metrics lack %q", want)
		}
	}
	if a := r.c.Status().Authority; a.Leased || a.Reason != publish.ReasonLeaseError {
		t.Fatalf("status authority after the lapse: %+v", a)
	}
	if !strings.Contains(logs.String(), `msg="aggregate authority revoked" reason=lease_error`) {
		t.Fatalf("lapse not logged as a revocation:\n%s", logs.String())
	}
	r.pass()
	if !r.pub.Stats().Leased || !strings.Contains(logs.String(), "aggregate authority granted") ||
		strings.Count(logs.String(), "aggregate authority granted") != 2 {
		t.Fatalf("renewal after the lapse not a new grant:\n%s", logs.String())
	}
}

// TestStoppedPassesLapse: a publisher that stops passing while it holds
// the lease is not reported as holding authority once the lease runs out.
func TestStoppedPassesLapse(t *testing.T) {
	r := newRigWith(t, labConfig, func(o *publish.Options) {
		o.Lease, o.Renew = 20*time.Millisecond, 5*time.Millisecond
	})
	r.ready()
	if !r.c.Readiness().Ready {
		t.Fatal("not ready when leased")
	}
	time.Sleep(30 * time.Millisecond) // no pass: the lease runs out
	rd := r.c.Readiness()
	a := r.c.Status().Authority
	if rd.Ready || rd.Reason != string(publish.ReasonLeaseError) || a.Leased || a.LeaseRemainingMS != 0 {
		t.Fatalf("lapsed lease without passes: readiness %+v authority %+v", rd, a)
	}
	if d := r.source(r.c.Status(), "a").Destination; d.Ready || d.Reason != diag.DestRevoked {
		t.Fatalf("destination under a lapsed lease: %+v", d)
	}
}

// syncLog is a concurrency-safe log buffer.
type syncLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// TestCapacityWithholdsAuthority: a key beyond max_published_keys
// withholds authority with the capacity reason, while sources stay Ready.
func TestCapacityWithholdsAuthority(t *testing.T) {
	r := newRig(t, strings.Replace(labConfig, `"local_peer": "agg",`,
		`"local_peer": "agg", "max_published_keys": 1,`, 1))
	r.ready()
	r.update(key(1), 10)
	r.update(key(2), 10)
	r.pass()
	st := r.c.Status()
	if !st.RosterReady || st.Authority.Leased || st.Authority.Reason != publish.ReasonCapacity ||
		st.Authority.CapacityFailures == 0 {
		t.Fatalf("over capacity: roster %v authority %+v", st.RosterReady, st.Authority)
	}
	if a := r.source(st, "a"); a.Destination.Reason != diag.DestRevoked {
		t.Fatalf("destination under a withheld lease: %+v", a.Destination)
	}
	if m := metricsText(t, r.c); !strings.Contains(m, `htad_authority_reason{reason="capacity"} 1`+"\n") {
		t.Errorf("capacity reason not in metrics:\n%s", m)
	}
}

func metricsText(t *testing.T, c *diag.Collector) string {
	t.Helper()
	var b bytes.Buffer
	if err := c.WriteMetrics(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// series parses the text exposition into each series' name and labels.
type series struct {
	name   string
	labels map[string]string
}

func parseSeries(t *testing.T, text string) []series {
	t.Helper()
	var out []series
	for line := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		s := series{labels: map[string]string{}}
		head, _, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("malformed line %q", line)
		}
		name, rest, hasLabels := strings.Cut(head, "{")
		s.name = name
		if hasLabels {
			rest = strings.TrimSuffix(rest, "}")
			for kv := range strings.SplitSeq(rest, ",") {
				k, v, _ := strings.Cut(kv, "=")
				s.labels[k] = strings.Trim(v, `"`)
			}
		}
		out = append(out, s)
	}
	return out
}

// TestSeriesBound checks that the metric label set is fixed by the
// configuration: every label value is a configured source or table or a
// finite reason code, never a key, address, update ID, or session; the
// series count stays at SeriesBound through many keys and sessions.
func TestSeriesBound(t *testing.T) {
	doc := `{"local_peer": "agg", "insecure_plaintext_loopback_lab": true, "listen": "127.0.0.1:0",
		"sources": [{"name": "a"}, {"name": "b"}, {"name": "c\"q"}],
		"tables": [{"name": "t_in", "period": "10s"}, {"name": "t_in2", "period": "10s"}],
		"outputs": [{"name": "t_out", "kind": "aggregate", "input": "t_in", "expire": "30s"},
			{"name": "t_meta", "kind": "metadata", "expire": "2s"}]}`
	r := newRig(t, doc)
	allowed := map[string]map[string]bool{
		"source": {"a": true, "b": true, `c\"q`: true},
		"table":  {"t_in": true, "t_in2": true},
		"state":  {},
		"reason": {},
		"kind":   {"absent": true, "recreated": true},
		"result": {"accepted": true, "stale": true},
	}
	for _, s := range []snapshot.State{snapshot.Disconnected, snapshot.Syncing, snapshot.Ready, snapshot.Degraded} {
		allowed["state"][s.String()] = true
	}
	for _, c := range snapshot.Causes() {
		allowed["reason"][string(c)] = true
	}
	for _, rs := range [][]diag.Reason{
		diag.EndReasons(), diag.RejectReasons(), diag.DestReasons(), diag.RefusedReasons(),
	} {
		for _, x := range rs {
			allowed["reason"][string(x)] = true
		}
	}
	for _, x := range publish.Reasons() {
		allowed["reason"][string(x)] = true
	}
	check := func(what string) []series {
		t.Helper()
		ss := parseSeries(t, metricsText(t, r.c))
		if len(ss) > diag.SeriesBound(r.cfg) {
			t.Fatalf("%s: %d series, bound %d", what, len(ss), diag.SeriesBound(r.cfg))
		}
		ids := map[string]bool{}
		for _, s := range ss {
			id := s.name
			keys := make([]string, 0, len(s.labels))
			for k := range s.labels {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				v := s.labels[k]
				id += "," + k + "=" + v
				if k == "go_version" && s.name == "htad_build_info" {
					continue
				}
				vals, ok := allowed[k]
				if !ok || !vals[v] {
					t.Fatalf("%s: series %s has label %s=%q outside the configured and enumerated values", what,
						s.name, k, v)
				}
			}
			if ids[id] {
				t.Fatalf("%s: duplicate series %s", what, id)
			}
			ids[id] = true
		}
		return ss
	}
	r.c.SetCertificateNotAfter(time.Now().Add(time.Hour)) // as with TLS
	check("before any session")
	// Every source up with live markers: every optional series exists,
	// so the count equals the bound exactly.
	for _, s := range r.cfg.Sources {
		r.up(s.Name)
		if err := r.define(s.Name, inDef); err != nil {
			t.Fatal(err)
		}
		def2 := inDef
		def2.Name = "t_in2"
		if err := r.send(s.Name, peersession.TableDefined{ID: 2, Definition: def2, Received: r.clock()}); err != nil {
			t.Fatal(err)
		}
		r.finish(s.Name)
	}
	r.pass()
	full := check("all up")
	if len(full) != diag.SeriesBound(r.cfg) {
		t.Fatalf("all up: %d series, SeriesBound %d: update the per-scope counts in metrics.go", len(full),
			diag.SeriesBound(r.cfg))
	}
	// Thousands of distinct keys and many sessions change no label.
	for round := range 5 {
		for i := range 1000 {
			r.update(key(round*1000+i), uint32(i+1))
		}
		r.down("b", fmt.Errorf("%w: end of stream", peersession.ErrClosed))
		r.up("b")
		r.pass()
	}
	after := check("after 5000 keys and 5 sessions")
	if len(after) > len(full) {
		t.Fatalf("series grew from %d to %d with keys and sessions", len(full), len(after))
	}
	m := metricsText(t, r.c)
	if strings.Contains(m, "2001:db8") || strings.Contains(m, "session=") {
		t.Fatal("metrics carry a key or a session label")
	}
}

// TestStatusSecretsAndBounds: the status document and metrics carry no
// credential paths, keys, or table contents, and the status document
// stays within MaxStatusBytes for the largest configuration.
func TestStatusSecretsAndBounds(t *testing.T) {
	doc := `{"local_peer": "agg", "tls": {"cert_file": "/secret/htad.crt", "key_file": "/secret/htad.key",
		"ca_file": "/secret/ca.pem"}, "listen": "127.0.0.1:0",
		"sources": [{"name": "a", "identity": "a.peers.example"}, {"name": "b", "identity": "b.peers.example"}],
		"tables": [{"name": "t_in", "period": "10s"}],
		"outputs": [{"name": "t_out", "kind": "aggregate", "input": "t_in", "expire": "30s"},
			{"name": "t_meta", "kind": "metadata", "expire": "2s"}]}`
	r := newRig(t, doc)
	notAfter := time.Unix(2000000000, 0)
	r.c.SetCertificateNotAfter(notAfter)
	r.ready()
	for i := range 50 {
		r.update(key(i), 7)
	}
	r.pass()
	// Internal-inconsistency errors name no key: an update whose values
	// do not match the accepted definition (it degrades b and ends up in
	// /status and the logs), and the aggregate's refusals.
	err := r.send("b", peersession.EntryUpdated{ID: 1, Table: "t_in", Expiry: inDef.Expiry, Update: peermsg.Update{
		ID: 2, ExplicitID: true, Key: key(99), Received: r.clock(),
		Values: []peermsg.Value{{Type: peermsg.DataHTTPReqCnt, Uint: 1}},
	}})
	if err == nil {
		t.Fatal("mismatched update accepted")
	}
	r.down("b", fmt.Errorf("%w: update 2 of t_in: %w", peersession.ErrEventRejected, err))
	keyErrs := []error{err}
	for _, rt := range []aggregate.RateTotal{
		{Table: "t_in", Key: key(99), Complete: false},
		{Table: "t_in", Key: key(99), Complete: true, Sum: 1 << 40},
	} {
		_, aerr := rt.Authoritative()
		keyErrs = append(keyErrs, aerr)
	}
	_, aerr := aggregate.Total{Table: "t_in", Key: key(99), Sum: 1 << 40}.Uint32()
	keyErrs = append(keyErrs, aerr)
	for _, e := range keyErrs {
		if e == nil || strings.Contains(e.Error(), "2001:db8") {
			t.Fatalf("error %v names a key", e)
		}
	}
	b, err := diag.MarshalStatus(r.c.Status())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"reason": "schema"`) {
		t.Fatalf("mismatched update not reported:\n%s", b)
	}
	m := metricsText(t, r.c)
	for _, text := range []string{string(b), m} {
		for _, bad := range []string{"/secret", "PRIVATE KEY", "BEGIN", "2001:db8", "peers.example"} {
			if strings.Contains(text, bad) {
				t.Fatalf("diagnostics reveal %q", bad)
			}
		}
	}
	var st diag.Status
	if err = json.Unmarshal(b, &st); err != nil {
		t.Fatal(err)
	}
	if a := r.source(st, "a"); a.Entries != 50 || a.Counters.Accepted != 50 || st.InboundRefused[diag.RefusedTLS] != 3 ||
		st.CertificateNotAfter == nil || !st.CertificateNotAfter.Equal(notAfter) {
		t.Fatalf("status: %+v refused %v certificate %v", a, st.InboundRefused, st.CertificateNotAfter)
	}
	if !strings.Contains(m, "htad_tls_certificate_not_after_seconds 2e+09\n") {
		t.Errorf("certificate expiry not in metrics")
	}

	// The largest configuration: 64 sources and 64 input tables with
	// names long enough to fill most of a 1 MiB configuration file.
	long := func(prefix string, i, n int) string {
		return fmt.Sprintf("%s%0*d", prefix, n-len(prefix), i)
	}
	var srcs, tables []string
	for i := range config.MaxSources {
		srcs = append(srcs, fmt.Sprintf(`{"name": %q}`, long("s", i, 1024)))
	}
	for i := range config.MaxTables {
		tables = append(tables, fmt.Sprintf(`{"name": %q, "period": "10s"}`, long("t\"", i, 14000)))
	}
	big := fmt.Sprintf(`{"local_peer": "agg", "insecure_plaintext_loopback_lab": true, "listen": "127.0.0.1:0",
		"sources": [%s], "tables": [%s], "max_source_entries": 1, "max_session_tables": 64}`,
		strings.Join(srcs, ","), strings.Join(tables, ","))
	if len(big) > config.MaxFileSize {
		t.Fatalf("test configuration of %d bytes exceeds the file bound", len(big))
	}
	r = newRig(t, big)
	b, err = diag.MarshalStatus(r.c.Status())
	if err != nil {
		t.Fatal(err)
	}
	if len(b) > diag.MaxStatusBytes {
		t.Fatalf("status of %d bytes exceeds %d", len(b), diag.MaxStatusBytes)
	}
	if err := json.Unmarshal(b, &st); err != nil || !st.TablesOmitted || len(st.Sources) != config.MaxSources ||
		len(st.Tables) != config.MaxTables {
		t.Fatalf("largest status: %v omitted %v, %d sources, %d tables", err, st.TablesOmitted, len(st.Sources),
			len(st.Tables))
	}
	t.Logf("largest status: %d bytes; %d series bound", len(b), diag.SeriesBound(r.cfg))
}

// TestStatusTruncatesDetails: free-text details are bounded.
func TestStatusTruncatesDetails(t *testing.T) {
	r := newRig(t, labConfig)
	r.up("a")
	r.down("a", fmt.Errorf("%w: %s", peersession.ErrIO, strings.Repeat("é", 1000)))
	a := r.source(r.c.Status(), "a")
	if a.LastError == nil || len(a.LastError.Detail) > diag.MaxDetail || a.LastError.Reason != diag.EndIO ||
		!strings.HasSuffix(a.LastError.Detail, "...") {
		t.Fatalf("last error: %+v", a.LastError)
	}
}

// TestEndReason checks the classification of every error class.
func TestEndReason(t *testing.T) {
	rejected := func(cause error) error {
		return fmt.Errorf("%w: update 1 of t_in: %w", peersession.ErrEventRejected, cause)
	}
	for _, c := range []struct {
		err  error
		want diag.Reason
	}{
		{nil, diag.EndNone},
		{fmt.Errorf("%w: end of stream", peersession.ErrClosed), diag.EndClosed},
		{fmt.Errorf("%w: x", peersession.ErrPeerError), diag.EndPeerError},
		{fmt.Errorf("%w: read: reset", peersession.ErrIO), diag.EndIO},
		{fmt.Errorf("%w: 10s", peersession.ErrIdle), diag.EndIdle},
		{fmt.Errorf("%w: refused", sources.ErrDial), diag.EndDial},
		{fmt.Errorf("%w: handshake: bad certificate", sources.ErrTLS), diag.EndTLS},
		{fmt.Errorf("%w: status 502", peersession.ErrHandshake), diag.EndHandshake},
		{
			fmt.Errorf("%w: reading the status line: %w", peersession.ErrHandshake, fmt.Errorf("%w: read: %w",
				peersession.ErrIO, &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")})),
			diag.EndTLS,
		},
		{fmt.Errorf("%w: x", peersession.ErrProtocol), diag.EndProtocol},
		{fmt.Errorf("%w: input table t_in", peersession.ErrSchema), diag.EndSchema},
		{rejected(fmt.Errorf("%w: %w", snapshot.ErrRefused, snapshot.ErrSchema)), diag.EndSchema},
		{rejected(fmt.Errorf("%w: %w", snapshot.ErrRefused, snapshot.ErrCapacity)), diag.EndCapacity},
		{rejected(sources.ErrQueueFull), diag.EndQueueFull},
		{rejected(snapshot.ErrNotInput), diag.EndRejected},
		{fmt.Errorf("%w: 70000000 bytes", peersession.ErrBacklog), diag.EndBacklog},
		{fmt.Errorf("%w: tables", peersession.ErrLimit), diag.EndLimit},
		{fmt.Errorf("%w: replaced", context.Canceled), diag.EndCancelled},
		{errors.New("x"), diag.EndOther},
	} {
		if got := diag.EndReason(c.err); got != c.want {
			t.Errorf("EndReason(%v) = %s, want %s", c.err, got, c.want)
		}
	}
}
