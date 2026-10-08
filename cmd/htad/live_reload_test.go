package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
)

// The phase 12 reload experiments (docs/plans/12-reload-continuity.md) run
// the complete daemon against stock HAProxy nodes in master-worker mode,
// reloaded the stock way (SIGUSR2 to the master) while known traffic
// continues. Each node's logical source name stays the same across
// worker PIDs: the daemon identifies a source by its configured name,
// whichever process opened the session.

// reloadEvery paces each traffic stream: 8 requests per second, about 80
// per 10 s period, below the per-node and aggregate limit.
const reloadEvery = 125 * time.Millisecond

// startReloadE2E starts the complete path for reload experiments: the
// daemon listening on loopback, and a lab whose nodes run in
// master-worker mode and dial it (a reloadable node's peers bind is a
// Unix socket the daemon cannot dial). The daemon's configuration is
// pinned to the port it first got, so a relaunched daemon listens on the
// same address.
func startReloadE2E(t *testing.T, h hooks, opts lab.Options) *e2e {
	t.Helper()
	labtest.HAProxy(t) // skip before launching anything
	cfgFor := func(listen string) string {
		return fmt.Sprintf(`{"local_peer": "agg", "insecure_plaintext_loopback_lab": true, "listen": %q,
		"sources": [{"name": "a"}, {"name": "b"}], "tables": [{"name": %q, "period": "10s"}],
		"outputs": [{"name": %q, "kind": "aggregate", "input": %q, "expire": "30s"},
		            {"name": %q, "kind": "metadata", "expire": "2s"}]}`,
			listen, lab.LabTable, lab.OutputTable, lab.LabTable, lab.MetaTable)
	}
	e := &e2e{t: t, errOut: &syncBuffer{}}
	e.cfg = writeConfig(t, cfgFor("127.0.0.1:0"))
	e.launch(h)
	addr := e.d.m.Addr().String()
	e.cfg = writeConfig(t, cfgFor(addr))
	opts.MasterWorker = true
	opts.Aggregator = &lab.Aggregator{Name: "agg", Addr: addr, Limit: limit}
	e.l = labtest.Start(t, opts)
	e.a, e.b = e.l.Node("a"), e.l.Node("b")
	var err error
	if e.c, err = lab.NewClient(nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.c.CloseIdle)
	return e
}

// reqResult is one request of a traffic stream.
type reqResult struct {
	at  time.Time
	r   lab.Response
	err error
}

// stream sends sequential requests for one key to one node's lab
// listener every reloadEvery until ended. Sent counts requests issued,
// incremented before each is sent, so it bounds what any process can
// have counted for the key at any later moment.
type stream struct {
	n      *lab.Node
	client string
	k      peermsg.Key
	sent   atomic.Int64
	mu     sync.Mutex
	out    []reqResult
	stop   chan struct{}
	done   chan struct{}
}

func (e *e2e) startStream(n *lab.Node, client string) *stream {
	s := &stream{n: n, client: client, k: key(e.t, client), stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		tick := time.NewTicker(reloadEvery)
		defer tick.Stop()
		for {
			s.sent.Add(1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			at := time.Now()
			r, err := e.c.Send(ctx, n.LabAddr, client)
			cancel()
			if err == nil && r.Status != http.StatusOK {
				err = fmt.Errorf("status %d", r.Status)
			}
			s.mu.Lock()
			s.out = append(s.out, reqResult{at: at, r: r, err: err})
			s.mu.Unlock()
			select {
			case <-s.stop:
				return
			case <-tick.C:
			}
		}
	}()
	return s
}

func (s *stream) end() []reqResult {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.out)
}

// continuity checks one stream's per-request lookups: each answering
// process reports the key's http_req_cnt after tracking the request, so
// sequential requests to one node must read one more than the previous
// one, or up to one more per failed request in between (a failed
// request may or may not have been counted). It returns every anomaly,
// a regression (a request whose count is not above the previous one:
// earlier requests missing from the process that answered) or a skip
// (more than accounted for: a request counted twice), with the
// requests answered per PID and the failures.
func continuity(rs []reqResult, since time.Time) (anomalies []string, byPID map[int64]int, failed int) {
	byPID = map[int64]int{}
	prev, unsure := int64(-1), 0
	for _, x := range rs {
		if x.err != nil || x.r.Lookup < 0 {
			failed++
			unsure++
			continue
		}
		byPID[x.r.PID]++
		if prev >= 0 {
			if d := x.r.Lookup - prev; d < 1 || d > int64(1+unsure) {
				kind := "regression"
				if d > 1 {
					kind = "skip"
				}
				anomalies = append(anomalies, fmt.Sprintf("%s at %v: count %d after %d (%d failed between), pid %d",
					kind, x.at.Sub(since).Round(time.Millisecond), x.r.Lookup, prev, unsure, x.r.PID))
			}
		}
		prev, unsure = x.r.Lookup, 0
	}
	return anomalies, byPID, failed
}

// observation is one probe of a node's output authority.
type observation struct {
	at   time.Time
	node string
	p    lab.ProbeResponse
}

// reloadMonitor samples the daemon and the nodes while reloads happen.
// Every few milliseconds it checks, for every stream's key, that each
// source contributes at most once and that the daemon's total never
// exceeds the requests sent for it (a key's requests go to one node
// only, so a larger total would count a request twice: old and new
// workers summed). It also records each lease the publisher certified
// and, every 20 ms, each node's authority decision for its stream's key.
type reloadMonitor struct {
	e          *e2e
	streams    []*stream
	stop, done chan struct{}

	mu         sync.Mutex
	violations []string
	checks     int
	leases     []time.Time // distinct LastLease values, in order
	obs        []observation
}

func (e *e2e) monitor(streams ...*stream) *reloadMonitor {
	m := &reloadMonitor{e: e, streams: streams, stop: make(chan struct{}), done: make(chan struct{})}
	go m.run()
	return m
}

func (m *reloadMonitor) run() {
	defer close(m.done)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	var lastLease time.Time
	nextProbe := time.Now()
	for {
		for _, s := range m.streams {
			cs := m.e.d.snap.Contributions(lab.LabTable, s.k)
			tot, err := aggregate.Count(m.e.d.snap, lab.LabTable, s.k)
			sent := s.sent.Load()
			seen := map[string]bool{}
			m.mu.Lock()
			m.checks++
			for _, c := range cs {
				if seen[c.Source] {
					m.violations = append(m.violations, fmt.Sprintf("%s: two contributions of source %s", s.client, c.Source))
				}
				seen[c.Source] = true
			}
			if err != nil {
				m.violations = append(m.violations, fmt.Sprintf("%s: %v", s.client, err))
			} else if tot.Sum > uint64(sent) {
				m.violations = append(m.violations, fmt.Sprintf("%s: total %d above the %d requests sent (%+v)",
					s.client, tot.Sum, sent, cs))
			}
			m.mu.Unlock()
		}
		if st := m.e.d.pub.Stats(); st.Leases > 0 && !st.LastLease.Equal(lastLease) {
			lastLease = st.LastLease
			m.mu.Lock()
			m.leases = append(m.leases, lastLease)
			m.mu.Unlock()
		}
		if !time.Now().Before(nextProbe) {
			nextProbe = time.Now().Add(20 * time.Millisecond)
			for _, s := range m.streams {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				at := time.Now()
				p, err := m.e.c.Probe(ctx, s.n.ProbeAddr, s.client)
				cancel()
				if err == nil {
					m.mu.Lock()
					m.obs = append(m.obs, observation{at: at, node: s.n.Name, p: p})
					m.mu.Unlock()
				}
			}
		}
		select {
		case <-m.stop:
			return
		case <-tick.C:
		}
	}
}

func (m *reloadMonitor) end() {
	close(m.stop)
	<-m.done
}

// check fails on any double-count violation, and on any decision that
// broke the freshness rules: an aggregate decision more than
// output.MaxLease after the last lease certified before it, or a lease
// certifying data from inside a window in which a source was not
// synchronized (from its session's end, or its new session's start, to
// that session's finished resync reply, per the applied-event log),
// beyond the pass-timing edge explained below.
func (m *reloadMonitor) check(t *testing.T, log *applyLog) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, v := range m.violations {
		if i == 10 {
			t.Errorf("... %d violations in all", len(m.violations))
			break
		}
		t.Error(v)
	}
	aggregateDecisions := 0
	for _, o := range m.obs {
		if !o.p.Aggregate() {
			continue
		}
		aggregateDecisions++
		i, _ := slices.BinarySearchFunc(m.leases, o.at, func(l, at time.Time) int { return l.Compare(at) })
		if i == 0 {
			t.Errorf("node %s aggregate at %v with no lease before it: %+v", o.node, o.at, o.p)
		} else if since := o.at.Sub(m.leases[i-1]); since > output.MaxLease {
			t.Errorf("node %s aggregate %v after the last lease: %+v", o.node, since, o.p)
		}
	}
	// A pass reads its wall time W before it reads the roster, and the
	// event log stamps a reply after the store applied it, so a lease
	// whose values were evaluated once the source was synchronized can
	// carry a W a few microseconds inside a window's edges (seen: 24-62
	// µs before the finished reply's stamp). Certifying fresher values
	// as current at an earlier W only ends authority sooner; a W further
	// inside a window is a violation.
	const edge = time.Millisecond
	boundary := 0
	for _, w := range log.unsyncedWindows() {
		for _, l := range m.leases {
			if !l.After(w.from) || !l.Before(w.to) {
				continue
			}
			if l.Before(w.from.Add(edge)) || l.After(w.to.Add(-edge)) {
				boundary++
				continue
			}
			t.Errorf("lease certified data at %v, while source %s was unsynchronized from %v to %v",
				l.Format(time.StampMicro), w.source, w.from.Format(time.StampMicro), w.to.Format(time.StampMicro))
		}
	}
	t.Logf("monitor: %d total checks, %d violations; %d leases (%d within %v of an unsynchronized window's "+
		"edge); %d probes, %d aggregate", m.checks, len(m.violations), len(m.leases), boundary, edge, len(m.obs),
		aggregateDecisions)
}

// authorityGap returns the longest interval without an aggregate
// decision on node within [from, to], counted from the first probe in
// it, and how many probes there were.
func (m *reloadMonitor) authorityGap(node string, from, to time.Time) (time.Duration, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var gap time.Duration
	var last time.Time
	n := 0
	for _, o := range m.obs {
		if o.node != node || o.at.Before(from) || o.at.After(to) {
			continue
		}
		if n == 0 {
			last = o.at
		}
		n++
		if o.p.Aggregate() {
			gap = max(gap, o.at.Sub(last))
			last = o.at
		}
	}
	if n == 0 {
		return 0, 0
	}
	return max(gap, to.Sub(last)), n
}

// window is an interval in which a source was not synchronized.
type window struct {
	source   string
	from, to time.Time
}

// unsyncedWindows returns, per source, every interval from a session's
// end (or a new session's start) to the next finished resync reply the
// store applied, from the applied-event log.
func (l *applyLog) unsyncedWindows() []window {
	open := map[string]time.Time{}
	var ws []window
	for _, a := range l.snapshot() {
		if a.err != nil {
			continue
		}
		switch b := a.ev.Body.(type) {
		case peersession.SessionDown:
			if _, ok := open[a.ev.Source]; !ok {
				open[a.ev.Source] = b.At
			}
		case peersession.SessionUp:
			if _, ok := open[a.ev.Source]; !ok {
				open[a.ev.Source] = b.At
			}
		case peersession.SyncFinished:
			if from, ok := open[a.ev.Source]; ok && !b.Partial {
				ws = append(ws, window{source: a.ev.Source, from: from, to: a.at})
				delete(open, a.ev.Source)
			}
		}
	}
	for src, from := range open {
		ws = append(ws, window{source: src, from: from, to: time.Now()})
	}
	return ws
}

// fixtures writes count fixtures into node n's lab_in through the
// runtime API (keys 2001:db8:<prefix>:<i>::, counts base+1..base+count)
// and returns their keys and counts. A fixture is never touched by
// traffic, so its count and remaining lifetime must survive a handover
// unchanged.
func fixtures(t *testing.T, n *lab.Node, prefix uint16, count, base int) map[peermsg.Key]uint32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out := map[peermsg.Key]uint32{}
	for i := range count {
		addr := fmt.Sprintf("2001:db8:%x:%x::", prefix, i)
		if _, err := n.Runtime(ctx, fmt.Sprintf("set table %s key %s data.http_req_cnt %d", lab.LabTable, addr,
			base+i+1)); err != nil {
			t.Fatal(err)
		}
		out[key(t, addr+"1")] = uint32(base + i + 1)
	}
	return out
}

// deadlines returns the daemon's deadline for each of src's keys.
func (e *e2e) deadlines(src string, keys map[peermsg.Key]uint32) map[peermsg.Key]time.Time {
	out := map[peermsg.Key]time.Time{}
	for k := range keys {
		if en, ok := e.d.snap.Lookup(src, lab.LabTable, k); ok {
			out[k] = en.Deadline
		}
	}
	return out
}

// checkFixtures checks that node n's current process and the daemon hold
// every fixture with its count, and that no daemon deadline moved by
// more than 250 ms from before (a handover must not restart or extend a
// lifetime).
func (e *e2e) checkFixtures(what string, n *lab.Node, fx map[peermsg.Key]uint32, before map[peermsg.Key]time.Time) {
	t := e.t
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tb, err := n.ShowTable(ctx, lab.LabTable)
	if err != nil {
		t.Fatal(err)
	}
	missing, wrong, moved := 0, 0, 0
	var maxShift time.Duration
	for k, want := range fx {
		hap, ok := tb.Entry(k.String())
		switch {
		case !ok:
			missing++
		case hap.Data["http_req_cnt"] != int64(want):
			wrong++
		}
		en, ok := e.d.snap.Lookup(n.Name, lab.LabTable, k)
		if !ok || en.Count != want {
			wrong++
			continue
		}
		shift := en.Deadline.Sub(before[k]).Abs()
		maxShift = max(maxShift, shift)
		if shift > 250*time.Millisecond {
			moved++
		}
	}
	if missing+wrong+moved > 0 {
		t.Errorf("%s: node %s fixtures: %d missing from HAProxy, %d with a wrong count, %d deadlines moved over 250 ms",
			what, n.Name, missing, wrong, moved)
	}
	t.Logf("%s: node %s holds all %d fixtures with their counts; daemon deadlines moved at most %v", what, n.Name,
		len(fx), maxShift.Round(time.Millisecond))
}

// settle waits until each node's source runs a session later than
// before[node], is Ready, and the store matches every node's table.
func (e *e2e) settle(what string, before map[string]uint64, nodes ...*lab.Node) {
	e.t.Helper()
	for _, n := range nodes {
		e.waitSource(n.Name, what+": a new ready session", 20*time.Second, func(r snapshot.SourceReport) bool {
			return r.Session > before[n.Name] && r.State == snapshot.Ready
		})
	}
	e.matchTables(what)
}

func (e *e2e) sessions() map[string]uint64 {
	out := map[string]uint64{}
	for _, src := range []string{"a", "b"} {
		r, _ := e.d.snap.Source(src)
		out[src] = r.Session
	}
	return out
}

// checkTotals checks that each stream's key totals, in the daemon, what
// its node's current process counted, and what reached the responder.
func (e *e2e) checkTotals(what string, streams ...*stream) {
	t := e.t
	t.Helper()
	for _, s := range streams {
		var tot aggregate.Total
		var hap int64
		resp := 0
		for deadline := time.Now().Add(5 * time.Second); ; {
			var err error
			if tot, err = aggregate.Count(e.d.snap, lab.LabTable, s.k); err != nil {
				t.Fatal(err)
			}
			en, _ := tableEntry(t, s.n, lab.LabTable, s.k)
			hap = en.Data["http_req_cnt"]
			resp = e.l.Responder.Count(lab.Observation{Node: s.n.Name, Listener: "lab", Key: s.k.String()})
			if tot.Sum == uint64(hap) && hap == int64(resp) || time.Now().After(deadline) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if tot.Sum != uint64(hap) || hap != int64(resp) || !tot.Complete || tot.Uncertain {
			t.Errorf("%s: %s on node %s: daemon total %+v, HAProxy %d, responder %d", what, s.client, s.n.Name, tot,
				hap, resp)
		}
	}
}

// reloadNodes reloads every node concurrently and returns when all are
// done.
func reloadNodes(t *testing.T, nodes ...*lab.Node) {
	t.Helper()
	errs := make(chan error, len(nodes))
	for _, n := range nodes {
		go func() { errs <- n.Reload(context.Background()) }()
	}
	for range nodes {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

// TestLiveReloadContinuity reloads stock HAProxy workers while known
// traffic continues on both nodes: one node once, one node four times in
// a row (the last two 200 ms apart, so a reload can land while the
// previous handover is still running), and both nodes at the same moment.
// Each node has one peers section, shared with the daemon. Throughout,
// the daemon never sums the old and new worker of a node and never
// counts a request twice, and grants authority only while every source
// is synchronized; after each handover, every fixture keeps its count
// and remaining lifetime, the store matches HAProxy, each traffic key's
// total equals what the responder saw, and no request is missing from
// the per-request counts.
func TestLiveReloadContinuity(t *testing.T) {
	testReloadContinuity(t, lab.Options{})
}

// TestLiveReloadSharedClock repeats one reload step of
// TestLiveReloadContinuity with HAProxy 3.4's shm-stats-file set. The
// phase 09 review noted that 3.4.6 can read the rate clock
// (global_now_ms) through a pointer into that shared file, where 3.2.25
// always uses a process-local one; with it, old and new workers share
// one clock. Rates and ages must stay continuous across the handover
// either way.
func TestLiveReloadSharedClock(t *testing.T) {
	rec, err := lab.NewRunRecord(t.Context(), labtest.HAProxy(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	if v := rec.HAProxyVersion; strings.HasPrefix(v, "3.2") {
		t.Skipf("HAProxy %s has no shm-stats-file directive; the carried-in clock check applies to 3.4 only", v)
	}
	testReloadContinuity(t, lab.Options{ShmStatsFile: true})
}

func testReloadContinuity(t *testing.T, opts lab.Options) {
	log := &applyLog{}
	e := startReloadE2E(t, hooks{applied: log.applied}, opts)
	e.waitLeased()
	sa := e.startStream(e.a, "2001:db8:1a::1")
	sb := e.startStream(e.b, "2001:db8:1b::1")
	defer sa.end()
	defer sb.end()
	time.Sleep(time.Second)
	m := e.monitor(sa, sb)
	start := time.Now()
	steps := []struct {
		name    string
		nodes   []*lab.Node
		spacing []time.Duration // pause after each reload but the last
	}{
		{"one node", []*lab.Node{e.a}, nil},
		{"repeated", []*lab.Node{e.a}, []time.Duration{time.Second, time.Second, 200 * time.Millisecond}},
		{"both nodes at once", []*lab.Node{e.a, e.b}, nil},
	}
	if opts.ShmStatsFile {
		steps = steps[:1]
	}
	for i, st := range steps {
		fa := fixtures(t, e.a, 0xa000, 100, 10*i)
		fb := fixtures(t, e.b, 0xb000, 100, 10*i)
		e.matchTables(st.name + ": fixtures")
		da, db := e.deadlines("a", fa), e.deadlines("b", fb)
		before := e.sessions()
		var ratesBefore []int64
		for _, s := range []*stream{sa, sb} {
			en, _ := tableEntry(t, s.n, lab.LabTable, s.k)
			ratesBefore = append(ratesBefore, en.Data["http_req_rate(10000)"])
		}
		pids := map[string][]int{}
		reloaded := time.Now()
		for j := range len(st.spacing) + 1 {
			for _, n := range st.nodes {
				pids[n.Name] = append(pids[n.Name], n.WorkerPID())
			}
			reloadNodes(t, st.nodes...)
			if j < len(st.spacing) {
				time.Sleep(st.spacing[j])
			}
		}
		took := time.Since(reloaded)
		e.settle(st.name, before, st.nodes...)
		e.waitLeased()
		settled := time.Now()
		e.checkFixtures(st.name, e.a, fa, da)
		e.checkFixtures(st.name, e.b, fb, db)
		e.checkTotals(st.name, sa, sb)
		for _, src := range []string{"a", "b"} {
			if r, _ := e.d.snap.Source(src); r.Loss.Absent+r.Loss.Recreated != 0 || r.Released != 0 {
				t.Errorf("%s: source %s reported lost history: %+v", st.name, src, r)
			}
		}
		for j, s := range []*stream{sa, sb} {
			en, _ := tableEntry(t, s.n, lab.LabTable, s.k)
			pub, _ := e.d.out.Get(lab.OutputTable, s.k)
			t.Logf("%s: %s rate on node %s %d before the reload, %d after; published %d", st.name, s.client,
				s.n.Name, ratesBefore[j], en.Data["http_req_rate(10000)"], pub[output.SlotRate])
			if d := abs(int64(pub[output.SlotRate]) - en.Data["http_req_rate(10000)"]); d > 3 {
				t.Errorf("%s: published rate %d, node %s's own %d", st.name, pub[output.SlotRate], s.n.Name,
					en.Data["http_req_rate(10000)"])
			}
		}
		for _, n := range st.nodes {
			r, _ := e.d.snap.Source(n.Name)
			gap, probes := m.authorityGap(n.Name, reloaded.Add(-time.Second), settled)
			t.Logf("%s: node %s workers %v -> %d; session %d -> %d (%d partial replies in the last); longest "+
				"authority gap on the node %v (%d probes); %v to reload, settled %v after the first reload",
				st.name, n.Name, pids[n.Name], n.WorkerPID(), before[n.Name], r.Session, r.PartialReplies,
				gap.Round(time.Millisecond), probes, took.Round(time.Millisecond),
				settled.Sub(reloaded).Round(time.Millisecond))
		}
	}
	time.Sleep(time.Second)
	m.end()
	for _, s := range []*stream{sa, sb} {
		rs := s.end()
		anomalies, byPID, failed := continuity(rs, start)
		for _, a := range anomalies {
			t.Errorf("node %s %s: %s", s.n.Name, s.client, a)
		}
		t.Logf("node %s %s: %d requests, %d failed, answered per PID %v, %d continuity anomalies", s.n.Name, s.client,
			len(rs), failed, byPID, len(anomalies))
	}
	e.checkTotals("after all reloads", sa, sb)
	m.check(t, log)
}

// TestLiveReloadSidePeers reloads a node that has, besides the peers
// section shared with the daemon, a second, unrelated local-only section
// (lab.Options.SidePeers). Stock HAProxy hands only one peers section
// over on a soft stop (upstream defect U1; TestLiveReloadPeersSections in
// internal/lab is the minimal reproduction), measured to be the section
// whose table is declared first. With the side table first, the daemon's
// input starts empty in the new worker: the daemon must report lost
// history, keep authority revoked, never present the reset counts as
// complete, and never sum the two workers. With the aggregator's tables
// first, the input section keeps full continuity (the side section is
// the one that starts empty).
func TestLiveReloadSidePeers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sideLast  bool
		inputKept bool // the outcome the declaration-order rule predicts
	}{
		{"side table first", false, false},
		{"aggregator tables first", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) { testReloadSidePeers(t, tc.sideLast, tc.inputKept) })
	}
}

func testReloadSidePeers(t *testing.T, sideLast, wantInputKept bool) {
	log := &applyLog{}
	e := startReloadE2E(t, hooks{applied: log.applied}, lab.Options{SidePeers: true, SideLast: sideLast})
	e.waitLeased()
	s := e.startStream(e.a, "2001:db8:5a::1")
	defer s.end()
	fa := fixtures(t, e.a, 0xa000, 20, 0)
	time.Sleep(time.Second)
	e.matchTables("before the reload")
	da := e.deadlines("a", fa)
	sideBefore, _ := tableEntry(t, e.a, lab.SideTable, s.k)
	m := e.monitor(s)
	before := e.sessions()
	r0, _ := e.d.snap.Source("a")
	reloaded := time.Now()
	reloadNodes(t, e.a)
	rep := e.waitSource("a", "a finished resync in the new session", 20*time.Second, func(r snapshot.SourceReport) bool {
		return r.Session > before["a"] && r.Synced
	})
	finished := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in, err := e.a.ShowTable(ctx, lab.LabTable)
	if err != nil {
		t.Fatal(err)
	}
	kept := 0
	for k, want := range fa {
		if en, ok := in.Entry(k.String()); ok && en.Data["http_req_cnt"] == int64(want) {
			kept++
		}
	}
	sideAfter, _ := tableEntry(t, e.a, lab.SideTable, s.k)
	trafficIn, _ := tableEntry(t, e.a, lab.LabTable, s.k)
	inputKept := kept == len(fa)
	sideKept := sideAfter.Data["http_req_cnt"] > sideBefore.Data["http_req_cnt"]
	t.Logf("reload with two peers sections: input section handed over %v (%d of %d fixtures, traffic key count %d), "+
		"side section handed over %v (side count %d before, %d after)", inputKept, kept, len(fa),
		trafficIn.Data["http_req_cnt"], sideKept, sideBefore.Data["http_req_cnt"], sideAfter.Data["http_req_cnt"])
	switch {
	case inputKept && sideKept:
		t.Errorf("both peers sections were handed over: the upstream defect no longer reproduces; revisit phase 12")
	case inputKept != wantInputKept || sideKept == wantInputKept:
		t.Errorf("input section kept %v, side section kept %v; the declaration-order rule predicts input %v",
			inputKept, sideKept, wantInputKept)
	}
	if inputKept {
		// Full continuity for the daemon's input, as with one section.
		e.settle("aggregator tables first", before, e.a)
		e.waitLeased()
		e.checkFixtures("aggregator tables first", e.a, fa, da)
		time.Sleep(time.Second) // traffic continues on the new worker
		e.checkTotals("aggregator tables first", s)
		if r, _ := e.d.snap.Source("a"); r.Loss.Absent+r.Loss.Recreated != r0.Loss.Absent+r0.Loss.Recreated ||
			r.Released != r0.Released || r.PartialReplies != 0 {
			t.Errorf("source a after the handover: %+v", r)
		}
		m.end()
		anomalies, byPID, failed := continuity(s.end(), reloaded)
		for _, a := range anomalies {
			t.Errorf("%s: %s", s.client, a)
		}
		t.Logf("input section kept: settled %v after the reload; %d failed requests, per PID %v, %d anomalies",
			time.Since(reloaded).Round(time.Millisecond), failed, byPID, len(anomalies))
		m.check(t, log)
		return
	}
	// The daemon's view: every fixture is absent or reset, so it reports
	// lost history and stays degraded, with no lease, for the loss window.
	if rep.Loss.Absent+rep.Loss.Recreated == 0 || !rep.Loss.RateUntil.After(time.Now()) {
		t.Fatalf("input section lost but no lost history reported: %+v", rep)
	}
	hold := time.Now().Add(3 * time.Second)
	for time.Now().Before(hold) {
		r, _ := e.d.snap.Source("a")
		if st := e.d.pub.Stats(); r.State != snapshot.Degraded || st.Leased {
			t.Fatalf("source a %s, publisher leased %v while its history is lost", r.State, st.Leased)
		}
		time.Sleep(50 * time.Millisecond)
	}
	tot, err := aggregate.Count(e.d.snap, lab.LabTable, s.k)
	if err != nil {
		t.Fatal(err)
	}
	if tot.Complete && !tot.Uncertain {
		t.Errorf("traffic key total %+v presented as complete after the reset", tot)
	}
	t.Logf("daemon: %d absent, %d reset entries reported %v after the reload; degraded with no lease, the loss "+
		"window ends %v after the finished resync; traffic key total %d (complete %v, uncertain %v), "+
		"responder %d", rep.Loss.Absent, rep.Loss.Recreated, finished.Sub(reloaded).Round(time.Millisecond),
		rep.Loss.RateUntil.Sub(finished).Round(time.Millisecond), tot.Sum, tot.Complete, tot.Uncertain,
		e.responderTotal(s.client))
	m.end()
	m.check(t, log)
}

// rawRequest is a hand-written HTTP/1.1 request for client on a lab
// listener, keep-alive, without its final blank line.
func rawRequest(client, id string) string {
	return "GET / HTTP/1.1\r\nHost: lab\r\n" + lab.ClientHeader + ": " + client + "\r\n" +
		lab.RequestIDHeader + ": " + id + "\r\n"
}

// readRaw reads one response on a raw connection: status, the key's
// count and answering PID headers, and whether HAProxy closes the
// connection after it.
func readRaw(br *bufio.Reader) (status int, lookup, pid int64, closing bool, err error) {
	res, err := http.ReadResponse(br, nil)
	if err != nil {
		return 0, 0, 0, false, err
	}
	defer func() { _ = res.Body.Close() }()
	if _, err = io.Copy(io.Discard, res.Body); err != nil {
		return 0, 0, 0, false, err
	}
	lookup, _ = strconv.ParseInt(res.Header.Get(lab.LookupHeader), 10, 64)
	pid, _ = strconv.ParseInt(res.Header.Get(lab.PIDHeader), 10, 64)
	return res.StatusCode, lookup, pid, res.Close, nil
}

// TestLiveReloadOldWorker measures what the old worker does with
// connections it already holds when a reload stops it: an idle
// keep-alive connection, and one with a request whose headers are still
// arriving. The old worker hands its tables over and drops its sessions
// with the daemon at the stop, so a request it counts after its
// handover reaches neither the new worker nor the daemon: the test
// requires the accounting to show exactly that (each such request is
// missing from the daemon's total and the new worker's count, and no
// request is counted twice).
func TestLiveReloadOldWorker(t *testing.T) {
	log := &applyLog{}
	e := startReloadE2E(t, hooks{applied: log.applied}, lab.Options{})
	e.waitLeased()
	const client = "2001:db8:0a::1"
	k := key(t, client)
	e.sendTo(e.a, client, 5)
	var d net.Dialer
	dial := func() (net.Conn, *bufio.Reader) {
		c, err := d.DialContext(context.Background(), "tcp", e.a.LabAddr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c, bufio.NewReader(c)
	}
	idle, idleR := dial()
	if _, err := io.WriteString(idle, rawRequest(client, "idle-1")+"\r\n"); err != nil {
		t.Fatal(err)
	}
	status, lookup, pid, closing, err := readRaw(idleR)
	if err != nil || status != http.StatusOK || lookup != 6 || closing {
		t.Fatalf("keep-alive request: status %d count %d pid %d closing %v: %v", status, lookup, pid, closing, err)
	}
	partial, partialR := dial()
	if _, err = io.WriteString(partial, rawRequest(client, "partial-1")); err != nil {
		t.Fatal(err)
	}
	e.matchTables("before the reload")
	oldPID := e.a.WorkerPID()
	before := e.sessions()
	m := e.monitor()
	reloaded := time.Now()
	reloadNodes(t, e.a)
	e.settle("after the reload", before, e.a)
	if en, _ := tableEntry(t, e.a, lab.LabTable, k); en.Data["http_req_cnt"] != 6 {
		t.Fatalf("new worker inherited count %d, want 6", en.Data["http_req_cnt"])
	}
	handedOver := time.Now()
	time.Sleep(500 * time.Millisecond)

	// The idle keep-alive connection: the old worker closed it at the
	// stop, or answers once more.
	_ = idle.SetDeadline(time.Now().Add(3 * time.Second))
	_, werr := io.WriteString(idle, rawRequest(client, "idle-2")+"\r\n")
	idleStatus, idleLookup, idlePID, _, idleErr := readRaw(idleR)
	if werr != nil {
		idleErr = werr
	}
	// The connection with a request in progress: complete it now, after
	// the old worker's handover.
	_ = partial.SetDeadline(time.Now().Add(3 * time.Second))
	_, werr = io.WriteString(partial, "\r\n")
	pStatus, pLookup, pPID, pClosing, pErr := readRaw(partialR)
	if werr != nil {
		pErr = werr
	}
	completed := time.Now()
	t.Logf("idle keep-alive connection after the reload: status %d count %d pid %d err %v", idleStatus, idleLookup,
		idlePID, idleErr)
	t.Logf("request completed %v after the handover on a connection opened before the reload: status %d count %d "+
		"pid %d (old worker %d, new %d) closing %v err %v", completed.Sub(handedOver).Round(time.Millisecond), pStatus,
		pLookup, pPID, oldPID, e.a.WorkerPID(), pClosing, pErr)

	// Requests the old worker answered after its handover.
	late := 0
	for _, x := range []struct {
		status int
		pid    int64
		err    error
	}{{idleStatus, idlePID, idleErr}, {pStatus, pPID, pErr}} {
		if x.err == nil && x.status == http.StatusOK {
			if x.pid != int64(oldPID) {
				t.Errorf("a connection opened before the reload was answered by pid %d, not the old worker %d", x.pid,
					oldPID)
			}
			late++
		}
	}
	// New traffic after it, on the new worker.
	e.sendTo(e.a, client, 3)
	en, _ := tableEntry(t, e.a, lab.LabTable, k)
	tot, err := aggregate.Count(e.d.snap, lab.LabTable, k)
	for deadline := time.Now().Add(5 * time.Second); err == nil && tot.Sum != uint64(en.Data["http_req_cnt"]) &&
		time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
		tot, err = aggregate.Count(e.d.snap, lab.LabTable, k)
	}
	if err != nil {
		t.Fatal(err)
	}
	resp := e.l.Responder.Count(lab.Observation{Node: "a", Listener: "lab", Key: k.String()})
	if tot.Sum != uint64(en.Data["http_req_cnt"]) || int(tot.Sum)+late != resp {
		t.Errorf("daemon total %d, new worker %d, responder %d, %d answered by the old worker after its handover",
			tot.Sum, en.Data["http_req_cnt"], resp, late)
	}
	exited := ""
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		out, perr := lab.MasterCommand(context.Background(), e.a.MasterSocket, "show proc")
		if perr == nil && !strings.Contains(out, strconv.Itoa(oldPID)) {
			exited = time.Since(reloaded).Round(time.Millisecond).String()
			break
		}
	}
	t.Logf("missing from the daemon and the new worker: %d request(s) the old worker answered after its handover; "+
		"daemon total %d, new worker %d, responder %d; old worker exited %s after the reload", late, tot.Sum,
		en.Data["http_req_cnt"], resp, exited)
	m.end()
	m.check(t, log)
}

// TestLiveReloadSlowHandover holds the old worker's handover back
// (SIGSTOP before the reload; the node runs without socket transfer so
// the new worker does not wait for it) for longer than HAProxy's local
// resync timeout (5 s) and heartbeat interval (3 s), with traffic going
// to the new worker meanwhile, then lets it run. It records what the
// daemon and HAProxy do: when the new worker stops answering "partial",
// what the daemon reports lost, and what the old worker's late teach
// does to the new worker's table. Safety holds throughout: no double
// count, and no lease while a source is unsynchronized or degraded; the
// test requires the daemon to be degraded, with no lease, by the end of
// the hold.
func TestLiveReloadSlowHandover(t *testing.T) {
	log := &applyLog{}
	e := startReloadE2E(t, hooks{applied: log.applied}, lab.Options{NoSocketTransfer: true})
	e.waitLeased()
	s := e.startStream(e.a, "2001:db8:51::1")
	defer s.end()
	fa := fixtures(t, e.a, 0xa000, 20, 0)
	time.Sleep(time.Second)
	e.matchTables("before the reload")
	countBefore, _ := tableEntry(t, e.a, lab.LabTable, s.k)
	m := e.monitor(s)
	before := e.sessions()
	r0, _ := e.d.snap.Source("a")
	oldPID := e.a.WorkerPID()
	if err := syscall.Kill(oldPID, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	resumed := false
	resume := func() {
		if !resumed {
			resumed = true
			if err := syscall.Kill(oldPID, syscall.SIGCONT); err != nil {
				t.Error(err)
			}
		}
	}
	defer resume()
	stopped := time.Now()
	reloadNodes(t, e.a)
	const held = 7 * time.Second
	var firstFinished time.Time
	var degradedAt time.Time
	leasedLate := false
	for time.Since(stopped) < held {
		r, _ := e.d.snap.Source("a")
		if r.Session > before["a"] && e.d.pub.Stats().Leased {
			leasedLate = true
		}
		if firstFinished.IsZero() && r.Session > before["a"] && r.Synced {
			firstFinished = time.Now()
		}
		if degradedAt.IsZero() && r.State == snapshot.Degraded {
			degradedAt = time.Now()
		}
		time.Sleep(10 * time.Millisecond)
	}
	mid, _ := e.d.snap.Source("a")
	newCount, _ := tableEntry(t, e.a, lab.LabTable, s.k)
	resume()
	resumedAt := time.Now()
	time.Sleep(3 * time.Second)
	after, _ := e.d.snap.Source("a")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in, err := e.a.ShowTable(ctx, lab.LabTable)
	if err != nil {
		t.Fatal(err)
	}
	inHAProxy, inDaemon := 0, 0
	for k := range fa {
		if _, ok := in.Entry(k.String()); ok {
			inHAProxy++
		}
		if _, ok := e.d.snap.Lookup("a", lab.LabTable, k); ok {
			inDaemon++
		}
	}
	lateCount, _ := tableEntry(t, e.a, lab.LabTable, s.k)
	m.end()
	rs := s.end()
	anomalies, byPID, failed := continuity(rs, stopped)
	since := func(at time.Time) string {
		if at.IsZero() {
			return "never"
		}
		return at.Sub(stopped).Round(time.Millisecond).String()
	}
	t.Logf("old worker %d stopped, reload to %d; held %v: new session's first finished resync %s, source degraded "+
		"%s after the stop; %d partial replies; loss at %v of the hold: %d absent, %d reset",
		oldPID, e.a.WorkerPID(), held, since(firstFinished), since(degradedAt), mid.PartialReplies,
		held, mid.Loss.Absent-r0.Loss.Absent, mid.Loss.Recreated-r0.Loss.Recreated)
	t.Logf("traffic key count: %d before the reload, %d on the new worker at the end of the hold, %d 3 s after the "+
		"old worker resumed; daemon decreases %d -> %d; fixtures 3 s after resuming: %d of %d in HAProxy, %d in the "+
		"daemon; source %s (%s)", countBefore.Data["http_req_cnt"], newCount.Data["http_req_cnt"],
		lateCount.Data["http_req_cnt"], r0.Decreases, after.Decreases, inHAProxy, len(fa), inDaemon, after.State,
		after.Reason)
	t.Logf("traffic: %d requests, %d failed, per PID %v; anomalies: %v (resumed at %v)", len(rs), failed, byPID,
		anomalies, resumedAt.Sub(stopped).Round(time.Millisecond))
	if mid.Loss.Absent+mid.Loss.Recreated == r0.Loss.Absent+r0.Loss.Recreated && inDaemon != len(fa) {
		t.Errorf("fixtures left the daemon's store without a reported loss")
	}
	// The new worker came up without the old worker's entries: the daemon
	// must have noticed, by the end of the hold, and kept authority off.
	if degradedAt.IsZero() || mid.State != snapshot.Degraded || after.State != snapshot.Degraded || leasedLate {
		t.Errorf("slow handover: degraded at %s, state %s at the end of the hold and %s after; leased after the "+
			"reload %v", since(degradedAt), mid.State, after.State, leasedLate)
	}
	m.check(t, log)
}

// TestLiveReloadDuringOutage reloads both nodes while the daemon is
// down, after it revoked its lease on shutdown, with traffic during the
// outage: the new workers inherit the revoked marker and stay local, and
// a relaunched daemon with empty memory rebuilds every retained entry
// from the new workers without inflation, granting authority only after
// both finished resyncs.
func TestLiveReloadDuringOutage(t *testing.T) {
	e := startReloadE2E(t, hooks{}, lab.Options{})
	e.waitLeased()
	const client = "2001:db8:0e::1"
	fa := fixtures(t, e.a, 0xa000, 100, 0)
	fb := fixtures(t, e.b, 0xb000, 100, 0)
	e.sendTo(e.a, client, 4)
	e.sendTo(e.b, client, 3)
	e.matchTables("before the outage")
	da, db := e.deadlines("a", fa), e.deadlines("b", fb)
	stopped := time.Now()
	e.stop()
	reloadNodes(t, e.a, e.b)
	e.sendTo(e.a, client, 2)
	e.sendTo(e.b, client, 1)
	lateAggregate := 0
	for _, n := range []*lab.Node{e.a, e.b} {
		if p := e.probe(n, client); p.Aggregate() || liveMarker(p) {
			lateAggregate++
			t.Errorf("node %s authoritative %v after the daemon stopped: %+v", n.Name, time.Since(stopped), p)
		}
	}
	log := &applyLog{}
	e.launch(hooks{applied: log.applied})
	lw := watchLease(e.d)
	e.waitLeased()
	first := lw.end()
	e.matchTables("after the outage")
	e.checkFixtures("after the outage", e.a, fa, da)
	e.checkFixtures("after the outage", e.b, fb, db)
	sa, sb := log.firstSession("a"), log.firstSession("b")
	if first == nil || first.Before(sa.finished) || first.Before(sb.finished) {
		t.Errorf("first lease %v before a finished resync (a %v, b %v)", first, sa.finished, sb.finished)
	}
	tot, err := aggregate.Count(e.d.snap, lab.LabTable, key(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if want := e.responderTotal(client); tot.Sum != uint64(want) || !tot.Complete || tot.Uncertain {
		t.Errorf("total %+v, responder %d", tot, want)
	}
	t.Logf("both nodes reloaded during the outage: new workers local (%d late aggregate decisions); relaunched "+
		"daemon recovered %d+%d fixtures and the traffic key (total %d) from the new workers' teaches "+
		"(a %d timed records, b %d), first lease %v after the later finished reply",
		lateAggregate, len(fa), len(fb), tot.Sum, sa.timed, sb.timed,
		first.Sub(maxTime(sa.finished, sb.finished)).Round(time.Millisecond))
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
