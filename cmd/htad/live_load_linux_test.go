//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/diag"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/load"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
)

// The load qualification (docs/plans/18-load-qualification.md) runs only
// from a load manifest (make load, make load-sweep): the workload comes
// from the manifest's recipe (labtest.Recipe), and these tests skip
// without one, so `make lab-test` never runs them.
//
// Layout: four stock HAProxy nodes on loopback with mutual-TLS peers
// sections, each node's lab listener answering directly once it tracked
// the request (lab.Options.DirectReturn); the daemon as a real process
// (this binary in envLoadChild mode) dialing every node; the generator,
// the samplers, and the monitor in this test process. Every process
// shares the host's CPUs: no affinity is set, and the report says so.

// loadRun is one load qualification lab and its daemon process.
type loadRun struct {
	t     *testing.T
	rc    *load.Recipe
	seed  uint64
	l     *lab.Lab
	nodes []*lab.Node
	set   *peertlstest.Set
	cfg   string
	// diagAddr is the daemon's diagnostics listener.
	diagAddr string
	// keep receives the daemon's traces and profiles: the qualification
	// directory under the runner, else a test temporary directory.
	keep string
	gen  *load.Generator

	dmu       sync.Mutex
	daemon    *exec.Cmd
	daemonErr *syncBuffer
	instance  int
	traces    []string
	profiles  int
	daemonCPU float64 // CPU seconds of daemon processes that exited

	phase atomic.Pointer[string]

	decayWG sync.WaitGroup
	decayMu sync.Mutex

	probes   map[string]chan *load.Conn
	senders  map[string]*lockedConn
	nprobes  atomic.Uint64
	nprobeKO atomic.Uint64
	nsamples atomic.Uint64
	nsampKO  atomic.Uint64
	httpc    *http.Client
}

type lockedConn struct {
	mu sync.Mutex
	c  *load.Conn
}

func loadRecipe(t *testing.T) *load.Recipe {
	t.Helper()
	b := labtest.Recipe(t)
	labtest.HAProxy(t)
	rc, err := load.ParseRecipe(b)
	if err != nil {
		t.Fatal(err)
	}
	return rc
}

// startLoad starts the lab and the daemon process and waits until every
// node holds a live lease marker.
func startLoad(t *testing.T, rc *load.Recipe) *loadRun {
	t.Helper()
	set, err := peertlstest.NewLabSet(t.TempDir(), "agg", rc.Sources...)
	if err != nil {
		t.Fatal(err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The nodes would dial the aggregator here; nothing listens, so
	// every session is the daemon's outbound one.
	closedAddr := ln.Addr().String()
	_ = ln.Close()
	dl, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	diagAddr := dl.Addr().String()
	_ = dl.Close()
	agg := &lab.Aggregator{Name: "agg", Addr: closedAddr}
	if rc.TLS {
		agg.TLS = labtest.PeerTLS(set)
	}
	l := labtest.Start(t, lab.Options{
		Nodes: rc.Sources, Period: rc.Period.D(), Aggregator: agg, Threads: rc.HAProxyThreads,
		LabTableSize: rc.SourceTableSize, OutputTableSize: rc.OutputTableSize, TableExpire: rc.SourceExpire.D(),
		DirectReturn: true, MaxConn: 4096,
	})
	r := &loadRun{
		t: t, rc: rc, seed: labtest.Seed(t), l: l, set: set, diagAddr: diagAddr,
		probes: map[string]chan *load.Conn{}, senders: map[string]*lockedConn{},
		httpc: &http.Client{Timeout: 5 * time.Second},
	}
	r.setPhase("setup")
	r.keep = os.Getenv(labtest.EnvQualifyDir)
	if r.keep == "" {
		r.keep = t.TempDir()
	}
	var addrs []string
	for _, name := range rc.Sources {
		n := l.Node(name)
		r.nodes = append(r.nodes, n)
		addrs = append(addrs, n.LabAddr)
		pool := make(chan *load.Conn, rc.Sample.ProbeConnections)
		for range rc.Sample.ProbeConnections {
			pool <- load.Dial(n.ProbeAddr)
		}
		r.probes[name] = pool
		r.senders[name] = &lockedConn{c: load.Dial(n.LabAddr)}
	}
	if r.gen, err = load.NewGenerator(rc, r.seed, addrs); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		r.gen.Close()
		for _, name := range rc.Sources {
			// Close the idle connections only: a decay tracker of a
			// failed run may still hold one and return it later, so
			// the pool channel itself stays open.
			for drained := false; !drained; {
				select {
				case c := <-r.probes[name]:
					_ = c.Close()
				default:
					drained = true
				}
			}
			_ = r.senders[name].c.Close()
		}
		sent, ok, failed := r.gen.Totals()
		r.l.AddTraffic(lab.Traffic{
			Requests: sent + r.nsamples.Load(), OK: ok + r.nsamples.Load() - r.nsampKO.Load(),
			Errors: failed + r.nsampKO.Load(), Probes: r.nprobes.Load(), ProbeErrors: r.nprobeKO.Load(),
		})
	})
	r.writeConfig()
	r.startDaemon()
	r.waitAllLive(60*time.Second, "first daemon process")
	return r
}

func (r *loadRun) setPhase(p string) { r.phase.Store(&p) }

func (r *loadRun) currentPhase() string { return *r.phase.Load() }

// writeConfig writes the daemon's configuration: dial every node over
// mutual TLS, the recipe's period, expiry, and caps, and the diagnostics
// listener the monitor reads.
func (r *loadRun) writeConfig() {
	type src struct {
		Name     string `json:"name"`
		Identity string `json:"identity,omitempty"`
		Address  string `json:"address"`
	}
	var srcs []src
	for _, n := range r.nodes {
		s := src{Name: n.Name, Address: n.PeersAddr}
		if r.rc.TLS {
			s.Identity = r.set.Identities[n.Name]
		}
		srcs = append(srcs, s)
	}
	b, err := json.Marshal(srcs)
	if err != nil {
		r.t.Fatal(err)
	}
	security := `"insecure_plaintext_loopback_lab": true,`
	if r.rc.TLS {
		security = fmt.Sprintf(`"tls": {"cert_file": %q, "key_file": %q, "ca_file": %q},`,
			r.set.AggCert(), r.set.AggKey(), r.set.SourcesCA())
	}
	r.cfg = writeConfig(r.t, fmt.Sprintf(`{"local_peer": "agg", %s
		"sources": %s, "tables": [{"name": %q, "period": %q}],
		"outputs": [{"name": %q, "kind": "aggregate", "input": %q, "expire": %q},
		            {"name": %q, "kind": "metadata", "expire": "2s"}],
		"max_source_entries": %d, "max_published_keys": %d,
		"diagnostics": {"listen": %q}}`,
		security, b, lab.LabTable, r.rc.Period.D().String(), lab.OutputTable, lab.LabTable,
		r.rc.SourceExpire.D().String(), lab.MetaTable, r.rc.MaxSourceEntries, r.rc.MaxPublishedKeys, r.diagAddr))
}

// startDaemon starts a daemon process (a new instance) on the
// configuration; the kernel kills it if this process dies.
func (r *loadRun) startDaemon() {
	t := r.t
	r.dmu.Lock()
	defer r.dmu.Unlock()
	r.instance++
	trace := filepath.Join(r.keep, fmt.Sprintf("load-trace-%d-%d.jsonl", os.Getpid(), r.instance))
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-config", r.cfg, "-events", "none")
	cmd.Env = append(os.Environ(), envLoadChild+"=1", envLoadTrace+"="+trace,
		envLoadProfile+"="+filepath.Join(r.keep, fmt.Sprintf("load-daemon-%d-%d-cpu-", os.Getpid(), r.instance)))
	cmd.Stdout = io.Discard
	errOut := &syncBuffer{}
	cmd.Stderr = errOut
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	runtime.LockOSThread()
	err := cmd.Start()
	runtime.UnlockOSThread()
	if err != nil {
		t.Fatal(err)
	}
	r.daemon, r.daemonErr = cmd, errOut
	r.traces = append(r.traces, trace)
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("daemon process %d log (tail):\n%s", cmd.Process.Pid, tail(errOut.String(), 8192))
		}
	})
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func (r *loadRun) daemonPID() int {
	r.dmu.Lock()
	defer r.dmu.Unlock()
	return r.daemon.Process.Pid
}

// killDaemon SIGKILLs the daemon process and waits for it, keeping its
// CPU time for the totals.
func (r *loadRun) killDaemon() {
	r.dmu.Lock()
	defer r.dmu.Unlock()
	if ps, err := load.ReadProc(r.daemon.Process.Pid); err == nil {
		r.daemonCPU += ps.CPUSeconds
	}
	if err := r.daemon.Process.Signal(syscall.SIGKILL); err != nil {
		r.t.Fatal(err)
	}
	_ = r.daemon.Wait()
}

// stopDaemon stops the daemon gracefully and requires exit status 0.
func (r *loadRun) stopDaemon() {
	r.dmu.Lock()
	defer r.dmu.Unlock()
	if err := r.daemon.Process.Signal(syscall.SIGTERM); err != nil {
		r.t.Fatal(err)
	}
	if err := r.daemon.Wait(); err != nil {
		r.t.Errorf("daemon exit after SIGTERM: %v\n%s", err, tail(r.daemonErr.String(), 4096))
	}
}

// signalDaemon sends sig to the current daemon process.
func (r *loadRun) signalDaemon(sig syscall.Signal) {
	r.dmu.Lock()
	defer r.dmu.Unlock()
	_ = r.daemon.Process.Signal(sig)
}

// profile captures a CPU profile of the daemon from now for d.
func (r *loadRun) profile(ctx context.Context, d time.Duration) {
	r.signalDaemon(syscall.SIGUSR1)
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
	r.signalDaemon(syscall.SIGUSR2)
	r.dmu.Lock()
	r.profiles++
	r.dmu.Unlock()
}

// probeVals are the probe listener headers a load probe reads.
var probeVals = []string{
	lab.OutVersionHeader, lab.OutRateHeader, lab.OutGenHeader, lab.MetaVersionHeader, lab.MetaGenHeader,
	lab.LeaseLeftHeader, lab.AuthorityHeader,
}

// probe asks node's probe listener about client's key over a pooled
// keep-alive connection.
func (r *loadRun) probe(ctx context.Context, node, client string) (lab.ProbeResponse, error) {
	pool := r.probes[node]
	c := <-pool
	defer func() { pool <- c }()
	r.nprobes.Add(1)
	status, vals, err := c.Get(ctx, lab.ClientHeader, client, probeVals)
	if err != nil {
		r.nprobeKO.Add(1)
		return lab.ProbeResponse{}, err
	}
	p := lab.ProbeResponse{Status: status, Authority: vals[6]}
	for i, dst := range []*int64{&p.Version, &p.Rate, &p.Gen, &p.MetaVersion, &p.MetaGen, &p.LeaseLeft} {
		if *dst, err = strconv.ParseInt(vals[i], 10, 64); err != nil {
			r.nprobeKO.Add(1)
			return p, fmt.Errorf("probe %s: %s %q: %w", node, probeVals[i], vals[i], err)
		}
	}
	if p.Authority != "aggregate" && p.Authority != "local" {
		r.nprobeKO.Add(1)
		return p, fmt.Errorf("probe %s: authority %q", node, p.Authority)
	}
	return p, nil
}

// send sends one lab request for client to node and returns the lookup
// count HAProxy answered with.
func (r *loadRun) send(ctx context.Context, node, client string) (int, int64, error) {
	s := r.senders[node]
	s.mu.Lock()
	defer s.mu.Unlock()
	r.nsamples.Add(1)
	status, vals, err := s.c.Get(ctx, lab.ClientHeader, client, []string{lab.LookupHeader})
	if err != nil || status != http.StatusOK {
		r.nsampKO.Add(1)
		return status, -1, err
	}
	n, err := strconv.ParseInt(vals[0], 10, 64)
	if err != nil {
		return status, -1, fmt.Errorf("lookup %q: %w", vals[0], err)
	}
	return status, n, nil
}

// nativeRate reads client's key on node's own input table: its
// http_req_cnt and http_req_rate, or ok false when absent.
func (r *loadRun) nativeRate(ctx context.Context, node *lab.Node, client string) (cnt, rate int64, ok bool, err error) {
	k, err := load.TableKey(client)
	if err != nil {
		return 0, 0, false, err
	}
	reply, err := node.Runtime(ctx, "show table "+lab.LabTable+" key "+netip.AddrFrom16(k).String())
	if err != nil {
		return 0, 0, false, err
	}
	if strings.TrimSpace(reply) == "" {
		return 0, 0, false, nil // HAProxy prints nothing for an absent key
	}
	tb, err := lab.ParseTable(reply)
	if err != nil {
		return 0, 0, false, err
	}
	if len(tb.Entries) == 0 {
		return 0, 0, false, nil
	}
	e := tb.Entries[0]
	return e.Data["http_req_cnt"], e.Data[fmt.Sprintf("http_req_rate(%d)", r.rc.Period.D().Milliseconds())], true, nil
}

// liveAll reports whether every node holds a live lease marker.
func (r *loadRun) liveAll(ctx context.Context) bool {
	for _, n := range r.nodes {
		p, err := r.probe(ctx, n.Name, faultClient)
		if err != nil || !liveMarker(p) {
			return false
		}
	}
	return true
}

func (r *loadRun) waitAllLive(within time.Duration, what string) time.Time {
	r.t.Helper()
	ctx := context.Background()
	for deadline := time.Now().Add(within); ; {
		if r.liveAll(ctx) {
			return time.Now()
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%s: no live lease marker on every node within %v\n%s", what, within,
				tail(r.daemonErr.String(), 4096))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// status reads the daemon's /status document.
func (r *loadRun) status(ctx context.Context) (*diag.Status, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+r.diagAddr+"/status", http.NoBody)
	if err != nil {
		return nil, err
	}
	res, err := r.httpc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	var st diag.Status
	if err := json.NewDecoder(res.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

// readyz reports whether /readyz answers 200.
func (r *loadRun) readyz(ctx context.Context) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+r.diagAddr+"/readyz", http.NoBody)
	if err != nil {
		return false
	}
	res, err := r.httpc.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode == http.StatusOK
}

// tablesUsed reads every node's input and output table occupancy.
func (r *loadRun) tablesUsed(ctx context.Context) (in, out map[string]int64, err error) {
	in, out = map[string]int64{}, map[string]int64{}
	for _, n := range r.nodes {
		reply, rerr := n.Runtime(ctx, "show table")
		if rerr != nil {
			return nil, nil, rerr
		}
		ts, perr := lab.ParseTableHeaders(reply)
		if perr != nil {
			return nil, nil, perr
		}
		for _, tb := range ts {
			switch tb.Name {
			case lab.LabTable:
				in[n.Name] = tb.Used
			case lab.OutputTable:
				out[n.Name] = tb.Used
			}
		}
	}
	return in, out, nil
}

// idlePct reads HAProxy's own Idle_pct from show info.
func idlePct(ctx context.Context, n *lab.Node) (int, error) {
	reply, err := n.Runtime(ctx, "show info")
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(reply) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "Idle_pct: "); ok {
			return strconv.Atoi(v)
		}
	}
	return 0, errors.New("show info: no Idle_pct")
}

// TestLiveLoad runs the frozen baseline recipe: population and
// synchronization, warm-up, steady and churn measurement with isolated
// propagation samples and decay tracking, an aggregator restart at
// populated cardinality under load, the oracle checks after the traffic
// stops, and the post-decay and post-expiry memory. It records the
// manifest's measurements and the load detail (labtest.Detail); a
// qualification failure is the runner's verdict on them, so the test
// itself fails only when the harness cannot carry the run out.
func TestLiveLoad(t *testing.T) {
	rc := loadRecipe(t)
	if len(rc.Sweep) > 0 {
		t.Fatalf("recipe %s is a sweep; TestLiveLoad runs the baseline", rc.Name)
	}
	rep := newLoadReport(t, rc)
	r := startLoad(t, rc)
	rep.Lab = r.l.Record
	mon := r.startMonitor()
	ctx := context.Background()

	// Population: one request per active slot on every source, at the
	// offered rate; then wait until the aggregator holds and publishes
	// every key with authority.
	r.setPhase("population")
	pop := r.gen.Run(ctx, load.Phase{Name: "population", Population: true, Rate: rc.Rate})
	rep.Phases = append(rep.Phases, phaseReport{Result: pop})
	popDone := time.Now()
	rep.Sync = r.waitSynced(popDone)

	if rc.Warmup > 0 {
		rep.Phases = append(rep.Phases, r.runPhase(ctx, mon, load.Phase{Name: "warmup", ID: 1, Rate: rc.Rate, Duration: rc.Warmup.D()}, false, true))
	}
	rep.Phases = append(rep.Phases, r.runPhase(ctx, mon, load.Phase{Name: "steady", ID: 2, Rate: rc.Rate, Duration: rc.Steady.D()}, true, true))
	replaced := 0
	if rc.Churn > 0 {
		rep.Phases = append(rep.Phases,
			r.runPhase(ctx, mon, load.Phase{Name: "churn", ID: 3, Rate: rc.Rate, Duration: rc.Churn.D(), Churn: true},
				true, true))
		replaced = rc.Replacements()
	}
	if rs := rc.Restart; rs != nil {
		r.setPhase("restart")
		mon.mark("restart")
		p := load.Phase{Name: "restart", ID: 4, Rate: rc.Rate, Duration: rs.Phase.D(), Replaced: replaced}
		done := make(chan load.Result, 1)
		go func() { done <- r.gen.Run(ctx, p) }()
		rep.Restart = r.restart(ctx, rs)
		rep.Phases = append(rep.Phases, phaseReport{Result: <-done})
	}
	stopped := time.Now()
	r.setPhase("after")
	mon.mark("after")
	rep.Oracle = r.oracleChecks(ctx, replaced)

	if rc.DecayWait > 0 {
		r.setPhase("decay")
		mon.mark("decay")
		time.Sleep(time.Until(stopped.Add(rc.DecayWait.D())))
		rep.PostDecay = r.retention(ctx, "decay")
		rep.PostDecay.AfterStopS = time.Since(stopped).Seconds()
	}
	if rc.ExpiryTimeout > 0 {
		r.setPhase("expiry")
		mon.mark("expiry")
		rep.PostExpiry = r.waitExpired(ctx, stopped.Add(rc.ExpiryTimeout.D()))
		rep.PostExpiry.AfterStopS = time.Since(stopped).Seconds()
	}
	r.waitDecayTrackers(rep)
	mon.stop()
	r.stopDaemon()
	rep.finish(r, mon)
}

// runPhase offers p. A sampled phase runs propagation samples (with
// decay tracking when decay is set) and, when profile is set, captures
// one CPU profile of the daemon from 30 s in, for 30 s (pprof's
// sampling costs about 1% of a CPU).
func (r *loadRun) runPhase(ctx context.Context, mon *monitor, p load.Phase, sampled, profile bool) phaseReport {
	r.setPhase(p.Name)
	mon.mark(p.Name)
	var smp *sampler
	pctx, cancel := context.WithCancel(ctx)
	var prof sync.WaitGroup
	if sampled {
		smp = r.startSampler(pctx, p.Name, p.Name == "steady")
		if profile {
			prof.Go(func() {
				select {
				case <-time.After(30 * time.Second):
					r.profile(pctx, 30*time.Second)
				case <-pctx.Done():
				}
			})
		}
	}
	res := r.gen.Run(ctx, p)
	cancel()
	prof.Wait()
	pr := phaseReport{Result: res}
	if smp != nil {
		pr.samples = smp.stop()
	}
	return pr
}

// waitSynced waits until every source holds exactly its populated keys
// in the daemon, every key is published, and every node holds a live
// marker, and returns how long that took after population.
func (r *loadRun) waitSynced(from time.Time) syncReport {
	rc := r.rc
	ctx := context.Background()
	union := rc.SharedKeys + len(rc.Sources)*(rc.ActiveKeys-rc.SharedKeys)
	var last string
	for deadline := from.Add(rc.SyncTimeout.D()); ; time.Sleep(100 * time.Millisecond) {
		st, err := r.status(ctx)
		ok := err == nil && st.Authority != nil && st.Authority.Leased && st.Authority.PublishedKeys >= union
		if err == nil {
			last = fmt.Sprintf("authority %+v", st.Authority)
			for _, s := range st.Sources {
				ok = ok && s.Entries >= rc.ActiveKeys
				last += fmt.Sprintf("; %s %d entries (%s)", s.Name, s.Entries, s.Reason)
			}
		}
		if ok && r.liveAll(ctx) {
			return syncReport{AfterPopulationMS: labtest.MS(time.Since(from)), PublishedKeys: st.Authority.PublishedKeys}
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("not synchronized within %v of population: %s", rc.SyncTimeout.D(), last)
		}
	}
}

type syncReport struct {
	AfterPopulationMS float64 `json:"after_population_ms"`
	PublishedKeys     int     `json:"published_keys"`
}

// sweepStep is one rate of the labelled sweep.
type sweepStep struct {
	Rate       int          `json:"rate_per_source"`
	Result     load.Result  `json:"generator"`
	Resources  resources    `json:"resources"`
	Prop       *propSummary `json:"propagation"`
	Bottleneck string       `json:"bottleneck"`
	// Sustained: the generator achieved the recipe's MinAchieved within
	// MaxOverrun. WithinTarget: also propagation p99 within the latency
	// target with no timeout and no authority loss.
	Sustained    bool `json:"sustained"`
	WithinTarget bool `json:"within_target"`
}

// TestLiveLoadSweep is the labelled rate sweep after the baseline: the
// same lab and population, then each recipe rate for a warm-up and a
// sampled measurement, stopping after the first rate that achieves less
// than SweepStopBelow of its schedule. It reports the highest rate the
// generator sustained and the highest that also met the latency target
// on this host; it is not a capacity claim for other hardware.
func TestLiveLoadSweep(t *testing.T) {
	rc := loadRecipe(t)
	if len(rc.Sweep) == 0 || rc.Rate < 1 {
		t.Fatalf("recipe %s is not a sweep with a population rate", rc.Name)
	}
	rep := newLoadReport(t, rc)
	r := startLoad(t, rc)
	rep.Lab = r.l.Record
	mon := r.startMonitor()
	ctx := context.Background()
	r.setPhase("population")
	mon.mark("population")
	pop := r.gen.Run(ctx, load.Phase{Name: "population", Population: true, Rate: rc.Rate})
	rep.Phases = append(rep.Phases, phaseReport{Result: pop})
	rep.Sync = r.waitSynced(time.Now())
	traceTimeout := ms(rc.Sample.Timeout.D())
	target := ms(rc.LatencyTarget.D())
	var steps []sweepStep
	for i, rate := range rc.Sweep {
		id := uint64(10 + 2*i)
		if rc.SweepWarmup > 0 {
			r.runPhase(ctx, mon, load.Phase{
				Name: fmt.Sprintf("sweep-%d-warmup", rate), ID: id, Rate: rate, Duration: rc.SweepWarmup.D(),
			}, false, false)
		}
		name := fmt.Sprintf("sweep-%d", rate)
		pr := r.runPhase(ctx, mon, load.Phase{Name: name, ID: id + 1, Rate: rate, Duration: rc.SweepMeasure.D()},
			true, false)
		pr.Resources = mon.phase(name)
		pr.Bottleneck = bottleneck(pr)
		st := sweepStep{
			Rate: rate, Result: pr.Result, Resources: pr.Resources, Bottleneck: pr.Bottleneck,
			Prop: summarize(pr.samples, readTraces(r.traces), traceTimeout),
		}
		st.Sustained = pr.Result.Shortfall == ""
		st.WithinTarget = st.Sustained && st.Prop.AllNodes.P99 <= target && st.Prop.Timeouts == 0 &&
			st.Prop.AuthorityLoss == 0 && st.Prop.Wrong == 0
		steps = append(steps, st)
		t.Logf("sweep %d/s/source: accepted %.0f/s (%.2f%%), propagation p99 %.1f ms (n=%d, timeouts %d), %s",
			rate, st.Result.AcceptedPerSecond, 100*st.Result.AchievedFraction, st.Prop.AllNodes.P99, st.Prop.Samples,
			st.Prop.Timeouts, st.Bottleneck)
		if pr.Result.AchievedFraction < rc.SweepStopBelow {
			break
		}
	}
	mon.stop()
	r.stopDaemon()
	rep.Sweep = steps
	rep.Monitor, rep.Marks = mon.all()
	rep.Phases[0].Resources = mon.phase("population")
	for _, s := range rep.Monitor {
		rep.PeakRSS = max(rep.PeakRSS, s.Daemon.HWMBytes)
	}
	sustained, within := 0, 0
	for _, s := range steps {
		if s.Sustained {
			sustained = max(sustained, s.Rate)
		}
		if s.WithinTarget {
			within = max(within, s.Rate)
		}
	}
	labtest.Measure(t, labtest.Measurement{
		Name: "sweep_highest_sustained", Value: float64(sustained), Unit: "per_s",
		Start: "labelled sweep", End: "highest offered rate per source the generator sustained (MinAchieved within MaxOverrun)",
		Note: "this host only; 0 means none", Samples: len(steps),
	})
	labtest.Measure(t, labtest.Measurement{
		Name: "sweep_highest_within_target", Value: float64(within), Unit: "per_s",
		Start: "labelled sweep",
		End:   "highest sustained rate per source whose propagation p99 met the target with no timeout or authority loss",
		Note:  "this host only; 0 means none", Samples: len(steps),
	})
	labtest.Detail(t, "load-sweep", rep.text(r), rep)
}
