//go:build linux

package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/load"
)

// monSample is one monitor reading (every second): CPU time and memory
// of every process, host CPU, HAProxy's own idle share and table
// occupancy, the daemon's status, and the generator's counts.
type monSample struct {
	At        time.Time                `json:"t"`
	Phase     string                   `json:"phase"`
	DaemonPID int                      `json:"daemon_pid"`
	Daemon    load.ProcStat            `json:"daemon"`
	Gen       load.ProcStat            `json:"generator"`
	Nodes     map[string]load.ProcStat `json:"nodes"`
	Host      load.HostStat            `json:"host"`
	Idle      map[string]int           `json:"haproxy_idle_pct"`
	InUsed    map[string]int64         `json:"input_used"`
	OutUsed   map[string]int64         `json:"output_used"`
	// From the daemon's /status (StatusOK false when it did not answer).
	StatusOK      bool           `json:"status_ok"`
	Entries       map[string]int `json:"entries"`
	Accepted      uint64         `json:"accepted"`
	OutputUpdates uint64         `json:"output_updates"`
	MaxQueued     int64          `json:"max_output_queued_bytes"`
	MaxLagMS      int64          `json:"max_publication_lag_ms"`
	EventQueue    int            `json:"event_queue"`
	Leased        bool           `json:"leased"`
	RosterReady   bool           `json:"roster_ready"`
	Published     int            `json:"published_keys"`
	LastPassMS    float64        `json:"last_pass_ms"`
	MaxPassMS     float64        `json:"max_pass_ms"`
	GenSent       uint64         `json:"generator_sent"`
	GenOK         uint64         `json:"generator_ok"`
}

type monitor struct {
	r     *loadRun
	stopC chan struct{}
	done  chan struct{}
	mu    sync.Mutex
	samp  []monSample
	marks []phaseMark
}

type phaseMark struct {
	Name string    `json:"name"`
	At   time.Time `json:"at"`
}

func (r *loadRun) startMonitor() *monitor {
	m := &monitor{r: r, stopC: make(chan struct{}), done: make(chan struct{})}
	go m.run()
	return m
}

func (m *monitor) mark(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.marks = append(m.marks, phaseMark{Name: name, At: time.Now()})
}

func (m *monitor) stop() {
	close(m.stopC)
	<-m.done
}

func (m *monitor) run() {
	defer close(m.done)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		m.sample()
		select {
		case <-m.stopC:
			return
		case <-tick.C:
		}
	}
}

func (m *monitor) sample() {
	r := m.r
	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	s := monSample{
		At: time.Now(), Phase: r.currentPhase(), Nodes: map[string]load.ProcStat{}, Idle: map[string]int{},
		Entries: map[string]int{},
	}
	s.DaemonPID = r.daemonPID()
	s.Daemon, _ = load.ReadProc(s.DaemonPID)
	s.Gen, _ = load.ReadProc(0)
	s.Host, _ = load.ReadHost()
	for _, n := range r.nodes {
		s.Nodes[n.Name], _ = load.ReadProc(n.PID())
		if v, err := idlePct(ctx, n); err == nil {
			s.Idle[n.Name] = v
		}
	}
	s.InUsed, s.OutUsed, _ = r.tablesUsed(ctx)
	if st, err := r.status(ctx); err == nil {
		s.StatusOK, s.RosterReady = true, st.RosterReady
		for _, src := range st.Sources {
			s.Entries[src.Name] = src.Entries
			s.Accepted += src.Counters.Accepted
			if d := src.Destination; d != nil {
				s.OutputUpdates += d.OutputUpdates
				s.MaxQueued = max(s.MaxQueued, d.OutputQueuedBytes)
				if d.PublicationLagMS != nil {
					s.MaxLagMS = max(s.MaxLagMS, *d.PublicationLagMS)
				}
			}
		}
		s.EventQueue = st.EventQueue.Depth
		if a := st.Authority; a != nil {
			s.Leased, s.Published, s.LastPassMS, s.MaxPassMS = a.Leased, a.PublishedKeys, a.LastPassMS, a.MaxPassMS
		}
	}
	s.GenSent, s.GenOK, _ = r.gen.Totals()
	m.mu.Lock()
	m.samp = append(m.samp, s)
	m.mu.Unlock()
}

// resources summarizes the monitor readings of one phase.
type resources struct {
	Samples int `json:"samples"`
	// CPU in percent of one core over the phase (the daemon only when
	// one process ran throughout).
	DaemonCPU    float64            `json:"daemon_cpu_percent"`
	GeneratorCPU float64            `json:"generator_cpu_percent"`
	NodeCPU      map[string]float64 `json:"haproxy_cpu_percent"`
	HostBusy     float64            `json:"host_busy_cores"`
	HostCPUs     int                `json:"host_cpus"`
	// HAProxy's own idle share (show info Idle_pct), the minimum and
	// mean of the readings per node.
	NodeIdleMin  map[string]int     `json:"haproxy_idle_min_pct"`
	NodeIdleMean map[string]float64 `json:"haproxy_idle_mean_pct"`
	// Daemon memory: mean and largest resident set read, and the peak
	// (VmHWM) of the process at the phase's end.
	DaemonRSSMean float64 `json:"daemon_rss_mean_bytes"`
	DaemonRSSMax  uint64  `json:"daemon_rss_max_bytes"`
	DaemonHWM     uint64  `json:"daemon_hwm_bytes"`
	NodeRSSMax    uint64  `json:"haproxy_rss_max_bytes"`
	// Rates from counter differences over the phase.
	WireUpdatesPerS   float64 `json:"wire_updates_per_s"`
	OutputUpdatesPerS float64 `json:"output_updates_per_s"`
	GeneratorOKPerS   float64 `json:"generator_ok_per_s"`
	// Largest output queue (bytes, any destination), publication lag,
	// event queue depth, and publisher pass seen.
	MaxQueuedBytes int64   `json:"max_output_queued_bytes"`
	MaxLagMS       int64   `json:"max_publication_lag_ms"`
	LagP99MS       int64   `json:"publication_lag_p99_ms"`
	MaxEventQueue  int     `json:"max_event_queue"`
	MaxPassMS      float64 `json:"max_pass_ms"`
	NotLeased      int     `json:"samples_not_leased"`
	// Retained entries and published keys at the phase's end.
	Entries       map[string]int   `json:"entries_end"`
	InputUsed     map[string]int64 `json:"haproxy_input_used_end"`
	OutputUsed    map[string]int64 `json:"haproxy_output_used_end"`
	PublishedKeys int              `json:"published_keys_end"`
}

func (m *monitor) phase(name string) resources {
	m.mu.Lock()
	var ss []monSample
	for _, s := range m.samp {
		if s.Phase == name {
			ss = append(ss, s)
		}
	}
	m.mu.Unlock()
	res := resources{
		Samples: len(ss), NodeCPU: map[string]float64{}, NodeIdleMin: map[string]int{},
		NodeIdleMean: map[string]float64{}, HostCPUs: numCPU(),
	}
	if len(ss) < 2 {
		return res
	}
	first, last := ss[0], ss[len(ss)-1]
	dt := last.At.Sub(first.At).Seconds()
	pct := func(a, b load.ProcStat) float64 { return (b.CPUSeconds - a.CPUSeconds) / dt * 100 }
	// Daemon CPU and counters over every process that ran in the
	// phase: a restarted process starts from zero.
	var dCPU float64
	var dAcc, dOut uint64
	for i := 1; i < len(ss); i++ {
		a, b := ss[i-1], ss[i]
		if a.DaemonPID == b.DaemonPID {
			dCPU += b.Daemon.CPUSeconds - a.Daemon.CPUSeconds
		} else {
			dCPU += b.Daemon.CPUSeconds
		}
		switch {
		case !a.StatusOK || !b.StatusOK:
		case a.DaemonPID == b.DaemonPID && b.Accepted >= a.Accepted && b.OutputUpdates >= a.OutputUpdates:
			dAcc += b.Accepted - a.Accepted
			dOut += b.OutputUpdates - a.OutputUpdates
		case a.DaemonPID != b.DaemonPID:
			dAcc += b.Accepted
			dOut += b.OutputUpdates
		}
	}
	res.DaemonCPU = dCPU / dt * 100
	res.GeneratorCPU = pct(first.Gen, last.Gen)
	for name := range last.Nodes {
		res.NodeCPU[name] = pct(first.Nodes[name], last.Nodes[name])
	}
	if dh := last.Host.Total - first.Host.Total; dh > 0 {
		res.HostBusy = (dh - (last.Host.Idle - first.Host.Idle)) / dt
	}
	var lags []int64
	idleSum := map[string]int{}
	for i, s := range ss {
		res.DaemonRSSMean += float64(s.Daemon.RSSBytes) / float64(len(ss))
		res.DaemonRSSMax = max(res.DaemonRSSMax, s.Daemon.RSSBytes)
		for _, p := range s.Nodes {
			res.NodeRSSMax = max(res.NodeRSSMax, p.RSSBytes)
		}
		for name, v := range s.Idle {
			if i == 0 || v < res.NodeIdleMin[name] {
				res.NodeIdleMin[name] = v
			}
			idleSum[name] += v
		}
		res.MaxQueuedBytes = max(res.MaxQueuedBytes, s.MaxQueued)
		res.MaxLagMS = max(res.MaxLagMS, s.MaxLagMS)
		res.MaxEventQueue = max(res.MaxEventQueue, s.EventQueue)
		res.MaxPassMS = max(res.MaxPassMS, s.LastPassMS)
		if s.StatusOK {
			lags = append(lags, s.MaxLagMS)
		}
		if !s.Leased {
			res.NotLeased++
		}
	}
	for name, v := range idleSum {
		res.NodeIdleMean[name] = float64(v) / float64(len(ss))
	}
	if len(lags) > 0 {
		slices.Sort(lags)
		res.LagP99MS = lags[min(len(lags)-1, len(lags)*99/100)]
	}
	res.DaemonHWM = last.Daemon.HWMBytes
	res.WireUpdatesPerS, res.OutputUpdatesPerS = float64(dAcc)/dt, float64(dOut)/dt
	res.GeneratorOKPerS = float64(last.GenOK-first.GenOK) / dt
	res.Entries, res.InputUsed, res.OutputUsed, res.PublishedKeys = last.Entries, last.InUsed, last.OutUsed, last.Published
	return res
}

// all returns every reading.
func (m *monitor) all() ([]monSample, []phaseMark) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.samp), slices.Clone(m.marks)
}

// nodeObs is one node's observation of a sample.
type nodeObs struct {
	Node string `json:"node"`
	// ObservedMS runs from the sample request's send to the answer of
	// the first probe that read the expected aggregate with authority
	// (an upper bound); UncertaintyMS is how much earlier it may have
	// become visible (back to the previous probe's send). -1 on timeout.
	ObservedMS    float64 `json:"observed_ms"`
	UncertaintyMS float64 `json:"uncertainty_ms"`
	Probes        int     `json:"probes"`
	// AuthorityLoss: some probe found no live lease marker.
	AuthorityLoss bool `json:"authority_loss,omitempty"`
	// Wrong is a rate read other than the expected 1 (0 if none).
	Wrong int64 `json:"wrong_rate,omitempty"`
}

// propSample is one isolated propagation sample: a fresh key, one
// request on one source, its expected aggregate 1 on every node.
type propSample struct {
	N        int       `json:"n"`
	Phase    string    `json:"phase"`
	Source   string    `json:"source"`
	Client   string    `json:"client"`
	Sent     time.Time `json:"sent"`
	AnswerMS float64   `json:"answer_ms"`
	Status   int       `json:"status"`
	Lookup   int64     `json:"lookup"`
	Nodes    []nodeObs `json:"nodes"`
	// AllMS is the time until every node observed it (-1 if any timed
	// out).
	AllMS         float64 `json:"all_ms"`
	Timeout       bool    `json:"timeout,omitempty"`
	AuthorityLoss bool    `json:"authority_loss,omitempty"`
	// Wrong: a node read another rate, the source's own count was not 1,
	// or another source held the key (the oracle disagreed).
	Wrong  bool   `json:"wrong,omitempty"`
	Oracle string `json:"oracle"`
	// Daemon-side stages from its trace, from Sent: session read, store
	// applied, output store published (-1 when unknown).
	RxMS        float64   `json:"rx_ms"`
	AppliedMS   float64   `json:"applied_ms"`
	PublishedMS float64   `json:"published_ms"`
	Decay       *decayObs `json:"decay,omitempty"`
}

// decayObs follows a sample's rate down to zero: when the source's own
// http_req_rate first read 0, and when each node's probe did, from Sent
// (see nodeZero for what counts as a node's zero).
type decayObs struct {
	NativeZeroMS float64            `json:"native_zero_ms"`
	NodeZeroMS   map[string]float64 `json:"node_zero_ms"`
	// NodeZeroKind says how each node's zero was seen: "published"
	// (an authoritative 0), "absent" (no entry: retired), or
	// "uncertified" (only an entry under another generation, persisting
	// past the native zero for longer than any rotation re-send).
	NodeZeroKind map[string]string `json:"node_zero_kind"`
	// LagMS is the latest node's zero less the native zero, and MinLagMS
	// the earliest's; either may be negative (a node reading zero while
	// the source still counted the request would be an understatement).
	LagMS         float64 `json:"lag_ms"`
	MinLagMS      float64 `json:"min_lag_ms"`
	Timeout       bool    `json:"timeout,omitempty"`
	AuthorityLoss bool    `json:"authority_loss,omitempty"`
	// Readings counts the probe readings per node.
	Readings map[string]int `json:"readings"`
	// Last is each node's last probe reading when the tracking timed
	// out, for the report.
	Last map[string]string `json:"last,omitempty"`
}

// decayReading is one probe reading of a decaying key on one node.
type decayReading struct {
	at   time.Time
	live bool // the node holds a live lease marker
	agg  bool // the key's entry is authoritative (version and generation)
	rate int64
	// present: the node holds an entry for the key (any version).
	present bool
}

// uncertifiedHold is how long a reading of an entry under another
// generation must persist, past the native zero, before it counts as the
// key's retirement rather than a rotation re-send in progress (those
// last 1-2 s at the frozen workload; each retirement rotation re-sends
// every entry before the marker under the new generation follows).
const uncertifiedHold = 3 * time.Second

// nodeZero decides from one node's readings (in time order) when the
// node's view of a decaying key reached zero, given the source's own
// zero. Only the final run of readings without an authoritative nonzero
// rate counts: an authoritative nonzero reading after a candidate zero
// discards it. Within that run, the zero is the first authoritative 0
// or absent entry ("published", "absent"); an entry under another
// generation is ambiguous (a rotation re-send in flight reads the same
// as a retired key left behind) and counts only when no definite zero
// follows and it persists from before native+hold to at least
// uncertifiedHold past the native zero ("uncertified", dated from the
// run's start). Readings without a live lease marker are ignored.
func nodeZero(rs []decayReading, native time.Time) (time.Time, string, bool) {
	var runStart, definite time.Time
	kind := ""
	var lastUncert time.Time
	for _, rd := range rs {
		if !rd.live {
			continue
		}
		switch {
		case rd.agg && rd.rate > 0:
			runStart, definite, kind, lastUncert = time.Time{}, time.Time{}, "", time.Time{}
		case rd.agg && rd.rate == 0, !rd.present:
			if runStart.IsZero() {
				runStart = rd.at
			}
			if definite.IsZero() {
				definite = rd.at
				kind = "published"
				if !rd.present {
					kind = "absent"
				}
			}
		default: // an entry under another generation
			if runStart.IsZero() {
				runStart = rd.at
			}
			lastUncert = rd.at
		}
	}
	switch {
	case !definite.IsZero():
		return definite, kind, true
	case !runStart.IsZero() && !native.IsZero() && !lastUncert.Before(native.Add(uncertifiedHold)):
		return runStart, "uncertified", true
	}
	return time.Time{}, "", false
}

type sampler struct {
	r      *loadRun
	label  string
	wg     sync.WaitGroup
	mu     sync.Mutex
	smp    []*propSample
	done   chan struct{}
	ticker sync.WaitGroup
}

var sampleSeq atomic.Int64

// startSampler starts one propagation sample per Sample.Interval until
// ctx ends; with decay, every DecayEvery-th sample is also followed to
// its zero (in the background, see waitDecayTrackers).
func (r *loadRun) startSampler(ctx context.Context, label string, decay bool) *sampler {
	s := &sampler{r: r, label: label, done: make(chan struct{})}
	spec := r.rc.Sample
	s.ticker.Go(func() {
		tick := time.NewTicker(spec.Interval.D())
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			n := int(sampleSeq.Add(1))
			ps := &propSample{N: n, Phase: label}
			s.mu.Lock()
			s.smp = append(s.smp, ps)
			s.mu.Unlock()
			s.wg.Go(func() {
				r.runSample(ps, n)
				// Every DecayEvery-th sample, rotating over the sources.
				k, j := n/spec.DecayEvery, n%spec.DecayEvery
				if decay && j == k%len(r.nodes) && ps.Status == 200 {
					r.decayWG.Go(func() { r.trackDecay(ps) })
				}
			})
		}
	})
	return s
}

// stop waits for the sampler's samples (not their decay trackers).
func (s *sampler) stop() []*propSample {
	s.ticker.Wait()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.smp)
}

func ms(d time.Duration) float64 { return labtest.MS(d) }

// runSample sends sample n and observes it on every node.
func (r *loadRun) runSample(ps *propSample, n int) {
	ctx := context.Background()
	spec := r.rc.Sample
	src := r.nodes[n%len(r.nodes)]
	ps.Source, ps.Client = src.Name, spec.SampleClient(n)
	ps.Sent = time.Now()
	status, lookup, err := r.send(ctx, src.Name, ps.Client)
	ps.AnswerMS, ps.Status, ps.Lookup = ms(time.Since(ps.Sent)), status, lookup
	ps.RxMS, ps.AppliedMS, ps.PublishedMS = -1, -1, -1
	if err != nil || status != 200 {
		ps.Wrong, ps.Oracle = true, fmt.Sprintf("request failed: status %d, %v", status, err)
		ps.AllMS, ps.Timeout = -1, true
		return
	}
	obs := make([]nodeObs, len(r.nodes))
	var wg sync.WaitGroup
	for i, node := range r.nodes {
		wg.Go(func() { obs[i] = r.observe(ctx, node.Name, ps.Client, ps.Sent, 1) })
	}
	wg.Wait()
	ps.Nodes = obs
	for _, o := range obs {
		switch {
		case o.ObservedMS < 0:
			ps.Timeout = true
		case ps.AllMS >= 0:
			ps.AllMS = max(ps.AllMS, o.ObservedMS)
		}
		ps.AuthorityLoss = ps.AuthorityLoss || o.AuthorityLoss
		ps.Wrong = ps.Wrong || o.Wrong != 0
	}
	if ps.Timeout {
		ps.AllMS = -1
	}
	// The independent oracle: HAProxy's own input tables. The source
	// counted exactly this one request; the next source never saw the
	// key; and the request's own lookup said 1.
	cnt, _, ok, err := r.nativeRate(ctx, src, ps.Client)
	other := r.nodes[(n+1)%len(r.nodes)]
	_, _, otherHas, oerr := r.nativeRate(ctx, other, ps.Client)
	switch {
	case err != nil || oerr != nil:
		ps.Wrong, ps.Oracle = true, fmt.Sprintf("oracle read failed: %v %v", err, oerr)
	case !ok || cnt != 1 || lookup != 1:
		ps.Wrong, ps.Oracle = true, fmt.Sprintf("source %s count %d (present %v), lookup %d; want 1", src.Name, cnt, ok,
			lookup)
	case otherHas:
		ps.Wrong, ps.Oracle = true, fmt.Sprintf("source %s also holds the key", other.Name)
	default:
		ps.Oracle = "ok"
	}
}

// observe probes node every ProbeInterval until it reads want with
// authority, or Sample.Timeout after sent.
func (r *loadRun) observe(ctx context.Context, node, client string, sent time.Time, want int64) nodeObs {
	spec := r.rc.Sample
	o := nodeObs{Node: node, ObservedMS: -1}
	prev := sent
	for deadline := sent.Add(spec.Timeout.D()); ; {
		ps := time.Now()
		p, err := r.probe(ctx, node, client)
		pr := time.Now()
		o.Probes++
		if err == nil {
			if !liveMarker(p) {
				o.AuthorityLoss = true
			}
			if p.Aggregate() && p.Rate >= 1 {
				if p.Rate != want {
					o.Wrong = p.Rate
				}
				if p.Rate >= want {
					o.ObservedMS, o.UncertaintyMS = ms(pr.Sub(sent)), ms(pr.Sub(prev))
					return o
				}
			}
		}
		prev = ps
		if pr.After(deadline) {
			return o
		}
		time.Sleep(spec.ProbeInterval.D())
	}
}

// trackDecay follows ps's rate to zero on its source and on every
// node, polling every DecayPoll from a period after the send until
// uncertifiedHold past the source's own zero (or 2 periods + 10 s), and
// decides each node's zero with nodeZero.
func (r *loadRun) trackDecay(ps *propSample) {
	ctx := context.Background()
	spec := r.rc.Sample
	period := r.rc.Period.D()
	d := &decayObs{
		NativeZeroMS: -1, NodeZeroMS: map[string]float64{}, NodeZeroKind: map[string]string{},
		Readings: map[string]int{},
	}
	time.Sleep(time.Until(ps.Sent.Add(period - time.Second)))
	var src *lab.Node
	for _, n := range r.nodes {
		if n.Name == ps.Source {
			src = n
		}
	}
	readings := map[string][]decayReading{}
	last := map[string]lab.ProbeResponse{}
	var native time.Time
	deadline := ps.Sent.Add(2*period + 10*time.Second)
	for ; ; time.Sleep(spec.DecayPoll.D()) {
		now := time.Now()
		if native.IsZero() {
			if _, rate, ok, err := r.nativeRate(ctx, src, ps.Client); err == nil && (!ok || rate == 0) {
				native = now
			}
		}
		for _, n := range r.nodes {
			at := time.Now()
			p, err := r.probe(ctx, n.Name, ps.Client)
			if err != nil {
				continue
			}
			live := liveMarker(p)
			if !live {
				d.AuthorityLoss = true
			}
			readings[n.Name] = append(readings[n.Name], decayReading{
				at: at, live: live, agg: p.Aggregate(), rate: p.Rate, present: p.Version != 0,
			})
			last[n.Name] = p
		}
		if !native.IsZero() && now.After(native.Add(uncertifiedHold+spec.DecayPoll.D())) {
			all := true
			for _, n := range r.nodes {
				_, _, ok := nodeZero(readings[n.Name], native)
				all = all && ok
			}
			if all {
				break
			}
		}
		if now.After(deadline) {
			break
		}
	}
	if !native.IsZero() {
		d.NativeZeroMS = ms(native.Sub(ps.Sent))
	}
	first := true
	for _, n := range r.nodes {
		d.Readings[n.Name] = len(readings[n.Name])
		z, kind, ok := nodeZero(readings[n.Name], native)
		if !ok || native.IsZero() {
			d.Timeout = true
			if d.Last == nil {
				d.Last = map[string]string{}
			}
			d.Last[n.Name] = fmt.Sprintf("%+v", last[n.Name])
			continue
		}
		d.NodeZeroMS[n.Name], d.NodeZeroKind[n.Name] = ms(z.Sub(ps.Sent)), kind
		lag := ms(z.Sub(native))
		if first {
			d.LagMS, d.MinLagMS, first = lag, lag, false
		}
		d.LagMS, d.MinLagMS = max(d.LagMS, lag), min(d.MinLagMS, lag)
	}
	r.decayMu.Lock()
	ps.Decay = d
	r.decayMu.Unlock()
}

// restartReport is the aggregator restart at populated cardinality.
type restartReport struct {
	// HWMBefore is the killed process's peak resident set, HWMAfter
	// the restarted one's at the end of the phase (resync included).
	HWMBefore uint64 `json:"hwm_before_bytes"`
	HWMAfter  uint64 `json:"hwm_after_bytes"`
	// EntriesBefore is the daemon's entries per source just before the
	// kill.
	EntriesBefore map[string]int `json:"entries_before"`
	// AuthorityEnd is, per node, from the SIGKILL to the first local
	// decision with no aggregate decision after it (lab probes every
	// 20 ms on a published key's lease marker).
	AuthorityEndMS     map[string]float64 `json:"authority_end_ms"`
	AuthorityEndUncert map[string]float64 `json:"authority_end_uncertainty_ms"`
	// RecoveryMS runs from the new process's start to every node
	// holding a live lease marker again; ReadyzMS to /readyz first
	// answering 200; both include connecting, the full resync of every
	// source, the 500 ms settle window after each finished resync
	// (phase 11, U4), and the first full publisher pass.
	RecoveryMS float64 `json:"recovery_ms"`
	ReadyzMS   float64 `json:"readyz_ms"`
	Recovered  bool    `json:"recovered"`
	// LeasedWhileNotReady counts status readings (every 50 ms) that
	// showed authority leased while the roster was not ready.
	LeasedWhileNotReady int `json:"leased_while_not_ready"`
	StatusReadings      int `json:"status_readings"`
	// Sentinels: keys given one request on one source, or on every
	// source, before the kill; after recovery every node must read the
	// sum of the sources' own rates.
	Sentinels      int    `json:"sentinels"`
	SentinelExcess int64  `json:"sentinel_max_excess"`
	SentinelShort  int64  `json:"sentinel_max_deficit"`
	SentinelNote   string `json:"sentinel_note,omitempty"`
}

// restart sends the sentinels, kills the daemon After into the restart
// phase, starts a new one at once, and measures the fallback and the
// recovery.
func (r *loadRun) restart(ctx context.Context, rs *load.RestartSpec) *restartReport {
	t := r.t
	start := time.Now()
	rep := &restartReport{AuthorityEndMS: map[string]float64{}, AuthorityEndUncert: map[string]float64{}}
	sentinels := r.sendSentinels(ctx, rs.Sentinels)
	rep.Sentinels = len(sentinels)
	time.Sleep(time.Until(start.Add(rs.After.D())))

	// Session generations change on a restart, and also whenever the
	// running daemon retires keys (it rotates and re-teaches), so the
	// killed process's generations are every one seen up to and just
	// after the kill (when it can no longer make new ones): its markers
	// are the authority that must end within 2 s, and markers of any
	// other generation the restarted process's recovery.
	type reading struct {
		at   time.Time
		live bool
		gen  int64
	}
	// Watch every node's lease marker and the daemon's status.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readings := make([][]reading, len(r.nodes))
	for i, n := range r.nodes {
		wg.Go(func() {
			for {
				at := time.Now()
				p, err := r.probe(ctx, n.Name, faultClient)
				if err == nil {
					readings[i] = append(readings[i], reading{at: at, live: liveMarker(p), gen: p.MetaGen})
				}
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		})
	}
	var readyAt atomic.Int64
	var leasedNotReady, statusReads atomic.Int64
	wg.Go(func() {
		for {
			if st, err := r.status(ctx); err == nil {
				statusReads.Add(1)
				if st.Authority != nil && st.Authority.Leased && !st.RosterReady {
					leasedNotReady.Add(1)
				}
			}
			if readyAt.Load() == 0 && r.readyz(ctx) {
				readyAt.Store(time.Now().UnixNano())
			}
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	})
	time.Sleep(500 * time.Millisecond)
	if st, err := r.status(ctx); err == nil {
		rep.EntriesBefore = map[string]int{}
		for _, s := range st.Sources {
			rep.EntriesBefore[s.Name] = s.Entries
		}
	}
	if ps, err := load.ReadProc(r.daemonPID()); err == nil {
		rep.HWMBefore = ps.HWMBytes
	}
	killed := time.Now()
	r.killDaemon()
	oldGens := make([]map[int64]bool, len(r.nodes))
	for i, n := range r.nodes {
		oldGens[i] = map[int64]bool{}
		if p, err := r.probe(ctx, n.Name, faultClient); err == nil && liveMarker(p) {
			oldGens[i][p.MetaGen] = true
		}
	}
	readyAt.Store(0)
	r.startDaemon()
	restarted := time.Now()
	readyAt.Store(0)
	newLive := func() bool {
		for i, n := range r.nodes {
			p, err := r.probe(ctx, n.Name, faultClient)
			if err != nil || !liveMarker(p) || oldGens[i][p.MetaGen] {
				return false
			}
		}
		return true
	}
	for deadline := restarted.Add(rs.RecoveryTimeout.D()); ; time.Sleep(20 * time.Millisecond) {
		if newLive() {
			rep.RecoveryMS, rep.Recovered = ms(time.Since(restarted)), true
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("restart: no new authority on every node within %v", rs.RecoveryTimeout.D())
			break
		}
	}
	time.Sleep(time.Second)
	close(stop)
	wg.Wait()
	if v := readyAt.Load(); v > 0 {
		rep.ReadyzMS = ms(time.Unix(0, v).Sub(restarted))
	}
	rep.LeasedWhileNotReady, rep.StatusReadings = int(leasedNotReady.Load()), int(statusReads.Load())
	for i, n := range r.nodes {
		var decisions []labtest.Decision
		for _, rd := range readings[i] {
			if !rd.at.After(killed) && rd.live {
				oldGens[i][rd.gen] = true
			}
		}
		for _, rd := range readings[i] {
			decisions = append(decisions, labtest.Decision{Sent: rd.at, Aggregate: rd.live && oldGens[i][rd.gen]})
		}
		v, u, _, ok := labtest.AuthorityEnd(decisions, killed)
		if !ok {
			t.Errorf("restart: the killed daemon's authority never ended on node %s", n.Name)
			v = -1
		}
		rep.AuthorityEndMS[n.Name], rep.AuthorityEndUncert[n.Name] = ms(v), ms(u)
	}
	if rep.Recovered {
		rep.SentinelExcess, rep.SentinelShort, rep.SentinelNote = r.checkSentinels(ctx, sentinels)
	}
	if ps, err := load.ReadProc(r.daemonPID()); err == nil {
		rep.HWMAfter = ps.HWMBytes
	}
	return rep
}

// sentinel is a key given one request on each of nodes before the kill.
type sentinel struct {
	client string
	nodes  []*lab.Node
}

func (r *loadRun) sendSentinels(ctx context.Context, n int) []sentinel {
	var out []sentinel
	for i := range n {
		single := sentinel{client: r.rc.Sample.SampleClient(int(sampleSeq.Add(1))), nodes: []*lab.Node{r.nodes[i%len(r.nodes)]}}
		all := sentinel{client: r.rc.Sample.SampleClient(int(sampleSeq.Add(1))), nodes: r.nodes}
		for _, s := range []sentinel{single, all} {
			for _, node := range s.nodes {
				if status, _, err := r.send(ctx, node.Name, s.client); err != nil || status != 200 {
					r.t.Errorf("sentinel %s on %s: status %d, %v", s.client, node.Name, status, err)
				}
			}
			out = append(out, s)
		}
	}
	// Let them propagate before the kill, so that the published state
	// the restart must not inflate holds them.
	for _, s := range out {
		for _, node := range r.nodes {
			r.observe(ctx, node.Name, s.client, time.Now(), int64(len(s.nodes)))
		}
	}
	return out
}

// checkSentinels compares every node's published rate for each sentinel
// with the sum of the sources' own rates, retrying for 10 s while they
// differ, and returns the largest excess and deficit seen at the end.
func (r *loadRun) checkSentinels(ctx context.Context, ss []sentinel) (excess, deficit int64, note string) {
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		excess, deficit, note = 0, 0, ""
		for _, s := range ss {
			var oracle int64
			for _, n := range r.nodes {
				_, rate, _, err := r.nativeRate(ctx, n, s.client)
				if err != nil {
					note = err.Error()
				}
				oracle += rate
			}
			for _, n := range r.nodes {
				p, err := r.probe(ctx, n.Name, s.client)
				if err != nil {
					note = err.Error()
					continue
				}
				got := int64(0)
				if p.Aggregate() {
					got = p.Rate
				}
				excess, deficit = max(excess, got-oracle), max(deficit, oracle-got)
				if got != oracle && note == "" {
					note = fmt.Sprintf("%s on %s: published %d, sources %d", s.client, n.Name, got, oracle)
				}
			}
		}
		if (excess <= 1 && deficit <= 1) || time.Now().After(deadline) {
			return excess, deficit, note
		}
	}
}

// oracleReport is what the independent oracles found once the traffic
// stopped.
type oracleReport struct {
	// EntriesDaemon and EntriesHAProxy are the retained entries per
	// source in the daemon and in HAProxy's own input table (show
	// table), read until they agree (15 s at most).
	EntriesDaemon  map[string]int   `json:"entries_daemon"`
	EntriesHAProxy map[string]int64 `json:"entries_haproxy"`
	Mismatch       int64            `json:"entries_mismatch"`
	// LoadKeys load keys (seeded), each probed on one node and compared
	// with the sum of the sources' own rates: MaxExcess and MaxDeficit
	// (published minus sources), and BeyondTolerance, the largest excess
	// over the tolerance, or 0. The tolerance, 1 + ceil(sum × 1 s /
	// period), allows a published value up to a second older than the
	// sources' readings (the 100 ms evaluation cadence, propagation, and
	// the readings' own spread) while traffic-free decay lowers them;
	// a replayed contribution counted twice would exceed it by the
	// whole contribution.
	LoadKeys        int   `json:"load_keys"`
	MaxExcess       int64 `json:"max_excess"`
	MaxDeficit      int64 `json:"max_deficit"`
	BeyondTolerance int64 `json:"beyond_tolerance"`
	NotAuthority    int   `json:"not_authoritative"`
}

func (r *loadRun) oracleChecks(ctx context.Context, replaced int) *oracleReport {
	rep := &oracleReport{EntriesHAProxy: map[string]int64{}}
	time.Sleep(2 * time.Second)
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		st, err := r.status(ctx)
		in, _, terr := r.tablesUsed(ctx)
		if err == nil && terr == nil {
			rep.EntriesDaemon, rep.EntriesHAProxy, rep.Mismatch = map[string]int{}, in, 0
			for _, s := range st.Sources {
				rep.EntriesDaemon[s.Name] = s.Entries
				d := int64(s.Entries) - in[s.Name]
				rep.Mismatch += max(d, -d)
			}
			if rep.Mismatch == 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			break
		}
	}
	const keys = 200
	rc := r.rc
	for i := range keys {
		src := i % len(r.nodes)
		slot := rc.Pick(r.seed, src, 99, uint64(i))
		client := rc.Client(src, slot, rc.Generation(slot, replaced))
		var oracle int64
		for _, n := range r.nodes {
			_, rate, _, err := r.nativeRate(ctx, n, client)
			if err != nil {
				r.t.Errorf("oracle %s on %s: %v", client, n.Name, err)
			}
			oracle += rate
		}
		p, err := r.probe(ctx, r.nodes[src].Name, client)
		if err != nil {
			r.t.Errorf("oracle probe %s: %v", client, err)
			continue
		}
		got := int64(0)
		if p.Aggregate() {
			got = p.Rate
		} else if oracle > 0 {
			rep.NotAuthority++
		}
		rep.LoadKeys++
		rep.MaxExcess, rep.MaxDeficit = max(rep.MaxExcess, got-oracle), max(rep.MaxDeficit, oracle-got)
		periodMS := r.rc.Period.D().Milliseconds()
		tolerance := 1 + (oracle*1000+periodMS-1)/periodMS
		rep.BeyondTolerance = max(rep.BeyondTolerance, got-oracle-tolerance)
	}
	return rep
}

// retentionReport is the daemon's and HAProxy's retained state at one
// moment after the traffic stopped.
type retentionReport struct {
	Label         string           `json:"label"`
	AfterStopS    float64          `json:"after_stop_s"`
	DaemonRSS     uint64           `json:"daemon_rss_bytes"`
	DaemonHWM     uint64           `json:"daemon_hwm_bytes"`
	Entries       map[string]int   `json:"entries"`
	PublishedKeys int              `json:"published_keys"`
	InputUsed     map[string]int64 `json:"haproxy_input_used"`
	OutputUsed    map[string]int64 `json:"haproxy_output_used"`
	Complete      bool             `json:"complete"`
}

func (r *loadRun) retention(ctx context.Context, label string) *retentionReport {
	rep := &retentionReport{Label: label, Entries: map[string]int{}}
	if ps, err := load.ReadProc(r.daemonPID()); err == nil {
		rep.DaemonRSS, rep.DaemonHWM = ps.RSSBytes, ps.HWMBytes
	}
	if st, err := r.status(ctx); err == nil {
		for _, s := range st.Sources {
			rep.Entries[s.Name] = s.Entries
		}
		if st.Authority != nil {
			rep.PublishedKeys = st.Authority.PublishedKeys
		}
	}
	rep.InputUsed, rep.OutputUsed, _ = r.tablesUsed(ctx)
	return rep
}

// waitExpired waits until every entry expired in the daemon and in
// HAProxy's input tables, or until deadline, and reads the retention.
func (r *loadRun) waitExpired(ctx context.Context, deadline time.Time) *retentionReport {
	for {
		rep := r.retention(ctx, "expiry")
		empty := len(rep.Entries) == len(r.nodes)
		for name, n := range rep.Entries {
			empty = empty && n == 0 && rep.InputUsed[name] == 0
		}
		if empty || time.Now().After(deadline) {
			rep.Complete = empty
			return rep
		}
		time.Sleep(5 * time.Second)
	}
}

func (r *loadRun) waitDecayTrackers(_ *loadReport) { r.decayWG.Wait() }
