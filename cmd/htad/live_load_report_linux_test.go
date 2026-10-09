//go:build linux

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/load"
)

func numCPU() int { return runtime.NumCPU() }

// environment records what the load ran on.
type environment struct {
	CPUModel   string `json:"cpu_model"`
	CPUs       int    `json:"cpus"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	MemTotal   string `json:"mem_total"`
	OS         string `json:"os"`
	Kernel     string `json:"kernel"`
	GoVersion  string `json:"go_version"`
	// CPUAllowed is this process's Cpus_allowed_list; no process of the
	// run sets an affinity, so the generator, the probes, the four
	// HAProxy processes, and the daemon all share these CPUs.
	CPUAllowed      string `json:"cpus_allowed"`
	SharesCPU       bool   `json:"generator_shares_cpu_with_system"`
	CPUAllocation   string `json:"cpu_allocation"`
	TLS             string `json:"tls"`
	HAProxyThreads  int    `json:"haproxy_threads"`
	DaemonGOMAXPROC string `json:"daemon_gomaxprocs"`
	// Timer: the finest step time.Now showed, and how late 1 ms sleeps
	// woke (p50, p99, max), which bounds the generator's scheduling and
	// the probes' spacing.
	ClockStepNS       int64   `json:"clock_step_ns"`
	SleepOvershootP50 float64 `json:"sleep_1ms_overshoot_p50_ms"`
	SleepOvershootP99 float64 `json:"sleep_1ms_overshoot_p99_ms"`
	SleepOvershootMax float64 `json:"sleep_1ms_overshoot_max_ms"`
}

func readEnvironment(rc *load.Recipe) environment {
	env := environment{
		CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), GoVersion: runtime.Version(), SharesCPU: true,
		CPUAllocation: "no CPU affinity or quota: generator, probes, monitor, 4 HAProxy processes, and the daemon " +
			"share every CPU",
		HAProxyThreads: rc.HAProxyThreads, DaemonGOMAXPROC: "default (one per CPU)",
	}
	if rc.TLS {
		env.TLS = "mutual TLS on every peers session: TLS 1.3 minimum (HAProxy ssl-min-ver TLSv1.3), ECDSA P-256 " +
			"certificates from disposable lab CAs (peertlstest), verify required both ways, verifyhost on the nodes, " +
			"per-source identity on the daemon"
	} else {
		env.TLS = "plaintext loopback lab"
	}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for line := range strings.Lines(string(b)) {
			if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == "model name" {
				env.CPUModel = strings.TrimSpace(v)
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		line, _, _ := strings.Cut(string(b), "\n")
		env.MemTotal = strings.TrimSpace(strings.TrimPrefix(line, "MemTotal:"))
	}
	if b, err := os.ReadFile("/etc/os-release"); err == nil {
		for line := range strings.Lines(string(b)) {
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "PRETTY_NAME="); ok {
				env.OS = strings.Trim(v, `"`)
			}
		}
	}
	if b, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		env.Kernel = strings.TrimSpace(string(b))
	}
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for line := range strings.Lines(string(b)) {
			if v, ok := strings.CutPrefix(line, "Cpus_allowed_list:"); ok {
				env.CPUAllowed = strings.TrimSpace(v)
			}
		}
	}
	step := int64(math.MaxInt64)
	for range 1000 {
		a := time.Now()
		b := time.Now()
		for b.Equal(a) {
			b = time.Now()
		}
		step = min(step, b.Sub(a).Nanoseconds())
	}
	env.ClockStepNS = step
	var over []float64
	for range 200 {
		a := time.Now()
		time.Sleep(time.Millisecond)
		over = append(over, labtest.MS(time.Since(a)-time.Millisecond))
	}
	slices.Sort(over)
	env.SleepOvershootP50, env.SleepOvershootP99, env.SleepOvershootMax = over[100], over[197], over[199]
	return env
}

// phaseReport is one phase: what the generator achieved, the resources
// it used, its propagation samples, and the bottleneck reading.
type phaseReport struct {
	Result     load.Result  `json:"generator"`
	Resources  resources    `json:"resources"`
	Bottleneck string       `json:"bottleneck"`
	Prop       *propSummary `json:"propagation,omitempty"`
	samples    []*propSample
}

// propSummary summarizes a phase's propagation samples. Percentiles
// are over every sample, timeouts counted as the slowest (a p99 that
// lands on one reads as the timeout), never dropped.
type propSummary struct {
	Samples       int `json:"samples"`
	Timeouts      int `json:"timeouts"`
	AuthorityLoss int `json:"authority_loss"`
	Wrong         int `json:"wrong"`
	// AllNodes: send to the last node observing; PerNode: every node's
	// observation; Answer: the triggering request's HTTP round trip.
	AllNodes load.Percentiles `json:"all_nodes_ms"`
	PerNode  load.Percentiles `json:"per_node_ms"`
	Answer   load.Percentiles `json:"request_answer_ms"`
	// Stages from the daemon's trace, from the request's send: its
	// session read the update (HAProxy's sampling and push, TLS, and the
	// read), the store applied it (event queue and apply), the output
	// store held the rate (publisher pass), and the last node observed
	// it (output queue, write, HAProxy's apply, probe spacing).
	Rx           load.Percentiles `json:"daemon_rx_ms"`
	Applied      load.Percentiles `json:"daemon_applied_ms"`
	Published    load.Percentiles `json:"daemon_published_ms"`
	PubToObserve load.Percentiles `json:"published_to_all_nodes_ms"`
	Traced       int              `json:"traced"`
	// UncertaintyMeanMS is the mean of the per-node uncertainties (the
	// probe spacing plus a probe round trip).
	UncertaintyMeanMS float64 `json:"uncertainty_mean_ms"`
}

// loadReport collects the run for the measurements and the detail.
type loadReport struct {
	t          *testing.T
	Recipe     *load.Recipe     `json:"recipe"`
	Seed       uint64           `json:"seed"`
	Env        environment      `json:"environment"`
	Lab        lab.RunRecord    `json:"lab"`
	Caps       map[string]int   `json:"caps"`
	Phases     []phaseReport    `json:"phases"`
	Sync       syncReport       `json:"sync"`
	Restart    *restartReport   `json:"restart,omitempty"`
	Oracle     *oracleReport    `json:"oracle,omitempty"`
	PostDecay  *retentionReport `json:"post_decay,omitempty"`
	PostExpiry *retentionReport `json:"post_expiry,omitempty"`
	Decay      *decaySummary    `json:"decay,omitempty"`
	PeakRSS    uint64           `json:"daemon_peak_rss_bytes"`
	Profiles   []string         `json:"daemon_cpu_profiles"`
	// ProfileTops is `go tool pprof -top` of each profile, when the go
	// command was available.
	ProfileTops map[string]string `json:"daemon_cpu_profile_tops,omitempty"`
	Sweep       []sweepStep       `json:"sweep,omitempty"`
	Monitor     []monSample       `json:"monitor"`
	Marks       []phaseMark       `json:"marks"`
	Samples     []*propSample     `json:"samples"`
	Traffic     lab.Traffic       `json:"lab_traffic"`
}

type decaySummary struct {
	Tracked       int     `json:"tracked"`
	Timeouts      int     `json:"timeouts"`
	AuthorityLoss int     `json:"authority_loss"`
	LagMaxMS      float64 `json:"lag_max_ms"`
	LagP50MS      float64 `json:"lag_p50_ms"`
	LagMinMS      float64 `json:"lag_min_ms"`
	// NodeLagMinMS is the earliest any node read zero relative to the
	// source's own zero (negative: before it); Kinds counts how the node
	// zeros were seen (nodeZero).
	NodeLagMinMS float64        `json:"node_lag_min_ms"`
	Kinds        map[string]int `json:"kinds"`
	ZeroAfterMin float64        `json:"native_zero_after_send_min_ms"`
	ZeroAfterMax float64        `json:"native_zero_after_send_max_ms"`
}

func newLoadReport(t *testing.T, rc *load.Recipe) *loadReport {
	return &loadReport{
		t: t, Recipe: rc, Seed: labtest.Seed(t), Env: readEnvironment(rc),
		Caps: map[string]int{
			"max_source_entries": rc.MaxSourceEntries, "max_published_keys": rc.MaxPublishedKeys,
			"source_table_size": rc.SourceTableSize, "output_table_size": rc.OutputTableSize,
			"output_queue_soft_bytes": 256 << 10, "output_queue_hard_bytes": 64 << 20, "event_queue": 1024,
		},
	}
}

// percentilesOf summarizes millisecond values; negative ones are
// timeouts and count as the slowest (reported as timeout), unless
// timeout is NaN, which keeps every value as it is.
func percentilesOf(vals []float64, timeout float64) load.Percentiles {
	if len(vals) == 0 {
		return load.Percentiles{}
	}
	s := make([]float64, len(vals))
	for i, v := range vals {
		if v < 0 && !math.IsNaN(timeout) {
			v = timeout
		}
		s[i] = v
	}
	slices.Sort(s)
	at := func(q float64) float64 { return s[min(len(s)-1, int(q*float64(len(s))))] }
	return load.Percentiles{N: uint64(len(s)), P50: at(0.5), P90: at(0.9), P99: at(0.99), Max: s[len(s)-1]}
}

// readTraces reads the daemon processes' sample traces: the first line
// per key.
func readTraces(paths []string) map[string]traceLine {
	out := map[string]traceLine{}
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			var l traceLine
			if json.Unmarshal(sc.Bytes(), &l) != nil || l.Key == "" {
				continue
			}
			if _, seen := out[l.Key]; !seen {
				out[l.Key] = l
			}
		}
		_ = f.Close()
	}
	return out
}

func summarize(ss []*propSample, traces map[string]traceLine, timeoutMS float64) *propSummary {
	sum := &propSummary{Samples: len(ss)}
	var all, per, ans, rx, ap, pub, p2o []float64
	var unc float64
	nUnc := 0
	for _, s := range ss {
		if s.Timeout {
			sum.Timeouts++
		}
		if s.AuthorityLoss {
			sum.AuthorityLoss++
		}
		if s.Wrong {
			sum.Wrong++
		}
		all = append(all, s.AllMS)
		ans = append(ans, s.AnswerMS)
		for _, o := range s.Nodes {
			per = append(per, o.ObservedMS)
			if o.ObservedMS >= 0 {
				unc += o.UncertaintyMS
				nUnc++
			}
		}
		k, err := load.TableKey(s.Client)
		if err != nil {
			continue
		}
		if l, ok := traces[netipKey(k)]; ok {
			sent := s.Sent.UnixNano()
			s.RxMS, s.AppliedMS = float64(l.Rx-sent)/1e6, float64(l.Applied-sent)/1e6
			rx, ap = append(rx, s.RxMS), append(ap, s.AppliedMS)
			if l.Published > 0 {
				s.PublishedMS = float64(l.Published-sent) / 1e6
				pub = append(pub, s.PublishedMS)
				if s.AllMS >= 0 {
					p2o = append(p2o, s.AllMS-s.PublishedMS)
				}
			}
			sum.Traced++
		}
	}
	sum.AllNodes, sum.PerNode, sum.Answer = percentilesOf(all, timeoutMS), percentilesOf(per, timeoutMS),
		percentilesOf(ans, timeoutMS)
	// Stage times are differences of two clocks' readings (this
	// process's and the daemon's polling): they can be slightly
	// negative, never a timeout.
	sum.Rx, sum.Applied, sum.Published, sum.PubToObserve = percentilesOf(rx, math.NaN()), percentilesOf(ap, math.NaN()),
		percentilesOf(pub, math.NaN()), percentilesOf(p2o, math.NaN())
	if nUnc > 0 {
		sum.UncertaintyMeanMS = unc / float64(nUnc)
	}
	return sum
}

// bottleneck reads a phase's numbers: a shortfall is attributed to
// HAProxy when a node had no idle time, to the host when the CPUs were
// all busy, and to the generator when it fell behind its schedule while
// HAProxy still idled; otherwise the system kept up.
func bottleneck(p phaseReport) string {
	res, g := p.Resources, p.Result
	var notes []string
	for name, v := range res.NodeIdleMin {
		if v <= 5 {
			notes = append(notes, fmt.Sprintf("haproxy %s idle down to %d%% (%.0f%% CPU)", name, v, res.NodeCPU[name]))
		}
	}
	slices.Sort(notes)
	switch {
	case res.HostCPUs == 0:
	case res.HostBusy >= 0.95*float64(res.HostCPUs):
		notes = append(notes, fmt.Sprintf("host CPUs saturated (%.1f of %d busy)", res.HostBusy, res.HostCPUs))
	case res.HostBusy >= 0.8*float64(res.HostCPUs):
		notes = append(notes, fmt.Sprintf("host CPUs mostly busy (%.1f of %d)", res.HostBusy, res.HostCPUs))
	}
	if g.MaxLagMS > 100 || g.LateOver10ms > g.Scheduled/100 {
		notes = append(notes, fmt.Sprintf("generator behind schedule (max lag %.0f ms, %d sent >10 ms late)",
			g.MaxLagMS, g.LateOver10ms))
	}
	if res.DaemonCPU >= 0.9*float64(res.HostCPUs)*100 {
		notes = append(notes, fmt.Sprintf("daemon CPU %.0f%%", res.DaemonCPU))
	}
	verdict := "kept up"
	if g.Shortfall != "" {
		verdict = "SHORTFALL: " + g.Shortfall
	}
	if len(notes) == 0 {
		return verdict + "; no saturated component"
	}
	return verdict + "; " + strings.Join(notes, "; ")
}

// profiles lists the daemon CPU profiles this run wrote.
func (r *loadRun) profileFiles() []string {
	var out []string
	for inst := 1; inst <= r.instance; inst++ {
		for n := 1; n <= 8; n++ {
			p := fmt.Sprintf("%s/load-daemon-%d-%d-cpu-%d.pprof", r.keep, os.Getpid(), inst, n)
			if _, err := os.Stat(p); err == nil {
				out = append(out, p)
			}
		}
	}
	return out
}

// topProfile renders the top functions of a CPU profile with the go
// command when it is available (best effort: the report keeps the
// profile itself either way).
func topProfile(path string) string {
	goCmd, err := exec.LookPath("go")
	if err != nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, goCmd, "tool", "pprof", "-top", "-nodecount=25", path).Output()
	if err != nil {
		return ""
	}
	return string(out)
}

const gib = 1 << 30

// finish records the measurements the manifest bounds and the detail.
func (rep *loadReport) finish(r *loadRun, mon *monitor) {
	t := rep.t
	traces := readTraces(r.traces)
	timeoutMS := ms(r.rc.Sample.Timeout.D())
	var steadyChurn []*propSample
	for i := range rep.Phases {
		p := &rep.Phases[i]
		p.Resources = mon.phase(p.Result.Name)
		p.Bottleneck = bottleneck(*p)
		if len(p.samples) > 0 || p.Result.Name == "steady" || p.Result.Name == "churn" {
			p.Prop = summarize(p.samples, traces, timeoutMS)
			steadyChurn = append(steadyChurn, p.samples...)
		}
		rep.PeakRSS = max(rep.PeakRSS, p.Resources.DaemonHWM)
	}
	rep.Samples = steadyChurn
	if rep.Restart != nil {
		rep.PeakRSS = max(rep.PeakRSS, rep.Restart.HWMBefore, rep.Restart.HWMAfter)
	}
	for _, rr := range []*retentionReport{rep.PostDecay, rep.PostExpiry} {
		if rr != nil {
			rep.PeakRSS = max(rep.PeakRSS, rr.DaemonHWM)
		}
	}
	r.decayMu.Lock()
	var lags, zeros []float64
	dec := &decaySummary{Kinds: map[string]int{}}
	firstLag := true
	for _, s := range steadyChurn {
		if s.Decay == nil {
			continue
		}
		dec.Tracked++
		switch {
		case s.Decay.Timeout:
			dec.Timeouts++
		default:
			lags = append(lags, s.Decay.LagMS)
			zeros = append(zeros, s.Decay.NativeZeroMS)
			if firstLag || s.Decay.MinLagMS < dec.NodeLagMinMS {
				dec.NodeLagMinMS, firstLag = s.Decay.MinLagMS, false
			}
		}
		for _, k := range s.Decay.NodeZeroKind {
			dec.Kinds[k]++
		}
		if s.Decay.AuthorityLoss {
			dec.AuthorityLoss++
		}
	}
	r.decayMu.Unlock()
	if len(lags) > 0 {
		slices.Sort(lags)
		slices.Sort(zeros)
		dec.LagMinMS, dec.LagP50MS, dec.LagMaxMS = lags[0], lags[len(lags)/2], lags[len(lags)-1]
		dec.ZeroAfterMin, dec.ZeroAfterMax = zeros[0], zeros[len(zeros)-1]
	}
	rep.Decay = dec
	rep.Profiles = r.profileFiles()
	rep.ProfileTops = map[string]string{}
	for _, p := range rep.Profiles {
		if top := topProfile(p); top != "" {
			rep.ProfileTops[p] = top
		}
	}
	rep.Monitor, rep.Marks = mon.all()
	sent, ok, failed := r.gen.Totals()
	rep.Traffic = lab.Traffic{
		Requests: sent + r.nsamples.Load(), OK: ok, Errors: failed, Probes: r.nprobes.Load(),
		ProbeErrors: r.nprobeKO.Load(),
	}

	measure := func(name string, v float64, unit string, bound float64, start, end, note string, n int) {
		labtest.Measure(t, labtest.Measurement{
			Name: name, Value: v, Unit: unit, Bound: bound, Start: start, End: end, Note: note, Samples: n,
		})
	}
	spec := r.rc.Sample
	target := ms(r.rc.LatencyTarget.D())
	for _, p := range rep.Phases {
		name := p.Result.Name
		if name != "steady" && name != "churn" {
			continue
		}
		g, res := p.Result, p.Resources
		measure(name+"_achieved", 100*g.AchievedFraction, "percent", 100,
			"the phase's scheduled requests (offered rate × length × sources)", "requests answered 200",
			p.Bottleneck, int(g.Scheduled))
		measure(name+"_schedule_overrun", 1000*g.OverrunS, "ms", ms(r.rc.MaxOverrun.D()),
			"the schedule's end", "the phase's last answer", "positive when the offered rate was not sustained", 0)
		measure(name+"_accepted_http_per_s", g.AcceptedPerSecond, "per_s", 0, "phase start", "last answer",
			fmt.Sprintf("offered %d/s per source × %d sources", g.RatePerSource, len(r.nodes)), int(g.OK))
		measure(name+"_wire_updates_per_s", res.WireUpdatesPerS, "per_s", 0, "phase", "phase",
			"updates the daemon accepted from all sources (status counters)", res.Samples)
		measure(name+"_output_updates_per_s", res.OutputUpdatesPerS, "per_s", 0, "phase", "phase",
			"output updates written to all destinations (status counters)", res.Samples)
		measure(name+"_daemon_cpu", res.DaemonCPU, "percent", 0, "phase", "phase", "percent of one CPU", res.Samples)
		measure(name+"_max_publication_lag", float64(res.MaxLagMS), "ms", 0, "phase", "phase",
			"largest destination publication lag the daemon reported (1 s readings)", res.Samples)
		measure(name+"_max_output_queue", float64(res.MaxQueuedBytes), "bytes", 0, "phase", "phase",
			"largest output queue of any destination (1 s readings)", res.Samples)
		pr := p.Prop
		measure(name+"_propagation_p99", pr.AllNodes.P99, "ms", target,
			"the sample request's send (a fresh key, one request on one source)",
			"the last node's first probe reading the aggregate 1 with authority",
			fmt.Sprintf("timeouts (%v) counted as the slowest; per-node p99 %.1f ms; probe spacing %v, mean "+
				"uncertainty %.1f ms", spec.Timeout.D(), pr.PerNode.P99, spec.ProbeInterval.D(), pr.UncertaintyMeanMS),
			pr.Samples)
		measure(name+"_propagation_timeouts", float64(pr.Timeouts), "count", 0, "sample send",
			fmt.Sprintf("no expected aggregate within %v", spec.Timeout.D()), "", pr.Samples)
		measure(name+"_propagation_authority_loss", float64(pr.AuthorityLoss), "count", 0, "sample send",
			"observation", "samples during which some node had no live lease marker", pr.Samples)
		measure(name+"_propagation_wrong", float64(pr.Wrong), "count", 0, "sample send", "observation and oracle",
			"a node read another rate, or the source tables disagreed with the one request", pr.Samples)
	}
	if d := rep.Decay; d != nil {
		measure("decay_zero_lag", d.LagMaxMS, "ms", target+ms(spec.DecayPoll.D()),
			"the sample's source table first reading http_req_rate 0 (polled every "+spec.DecayPoll.D().String()+")",
			"the last node reading 0 (published zero or retired key)",
			fmt.Sprintf("worst of %d tracked steady samples (per sample the last node); p50 %.0f ms, min %.0f ms; "+
				"earliest node %.0f ms (negative = before the source's zero); zero kinds %v", d.Tracked, d.LagP50MS,
				d.LagMinMS, d.NodeLagMinMS, d.Kinds),
			d.Tracked)
		measure("decay_timeouts", float64(d.Timeouts+d.AuthorityLoss), "count", 0, "sample send",
			"zero on the source and every node within 2 periods + 10 s",
			fmt.Sprintf("counts tracked samples that timed out (%d) plus those with any probe lacking a live lease "+
				"marker while tracked (%d)", d.Timeouts, d.AuthorityLoss), d.Tracked)
	}
	measure("daemon_peak_rss", float64(rep.PeakRSS), "bytes", 2*gib, "every daemon process", "its end",
		"VmHWM: source copies, output state, queues, the restart's resync", 0)
	for _, p := range rep.Phases {
		if p.Result.Name == "steady" {
			measure("daemon_steady_rss", p.Resources.DaemonRSSMean, "bytes", 2*gib, "steady phase", "steady phase",
				"mean of the 1 s VmRSS readings", p.Resources.Samples)
		}
	}
	if rr := rep.PostExpiry; rr != nil {
		measure("daemon_post_expiry_rss", float64(rr.DaemonRSS), "bytes", 2*gib, "traffic stop",
			fmt.Sprintf("every entry expired (%.0f s later)", rr.AfterStopS), "VmRSS", 0)
		left := 0
		for _, n := range rr.Entries {
			left += n
		}
		measure("post_expiry_entries", float64(left), "count", 0, "traffic stop", "expiry timeout",
			"entries still held by the daemon", 0)
	}
	if rs := rep.Restart; rs != nil {
		for _, n := range r.nodes {
			labtest.Measure(t, labtest.Measurement{
				Name: "restart_authority_end", Value: rs.AuthorityEndMS[n.Name], Unit: "ms", Bound: 2000,
				Start: "SIGKILL of the daemon under load", End: "node " + n.Name + "'s first local decision for good",
				ResolutionMS: 20, UncertaintyMS: rs.AuthorityEndUncert[n.Name],
			})
		}
		measure("restart_recovery", rs.RecoveryMS, "ms", ms(r.rc.Restart.RecoveryTimeout.D()),
			"the new daemon process's start", "every node holding a live lease marker",
			fmt.Sprintf("includes connection, the full resync of every source (%v entries before the kill), the 500 ms "+
				"settle window after each finished resync (phase 11 U4), and the first full publisher pass; /readyz "+
				"200 after %.0f ms", rs.EntriesBefore, rs.ReadyzMS), 0)
		measure("restart_leased_while_not_ready", float64(rs.LeasedWhileNotReady), "count", 0, "kill", "recovery + 1 s",
			"status readings (every 50 ms) with authority leased while the roster was not ready", rs.StatusReadings)
		measure("restart_sentinel_excess", float64(rs.SentinelExcess), "count", 1, "recovery",
			"every node's published rate less the sum of the sources' own rates, per sentinel",
			rs.SentinelNote, rs.Sentinels)
	}
	if o := rep.Oracle; o != nil {
		measure("retained_entries_mismatch", float64(o.Mismatch), "count", 0, "traffic stop + 2 s",
			"daemon entries per source against HAProxy's own table occupancy", fmt.Sprintf("daemon %v, haproxy %v",
				o.EntriesDaemon, o.EntriesHAProxy), len(r.nodes))
		measure("replay_load_excess_beyond_tolerance", float64(max(o.BeyondTolerance, 0)), "count", 0,
			"traffic stop (after the restart)",
			"published rate less the sum of the sources' own rates, beyond 1 + ceil(sum × 1 s / period)",
			fmt.Sprintf("max excess %d, max deficit %d, %d without authority", o.MaxExcess, o.MaxDeficit,
				o.NotAuthority), o.LoadKeys)
	}
	labtest.Detail(t, "load", rep.text(r), rep)
}

func netipKey(k [16]byte) string { return netip.AddrFrom16(k).String() }

// text renders the human summary.
func (rep *loadReport) text(r *loadRun) string {
	var b strings.Builder
	rc, env := rep.Recipe, rep.Env
	fmt.Fprintf(&b, "recipe %s: %d sources, TLS %v, %d active keys/source (%d shared), offered %d req/s/source, "+
		"period %v, expire %v, seed %d\n", rc.Name, len(rc.Sources), rc.TLS, rc.ActiveKeys, rc.SharedKeys, rc.Rate,
		rc.Period.D(), rc.SourceExpire.D(), rep.Seed)
	fmt.Fprintf(&b, "host: %s, %d CPUs (allowed %s), %s, %s, kernel %s, %s; generator shares CPU with the system: %v\n",
		env.CPUModel, env.CPUs, env.CPUAllowed, env.MemTotal, env.OS, env.Kernel, env.GoVersion, env.SharesCPU)
	fmt.Fprintf(&b, "timer: clock step %d ns, 1 ms sleep overshoot p50 %.3f p99 %.3f max %.3f ms; probe spacing %v\n",
		env.ClockStepNS, env.SleepOvershootP50, env.SleepOvershootP99, env.SleepOvershootMax,
		rc.Sample.ProbeInterval.D())
	fmt.Fprintf(&b, "caps: max_source_entries %d, max_published_keys %d, source table %d, output table %d\n",
		rc.MaxSourceEntries, rc.MaxPublishedKeys, rc.SourceTableSize, rc.OutputTableSize)
	if rep.Sync.AfterPopulationMS > 0 {
		fmt.Fprintf(&b, "sync after population: %.0f ms, %d keys published\n", rep.Sync.AfterPopulationMS,
			rep.Sync.PublishedKeys)
	}
	for _, p := range rep.Phases {
		g, res := p.Result, p.Resources
		fmt.Fprintf(&b, "%-10s offered %6d/s/src  accepted %8.0f/s (%.2f%%, overrun %.2f s, lag max %.0f ms)  "+
			"http p99 %.2f ms\n", g.Name, g.RatePerSource, g.AcceptedPerSecond, 100*g.AchievedFraction, g.OverrunS,
			g.MaxLagMS, g.Latency.P99)
		nodes := make([]string, 0, len(res.NodeCPU))
		for _, n := range r.nodes {
			nodes = append(nodes, fmt.Sprintf("%s %.0f%%/idle≥%d%%", n.Name, res.NodeCPU[n.Name], res.NodeIdleMin[n.Name]))
		}
		fmt.Fprintf(&b, "           cpu: daemon %.0f%%, generator %.0f%%, haproxy %s, host %.1f/%d busy\n",
			res.DaemonCPU, res.GeneratorCPU, strings.Join(nodes, " "), res.HostBusy, res.HostCPUs)
		fmt.Fprintf(&b, "           wire %0.f/s, output %.0f/s, queue max %d B, pub lag max %d ms (p99 %d), "+
			"event queue max %d, pass max %.0f ms, rss mean %.0f MiB max %.0f MiB, entries %v, published %d\n",
			res.WireUpdatesPerS, res.OutputUpdatesPerS, res.MaxQueuedBytes, res.MaxLagMS, res.LagP99MS,
			res.MaxEventQueue, res.MaxPassMS, res.DaemonRSSMean/(1<<20), float64(res.DaemonRSSMax)/(1<<20),
			res.Entries, res.PublishedKeys)
		fmt.Fprintf(&b, "           %s\n", p.Bottleneck)
		if pr := p.Prop; pr != nil {
			fmt.Fprintf(&b, "           propagation (n=%d, timeouts %d, authority loss %d, wrong %d): all nodes p50 "+
				"%.1f p99 %.1f max %.1f ms; per node p99 %.1f ms\n", pr.Samples, pr.Timeouts, pr.AuthorityLoss, pr.Wrong,
				pr.AllNodes.P50, pr.AllNodes.P99, pr.AllNodes.Max, pr.PerNode.P99)
			fmt.Fprintf(&b, "           stages p50/p99 ms (n=%d traced): read %.1f/%.1f, applied %.1f/%.1f, published "+
				"%.1f/%.1f, published→all nodes %.1f/%.1f; mean probe uncertainty %.1f ms\n", pr.Traced,
				pr.Rx.P50, pr.Rx.P99, pr.Applied.P50, pr.Applied.P99, pr.Published.P50, pr.Published.P99,
				pr.PubToObserve.P50, pr.PubToObserve.P99, pr.UncertaintyMeanMS)
		}
	}
	if d := rep.Decay; d != nil && d.Tracked > 0 {
		fmt.Fprintf(&b, "decay: %d tracked, %d timeouts, %d authority losses; last node zero after the source's: "+
			"min %.0f p50 %.0f max %.0f ms; earliest node %.0f ms; zero kinds %v\n", d.Tracked, d.Timeouts,
			d.AuthorityLoss, d.LagMinMS, d.LagP50MS, d.LagMaxMS, d.NodeLagMinMS, d.Kinds)
	}
	if rs := rep.Restart; rs != nil {
		fmt.Fprintf(&b, "restart (SIGKILL under load, %v entries): authority ended %v ms after the kill; recovery %.0f ms "+
			"(readyz %.0f ms; includes the 500 ms settle window); leased while not ready %d of %d readings; "+
			"sentinels %d, excess %d, deficit %d %s; hwm before %.0f MiB, after %.0f MiB\n", rs.EntriesBefore,
			rs.AuthorityEndMS, rs.RecoveryMS, rs.ReadyzMS, rs.LeasedWhileNotReady, rs.StatusReadings, rs.Sentinels,
			rs.SentinelExcess, rs.SentinelShort, rs.SentinelNote, float64(rs.HWMBefore)/(1<<20),
			float64(rs.HWMAfter)/(1<<20))
	}
	if o := rep.Oracle; o != nil {
		fmt.Fprintf(&b, "oracle after stop: entries daemon %v haproxy %v (mismatch %d); %d load keys: excess max %d, "+
			"deficit max %d, beyond tolerance %d, not authoritative %d\n", o.EntriesDaemon, o.EntriesHAProxy, o.Mismatch,
			o.LoadKeys, o.MaxExcess, o.MaxDeficit, o.BeyondTolerance, o.NotAuthority)
	}
	for _, rr := range []*retentionReport{rep.PostDecay, rep.PostExpiry} {
		if rr != nil {
			fmt.Fprintf(&b, "post-%s (%.0f s after stop): daemon rss %.0f MiB (hwm %.0f MiB), entries %v, published %d, "+
				"haproxy in %v out %v, complete %v\n", rr.Label, rr.AfterStopS, float64(rr.DaemonRSS)/(1<<20),
				float64(rr.DaemonHWM)/(1<<20), rr.Entries, rr.PublishedKeys, rr.InputUsed, rr.OutputUsed, rr.Complete)
		}
	}
	fmt.Fprintf(&b, "daemon peak rss %.0f MiB; cpu profiles: %d\n", float64(rep.PeakRSS)/(1<<20), len(rep.Profiles))
	for _, s := range rep.Sweep {
		fmt.Fprintf(&b, "sweep %6d/s/src: accepted %.0f/s (%.2f%%), propagation p99 %.1f ms (n=%d, timeouts %d, "+
			"authority loss %d), daemon %.0f%%, host %.1f busy; %s\n", s.Rate, s.Result.AcceptedPerSecond,
			100*s.Result.AchievedFraction, s.Prop.AllNodes.P99, s.Prop.Samples, s.Prop.Timeouts, s.Prop.AuthorityLoss,
			s.Resources.DaemonCPU, s.Resources.HostBusy, s.Bottleneck)
	}
	return b.String()
}
