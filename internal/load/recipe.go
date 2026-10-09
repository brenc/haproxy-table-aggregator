// Package load is the deterministic workload of the load qualification
// (docs/plans/18-load-qualification.md): the frozen recipe, the mapping
// from sources and key slots to client addresses, the seeded request
// schedule (hot set, cold keys, churn), an open-loop generator over
// keep-alive connections that reports shortfall instead of lowering its
// rate, and the process and host CPU and memory readings the report
// rests on.
//
// The recipe travels in the qualification manifest (internal/qualify,
// "recipe") so that the manifest's SHA-256 fixes every parameter of a
// scored run; the tests receive it through labtest.Recipe.
package load

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"net/netip"
	"time"
)

// Duration is a JSON duration string such as "60s".
type Duration time.Duration

// UnmarshalJSON parses a quoted Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"60s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON writes d as a quoted Go duration string.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// D returns d as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Recipe is the frozen workload. Every field is required unless its
// comment says otherwise; Validate refuses anything inconsistent rather
// than adjusting it.
type Recipe struct {
	// Name labels the recipe in reports ("baseline", "sweep").
	Name string `json:"name"`
	// Sources are the lab node names, one stock HAProxy process each.
	Sources []string `json:"sources"`
	// TLS runs every peers session over mutual TLS.
	TLS bool `json:"tls"`
	// HAProxyThreads is every node's nbthread.
	HAProxyThreads int `json:"haproxy_threads"`
	// ActiveKeys is the live key set per source; the first SharedKeys
	// slots are the same keys on every source, the rest unique to it.
	ActiveKeys int `json:"active_keys"`
	SharedKeys int `json:"shared_keys"`
	// IPv4Every makes every slot s with s % IPv4Every == IPv4Every-1 an
	// IPv4 client (an IPv4-mapped table key); the rest are IPv6 /64s.
	IPv4Every int `json:"ipv4_every"`
	// HotEvery makes every slot s with s % HotEvery == 0 hot; HotPercent
	// of the requests go to the hot slots, the rest to the others, each
	// uniformly.
	HotEvery   int `json:"hot_every"`
	HotPercent int `json:"hot_percent"`
	// Period is the input tables' http_req_rate period, SourceExpire
	// their expire, and SourceTableSize their size.
	Period          Duration `json:"period"`
	SourceExpire    Duration `json:"source_expire"`
	SourceTableSize int      `json:"source_table_size"`
	// OutputTableSize is the size of every node's aggregate output
	// table, which expires after SourceExpire like the inputs.
	OutputTableSize int `json:"output_table_size"`
	// MaxSourceEntries and MaxPublishedKeys are the aggregator's caps.
	MaxSourceEntries int `json:"max_source_entries"`
	MaxPublishedKeys int `json:"max_published_keys"`
	// Rate is the offered HTTP requests per second per source, and
	// Connections the keep-alive connections the generator uses per
	// source.
	Rate        int `json:"rate_per_source"`
	Connections int `json:"connections_per_source"`
	// MinAchieved is the fraction of a phase's scheduled requests that
	// must be answered 200 within MaxOverrun of the phase's scheduled
	// length; anything less is a generator or system shortfall.
	MinAchieved float64  `json:"min_achieved"`
	MaxOverrun  Duration `json:"max_overrun"`
	// SyncTimeout bounds the wait for the aggregator to hold every
	// populated entry with authority after population.
	SyncTimeout Duration `json:"sync_timeout"`
	// Warmup, Steady, and Churn are the phase lengths. During Churn,
	// ChurnPerSource active slots per second per source get a new key,
	// in the order (j * ChurnStride) mod ActiveKeys; each new key's
	// first request is part of the offered rate (every
	// Rate/ChurnPerSource-th request), so retired keys stay resident
	// until they expire.
	Warmup         Duration `json:"warmup"`
	Steady         Duration `json:"steady"`
	Churn          Duration `json:"churn"`
	ChurnPerSource int      `json:"churn_per_source"`
	ChurnStride    int      `json:"churn_stride"`
	// Sample configures the propagation and decay samples.
	Sample SampleSpec `json:"sample"`
	// Restart configures the aggregator restart at populated
	// cardinality; omitted, no restart is measured.
	Restart *RestartSpec `json:"restart,omitempty"`
	// ExpiryTimeout, when set, waits after the traffic stops until
	// every entry expired (in HAProxy and the aggregator) and reads the
	// retained memory; it must exceed SourceExpire.
	ExpiryTimeout Duration `json:"expiry_timeout,omitempty"`
	// DecayWait, when set, waits this long after the traffic stops
	// (at least two periods) before reading the post-decay memory.
	DecayWait Duration `json:"decay_wait,omitempty"`
	// Sweep, when set, replaces the baseline phases with the labelled
	// rate sweep: these offered rates per source, in order, each for
	// SweepWarmup then SweepMeasure, stopping after the first step that
	// achieves less than SweepStopBelow of its schedule.
	Sweep          []int    `json:"sweep_rates_per_source,omitempty"`
	SweepWarmup    Duration `json:"sweep_warmup,omitempty"`
	SweepMeasure   Duration `json:"sweep_measure,omitempty"`
	SweepStopBelow float64  `json:"sweep_stop_below,omitempty"`
	// LatencyTarget is the contract's healthy propagation p99.
	LatencyTarget Duration `json:"latency_target"`

	// inverse is ChurnStride's inverse modulo ActiveKeys, set by
	// Validate: ChurnSlot(slot * inverse mod ActiveKeys) == slot.
	inverse int
}

// SampleSpec configures the isolated propagation samples: one fresh
// key per Interval, one request on one source (rotating), observed on
// every node's probe listener every ProbeInterval until it reads the
// expected aggregate (1) or Timeout passes. Every DecayEvery-th sample is
// followed until its rate decayed to zero on the source and every node,
// polled every DecayPoll.
type SampleSpec struct {
	Interval      Duration `json:"interval"`
	ProbeInterval Duration `json:"probe_interval"`
	Timeout       Duration `json:"timeout"`
	DecayEvery    int      `json:"decay_every"`
	DecayPoll     Duration `json:"decay_poll"`
	// ProbeConnections is the keep-alive probe connections per node.
	ProbeConnections int `json:"probe_connections"`
	// IPv4Every makes every IPv4Every-th sample key IPv4-mapped.
	IPv4Every int `json:"ipv4_every"`
}

// RestartSpec configures the aggregator restart: under the steady
// offered load (keys as churn left them), the daemon process is killed
// with SIGKILL After into the phase and started again at once; the phase
// lasts Phase. Sentinels single-source and all-source keys get one
// request per source before the kill, so the recovered aggregate can be
// checked against the sources for replay inflation. Recovery must
// complete within RecoveryTimeout.
type RestartSpec struct {
	After           Duration `json:"after"`
	Phase           Duration `json:"phase"`
	RecoveryTimeout Duration `json:"recovery_timeout"`
	Sentinels       int      `json:"sentinels"`
}

// ParseRecipe decodes and validates a recipe; unknown fields are errors.
func ParseRecipe(b []byte) (*Recipe, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var r Recipe
	if err := dec.Decode(&r); err != nil {
		return nil, fmt.Errorf("recipe: %w", err)
	}
	if err := r.Validate(); err != nil {
		return nil, fmt.Errorf("recipe: %w", err)
	}
	return &r, nil
}

// Key-space bounds (see Recipe.Client).
const (
	maxSources = 6       // owner codes 1..6; 0 is shared, 7 the samples
	maxSlots   = 1 << 17 // slot bits in an IPv6 key
	maxGenV4   = 1 << 4
	maxSamples = 1 << 21 // sample bits in an IPv4 sample key
)

// Validate checks the recipe's internal consistency.
func (r *Recipe) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if r.Name == "" {
		bad("no name")
	}
	if n := len(r.Sources); n < 1 || n > maxSources {
		bad("%d sources, want 1 to %d", n, maxSources)
	}
	if r.HAProxyThreads < 1 {
		bad("haproxy_threads %d", r.HAProxyThreads)
	}
	if r.ActiveKeys < 1 || r.ActiveKeys > maxSlots || r.SharedKeys < 0 || r.SharedKeys > r.ActiveKeys {
		bad("active_keys %d, shared_keys %d: want 0 <= shared <= active <= %d", r.ActiveKeys, r.SharedKeys, maxSlots)
	}
	if r.IPv4Every < 2 || r.HotEvery < 2 || r.HotPercent < 0 || r.HotPercent > 100 ||
		r.ActiveKeys%r.HotEvery != 0 {
		bad("ipv4_every %d, hot_every %d (must divide active_keys), hot_percent %d", r.IPv4Every, r.HotEvery,
			r.HotPercent)
	}
	if r.Period.D() < time.Second || r.SourceExpire.D() < 2*r.Period.D() {
		bad("period %v, source_expire %v: want period >= 1s and expire >= 2 periods", r.Period.D(), r.SourceExpire.D())
	}
	if r.SourceTableSize < r.ActiveKeys || r.MaxSourceEntries < r.ActiveKeys || r.OutputTableSize < 1 ||
		r.MaxPublishedKeys < 1 {
		bad("table sizes and caps must hold the active keys")
	}
	if r.Connections < 1 || r.MinAchieved <= 0 || r.MinAchieved > 1 || r.MaxOverrun < 0 || r.SyncTimeout <= 0 {
		bad("connections %d, min_achieved %v, max_overrun %v, sync_timeout %v", r.Connections, r.MinAchieved,
			r.MaxOverrun.D(), r.SyncTimeout.D())
	}
	if r.LatencyTarget <= 0 {
		bad("no latency_target")
	}
	s := r.Sample
	if s.Interval <= 0 || s.ProbeInterval <= 0 || s.Timeout <= 0 || s.DecayEvery < 1 || s.DecayPoll <= 0 ||
		s.ProbeConnections < 1 || s.IPv4Every < 2 {
		bad("sample settings incomplete: %+v", s)
	}
	if len(r.Sweep) > 0 {
		for _, v := range r.Sweep {
			if v < 1 {
				bad("sweep rate %d", v)
			}
		}
		if r.SweepWarmup < 0 || r.SweepMeasure <= 0 || r.SweepStopBelow <= 0 || r.SweepStopBelow > 1 {
			bad("sweep_warmup %v, sweep_measure %v, sweep_stop_below %v", r.SweepWarmup.D(), r.SweepMeasure.D(),
				r.SweepStopBelow)
		}
		return errors.Join(errs...)
	}
	if r.Rate < 1 || r.Steady <= 0 || r.Warmup < 0 || r.Churn < 0 {
		bad("rate %d, warmup %v, steady %v, churn %v", r.Rate, r.Warmup.D(), r.Steady.D(), r.Churn.D())
	}
	if r.Churn > 0 {
		if r.ChurnPerSource < 1 || r.Rate%r.ChurnPerSource != 0 {
			bad("churn_per_source %d must divide rate_per_source %d", r.ChurnPerSource, r.Rate)
		}
		if r.ChurnStride < 1 || gcd(r.ChurnStride, r.ActiveKeys) != 1 {
			bad("churn_stride %d must be coprime with active_keys %d", r.ChurnStride, r.ActiveKeys)
		} else {
			r.inverse = modInverse(r.ChurnStride, r.ActiveKeys)
		}
		if g := r.MaxGeneration(); g >= maxGenV4 {
			bad("churn reaches key generation %d; at most %d fit an IPv4 key", g, maxGenV4-1)
		}
		resident := r.ActiveKeys + r.Replacements()
		if r.SourceTableSize < resident || r.MaxSourceEntries < resident {
			bad("%d resident keys per source after churn exceed the source table (%d) or max_source_entries (%d)",
				resident, r.SourceTableSize, r.MaxSourceEntries)
		}
	}
	if rs := r.Restart; rs != nil && (rs.After <= 0 || rs.Phase <= rs.After || rs.RecoveryTimeout <= 0 ||
		rs.Sentinels < 1) {
		bad("restart settings incomplete: %+v", *rs)
	}
	if r.ExpiryTimeout > 0 && r.ExpiryTimeout <= r.SourceExpire {
		bad("expiry_timeout %v must exceed source_expire %v", r.ExpiryTimeout.D(), r.SourceExpire.D())
	}
	if r.DecayWait > 0 && r.DecayWait < 2*r.Period {
		bad("decay_wait %v is shorter than two periods", r.DecayWait.D())
	}
	return errors.Join(errs...)
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// Replacements is the number of churn replacements per source.
func (r *Recipe) Replacements() int {
	return int(r.Churn.D()/time.Second) * r.ChurnPerSource
}

// MaxGeneration is the highest key generation churn reaches.
func (r *Recipe) MaxGeneration() int {
	n := r.Replacements()
	if n == 0 {
		return 0
	}
	return (n + r.ActiveKeys - 1) / r.ActiveKeys
}

// Shared reports whether slot holds the same key on every source.
func (r *Recipe) Shared(slot int) bool { return slot < r.SharedKeys }

// Hot reports whether slot is in the hot set.
func (r *Recipe) Hot(slot int) bool { return slot%r.HotEvery == 0 }

// HotSlots counts the hot slots.
func (r *Recipe) HotSlots() int { return r.ActiveKeys / r.HotEvery }

// ColdSlots counts the slots outside the hot set.
func (r *Recipe) ColdSlots() int { return r.ActiveKeys - r.HotSlots() }

// Client returns the client address the generator sends (ClientHeader)
// for source index src, slot, and key generation gen. HAProxy keys it
// as an IPv6 /64, or IPv4-mapped for an IPv4 client. Shared slots ignore
// src. Owner code 0 is shared, 1+src a source's own, and 7 the samples
// (SampleClient), so no two (owner, slot, generation) share a key.
func (r *Recipe) Client(src, slot, gen int) string {
	owner := 0
	if !r.Shared(slot) {
		owner = 1 + src
	}
	if slot%r.IPv4Every == r.IPv4Every-1 {
		v := owner<<21 | gen<<17 | slot/r.IPv4Every
		return fmt.Sprintf("10.%d.%d.%d", v>>16&0xff, v>>8&0xff, v&0xff)
	}
	v := owner<<29 | gen<<17 | slot
	return fmt.Sprintf("2001:db8:%x:%x::1", v>>16&0xffff, v&0xffff)
}

// SampleClient returns the client address of propagation sample n, in
// owner code 7, outside every load key: every s.IPv4Every-th one is IPv4.
func (s SampleSpec) SampleClient(n int) string {
	n %= maxSamples
	if n%s.IPv4Every == s.IPv4Every-1 {
		v := 7<<21 | n
		return fmt.Sprintf("10.%d.%d.%d", v>>16&0xff, v>>8&0xff, v&0xff)
	}
	v := 7<<29 | n
	return fmt.Sprintf("2001:db8:%x:%x::1", v>>16&0xffff, v&0xffff)
}

// IsSampleKey reports whether a table key (as HAProxy formats it, or as
// a 16-byte address) belongs to the sample space: the IPv6 /64s under
// 2001:db8:e000::/35 and the IPv4 clients under 10.224.0.0/11.
func IsSampleKey(k [16]byte) bool {
	v4mapped := k[10] == 0xff && k[11] == 0xff && allZero(k[:10])
	if v4mapped {
		return k[12] == 10 && k[13]&0xe0 == 0xe0
	}
	return k[0] == 0x20 && k[1] == 0x01 && k[2] == 0x0d && k[3] == 0xb8 && k[4]&0xe0 == 0xe0
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// splitmix64 is the SplitMix64 finalizer: a fixed, well-mixed hash of a
// counter, so that a request's key depends only on (seed, source, phase,
// index) and not on which worker sends it or when.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}

// Pick returns the slot of request i of a phase for source src: with
// HotPercent probability a uniformly chosen hot slot, otherwise a
// uniformly chosen cold one. phase separates the streams of different
// phases.
func (r *Recipe) Pick(seed uint64, src int, phase, i uint64) int {
	h := splitmix64(seed ^ splitmix64(uint64(src)<<56^phase<<40) ^ i) //nolint:gosec // G115: src < maxSources
	// Fixed-point uniform choices without modulo bias worth noting at
	// these sizes: bits.Mul64 maps h onto [0, n).
	roll, _ := bits.Mul64(h, 100)
	rest := splitmix64(h)
	if roll < uint64(r.HotPercent) { //nolint:gosec // G115: Validate bounds HotPercent to 0..100
		hi, _ := bits.Mul64(rest, uint64(r.HotSlots())) //nolint:gosec // G115: positive and small
		return int(hi) * r.HotEvery                     //nolint:gosec // G115: hi < HotSlots
	}
	hi, _ := bits.Mul64(rest, uint64(r.ColdSlots())) //nolint:gosec // G115: positive and small
	c := int(hi)                                     //nolint:gosec // G115: hi < ColdSlots
	per := r.HotEvery - 1
	return c/per*r.HotEvery + c%per + 1
}

// ChurnSlot returns the slot replacement j renews.
func (r *Recipe) ChurnSlot(j int) int {
	return int(uint64(j) * uint64(r.ChurnStride) % uint64(r.ActiveKeys)) //nolint:gosec // G115: j, stride, keys < 2^31
}

// Generation returns slot's key generation once the first replaced
// replacements of churn have happened.
func (r *Recipe) Generation(slot, replaced int) int {
	if replaced <= 0 || r.ChurnStride == 0 {
		return 0
	}
	pos := slot * r.inverse % r.ActiveKeys
	if replaced <= pos {
		return 0
	}
	return (replaced-1-pos)/r.ActiveKeys + 1
}

// modInverse returns a's inverse modulo m (a and m coprime).
func modInverse(a, m int) int {
	t, nt := 0, 1
	rem, nrem := m, a%m
	for nrem != 0 {
		q := rem / nrem
		t, nt = nt, t-q*nt
		rem, nrem = nrem, rem-q*nrem
	}
	if t < 0 {
		t += m
	}
	return t
}

// TableKey returns the stick-table key the lab's rule tracks for client
// (req.hdr_ip,ipmask(32,64) on an ipv6 table): an IPv4 client as its
// IPv4-mapped address, an IPv6 one masked to its /64.
func TableKey(client string) ([16]byte, error) {
	a, err := netip.ParseAddr(client)
	if err != nil {
		return [16]byte{}, err
	}
	if a.Is4() || a.Is4In6() {
		return a.As16(), nil
	}
	p, err := a.Prefix(64)
	if err != nil {
		return [16]byte{}, err
	}
	return p.Addr().As16(), nil
}
