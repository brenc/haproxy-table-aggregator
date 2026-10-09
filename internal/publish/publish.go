// Package publish connects the source snapshots to the published output.
// A Publisher evaluates the aggregate rate of every key of each input
// table (package aggregate), writes the authoritative values into that
// input's aggregate output table (package output), and drives the output
// store's readiness lease from roster readiness, using the phase 06
// freshness scheme. HAProxy then enforces locally, with no per-request
// call to the aggregator.
//
// # Values
//
// A key is reevaluated when a source's update for it is applied (Apply),
// when its published rate is due to change without input
// (aggregate.Cadence.Due: decay and expiry), and after any change of
// source state (every key then). Only a value evaluated while every
// configured source was Ready is written (aggregate.RateTotal.Authoritative),
// saturated to the 32-bit rate slot as described below.
// The output store keeps only the latest value per key, so superseded
// values are coalesced before any session sends them, and a value that is
// unchanged is not sent again.
//
// A complete rate that does not fit the slot (aggregate.ErrOverflow) is
// published as math.MaxUint32, a lower bound on the true sum. The slot
// only feeds limit checks, and any limit below math.MaxUint32 decides
// the same for the bound as for the true sum, so every proxy keeps
// denying the key; reading the slot as an exact count would be wrong.
// The key is published exactly again once its rate fits.
//
// A missing aggregate entry is never read as a zero rate: under the
// frozen authority rule a missing key selects local protection, which
// decides exactly as a zero aggregate would, because the aggregate limit
// can only add denials to the local limit, which is always active. For
// the same reason a key whose rate is 0 and that is not published yet is
// not published at all; a published key that falls to 0 is written as 0
// until it retires.
// Uncertain rates (an out-of-range counter age) are published and counted
// in Stats. A source that lost history is not Ready while that loss could
// change a rate (package snapshot, Recovery), so the lease is revoked
// meanwhile rather than certifying a rate that lacks it.
//
// # Lease
//
// Every Renew (at most a quarter of the lease, as phase 06 requires), and
// as soon as the roster becomes ready, a pass reads the wall clock (W),
// feeds session liveness into the snapshot store, and requires the roster
// to be Ready; it then reevaluates every key that is dirty or due and
// calls output.Store.SetLease(W + Lease). So the lease certifies values
// current at W: every input applied before W has been evaluated, and an
// unchanged key would evaluate the same at W within the cadence's decay
// budget. While any configured source is not Ready (missing, syncing,
// unhealthy, degraded) or a key's view is incomplete, the publisher
// writes no value and revokes the lease once, which sessions deliver as a
// revocation marker; it renews nothing until the roster is Ready again
// and every key has been reevaluated.
//
// Destination progress is per session (package peersession): each
// session writes a marker only after the values it certifies, so a slow
// destination's markers wait behind its own data and expire there, while
// healthy destinations keep receiving theirs.
//
// # Retirement
//
// A key whose published rate is 0 and that needs no further evaluation
// (it has decayed, or its entries have expired) is retired from the
// output in batches, every RetireInterval. The key simply leaves the
// output store: HAProxy keeps the certified zero each session sent until
// its table expires it, and a certified zero decides exactly as a missing
// key, so no session rotates its generation or re-sends its output for
// it (output.Store.Retire; a session that had not yet sent the zero
// still rotates). A key withdrawn while its published rate is not 0
// (it could not be evaluated) is retired at once, and every session
// rotates its generation and re-sends the remaining output, so that no
// later marker certifies HAProxy's copy of the withdrawn value.
//
// # Bounds
//
// A pass costs the keys it evaluates: the keys updated since the last
// pass and those due (kept in a heap by due time), not a scan of every
// key; keys are read from the snapshot store in batches of one consistent
// view each, so the store's lock is held briefly. Only the first ready
// pass after the roster was not ready, or after a source's state or
// session changed, reevaluates every key; authority is already revoked
// then, and returns only after that pass (and, if it outlasted the lease,
// the next one). Phase 14 measured about 4 microseconds per key for such
// a pass on its test machine, so at the default caps (262144 published
// keys) authority returns a little over a second after the roster is
// ready again.
//
// The output store bounds the published keys (output.StoreOptions
// MaxKeys). A key that needs publishing and does not fit is not dropped
// silently, and nothing live is evicted for it: it stays pending and the
// lease is revoked (Stats.Capacity counts such passes), so every source
// falls back to local protection rather than read a partial aggregate as
// complete. Every other key is still decided in the same pass (decayed
// published keys are written as 0), so zero-rate keys keep retiring every
// RetireInterval, and later passes retry only the refused keys; authority
// returns at the first pass that publishes every key that needs it,
// normally the one after the retirement that makes room. Memory held for
// a burst of keys is given back once they retire.
package publish

import (
	"container/heap"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// Defaults for omitted Options.
const (
	// DefaultLease is the longest lease phase 06 allows.
	DefaultLease = output.MaxLeaseLength
	// DefaultRetireInterval is how often zero-rate keys are retired.
	DefaultRetireInterval = 10 * time.Second
	// DefaultCoalesce is the shortest time between two passes that new
	// input triggers.
	DefaultCoalesce = 5 * time.Millisecond
	// evalBatch is how many keys one consistent snapshot read
	// (aggregate.Rates) evaluates: it amortizes the roster over the
	// batch while holding the snapshot store's lock only briefly.
	evalBatch = 256
)

// ErrInvalid is wrapped by New's errors.
var ErrInvalid = errors.New("publish: invalid options")

// Route publishes the aggregate rate of one input table into one
// aggregate output table.
type Route struct {
	// Input is the input table's name in the snapshot store.
	Input string
	// Output is the aggregate output table's name in the output store.
	Output string
}

// Options configures New.
type Options struct {
	// Snapshot holds the sources' snapshots. Required.
	Snapshot *snapshot.Store
	// Output is the store every session teaches. Required.
	Output *output.Store
	// Routes pair each input table with its aggregate output table.
	Routes []Route
	// Status, if non-nil, returns every source's session status; each
	// pass feeds it to Snapshot.ObserveStatus first, so heartbeats count
	// for source health at the moment readiness is judged.
	Status func() []sources.SourceStatus
	// Now is the snapshot store's clock (snapshot.Options.Now), against
	// which due times are compared; nil means time.Now. The lease always
	// uses the real clock, as output.Store.SetLease does.
	Now func() time.Time
	// Lease is the lease length: zero means DefaultLease; at most
	// output.MaxLeaseLength.
	Lease time.Duration
	// Renew is how often the lease is renewed while the roster is
	// ready: zero means Lease/4, the most phase 06 allows.
	Renew time.Duration
	// Cadence bounds how often a changing rate is reevaluated.
	Cadence aggregate.Cadence
	// RetireInterval is how often zero-rate keys are retired: zero means
	// DefaultRetireInterval.
	RetireInterval time.Duration
	// Coalesce is the shortest time between passes that input triggers:
	// zero means DefaultCoalesce.
	Coalesce time.Duration
	// Logger receives authority transitions and saturated values; nil
	// discards them.
	Logger *slog.Logger
}

// Reason is the reason code for the publisher's authority decision: one
// of a fixed set, for metric labels and alerts.
type Reason string

// Authority reasons.
const (
	// ReasonStarting: no pass has run yet.
	ReasonStarting Reason = "starting"
	// ReasonLeased: authority is granted.
	ReasonLeased Reason = "leased"
	// ReasonSourcesNotReady: a configured source is not Ready (package
	// snapshot gives each one's cause).
	ReasonSourcesNotReady Reason = "sources_not_ready"
	// ReasonIncomplete: the roster stopped being ready during a pass.
	ReasonIncomplete Reason = "incomplete_view"
	// ReasonCapacity: a key that needs publishing did not fit
	// max_published_keys.
	ReasonCapacity Reason = "capacity"
	// ReasonLeaseError: the lease ran out without renewal: the output
	// store refused the renewal because the pass outlasted the lease
	// (authority is then revoked), or, as package diag reports it,
	// passes stopped while the lease was held.
	ReasonLeaseError Reason = "lease_error"
	// ReasonStopped: Run returned (shutdown) and revoked the lease.
	ReasonStopped Reason = "stopped"
)

// Reasons returns every Reason.
func Reasons() []Reason {
	return []Reason{
		ReasonStarting, ReasonLeased, ReasonSourcesNotReady, ReasonIncomplete, ReasonCapacity, ReasonLeaseError,
		ReasonStopped,
	}
}

// Stats is a snapshot of a Publisher's diagnostics.
type Stats struct {
	// Ready reports roster readiness at the last pass, and NotReady the
	// sources that were not Ready then, with their reasons.
	Ready    bool
	NotReady []string
	// Leased reports that the last lease decision granted authority, and
	// Reason why it did or did not; Since is when Leased last changed
	// (zero if never).
	Leased bool
	Reason Reason
	Since  time.Time
	// Lease is the configured lease length.
	Lease time.Duration
	// Leases counts SetLease calls, Revocations Revoke calls, and
	// LeaseErrors leases SetLease refused (a pass that outlasted its
	// lease).
	Leases, Revocations, LeaseErrors uint64
	// LastLease is the wall-clock time the last lease's data was current
	// at; its deadline is LastLease plus the lease length.
	LastLease time.Time
	// Passes counts evaluation passes; Evaluations counts key
	// evaluations; Incomplete counts passes abandoned because a key's
	// view was not complete; Capacity counts passes abandoned because
	// the output store refused a key that needed publishing
	// (output.ErrCapacity): authority stays revoked until a pass
	// publishes every key again.
	Passes, Evaluations, Incomplete, Capacity uint64
	// LastPass is how long the last pass took, and MaxPass the longest
	// pass so far. A pass that outlasts the lease renews nothing.
	LastPass, MaxPass time.Duration
	// Published is the number of keys currently in the output, and
	// Uncertain how many of them were Uncertain when last evaluated.
	Published, Uncertain int
	// Saturated is the number of keys whose rate does not fit the output
	// slot and is published as math.MaxUint32; Overflows counts how often
	// a key started saturating.
	Saturated int
	Overflows uint64
	// Retired counts keys retired from the output.
	Retired uint64
	// Errors counts keys that could not be evaluated (a table or period
	// error), and LastError is the last such error.
	Errors    uint64
	LastError string
}

// keyState is what the publisher last decided for one key.
type keyState struct {
	route     int
	key       peermsg.Key
	value     uint32
	published bool // value is in the output store
	saturated bool // the rate overflowed the slot
	uncertain bool
	due       time.Time // next evaluation without input; zero if none
	index     int       // position in Publisher.due; -1 if not due
	// zeroRound is Publisher.rounds when the store last received a 0
	// for the key: retireIdle retires it only in a later round.
	zeroRound uint64
}

// dueHeap orders the keys that are due without input by due time
// (container/heap), so that a pass costs the keys it evaluates rather
// than a scan of every key.
type dueHeap []*keyState

func (h dueHeap) Len() int           { return len(h) }
func (h dueHeap) Less(i, j int) bool { return h[i].due.Before(h[j].due) }

func (h dueHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *dueHeap) Push(x any) {
	st, _ := x.(*keyState)
	st.index = len(*h)
	*h = append(*h, st)
}

func (h *dueHeap) Pop() any {
	old := *h
	n := len(old) - 1
	st := old[n]
	old[n] = nil
	*h = old[:n]
	st.index = -1
	if c := cap(*h); c > 1024 && n < c/4 {
		*h = append(dueHeap(nil), (*h)...)
	}
	return st
}

// Publisher evaluates and publishes aggregate rates. Create it with New,
// pass its Apply to sources.Options.Apply, and call Run once.
type Publisher struct {
	snap   *snapshot.Store
	out    *output.Store
	routes []Route
	byIn   map[string]int
	status func() []sources.SourceStatus
	now    func() time.Time
	lease  time.Duration
	renew  time.Duration
	cad    aggregate.Cadence
	retire time.Duration
	coal   time.Duration
	log    *slog.Logger

	mu    sync.Mutex
	dirty []map[peermsg.Key]bool // by route
	state bool                   // a source event other than an update arrived
	wake  chan struct{}

	// Owned by the pass loop.
	keys       []map[peermsg.Key]*keyState // by route
	keysPeak   []int                       // by route: see retireIdle
	due        dueHeap
	counts     struct{ published, uncertain, saturated int }
	wasReady   bool
	sig        string
	leased     bool
	lastLease  time.Time
	lastRetire time.Time
	// rounds counts retireIdle calls.
	rounds uint64

	// warned limits the per-key warnings to one a second each (see
	// warnLimited); owned by the pass loop.
	warned [numWarnings]struct {
		at         time.Time
		suppressed uint64
	}

	statsMu sync.Mutex
	stats   Stats
}

// warning is a kind of per-key warning.
type warning int

const (
	warnNotEvaluated warning = iota
	warnSaturated
	numWarnings
)

// warnLimited logs a per-key warning at most once a second per kind, with
// how many were suppressed since the last one. Keys are client addresses:
// they are never logged, and their number must not set the log volume.
func (p *Publisher) warnLimited(kind warning, msg string, args ...any) {
	w := &p.warned[kind]
	now := time.Now()
	if now.Sub(w.at) < time.Second {
		w.suppressed++
		return
	}
	p.log.Warn(msg, append(args, "suppressed", w.suppressed)...)
	w.at, w.suppressed = now, 0
}

// New returns a Publisher for opts.
func New(opts Options) (*Publisher, error) {
	if opts.Snapshot == nil || opts.Output == nil {
		return nil, fmt.Errorf("%w: need a snapshot store and an output store", ErrInvalid)
	}
	p := &Publisher{
		snap: opts.Snapshot, out: opts.Output, byIn: map[string]int{}, status: opts.Status, now: opts.Now,
		lease: opts.Lease, renew: opts.Renew, cad: opts.Cadence, retire: opts.RetireInterval,
		coal: opts.Coalesce, log: opts.Logger, wake: make(chan struct{}, 1),
	}
	p.stats.Reason = ReasonStarting
	if p.now == nil {
		p.now = time.Now
	}
	if p.lease == 0 {
		p.lease = DefaultLease
	}
	if p.lease < 0 || p.lease > output.MaxLeaseLength {
		return nil, fmt.Errorf("%w: lease %v outside (0, %v]", ErrInvalid, p.lease, output.MaxLeaseLength)
	}
	p.stats.Lease = p.lease
	if p.renew == 0 {
		p.renew = p.lease / 4
	}
	if p.renew < 0 || p.renew > p.lease/4 {
		return nil, fmt.Errorf("%w: renewal every %v, want at most a quarter of the %v lease", ErrInvalid, p.renew,
			p.lease)
	}
	if p.retire <= 0 {
		p.retire = DefaultRetireInterval
	}
	if p.coal <= 0 {
		p.coal = DefaultCoalesce
	}
	if p.log == nil {
		p.log = slog.New(slog.DiscardHandler)
	}
	for _, r := range opts.Routes {
		if _, ok := p.snap.Table(r.Input); !ok {
			return nil, fmt.Errorf("%w: route from unknown input table %q", ErrInvalid, r.Input)
		}
		if k, ok := p.out.Kind(r.Output); !ok || k != output.KindAggregate {
			return nil, fmt.Errorf("%w: route to %q, which is not an aggregate output table", ErrInvalid, r.Output)
		}
		if _, dup := p.byIn[r.Input]; dup {
			return nil, fmt.Errorf("%w: input table %q routed twice", ErrInvalid, r.Input)
		}
		p.byIn[r.Input] = len(p.routes)
		p.routes = append(p.routes, r)
		p.dirty = append(p.dirty, map[peermsg.Key]bool{})
		p.keys = append(p.keys, map[peermsg.Key]*keyState{})
		p.keysPeak = append(p.keysPeak, 0)
	}
	return p, nil
}

// Apply applies a session event to the snapshot store and marks what it
// affects for the next pass: the key of an accepted update, or every key
// after any other event (a session or table change can change source
// state). It has the signature of sources.Options.Apply and returns the
// store's result.
func (p *Publisher) Apply(ev sources.Event) error {
	err := p.snap.Apply(ev)
	p.mu.Lock()
	if u, ok := ev.Body.(peersession.EntryUpdated); ok {
		if i, routed := p.byIn[u.Table]; routed && err == nil {
			p.dirty[i][u.Update.Key] = true
		}
	} else {
		p.state = true
	}
	p.mu.Unlock()
	p.signal()
	return err
}

func (p *Publisher) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Stats returns the current diagnostics.
func (p *Publisher) Stats() Stats {
	p.statsMu.Lock()
	defer p.statsMu.Unlock()
	s := p.stats
	s.NotReady = append([]string(nil), s.NotReady...)
	return s
}

func (p *Publisher) update(f func(*Stats)) {
	p.statsMu.Lock()
	defer p.statsMu.Unlock()
	f(&p.stats)
}

// Run passes until done is closed: after input (no sooner than Coalesce
// after the previous pass), when a key is due, and every Renew. It
// revokes the lease when it returns, if one is held, counting the
// revocation in Stats.Revocations.
func (p *Publisher) Run(done <-chan struct{}) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	defer func() {
		if p.leased {
			p.out.Revoke()
			p.leased = false
			p.update(func(s *Stats) { s.Revocations++; s.Leased = false; s.Since = time.Now() })
		}
		p.update(func(s *Stats) { s.Reason = ReasonStopped })
	}()
	for {
		start := time.Now()
		timer.Reset(max(time.Until(p.Pass()), 0))
		select {
		case <-done:
			return
		case <-timer.C:
			continue
		case <-p.wake:
		}
		// Input: wait out the rest of Coalesce, so that a burst of
		// updates shares one pass.
		if d := time.Until(start.Add(p.coal)); d > 0 {
			timer.Reset(d)
			select {
			case <-done:
				return
			case <-timer.C:
			}
		}
	}
}

// Pass runs one evaluation pass now and returns when the next one is
// needed without new input: the next renewal, due key, or retirement. Run
// calls it; tests may call it directly instead of Run.
func (p *Publisher) Pass() time.Time {
	wall := time.Now()
	if p.status != nil {
		p.snap.ObserveStatus(p.status())
	}
	roster := p.snap.Roster()
	now := roster.At
	p.update(func(s *Stats) {
		s.Passes++
		s.Ready, s.NotReady = roster.Ready, nil
		for _, src := range roster.NotReady() {
			s.NotReady = append(s.NotReady, fmt.Sprintf("%s: %s (%s)", src.Name, src.State, src.Reason))
		}
	})
	sig := signature(roster)
	p.mu.Lock()
	all := p.state || sig != p.sig || !p.wasReady
	p.state = false
	dirty := p.dirty
	p.dirty = make([]map[peermsg.Key]bool, len(p.routes))
	for i := range p.dirty {
		p.dirty[i] = map[peermsg.Key]bool{}
	}
	p.mu.Unlock()
	p.sig = sig

	nextRenew := wall.Add(p.renew)
	defer p.timePass(wall)
	if !roster.Ready {
		p.notReady(ReasonSourcesNotReady, fmt.Sprint(len(roster.NotReady()), " source(s) not ready"))
		return nextRenew
	}
	for i, r := range p.routes {
		if all {
			for _, k := range p.snap.Keys(r.Input) {
				dirty[i][k] = true
			}
			for k := range p.keys[i] {
				dirty[i][k] = true
			}
		}
	}
	for len(p.due) > 0 && !p.due[0].due.After(now) {
		st, _ := heap.Pop(&p.due).(*keyState)
		dirty[st.route][st.key] = true
	}
	refused := false
	for i := range p.routes {
		switch p.evaluateAll(i, dirty[i]) {
		case evaluated:
		case incomplete:
			p.requeue(dirty)
			p.notReady(ReasonIncomplete, "a key's view was incomplete")
			p.update(func(s *Stats) { s.Incomplete++ })
			return nextRenew
		case overCapacity:
			refused = true
		}
	}
	// Every key was decided except those the output refused, which stay
	// dirty: the pass covered its whole set, so the next one is
	// incremental even if this one was full.
	p.wasReady = true
	if refused {
		// Every key that needs publishing must be published before
		// authority returns; until then the published set is partial.
		// The other keys hold their current values (decayed ones are
		// written as 0), so idle keys retire on schedule and make room;
		// the next passes retry only the refused keys.
		p.requeue(dirty)
		if wall.Sub(p.lastRetire) >= p.retire {
			p.retireIdle(true)
			p.lastRetire = wall
		}
		p.revoke(ReasonCapacity, fmt.Sprintf("published key capacity %d reached", p.out.MaxKeys()))
		p.update(func(s *Stats) { s.Capacity++ })
		return nextRenew
	}
	if !p.leased || !wall.Before(p.lastLease.Add(p.renew)) {
		p.setLease(wall)
	}
	if wall.Sub(p.lastRetire) >= p.retire {
		p.retireIdle(false)
		p.lastRetire = wall
	}
	p.publishStats()
	next := p.lastLease.Add(p.renew)
	if r := p.lastRetire.Add(p.retire); r.Before(next) {
		next = r
	}
	if len(p.due) > 0 {
		// Due times are on the snapshot clock; convert by offset.
		if w := wall.Add(p.due[0].due.Sub(now)); w.Before(next) {
			next = w
		}
	}
	return next
}

// timePass records how long the pass that started at wall took.
func (p *Publisher) timePass(wall time.Time) {
	d := time.Since(wall)
	p.update(func(s *Stats) { s.LastPass, s.MaxPass = d, max(s.MaxPass, d) })
}

// outcome is how evaluating a route's keys ended.
type outcome uint8

const (
	evaluated outcome = iota
	incomplete
	overCapacity
)

// evaluateAll reevaluates the keys in todo of route i, in batches read
// in one consistent view each, and publishes the results. It removes each
// key it has decided from todo, so that what remains is what still needs
// evaluating. It stops at once on an incomplete view; a key the output
// store refuses stays in todo while the others are decided, and the
// result is then overCapacity.
func (p *Publisher) evaluateAll(i int, todo map[peermsg.Key]bool) outcome {
	batch := make([]peermsg.Key, 0, min(len(todo), evalBatch))
	result := evaluated
	flush := func() bool {
		totals, errs, err := aggregate.Rates(p.snap, p.routes[i].Input, batch)
		for j, k := range batch {
			var o outcome
			if err != nil {
				o = p.decide(i, k, aggregate.RateTotal{}, err)
			} else {
				o = p.decide(i, k, totals[j], errs[j])
			}
			switch o {
			case incomplete:
				result = incomplete
				return false
			case overCapacity:
				result = overCapacity
			case evaluated:
				delete(todo, k)
			}
		}
		batch = batch[:0]
		return true
	}
	for k := range todo {
		if batch = append(batch, k); len(batch) == evalBatch && !flush() {
			return result
		}
	}
	if len(batch) > 0 {
		flush()
	}
	return result
}

// decide publishes the evaluation rt (or its error err) of key k of
// route i. It reports incomplete if the key's view was incomplete (the
// roster stopped being ready during the pass), and overCapacity if the
// output store refused a key that needed publishing.
func (p *Publisher) decide(i int, k peermsg.Key, rt aggregate.RateTotal, err error) outcome {
	r := p.routes[i]
	p.update(func(s *Stats) { s.Evaluations++ })
	st := p.keys[i][k]
	if st == nil {
		st = &keyState{route: i, key: k, index: -1}
		p.keys[i][k] = st
		p.keysPeak[i] = max(p.keysPeak[i], len(p.keys[i]))
	}
	p.account(st, -1)
	defer p.account(st, 1)
	if err != nil {
		// A table or period error: no value can be certified.
		p.withdraw(r, k, st)
		p.setDue(st, time.Time{})
		p.update(func(s *Stats) { s.Errors++; s.LastError = err.Error() })
		p.warnLimited(warnNotEvaluated, "aggregate rate not evaluated; key withdrawn", "table", r.Input,
			"reason", "evaluation_error", "err", err)
		return evaluated
	}
	due, _ := p.cad.Due(rt)
	p.setDue(st, due)
	v, err := rt.Authoritative()
	saturated := false
	switch {
	case errors.Is(err, aggregate.ErrIncomplete):
		return incomplete
	case errors.Is(err, aggregate.ErrOverflow):
		v, saturated = math.MaxUint32, true
		if !st.saturated {
			p.update(func(s *Stats) { s.Overflows++ })
			p.warnLimited(warnSaturated, "aggregate rate saturated: it does not fit the output slot", "table",
				r.Input, "reason", "saturated", "published", v)
		}
	case err != nil:
		p.withdraw(r, k, st)
		p.update(func(s *Stats) { s.Errors++; s.LastError = err.Error() })
		return evaluated
	}
	if v == 0 && !st.published {
		// A missing key decides exactly as a zero aggregate (see the
		// package documentation), so a zero needs no entry, and takes
		// none of the published key capacity.
		st.value, st.saturated, st.uncertain = 0, false, rt.Uncertain
		return evaluated
	}
	if serr := p.out.Set(r.Output, k, output.AggregateValues(v)); serr != nil {
		if errors.Is(serr, output.ErrCapacity) {
			return overCapacity
		}
		// Unreachable: New checked the route and the values are valid.
		p.withdraw(r, k, st)
		p.update(func(s *Stats) { s.Errors++; s.LastError = serr.Error() })
		return evaluated
	}
	if v == 0 && (st.value != 0 || !st.published) {
		st.zeroRound = p.rounds
	}
	st.value, st.published, st.saturated, st.uncertain = v, true, saturated, rt.Uncertain
	return evaluated
}

// setDue schedules st's next evaluation without input at due, or none if
// due is zero.
func (p *Publisher) setDue(st *keyState, due time.Time) {
	st.due = due
	switch {
	case due.IsZero() && st.index >= 0:
		heap.Remove(&p.due, st.index)
	case due.IsZero():
	case st.index >= 0:
		heap.Fix(&p.due, st.index)
	default:
		heap.Push(&p.due, st)
	}
}

// account adds (sign 1) or removes (sign -1) st's part in the published
// key counts that Stats reports.
func (p *Publisher) account(st *keyState, sign int) {
	if !st.published {
		return
	}
	p.counts.published += sign
	if st.uncertain {
		p.counts.uncertain += sign
	}
	if st.saturated {
		p.counts.saturated += sign
	}
}

// withdraw removes k from the output at once, if published, whatever its
// published value: a non-zero one makes every session rotate its
// generation (output.Store.Retire). Callers account for st.
func (p *Publisher) withdraw(r Route, k peermsg.Key, st *keyState) {
	if !st.published {
		return
	}
	if err := p.out.Retire(r.Output, k); err == nil {
		p.update(func(s *Stats) { s.Retired++ })
	}
	st.published = false
}

// retireIdle retires every published key whose rate is 0 and needs no
// further evaluation, and forgets keys that are neither published nor
// pending.
//
// Unless force is set, a key is retired only if its 0 was written to the
// output store before the previous retirement round, a RetireInterval
// or more ago, so that every session keeping up has sent that 0 and
// retiring it costs no session a rotation (output.Retirements); a key
// therefore stays published as 0 for between one and two intervals. The
// over-capacity pass forces retirement of every such key at once, to make
// room as soon as possible: a session that has not sent a 0 it retires
// then rotates its generation and re-sends its output.
func (p *Publisher) retireIdle(force bool) {
	round := p.rounds
	p.rounds++
	batch := map[string][]peermsg.Key{}
	for i, r := range p.routes {
		for k, st := range p.keys[i] {
			if !st.due.IsZero() {
				continue
			}
			if st.published && (st.value != 0 || !force && st.zeroRound >= round) {
				continue
			}
			if st.published {
				batch[r.Output] = append(batch[r.Output], k)
				p.account(st, -1)
				st.published = false
			}
			delete(p.keys[i], k)
		}
		// Go maps keep their peak size: rebuild one that is mostly
		// empty, so a burst of keys gives its memory back once retired.
		if p.keysPeak[i] >= 1024 && len(p.keys[i]) < p.keysPeak[i]/4 {
			m := make(map[peermsg.Key]*keyState, len(p.keys[i]))
			for k, st := range p.keys[i] {
				m[k] = st
			}
			p.keys[i], p.keysPeak[i] = m, len(m)
		}
	}
	if len(batch) == 0 {
		return
	}
	// One store change for the whole batch. Every key in it holds a
	// zero rate, so a session that has sent those zeros neither rotates
	// nor re-sends (output.Store.RetireBatch).
	if err := p.out.RetireBatch(batch); err == nil {
		var n uint64
		for _, ks := range batch {
			n += uint64(len(ks))
		}
		p.update(func(s *Stats) { s.Retired += n })
	}
}

// requeue returns the pass's dirty keys to the next pass.
func (p *Publisher) requeue(dirty []map[peermsg.Key]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, m := range dirty {
		for k := range m {
			p.dirty[i][k] = true
		}
	}
}

// setLease certifies every value written so far as current at wall.
func (p *Publisher) setLease(wall time.Time) {
	if err := p.out.SetLease(wall.Add(p.lease)); err != nil {
		// The store refuses only a lease that has already ended: the
		// pass outlasted it, so the lease held before has ended too.
		// That is a loss of authority, revoked and reported as one.
		p.update(func(s *Stats) { s.LeaseErrors++; s.LastError = err.Error() })
		p.log.Warn("lease not renewed", "reason", ReasonLeaseError, "err", err)
		p.revoke(ReasonLeaseError, "the pass outlasted the lease")
		return
	}
	granted := !p.leased
	if granted {
		p.log.Info("aggregate authority granted", "reason", ReasonLeased, "lease", p.lease)
	}
	p.leased, p.lastLease = true, wall
	p.update(func(s *Stats) {
		s.Leases++
		s.Leased, s.Reason, s.LastLease = true, ReasonLeased, wall
		if granted {
			s.Since = wall
		}
	})
}

// notReady stops certifying: it revokes a held lease once and makes the
// next ready pass reevaluate every key.
func (p *Publisher) notReady(reason Reason, detail string) {
	p.wasReady = false
	p.revoke(reason, detail)
}

// revoke revokes a held lease once, recording reason. Unlike notReady it
// leaves the next pass incremental: every key evaluated so far holds its
// current value.
func (p *Publisher) revoke(reason Reason, detail string) {
	if p.leased {
		p.out.Revoke()
		p.leased = false
		p.log.Info("aggregate authority revoked", "reason", reason, "detail", detail)
		p.update(func(s *Stats) { s.Revocations++; s.Leased = false; s.Since = time.Now() })
	}
	p.update(func(s *Stats) { s.Reason = reason })
	p.publishStats()
}

func (p *Publisher) publishStats() {
	c := p.counts
	p.update(func(s *Stats) { s.Published, s.Uncertain, s.Saturated = c.published, c.uncertain, c.saturated })
}

// signature identifies every source's state and session, so a pass can
// tell that one changed.
func signature(r snapshot.Roster) string {
	b := make([]byte, 0, 32*len(r.Sources))
	for _, s := range r.Sources {
		b = fmt.Appendf(b, "%s/%d/%d;", s.Name, s.State, s.Session)
	}
	return string(b)
}
