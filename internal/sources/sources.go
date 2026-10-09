// Package sources maintains one peers session per configured source: it
// accepts the sessions sources open, dials the sources that have an
// address, chooses which connection represents each source, and hands the
// sessions' validated events to the application through one bounded
// queue.
//
// # One logical source
//
// A source is identified by its configured name, never by a connection or
// process ID. At most one session per source is current at a time, and its
// events carry the source name and a session number that increases with
// every session the source gets. For one source, every event of a session,
// from SessionUp to SessionDown, is queued before the next session's
// SessionUp.
//
// Colliding connections are resolved so that both ends agree on the
// survivor. Stock HAProxy keeps one session per peer: when it accepts a
// hello it closes whatever session it had for that peer, including its own
// connection attempt still in progress, and it dials a peer only while it
// has none. Therefore:
//
//   - An outbound session whose hello HAProxy accepted (status 200) always
//     becomes current, replacing any other session of the source: HAProxy
//     has just closed its side of that other session.
//   - An inbound session becomes current, replacing a previous inbound
//     one, unless an outbound session is current. HAProxy dials only once
//     it has no session, so the previous inbound session is dead on its
//     side.
//   - An inbound connection that arrives while an outbound session is
//     current is refused without a status line (ErrOutboundCurrent). It
//     comes either from an attempt HAProxy abandoned when it accepted the
//     outbound hello (its hello can still arrive later, once a retried TCP
//     connect completes) or from HAProxy having lost the outbound session,
//     in which case this daemon sees that session close or go idle within
//     the idle timeout, and HAProxy dials again.
//
// Outbound attempts to a source wait while it has a current session and
// back off exponentially with jitter, between the configured bounds,
// after every attempt or session end.
//
// # Transport
//
// With config.Config.TLS, every session runs over mutual TLS (package
// peertls): an inbound connection must complete a TLS handshake with a
// certificate identifying exactly one configured source, and its hello
// must name that source, before it can claim the source's slot, so a
// refused connection never replaces or disturbs another session. An
// outbound connection accepts only the dialed source's certificate. A
// connection that fails either check is closed and recorded as the
// source's last error (outbound) or logged (inbound); the source then
// stays without a session, and so not ready, while every other source
// continues. A connection whose certificates expired between the TLS
// handshake and the end of the hello is refused before it claims the
// slot, and a session ends (with ErrTLS) when this daemon's certificate
// or one in the source's verified chain reaches the end of its
// validity. Without TLS, sessions are plaintext and Start re-applies the
// loopback gate.
//
// Until its hello is accepted, an inbound connection holds one of 64
// places in handshake, for at most the handshake timeout; one remote IP
// address may hold twice as many as there are configured sources (at
// least 8), so the whole roster can reconnect at once from one address,
// behind a NAT or on one host. A connection beyond either bound is closed
// at once. Every inbound refusal before a hello is accepted is counted by
// cause (Manager.Refused) and logged within a budget per cause (a burst
// of 10, then one a second). So connections from one address,
// authenticated or not, cannot keep sources connecting from other
// addresses out of more than that address's share. A process
// sharing a source's address (the same host, or the same NAT) can still
// fill that address's share and delay the inbound sessions of every
// source behind it (not those this daemon dials) until its connections
// time out.
//
// # Event queue
//
// Table events (definitions, updates, resync replies) wait at most the
// configured event timeout for room in the queue; on timeout the session
// fails without acknowledging the update (see package peersession).
// SessionUp and SessionDown wait at most LifecycleWait for room. A
// session whose SessionUp is not queued in time ends before it runs; a
// SessionDown not queued in time is dropped, so that a consumer that has
// stopped draining cannot keep a source's slot (and so every later
// session of the source) waiting. The first event of the source queued
// after a dropped lifecycle event carries Event.Gap, and
// SourceStatus.Gaps counts them. Apply still receives every SessionDown
// of a session whose SessionUp it received, so the application's state
// never misses a session end.
//
// With Options.Apply the application also receives each event
// synchronously before it is queued, and can refuse a table event; an
// update is then acknowledged only once Apply accepted it (package
// snapshot keeps the per-source state this way).
//
// # Output
//
// With output tables configured, the manager owns one output.Store that
// every session teaches to its source (see package peersession): each
// table once the source has announced a matching definition of it, the
// whole store whenever the source requests a resync, then each change as
// Publish makes it, and the lease (SetLease, Revoke) after the values it
// certifies. Sessions read the store independently and send through their
// own bounded queues (see package peersession), so a slow source delays
// only its own session's output, and never its own input or another
// source's session. Output is never an input: the sources'
// copies of output tables are acknowledged but never queued as events,
// and no session ever announces an input table.
package sources

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls"
)

// Event is one event of one source's session.
type Event struct {
	// Source is the configured source name.
	Source string
	// Session numbers the source's sessions from 1, in the order they
	// became current.
	Session uint64
	// Body is a peersession.SessionUp, SessionDown, TableDefined,
	// TableRejected, EntryUpdated, or SyncFinished.
	Body peersession.Event
	// Gap reports that lifecycle events of this source were dropped
	// before this one because the queue stayed full (see Event queue in
	// the package documentation): the last session queued before it may
	// have ended without a SessionDown in the queue, and sessions may
	// be missing entirely.
	Gap bool
}

// ErrQueueFull is the cause a session reports when the event queue stayed
// full for the whole event timeout.
var ErrQueueFull = errors.New("sources: event queue full")

// ErrNotConfigured is why an inbound hello naming a peer that is not a
// configured source is refused.
var ErrNotConfigured = errors.New("sources: not a configured source")

// ErrOutboundCurrent is why an inbound connection is refused: the source
// already has a current outbound session (see the package documentation).
var ErrOutboundCurrent = errors.New("sources: the source's outbound session is current")

// errClosing refuses new sessions during shutdown.
var errClosing = errors.New("sources: manager closing")

// Bounds on connections accepted but not yet established: in total, and
// from one remote IP address, so that one address cannot hold every place
// for the handshake timeout and delay the sessions of sources connecting
// from others. A source opens one connection at a time (two briefly while
// HAProxy reloads), so the per-address bound is twice the configured
// sources, at least minPendingPerAddress and at most the total: every
// configured source can reconnect at once from one address (behind one
// NAT, or all on one host), as after this daemon restarts.
const (
	maxPendingInbound    = 64
	minPendingPerAddress = 8
)

// pendingPerAddress returns the per-address bound for n configured
// sources.
func pendingPerAddress(n int) int {
	return min(maxPendingInbound, max(minPendingPerAddress, 2*n))
}

// LifecycleWait returns how long SessionUp and SessionDown wait for room
// in a full event queue: the longer of the event timeout and half the
// handshake timeout. A consumer that drains in bursts still sees every
// session, while one that stops draining delays a source's next session
// by less than its handshake may take: a connection that arrives as its
// predecessor's SessionDown starts waiting still has half its handshake
// timeout left once the predecessor gives up.
func LifecycleWait(cfg config.Config) time.Duration {
	return max(cfg.EventTimeout, cfg.HandshakeTimeout/2)
}

// Options configures Start.
type Options struct {
	// Config is the validated configuration.
	Config config.Config
	// Listener, if non-nil, is used instead of listening on
	// Config.Listen. The manager closes it.
	Listener net.Listener
	// Dial, if non-nil, replaces the TCP dialer for outbound sessions.
	Dial func(ctx context.Context, address string) (net.Conn, error)
	// Logger receives operational logs. Nil discards them.
	Logger *slog.Logger
	// Classify, if non-nil, gives the reason code logged with a session
	// end or failed connection attempt (the "reason" attribute).
	Classify func(error) string
	// Output, if non-nil, is the output store to teach instead of a new
	// empty one, so that entries published before Start are taught when
	// the first sessions start. Its tables must be exactly the
	// configuration's outputs, in order.
	Output *output.Store
	// Apply, if non-nil, receives every event synchronously, in the
	// goroutine of the session it belongs to, before the event is
	// queued: so for one source it sees events in exactly the queue's
	// order, and it may be called concurrently for different sources.
	// For a table event, a non-nil error refuses it: the session ends
	// without acknowledging the update the event carried (or any later
	// one), and the event is not queued. So an update is acknowledged
	// only once Apply accepted it. SessionUp is applied once queued, and
	// SessionDown always, even when the queue no longer takes it; Apply's
	// result for them is ignored. Apply must return promptly, and must
	// not call the Manager.
	Apply func(Event) error
	// ResyncRetry is how long after a "partial" resync reply each session
	// requests another resync (peersession.Options.ResyncRetry): zero
	// means DefaultResyncRetry, negative never retries.
	ResyncRetry time.Duration
	// OutputRefresh overrides the interval within which each session
	// re-sends the whole output (peersession.Options.Refresh), in slices
	// spread over it: zero keeps the default, a
	// third of the shortest aggregate table expire; negative disables
	// it, which only tests should do.
	OutputRefresh time.Duration
}

// certificateWarning is how long before its certificate expires the
// daemon warns at startup.
const certificateWarning = 7 * 24 * time.Hour

// DefaultResyncRetry is how long a session waits after a "partial" resync
// reply before asking again. HAProxy answers "partial" until its own
// startup or reload resynchronization ends, which it bounds by a few
// seconds, so a short fixed retry soon gets a complete teach.
const DefaultResyncRetry = time.Second

// Manager runs the sessions of every configured source.
type Manager struct {
	cfg      config.Config
	sessOpts peersession.Options
	out      *output.Store
	log      *slog.Logger
	classify func(error) string
	apply    func(Event) error
	dial     func(ctx context.Context, address string) (net.Conn, error)
	tls      *peertls.Peers // nil for plaintext
	ln       net.Listener
	events   chan Event
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	pending  chan struct{}

	mu      sync.Mutex
	slots   map[string]*slot
	closing bool
	// pendingFrom counts connections in handshake by remote IP, at most
	// perAddress each.
	pendingFrom map[string]int
	perAddress  int
	// refused counts inbound connections refused before they claimed a
	// source, by cause; logBudget limits how often each cause is logged.
	refused   [numRefusals]uint64
	logBudget [numRefusals]struct {
		tokens float64
		at     time.Time
	}

	closeOnce sync.Once
}

// slot is one source's session state, guarded by Manager.mu.
type slot struct {
	name    string
	gen     uint64
	cur     *active // current session, nil when none
	last    *active // most recently claimed session, current or ending
	changed chan struct{}
	lastErr error // why the last attempt or session failed
	// gap records a lifecycle event dropped since the source's last
	// queued event; gaps counts them all.
	gap  bool
	gaps uint64
	// delivered is the last session whose SessionUp was queued, and
	// failed counts connection attempts that ended before a session.
	delivered uint64
	failed    uint64
}

// active is one claimed session.
type active struct {
	gen    uint64
	dir    peersession.Direction
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	conn   *peersession.Conn
	up     bool
	// expiry, if set, ends the session when a certificate it was
	// authenticated with expires.
	expiry time.Time
}

// Start loads the TLS credentials (with config.Config.TLS), listens (when
// configured), starts dialing the sources that have addresses, and
// returns. Close stops everything. It fails, wrapping config.ErrInvalid,
// unless the configuration passes config.Config.CheckTransport and, in
// plaintext mode, a given Listener is on loopback; and it fails when the
// credentials cannot be loaded (see peertls.Load).
func Start(ctx context.Context, opts Options) (*Manager, error) {
	cfg := opts.Config
	// Refuse a Config that bypassed Validate: plaintext must never
	// reach off loopback, and TLS needs one identity per source.
	if err := cfg.CheckTransport(); err != nil {
		return nil, fmt.Errorf("sources: %w", err)
	}
	var peers *peertls.Peers
	if t := cfg.TLS; t != nil {
		srcs := make([]peertls.Source, 0, len(cfg.Sources))
		dials := false
		for _, s := range cfg.Sources {
			srcs = append(srcs, peertls.Source{Name: s.Name, Identity: s.Identity})
			dials = dials || s.Address != ""
		}
		var err error
		peers, err = peertls.Load(peertls.Options{
			CertFile: t.CertFile, KeyFile: t.KeyFile, CAFile: t.CAFile, Sources: srcs,
			Server: cfg.Listen != "" || opts.Listener != nil, Client: dials,
		})
		if err != nil {
			return nil, fmt.Errorf("sources: %w", err)
		}
	} else if opts.Listener != nil {
		if err := config.CheckLoopbackAddr(opts.Listener.Addr().String(), true); err != nil {
			return nil, fmt.Errorf("sources: listener: %w: %w", config.ErrInvalid, err)
		}
	}
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	tables := map[string]peersession.TableSpec{}
	for _, t := range cfg.Tables {
		ms := t.Period.Milliseconds()
		if ms <= 0 || ms > math.MaxUint32 {
			return nil, fmt.Errorf("sources: table %s: period %v out of range", t.Name, t.Period)
		}
		tables[t.Name] = peersession.TableSpec{Period: peermsg.Millis(ms)}
	}
	out := opts.Output
	if out != nil {
		if err := sameOutputs(out, cfg.OutputTables()); err != nil {
			return nil, err
		}
	}
	if len(cfg.Outputs) > 0 {
		if !cfg.RequestResync {
			return nil, fmt.Errorf("sources: %w: output tables need RequestResync", config.ErrInvalid)
		}
		if out == nil {
			var err error
			if out, err = output.NewStore(cfg.OutputTables(), output.StoreOptions{MaxKeys: cfg.MaxPublishedKeys}); err != nil {
				return nil, fmt.Errorf("sources: %w", err)
			}
		}
		for _, t := range cfg.Outputs {
			if _, ok := tables[t.Name]; ok {
				return nil, fmt.Errorf("sources: output table %s is also an input table", t.Name)
			}
		}
	}
	retry := opts.ResyncRetry
	if retry == 0 {
		retry = DefaultResyncRetry
	}
	m := &Manager{
		cfg:   cfg,
		out:   out,
		apply: opts.Apply,
		sessOpts: peersession.Options{
			LocalPeer:        cfg.LocalPeer,
			Tables:           tables,
			Heartbeat:        cfg.Heartbeat,
			IdleTimeout:      cfg.IdleTimeout,
			HandshakeTimeout: cfg.HandshakeTimeout,
			MaxTables:        cfg.MaxSessionTables,
			RequestResync:    cfg.RequestResync,
			ResyncRetry:      retry,
			Output:           out,
			Refresh:          opts.OutputRefresh,
		},
		log:         log,
		classify:    opts.Classify,
		dial:        opts.Dial,
		tls:         peers,
		ln:          opts.Listener,
		events:      make(chan Event, cfg.EventQueue),
		pending:     make(chan struct{}, maxPendingInbound),
		pendingFrom: map[string]int{},
		perAddress:  pendingPerAddress(len(cfg.Sources)),
		slots:       map[string]*slot{},
	}
	if m.dial == nil {
		m.dial = func(ctx context.Context, address string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", address)
		}
	}
	for _, s := range cfg.Sources {
		m.slots[s.Name] = &slot{name: s.Name, changed: make(chan struct{})}
	}
	if peers != nil {
		left := time.Until(peers.NotAfter())
		log.Info("peers sessions use mutual TLS", "certificate_expires", peers.NotAfter().UTC(), "sources", len(cfg.Sources))
		if left < certificateWarning {
			log.Warn("certificate expires soon; replace it and restart", "in", left.Round(time.Second))
		}
	} else {
		log.Warn("peers sessions are plaintext (isolated loopback lab only)")
	}
	if m.ln == nil && cfg.Listen != "" {
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", cfg.Listen)
		if err != nil {
			return nil, fmt.Errorf("sources: listen: %w", err)
		}
		m.ln = ln
	}
	m.ctx, m.cancel = context.WithCancel(context.WithoutCancel(ctx))
	if m.ln != nil {
		m.wg.Go(m.acceptLoop)
	}
	for _, s := range cfg.Sources {
		if s.Address != "" {
			m.wg.Go(func() { m.dialLoop(m.slots[s.Name], s.Address) })
		}
	}
	return m, nil
}

// sameOutputs requires a store's tables to be the configured outputs.
func sameOutputs(s *output.Store, want []output.Table) error {
	got := s.Tables()
	if len(got) != len(want) {
		return fmt.Errorf("sources: output store has %d tables, configuration %d", len(got), len(want))
	}
	for i, w := range want {
		d := output.Definition(w.Name, w.Expiry)
		k, _ := s.Kind(got[i].Name)
		if g := got[i]; g.Name != d.Name || g.Expiry != d.Expiry || k != w.Kind {
			return fmt.Errorf("sources: output store table %d is %v table %s expiring after %v, configuration "+
				"has %v table %s after %v", i, k, g.Name, g.Expiry, w.Kind, d.Name, d.Expiry)
		}
	}
	return nil
}

// CertificateNotAfter returns when this daemon's certificate chain stops
// being valid (peertls.Peers.NotAfter), or the zero time in plaintext
// mode.
func (m *Manager) CertificateNotAfter() time.Time {
	if m.tls == nil {
		return time.Time{}
	}
	return m.tls.NotAfter()
}

// Addr returns the listener's address, or nil without a listener.
func (m *Manager) Addr() net.Addr {
	if m.ln == nil {
		return nil
	}
	return m.ln.Addr()
}

// Publish sets the values of key in the output table named table, for
// every current and future session to teach. Publishing unchanged values
// sends nothing. It fails, wrapping output.ErrInvalid, for a table that is
// not a configured output or values its kind does not allow.
func (m *Manager) Publish(table string, key peermsg.Key, values output.Values) error {
	if m.out == nil {
		return fmt.Errorf("%w: no output tables configured", output.ErrInvalid)
	}
	return m.out.Set(table, key, values)
}

// SetLease declares every value published so far authoritative until
// until (see output.Store.SetLease); each session writes the lease into
// its source's metadata tables after those values. It fails, wrapping
// output.ErrInvalid, without output tables or for a lease that has
// already ended or runs longer than output.MaxLeaseLength.
func (m *Manager) SetLease(until time.Time) error {
	if m.out == nil {
		return fmt.Errorf("%w: no output tables configured", output.ErrInvalid)
	}
	return m.out.SetLease(until)
}

// Retire stops publishing key in the aggregate table named table (see
// output.Store.Retire): no session sends it again, each switches
// generation so that its sources' copies are never certified again, and
// HAProxy expires them. It fails, wrapping output.ErrInvalid, without
// output tables or for a table that is not an aggregate output.
func (m *Manager) Retire(table string, key peermsg.Key) error {
	if m.out == nil {
		return fmt.Errorf("%w: no output tables configured", output.ErrInvalid)
	}
	return m.out.Retire(table, key)
}

// Revoke withdraws authority at once in every source (see
// output.Store.Revoke). It does nothing without output tables.
func (m *Manager) Revoke() {
	if m.out != nil {
		m.out.Revoke()
	}
}

// Events returns the event queue. It is closed after Close once every
// session has ended.
func (m *Manager) Events() <-chan Event { return m.events }

// Close stops accepting and dialing, ends every session, waits for every
// goroutine the manager started, and closes the event queue. Events still
// queued stay readable. It is safe to call more than once.
func (m *Manager) Close() error {
	var err error
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closing = true
		m.mu.Unlock()
		m.cancel()
		if m.ln != nil {
			if cerr := m.ln.Close(); cerr != nil && !errors.Is(cerr, net.ErrClosed) {
				err = cerr
			}
		}
		m.wg.Wait()
		close(m.events)
	})
	return err
}

// SourceStatus describes one source.
type SourceStatus struct {
	// Name is the source name.
	Name string
	// Up reports whether a session is current, established, and its
	// SessionUp was queued. A session waiting for room to queue its
	// SessionUp, or one whose connection closed while its SessionDown
	// waits, is not up.
	Up bool
	// Session is the number of the last session whose SessionUp was
	// queued, current or not; 0 if none yet. A session whose SessionUp
	// was never queued is never reported.
	Session uint64
	// Direction is the current session's direction, if Up.
	Direction peersession.Direction
	// Stats are the current session's counters, if Up.
	Stats peersession.Stats
	// LastErr is why the source's last connection attempt or session
	// failed, or nil.
	LastErr error
	// Gaps counts the source's SessionUp and SessionDown events that
	// were dropped because the event queue stayed full (Event.Gap).
	Gaps uint64
	// FailedAttempts counts connections to or from the source that ended
	// before becoming a session: failed dials, TLS handshakes, and
	// hellos. Inbound connections refused before they named a source are
	// counted by Manager.Refused instead.
	FailedAttempts uint64
}

// Status returns every source's status, in configuration order.
func (m *Manager) Status() []SourceStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SourceStatus, 0, len(m.cfg.Sources))
	for _, s := range m.cfg.Sources {
		sl := m.slots[s.Name]
		st := SourceStatus{
			Name: s.Name, Session: sl.delivered, LastErr: sl.lastErr, Gaps: sl.gaps, FailedAttempts: sl.failed,
		}
		if a := sl.cur; a != nil && a.up {
			st.Up, st.Direction, st.Stats = true, a.dir, a.conn.Stats()
		}
		out = append(out, st)
	}
	return out
}

// Disconnect ends the source's current session, as if its connection had
// dropped, and reports whether there was one. Reconnection then proceeds
// as after any other session end.
func (m *Manager) Disconnect(source string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	sl := m.slots[source]
	if sl == nil || sl.cur == nil {
		return false
	}
	sl.cur.cancel()
	return true
}

func (m *Manager) known(name string) error {
	if _, ok := m.slots[name]; !ok {
		return ErrNotConfigured
	}
	return nil
}

// claim makes a newly handshaken connection the source's current session,
// cancelling the previous one, and waits until the previous session has
// queued its last event. An inbound connection never replaces a current
// outbound session; see the package documentation.
func (m *Manager) claim(sl *slot, dir peersession.Direction, pc *peersession.Conn) (*active, error) {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil, errClosing
	}
	if cur := sl.cur; dir == peersession.Inbound && cur != nil && cur.dir == peersession.Outbound {
		m.mu.Unlock()
		return nil, ErrOutboundCurrent
	}
	prev := sl.last
	if sl.cur != nil {
		sl.cur.cancel()
	}
	sl.gen++
	ctx, cancel := context.WithCancel(m.ctx)
	a := &active{
		gen: sl.gen, dir: dir, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), conn: pc,
	}
	sl.cur, sl.last = a, a
	m.notify(sl)
	m.mu.Unlock()
	if prev != nil {
		<-prev.done
	}
	return a, nil
}

// release ends a claimed session's tenure.
func (m *Manager) release(sl *slot, a *active) {
	m.mu.Lock()
	if sl.cur == a {
		sl.cur = nil
		m.notify(sl)
	}
	m.mu.Unlock()
	a.cancel()
	close(a.done)
}

// nudgeDelays are when a session sends extra heartbeats (see
// peersession.Conn.Nudge) after it is established and after a connection
// from its source was refused: both are moments when HAProxy may just
// have released another connection to this daemon, clearing its liveness
// flag, and after a collision HAProxy checks liveness again within 50 ms
// to 2 s. A heartbeat counts only if it arrives after the release, so one
// comes almost at once and one later in case the first overtook it.
var nudgeDelays = []time.Duration{10 * time.Millisecond, 250 * time.Millisecond}

// nudge makes the source's current session send heartbeats shortly.
func (m *Manager) nudge(sl *slot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := sl.cur; a != nil && a.up {
		nudgeConn(a.conn)
	}
}

func nudgeConn(c *peersession.Conn) {
	for _, d := range nudgeDelays {
		time.AfterFunc(d, func() { c.Nudge(0) })
	}
}

// fault records why a source's session failed.
func (m *Manager) fault(sl *slot, err error) {
	m.mu.Lock()
	sl.lastErr = err
	m.mu.Unlock()
}

// reason classifies err for a log line with Options.Classify, or returns
// "" without one.
func (m *Manager) reason(err error) string {
	if m.classify == nil {
		return ""
	}
	return m.classify(err)
}

// failAttempt records why a connection to or from the source failed
// before it became a session.
func (m *Manager) failAttempt(sl *slot, err error) {
	m.mu.Lock()
	sl.lastErr = err
	sl.failed++
	m.mu.Unlock()
}

// notify wakes waiters on sl's state. Callers hold m.mu.
func (m *Manager) notify(sl *slot) {
	close(sl.changed)
	sl.changed = make(chan struct{})
}

// run emits SessionUp, runs the session, and emits SessionDown.
func (m *Manager) run(sl *slot, a *active, up peersession.SessionUp) {
	// Armed before SessionUp is queued, which may wait for room: the
	// expiry also closes the connection, so a session blocked there
	// cannot outlive its certificate either.
	var expired atomic.Bool
	if !a.expiry.IsZero() {
		t := time.AfterFunc(time.Until(a.expiry), func() {
			expired.Store(true)
			a.cancel()
			_ = a.conn.Close()
		})
		defer t.Stop()
	}
	if !m.emitLifecycle(sl, a, up) {
		return
	}
	m.log.Info("session up", "source", sl.name, "session", a.gen, "direction", a.dir.String(),
		"remote", up.RemoteAddr)
	nudgeConn(a.conn)
	err := a.conn.Run(a.ctx, func(ctx context.Context, ev peersession.Event) error {
		return m.emit(ctx, sl, a, ev)
	})
	// Close before queueing SessionDown, which may wait for room, and
	// stop reporting the session as up meanwhile.
	_ = a.conn.Close()
	m.mu.Lock()
	a.up = false
	m.mu.Unlock()
	switch {
	case expired.Load() && m.ctx.Err() == nil:
		err = fmt.Errorf("%w: session ended: a certificate's validity ended at %s", ErrTLS,
			a.expiry.UTC().Format(time.RFC3339))
	case errors.Is(err, context.Canceled) && m.ctx.Err() == nil:
		err = fmt.Errorf("%w: replaced or disconnected", err)
	}
	m.log.Info("session down", "source", sl.name, "session", a.gen, "reason", m.reason(err), "err", err)
	m.fault(sl, err)
	m.emitLifecycle(sl, a, peersession.SessionDown{Err: err, At: time.Now()})
}

// emit queues a table event, waiting at most the event timeout.
func (m *Manager) emit(ctx context.Context, sl *slot, a *active, ev peersession.Event) error {
	e := Event{Source: sl.name, Session: a.gen, Body: ev}
	if m.apply != nil {
		if err := m.apply(e); err != nil {
			return err
		}
	}
	if !m.queue(ctx, sl, e, m.cfg.EventTimeout) {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("%w for %v", ErrQueueFull, m.cfg.EventTimeout)
	}
	return nil
}

// emitLifecycle queues SessionUp or SessionDown, waiting at most
// LifecycleWait, and reports whether it was queued; a dropped event marks
// the source's next queued event with Event.Gap.
func (m *Manager) emitLifecycle(sl *slot, a *active, ev peersession.Event) bool {
	e := Event{Source: sl.name, Session: a.gen, Body: ev}
	_, down := ev.(peersession.SessionDown)
	if down && m.apply != nil {
		_ = m.apply(e)
	}
	queued := m.queue(context.Background(), sl, e, LifecycleWait(m.cfg))
	if queued && !down {
		m.mu.Lock()
		a.up, sl.delivered = true, a.gen
		m.mu.Unlock()
	}
	if !queued {
		m.mu.Lock()
		sl.gap = true
		sl.gaps++
		m.mu.Unlock()
		m.log.Warn("event queue full: lifecycle event dropped", "source", sl.name, "session", a.gen,
			"event", fmt.Sprintf("%T", ev), "waited", LifecycleWait(m.cfg))
	}
	if !down && queued && m.apply != nil {
		_ = m.apply(e)
	}
	return queued
}

// queue puts e on the event queue, waiting at most wait for room (or
// until ctx ends), and reports whether it did. It stamps e with the
// source's pending gap and clears that once e is queued. Events of one
// source are never queued concurrently: a session's events come from its
// goroutine, and the next session starts only after the previous one
// finished queueing.
func (m *Manager) queue(ctx context.Context, sl *slot, e Event, wait time.Duration) bool {
	m.mu.Lock()
	e.Gap = sl.gap
	m.mu.Unlock()
	queued := false
	select {
	case m.events <- e:
		queued = true
	default:
		t := time.NewTimer(wait)
		select {
		case m.events <- e:
			queued = true
		case <-t.C:
		case <-ctx.Done():
		}
		t.Stop()
	}
	if queued && e.Gap {
		m.mu.Lock()
		sl.gap = false
		m.mu.Unlock()
	}
	return queued
}
