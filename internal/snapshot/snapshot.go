// Package snapshot keeps the latest accepted state of every configured
// source, separately: for each source, logical input table, and canonical
// wire key, the source's own last value and the local deadline at which
// it expires; and for each source its session, synchronization, and
// health, from which roster readiness follows. It does no aggregate
// arithmetic: values from different sources are never combined here.
//
// # Identity
//
// A contributor is a configured source name. Session numbers (from
// package sources) identify the source's successive sessions, the
// replaceable session generation: the store records the current one per
// source and which session delivered each entry, but a new session never
// becomes another contributor. Table IDs are session-local and play no
// part; entries are keyed by the configured input table's name and the
// 16-byte wire key, compared bytewise (see peermsg.Key).
//
// # Merge rules
//
// Store.Apply takes every event of every session synchronously (see
// sources.Options.Apply), so for one source it sees each session's events
// in wire order and all of a session's events before the next session's.
//
//   - An accepted update replaces only its own source's previous value
//     of that table and key. Absolute values are never added together.
//   - Within a session, wire order is recency: HAProxy encodes an entry's
//     current values when it sends them, so a teach (resync replay) and
//     live updates interleaved on one connection are each at least as new
//     as everything before them. A later session's update replaces an
//     earlier session's value; an event of any session other than the
//     source's current one is refused (ErrSession). Update IDs are never
//     compared: they wrap and restart with every teach. As a defensive
//     check, an update read before the stored value of the same source
//     and key is ignored, keeping the newer value.
//   - An ordinary update lives for the source table's announced expiry
//     from its reception; a timed update for its remaining lifetime,
//     capped at that expiry (peermsg.Update.Lifetime). The local deadline
//     is reception time plus that lifetime on the monotonic clock. An
//     update whose lifetime has already ended removes the source's value
//     instead of storing it, so replay never resurrects expired state or
//     extends a lifetime. An entry's lifetime is unrelated to its rate
//     counter's window age (Entry.Rate.Age, relative to Entry.Received).
//   - An update that lowers the stored count still replaces it, and is
//     recorded on the entry (Entry.Decreases, Entry.LastDecrease): a
//     reset, a recreation at the source, and a 32-bit wrap look alike
//     on the wire, so no delta is ever inferred from absolute values.
//     The history the lower value replaced is recorded as lost (see
//     Recovery).
//   - Expired entries are invisible to every read at once and removed by
//     Expire (or any roster report); no new input is needed. Each source
//     keeps its entries in a heap by deadline, so expiry costs O(log n)
//     per entry that expires and nothing for the others, NextDeadline
//     and a roster report cost nothing per entry, and maps and heaps
//     emptied by expiry give their memory back.
//   - Entries of a disconnected or syncing source are retained until they
//     expire or are reconciled (see Recovery); each entry records the
//     session that delivered it. They are never counted as current
//     (callers gate on the source state).
//
// # Source states
//
// Each source is in one State, evaluated at the store clock's now, in
// this order of precedence:
//
//   - Degraded, while a fault is recorded: the store refused an event of
//     the source's session (a schema mismatch, which also marks the
//     logical table rejected; an output or unknown table; values that do
//     not match the table; the entry capacity), or the session reported a
//     rejected input table. Every refusal ends the session unacknowledged.
//     The next finished resync clears the fault. Because the faulting
//     session ends, that resync normally comes from a later session; the
//     store does not check this.
//   - Disconnected, without a current session.
//   - Degraded, while the source is unhealthy: its session's last message
//     was read HealthTimeout or more ago. Message read times come from
//     the events themselves and from Observe (heartbeats produce no
//     events), so a quiet source that heartbeats stays healthy, and a
//     backlog ages its last read like silence does.
//   - Syncing, until the session's resync request is answered "finished"
//     and TeachSettle has passed since the reply was read (see Recovery);
//     a "partial" reply (the source is not itself synchronized) keeps it
//     syncing while the session asks again.
//   - Degraded, after a finished resync, while a configured input table
//     was not announced in the session: HAProxy announces every table it
//     shares when it teaches, even an empty one, so the source does not
//     share it.
//   - Degraded while the source's detected lost history could still
//     change a rate (Loss.RateUntil; see Recovery).
//   - Ready otherwise.
//
// A finished resync commits completeness only after every event before it
// in the session was applied, because Apply runs in wire order, and only
// once its settle window has passed. So an empty but synchronized,
// healthy source is Ready with no entries, while a source that never
// connected is Disconnected. The roster is ready only when every
// configured source is Ready; one source completing its sync changes
// nothing for the others.
//
// # Recovery
//
// Nothing is kept across a restart of this process: an empty store asks
// every source for a full snapshot (package sources requests a resync in
// every session), and the roster is ready only once every source has
// answered "finished". A teach is applied in place like live updates, so
// a replay replaces each key's value, never adds to it, and a timed
// update's remaining lifetime keeps an entry from outliving its source's
// copy.
//
// Reconciliation: a finished resync means the source has taught every
// entry it holds in each table it announced in the session (stock
// HAProxy walks its whole update tree, where an entry stays until it is
// freed), before or interleaved with live updates of the same session,
// or pushes it right after the reply. The exception is HAProxy with
// several threads: an entry another thread updates while the teach runs
// can be moved past the teach's origin between the teacher's two
// lookups and so be left out of both stages; HAProxy then sends
// "finished" without it and pushes it as an ordinary update as soon as
// this process confirms the reply, because the confirmation restarts
// its pushes from that origin (U4 in docs/plans/17-compatibility-ci.md).
// So the store reconciles TeachSettle after it read the finished reply
// (the settle deadline), and the source stays Syncing until then. At the
// deadline every entry of those tables that an earlier session delivered
// and the current session did not update by then is released: it no
// longer exists at the source. The release is judged as of the deadline
// itself, whichever comes first of the first event of the session read
// at or after it and the first read of the store at or after it, so its
// outcome does not depend on which of them noticed the deadline. An
// update the session read before the deadline but applied only after a
// read of the store noticed it (the session applies each message
// synchronously, so this needs the two to race at the deadline) counts
// as late.
//
// The window changes only when the release happens, never what counts
// as lost: updates read within it are ordinary updates, which confirm an
// entry, replace its value, record a lower count as lost history, and
// remove an entry whose lifetime has ended (an expired entry is never
// brought back); an entry neither taught nor pushed within it is
// released and recorded as lost history as before; one pushed after it
// is a new entry of the current session, stored once. A partial reply,
// and a session that ends before the deadline, release nothing, like an
// interrupted teach. Entries of a table the session did not announce
// are kept (the source is Degraded and nothing proves their absence). A
// table announced only after the settle deadline (stock HAProxy never
// does so) is reconciled when announced, since nothing would reconcile
// it later. Once Ready, a source therefore holds only entries of its
// current session. Replaced session state is bounded too:
// one entry per source, table, and key, at most MaxSourceEntries per
// source. A new key that finds the source at capacity first releases
// every unconfirmed earlier-session entry of the source, in every table,
// rather than refusing the key (a reconnecting source near the bound
// with a changed key set would otherwise stay degraded until they
// expired); those entries may yet be taught again, so their release is
// conservatively recorded as lost history below.
//
// Lost history: a released entry that had not expired here (beyond
// LossGrace), and an entry that any session, a later one or the same
// one, reports with a lower count, mean the source discarded history it
// held when it was last reported: a cold restart, a failed reload
// handover, an eviction or runtime clear, or (for a lower count) a reset,
// a recreation, or a 32-bit wrap.
// The store records that (SourceReport.Loss) and keeps the source
// Degraded while the lost history could still weigh in the source's
// native rate (Loss.RateUntil), since until then the aggregate rate lacks
// requests that the source counted; it does not call that history
// recovered. That is when the entry's last reported estimate would have
// reached 0 (or the entry expired); and, for a loss detected in a later
// session, because no session reported the entry between its session's
// end and the current session's start, also not before two rate periods
// (capped at the table expiry) after the current session came up, the
// last moment the source may have counted unreported events into it.
// Count totals miss the lost counts until the entry's deadline (for a
// later session, the later of that and the table expiry after it came
// up; Loss.CountUntil).
//
// Detection limits: the wire carries no source epoch, and a process ID
// change is not evidence either way, so only these comparisons with what
// this process still holds are possible. Undetectable: anything lost
// while this process held no entry for the key (after its own restart,
// or once the entry expired here); a key recreated at the source at or
// above its earlier count with a fresh rate counter, which includes a
// key that a later session's teach leaves out and that traffic recreates
// at the source within TeachSettle of the finished reply; and a source
// that restarts empty while no key was live. A 32-bit counter wrap
// between sessions or within one, and an operator's runtime reset, are
// indistinguishable from a loss and are reported as one. Conversely, an
// entry a multithreaded source leaves out of its teach and pushes more
// than TeachSettle after the reply (a source too loaded to push it
// within the window) is reported lost although the source kept it: the
// error degrades the source, never certifies an incomplete rate.
//
// Source eviction (phase 14): an entry evicted at the source during a
// session (LRU eviction at a full table, or a runtime clear) is not
// reported by the wire at all. If the key sees no further traffic, the
// entry stays counted here until its local deadline, at most the table
// expiry after its last update (an overstatement, which only adds
// denials), and is reported lost at the next finished resync. If traffic
// recreates the key in the same session, the recreated entry's lower
// count reveals the eviction: the replaced history is recorded as lost
// and the source is Degraded until its last reported estimate would have
// reached 0, so the aggregate never certifies a rate that lacks it. An
// evicted entry whose rate had already decayed (HAProxy evicts the least
// recently used entries) degrades nothing. A source table smaller than
// the set of keys live at the source (in the last two rate periods)
// evicts live keys continually, so traffic keeps recreating them and the
// source stays Degraded, and the roster without aggregate authority, for
// as long as that lasts: size each input table for its live key set.
// Undetectable within a session:
// a key recreated at or above its stored count, and events counted into
// the evicted entry after its last update was sent, which only the
// update delay separates from the eviction.
package snapshot

import (
	"errors"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
)

// LossGrace is how close to its local deadline an entry may be released
// without counting as lost history: the source expires it on its own
// clock, which runs ahead of the local deadline by the update's transport
// delay, so an entry that is about to expire here may already be gone
// there.
const LossGrace = time.Second

// TeachSettle is how long after reading a finished resync reply the store
// waits for entries the teach left out before it releases the
// earlier-session entries the session did not confirm (see Recovery in
// the package documentation); the source stays Syncing until then, so
// every resync delays readiness by this much.
//
// HAProxy pushes such an entry as soon as it reads this process's
// confirmation, which the session sends before it reports the reply: one
// round trip plus the source's scheduling. Against the pinned releases
// on loopback, with the node saturated by requests, every one arrived
// within 1.5 ms of the reply (TestLiveTeachUnderUpdates). The window allows
// twice the README's 250 ms propagation target, so that only a push
// delayed beyond what healthy propagation allows is treated as lost
// history; it stays well below the idle timeout (config.MinIdleTimeout)
// and the 2 s authority expiry.
const TeachSettle = 500 * time.Millisecond

// Errors returned by Apply and New. Apply's errors also wrap ErrRefused.
var (
	// ErrInvalid wraps every Options validation error.
	ErrInvalid = errors.New("snapshot: invalid options")
	// ErrRefused is wrapped by every event Apply refuses.
	ErrRefused = errors.New("snapshot: event refused")
	// ErrUnknownSource refuses an event of a source not in the roster.
	ErrUnknownSource = errors.New("snapshot: unknown source")
	// ErrSession refuses an event of a session that is not the source's
	// current one, or a SessionUp that does not start a newer session.
	ErrSession = errors.New("snapshot: not the current session")
	// ErrNotInput refuses a definition or update of a table that is not
	// a configured input table: an output or metadata table replayed by
	// the source, or any other table. Such state never contributes.
	ErrNotInput = errors.New("snapshot: not an input table")
	// ErrSchema refuses a definition that does not match the logical
	// table's configured schema, or an update whose values or expiry do
	// not match the table's accepted definition.
	ErrSchema = errors.New("snapshot: schema mismatch")
	// ErrUndefined refuses an update of a table the session has not
	// defined.
	ErrUndefined = errors.New("snapshot: table not defined in this session")
	// ErrCapacity refuses a new key beyond Options.MaxSourceEntries.
	ErrCapacity = errors.New("snapshot: source entry capacity reached")
)

// State is a source's state.
type State uint8

// Source states; see the package documentation for their precedence.
const (
	// Disconnected: no current session.
	Disconnected State = iota + 1
	// Syncing: a session is up and has not completed a finished resync.
	Syncing
	// Ready: synchronized, healthy, and every input table announced.
	Ready
	// Degraded: a recorded fault, an unhealthy session, or a missing
	// input table.
	Degraded
)

// String names the state.
func (s State) String() string {
	switch s {
	case Disconnected:
		return "disconnected"
	case Syncing:
		return "syncing"
	case Ready:
		return "ready"
	case Degraded:
		return "degraded"
	default:
		return "unknown"
	}
}

// Cause is the reason code for a source's state: one of a fixed set, so
// that it can label metrics and drive alerts, while SourceReport.Reason
// gives the details.
type Cause string

// Source state causes, in the order of the state precedence in the
// package documentation. Each fault cause is Degraded until the next
// finished resync.
const (
	// CauseReady: the source is Ready.
	CauseReady Cause = "ready"
	// CauseSchema: a table definition or update did not match the
	// configured schema, or the session rejected an input table.
	CauseSchema Cause = "schema"
	// CauseCapacity: a new key found the source at max_source_entries.
	CauseCapacity Cause = "capacity"
	// CauseNotInput: the source sent a table that is not an input table.
	CauseNotInput Cause = "not_input"
	// CauseFault: any other refused event.
	CauseFault Cause = "fault"
	// CauseNoSession: Disconnected.
	CauseNoSession Cause = "no_session"
	// CauseUnhealthy: the session read nothing for the health timeout.
	CauseUnhealthy Cause = "unhealthy"
	// CauseResyncPartial: the source answered the resync "partial".
	CauseResyncPartial Cause = "resync_partial"
	// CauseResyncPending: the resync request is unanswered.
	CauseResyncPending Cause = "resync_pending"
	// CauseResyncSettling: the resync was answered "finished" less than
	// TeachSettle ago; its reconciliation is pending.
	CauseResyncSettling Cause = "resync_settling"
	// CauseTablesMissing: synchronized without announcing every input
	// table.
	CauseTablesMissing Cause = "tables_missing"
	// CauseHistoryLost: detected lost history could still change a rate.
	CauseHistoryLost Cause = "history_lost"
)

// Causes returns every Cause, in the order above.
func Causes() []Cause {
	return []Cause{
		CauseReady, CauseSchema, CauseCapacity, CauseNotInput, CauseFault, CauseNoSession, CauseUnhealthy,
		CauseResyncPartial, CauseResyncPending, CauseResyncSettling, CauseTablesMissing, CauseHistoryLost,
	}
}

// faultCause classifies a recorded fault.
func faultCause(err error) Cause {
	switch {
	case errors.Is(err, ErrSchema):
		return CauseSchema
	case errors.Is(err, ErrCapacity):
		return CauseCapacity
	case errors.Is(err, ErrNotInput):
		return CauseNotInput
	default:
		return CauseFault
	}
}

// Table is one configured input table.
type Table struct {
	// Name is the HAProxy table name, the logical table's identity.
	Name string
	// Period is the http_req_rate period every contributor must announce.
	Period peermsg.Millis
}

// Options configures New.
type Options struct {
	// Sources is the roster: the configured source names, all required.
	Sources []string
	// Tables are the input tables.
	Tables []Table
	// HealthTimeout is the health bound H: a source is healthy only while
	// its last message read is younger than H. It must be positive;
	// config enforces the operational range.
	HealthTimeout time.Duration
	// MaxSourceEntries bounds the entries stored per source, across its
	// tables. It must be positive.
	MaxSourceEntries int
	// Now is the monotonic clock deadlines and health are judged by. Nil
	// means time.Now. Event times come from the sessions, which read the
	// same clock; a fake clock must therefore also stamp the events.
	Now func() time.Time
}

// OptionsFrom returns the options a validated configuration implies.
func OptionsFrom(cfg config.Config) Options {
	o := Options{HealthTimeout: cfg.HealthTimeout, MaxSourceEntries: cfg.MaxSourceEntries}
	for _, s := range cfg.Sources {
		o.Sources = append(o.Sources, s.Name)
	}
	for _, t := range cfg.Tables {
		//nolint:gosec // G115: config.Validate bounds periods to 1ms..MaxInt32 ms.
		o.Tables = append(o.Tables, Table{Name: t.Name, Period: peermsg.Millis(t.Period.Milliseconds())})
	}
	return o
}

// Entry is one source's latest accepted value of one key.
type Entry struct {
	// Session is the source session that delivered the value.
	Session uint64
	// UpdateID is the update's ID in that session, for diagnostics only.
	UpdateID peermsg.UpdateID
	// Timed records whether the update carried a remaining lifetime.
	Timed bool
	// Received is when the session read the update (monotonic).
	Received time.Time
	// Deadline is when the entry expires locally: Received plus the
	// lifetime the update granted. It is the entry's lifetime, not the
	// rate counter's window.
	Deadline time.Time
	// Count is http_req_cnt as the source reported it.
	Count uint32
	// Rate is the http_req_rate counter as the source reported it; its
	// Age is relative to Received.
	Rate peermsg.FreqCounter
	// Period is the rate counter's period.
	Period peermsg.Millis
	// Decreases counts the accepted updates of this entry, in any
	// session, whose Count was lower than the value they replaced. The
	// wire cannot tell the causes apart: a reset (the runtime API's
	// "set table" or "clear table"), the entry's expiry or eviction and
	// recreation at the source, or HAProxy's unsigned 32-bit counter
	// wrapping past math.MaxUint32 to 0. The store keeps the lower value
	// as the source's current one and never infers a delta; continuity
	// of the entry's count is unknown from the first decrease until the
	// entry expires. The count survives replacement and ends with the
	// entry.
	Decreases uint64
	// LastDecrease describes the most recent decrease, if Decreases > 0.
	LastDecrease Decrease
}

// Decrease is one update that lowered an entry's Count.
type Decrease struct {
	// From and To are the replaced and the new Count.
	From, To uint32
	// FromSession and ToSession are the sessions that delivered them;
	// they differ when the decrease arrived in a later session.
	FromSession, ToSession uint64
	// At is when the lowering update was read (monotonic).
	At time.Time
}

// Contribution is one source's entry for a key.
type Contribution struct {
	Source string
	Entry  Entry
}

// TableReport describes one logical table of one source.
type TableReport struct {
	// Name is the table name.
	Name string
	// Defined reports whether the current session announced it with
	// the configured schema.
	Defined bool
	// Expiry is the source's announced table expiry, once defined.
	Expiry peermsg.Millis
	// Entries counts the source's unexpired entries in the table.
	Entries int
	// Rejected is why the table's last definition was refused, until a
	// later definition is accepted; nil otherwise.
	Rejected error
}

// SourceReport describes one source at a moment.
type SourceReport struct {
	// Name is the source name.
	Name string
	// State is the source's state at the report's time.
	State State
	// Cause is the state's reason code, CauseReady when Ready.
	Cause Cause
	// Reason explains any state but Ready.
	Reason string
	// Session is the current or last session number; 0 if none yet.
	Session uint64
	// Up reports whether that session is current.
	Up bool
	// Synced reports a finished resync in the current session.
	Synced bool
	// SettleUntil is when the reconciliation of that finished resync is
	// due, while it is pending (the source is Syncing until then); zero
	// otherwise.
	SettleUntil time.Time
	// PartialReplies counts "partial" resync replies in the session.
	PartialReplies int
	// Healthy reports whether the last message read is younger than
	// the health timeout (false without a session).
	Healthy bool
	// LastRx is the last message read known for the current session.
	LastRx time.Time
	// UpAt is when the current session came up (monotonic), zero
	// without one.
	UpAt time.Time
	// Fault is the recorded fault, if any (see the package
	// documentation).
	Fault error
	// Entries counts the source's unexpired entries.
	Entries int
	// Tables reports each input table, in configuration order.
	Tables []TableReport
	// Accepted, Refused, Stale, and Expired count updates stored,
	// events refused, updates ignored as older than the stored value,
	// and entries removed by expiry (including updates that arrived
	// expired). Decreases counts accepted updates that lowered a stored
	// Count (see Entry.Decreases). Released counts unexpired entries of
	// an earlier session released by reconciliation or to make room
	// (see Recovery in the package documentation).
	Accepted, Refused, Stale, Expired, Decreases, Released uint64
	// Loss describes the source's detected lost history, if any.
	Loss Loss
}

// Loss is a source's detected lost history (see Recovery in the package
// documentation). Its counters accumulate over the store's lifetime; its
// times are local monotonic times.
type Loss struct {
	// Absent counts entries a later session's snapshot did not confirm
	// although they had not expired here (beyond LossGrace), including
	// those released at capacity.
	Absent uint64
	// Recreated counts entries reported with a lower count than the
	// stored one, by a later session or within the same session (an
	// eviction or runtime clear and recreation, a reset, or a wrap).
	Recreated uint64
	// Session and At are the session and time of the last detection.
	Session uint64
	At      time.Time
	// RateUntil is the latest time any lost history, reported or not,
	// could still weigh in the source's native rate (see Recovery in the
	// package documentation); the source is Degraded until then.
	RateUntil time.Time
	// CountUntil is the latest time a lost entry could still have been
	// live at the source: until then diagnostic count totals may miss
	// counts the source lost.
	CountUntil time.Time
}

// Roster reports every source at one moment.
type Roster struct {
	// At is the store clock's time of the report.
	At time.Time
	// Ready reports that every configured source is Ready.
	Ready bool
	// Sources reports each source, in roster order.
	Sources []SourceReport
}

// NotReady returns the reports of the sources that are not Ready.
func (r Roster) NotReady() []SourceReport {
	var out []SourceReport
	for _, s := range r.Sources {
		if s.State != Ready {
			out = append(out, s)
		}
	}
	return out
}
