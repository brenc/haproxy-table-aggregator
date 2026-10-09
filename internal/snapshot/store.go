package snapshot

import (
	"container/heap"
	"fmt"
	"sync"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/rate"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// Store holds the per-source snapshots and states. It is safe for
// concurrent use.
type Store struct {
	now      func() time.Time
	health   time.Duration
	capacity int
	order    []string
	tables   []Table

	mu      sync.Mutex
	sources map[string]*source
}

// source is one roster member's state.
type source struct {
	name     string
	session  uint64
	up       bool
	synced   bool
	partials int
	lastRx   time.Time
	upAt     time.Time // when the current session came up
	// settleAt is when the reconciliation a finished resync reply
	// started is due (the reply's read time plus TeachSettle); zero
	// when none is pending.
	settleAt time.Time
	fault    error
	tables   map[string]*table
	entries  int
	// expiry orders every stored entry of the source by deadline, so
	// that expiry and NextDeadline cost the entries that expire, not a
	// scan of all of them.
	expiry deadlines
	loss   Loss

	accepted, refused, stale, expired, decreases, released uint64
}

// table is one logical input table of one source.
type table struct {
	spec     Table
	def      peermsg.Definition
	defined  bool
	rejected error
	entries  map[peermsg.Key]*stored
	// peak is the most entries held since the map was last rebuilt: Go
	// maps keep their peak size, so shrink rebuilds a mostly empty one.
	peak int
}

// shrinkMin is the map size below which shrinking is not worth it.
const shrinkMin = 1024

// shrink rebuilds t's entry map once it holds under a quarter of its
// peak, so that memory taken by a burst of keys is given back after they
// expire. The copy is amortized over the removals that preceded it.
func (t *table) shrink() {
	if t.peak >= shrinkMin && len(t.entries) < t.peak/4 {
		m := make(map[peermsg.Key]*stored, len(t.entries))
		for k, v := range t.entries {
			m[k] = v
		}
		t.entries, t.peak = m, len(m)
	}
}

// stored is one entry as the store keeps it: the entry, where it lives,
// and its position in the source's deadline heap.
type stored struct {
	Entry
	table *table
	key   peermsg.Key
	index int
}

// deadlines is a min-heap of a source's stored entries by deadline
// (container/heap); each entry records its own index.
type deadlines []*stored

func (d deadlines) Len() int           { return len(d) }
func (d deadlines) Less(i, j int) bool { return d[i].Deadline.Before(d[j].Deadline) }

func (d deadlines) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].index, d[j].index = i, j
}

func (d *deadlines) Push(x any) {
	e, _ := x.(*stored)
	e.index = len(*d)
	*d = append(*d, e)
}

func (d *deadlines) Pop() any {
	old := *d
	n := len(old) - 1
	e := old[n]
	old[n] = nil
	*d = old[:n]
	e.index = -1
	// Give back the backing array once it is mostly empty, so that a
	// burst of keys does not pin its peak size after it expires.
	if c := cap(*d); c > 1024 && n < c/4 {
		*d = append(deadlines(nil), (*d)...)
	}
	return e
}

// put stores e under key k of table t, replacing any stored entry, and
// keeps the deadline heap and the entry count current. Callers hold s.mu.
func (src *source) put(t *table, k peermsg.Key, e Entry) {
	if st := t.entries[k]; st != nil {
		st.Entry = e
		heap.Fix(&src.expiry, st.index)
		return
	}
	st := &stored{Entry: e, table: t, key: k}
	t.entries[k] = st
	t.peak = max(t.peak, len(t.entries))
	heap.Push(&src.expiry, st)
	src.entries++
}

// remove deletes the stored entry st. Callers hold s.mu.
func (src *source) remove(st *stored) {
	heap.Remove(&src.expiry, st.index)
	delete(st.table.entries, st.key)
	src.entries--
}

// New returns an empty store for the roster and tables in opts: every
// source Disconnected, nothing stored.
func New(opts Options) (*Store, error) {
	if len(opts.Sources) == 0 || len(opts.Tables) == 0 {
		return nil, fmt.Errorf("%w: need at least one source and one table", ErrInvalid)
	}
	if opts.HealthTimeout <= 0 || opts.MaxSourceEntries <= 0 {
		return nil, fmt.Errorf("%w: health timeout %v and entry capacity %d must be positive", ErrInvalid,
			opts.HealthTimeout, opts.MaxSourceEntries)
	}
	s := &Store{
		now: opts.Now, health: opts.HealthTimeout, capacity: opts.MaxSourceEntries,
		order: append([]string(nil), opts.Sources...), tables: append([]Table(nil), opts.Tables...),
		sources: map[string]*source{},
	}
	if s.now == nil {
		s.now = time.Now
	}
	seen := map[string]bool{}
	for _, t := range opts.Tables {
		if seen[t.Name] || t.Period == 0 {
			return nil, fmt.Errorf("%w: table %q duplicate or without a period", ErrInvalid, t.Name)
		}
		seen[t.Name] = true
	}
	for _, name := range opts.Sources {
		if s.sources[name] != nil || name == "" {
			return nil, fmt.Errorf("%w: source %q duplicate or empty", ErrInvalid, name)
		}
		src := &source{name: name, tables: map[string]*table{}}
		for _, t := range opts.Tables {
			src.tables[t.Name] = &table{spec: t, entries: map[peermsg.Key]*stored{}}
		}
		s.sources[name] = src
	}
	return s, nil
}

// Apply applies one session event. It has the signature of
// sources.Options.Apply, which calls it in wire order per source. A
// refused event returns an error wrapping ErrRefused and the specific
// cause, changes no stored value, and (for an event of the source's
// current session) records a fault that degrades the source. Lifecycle
// events are never refused unless out of order.
func (s *Store) Apply(ev sources.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.sources[ev.Source]
	if src == nil {
		return refuse(ErrUnknownSource, "source %q", ev.Source)
	}
	if up, ok := ev.Body.(peersession.SessionUp); ok {
		if ev.Session <= src.session {
			return refuse(ErrSession, "source %s: session %d up after session %d", src.name, ev.Session, src.session)
		}
		// A driver other than sources.Manager may skip the earlier
		// session's SessionDown: its pending reconciliation ends here
		// unreleased, as SessionDown would end it.
		src.session, src.up, src.synced, src.partials = ev.Session, true, false, 0
		src.lastRx, src.upAt, src.settleAt = up.At, up.At, time.Time{}
		for _, t := range src.tables {
			t.defined = false
		}
		return nil
	}
	if !src.up || ev.Session != src.session {
		src.refused++
		return refuse(ErrSession, "source %s: %T of session %d, current session %d (up %v)",
			src.name, ev.Body, ev.Session, src.session, src.up)
	}
	// An event read at or after the settle deadline shows that the
	// window closed before it, whether or not a read settled it yet.
	s.settle(src, readTime(ev.Body))
	err := s.apply(src, ev.Body)
	if err != nil {
		src.refused++
		src.fault = err
	}
	return err
}

func (s *Store) apply(src *source, body peersession.Event) error {
	switch b := body.(type) {
	case peersession.SessionDown:
		// A session ending inside the settle window ends its teach
		// unreconciled, like an interrupted one.
		src.up, src.synced, src.settleAt = false, false, time.Time{}
		return nil
	case peersession.TableRejected:
		// Accepted as a report, so that it is queued too; the session
		// ends right after it.
		src.touch(b.Received)
		if t := src.tables[b.Table]; t != nil {
			t.defined, t.rejected = false, b.Err
		}
		src.fault = fmt.Errorf("%w: source %s: input table %s rejected by the session: %w",
			ErrSchema, src.name, b.Table, b.Err)
		return nil
	case peersession.TableDefined:
		src.touch(b.Received)
		t := src.tables[b.Definition.Name]
		if t == nil {
			return refuse(ErrNotInput, "source %s: definition of %s", src.name, b.Definition.Name)
		}
		if err := checkDefinition(b.Definition, t.spec); err != nil {
			t.defined, t.rejected = false, err
			return refuse(ErrSchema, "source %s: %v", src.name, err)
		}
		t.def, t.defined, t.rejected = b.Definition, true, nil
		if src.synced && src.settleAt.IsZero() {
			// Announced after the finished reply and its settle window
			// (stock HAProxy never does this): nothing will reconcile
			// the table later, so its unconfirmed entries go now, as
			// lost history if live. Within the window, the pending
			// reconciliation covers it.
			s.release(src, s.now(), t)
		}
		return nil
	case peersession.EntryUpdated:
		src.touch(b.Update.Received)
		return s.update(src, b)
	case peersession.SyncFinished:
		src.touch(b.Received)
		if b.Partial {
			src.partials++
			src.synced, src.settleAt = false, time.Time{}
			return nil
		}
		// Every refusal ends its session, so a fault recorded now
		// belongs to an earlier session: this complete sync supersedes
		// it.
		src.synced, src.fault = true, nil
		// The session has taught every entry it holds of each table it
		// announced, except entries it pushes right after the reply
		// (see Recovery in the package documentation): what an earlier
		// session delivered and this one did not confirm by the end of
		// the settle window no longer exists at the source.
		src.settleAt = b.Received.Add(TeachSettle)
		return nil
	default:
		return refuse(ErrSchema, "source %s: unknown event %T", src.name, body)
	}
}

func (s *Store) update(src *source, ev peersession.EntryUpdated) error {
	t := src.tables[ev.Table]
	if t == nil {
		return refuse(ErrNotInput, "source %s: update of %s", src.name, ev.Table)
	}
	if !t.defined {
		return refuse(ErrUndefined, "source %s: update of %s", src.name, ev.Table)
	}
	u := ev.Update
	if ev.Expiry != t.def.Expiry {
		return refuse(ErrSchema, "source %s table %s: update with expiry %v, definition %v",
			src.name, ev.Table, ev.Expiry, t.def.Expiry)
	}
	e, err := entryFrom(u, t.def)
	if err != nil {
		return refuse(ErrSchema, "source %s table %s: %v", src.name, ev.Table, err)
	}
	e.Session = src.session
	now := s.now()
	var old Entry
	st, had := t.entries[u.Key]
	if had {
		old = st.Entry
	}
	if had && !old.Deadline.After(now) {
		// Expired but not yet purged: it is already invisible, and its
		// value and history must not carry into a new entry.
		src.remove(st)
		src.expired++
		had = false
	}
	if had && u.Received.Before(old.Received) {
		src.stale++
		return nil
	}
	lowered := had && e.Count < old.Count
	if lowered && e.Deadline.After(now) {
		// The source recreated or reset the entry (or its count
		// wrapped): whatever the old value counted, its rate history
		// included, is gone there. In a later session that happened
		// while no session was reporting the entry; within the session
		// it is an eviction (LRU at a full table, or a runtime clear)
		// and recreation, which the wire does not report otherwise.
		s.noteLoss(src, t, old, now, true, old.Session < e.Session)
	}
	if had {
		e.Decreases, e.LastDecrease = old.Decreases, old.LastDecrease
		if lowered {
			e.Decreases++
			e.LastDecrease = Decrease{
				From: old.Count, To: e.Count, FromSession: old.Session, ToSession: e.Session, At: e.Received,
			}
		}
	}
	if !e.Deadline.After(now) {
		if had {
			src.remove(st)
		}
		src.expired++
		return nil
	}
	if !had && src.entries >= s.capacity {
		s.expireSource(src, now)
		if src.entries >= s.capacity {
			// Make room from entries no session has confirmed since an
			// earlier one delivered them; see the package documentation.
			for _, rt := range src.tables {
				s.release(src, now, rt)
			}
		}
		if src.entries >= s.capacity {
			return refuse(ErrCapacity, "source %s: %d entries", src.name, src.entries)
		}
	}
	src.put(t, u.Key, e)
	src.accepted++
	if lowered {
		src.decreases++
	}
	return nil
}

// checkDefinition requires the configured schema, which every contributor
// to a logical table must share: the IPv6 key of 16 bytes and exactly
// http_req_cnt and http_req_rate with the configured period, with no
// array fields. Expiry may differ between sources; it is per contributor.
func checkDefinition(def peermsg.Definition, spec Table) error {
	if err := def.Validate(); err != nil {
		return err
	}
	want := []peermsg.Field{{Type: peermsg.DataHTTPReqCnt}, {Type: peermsg.DataHTTPReqRate, Period: spec.Period}}
	if def.KeyType != peermsg.KeyTypeIPv6 || def.KeyType.KeyLen() != peermsg.IPv6KeyLen ||
		len(def.Fields) != len(want) || def.Fields[0] != want[0] || def.Fields[1] != want[1] {
		return fmt.Errorf("table %s stores %v with key type %d, want %v with IPv6 keys",
			def.Name, def.Fields, def.KeyType, want)
	}
	return nil
}

// entryFrom validates u's values against def and converts them.
func entryFrom(u peermsg.Update, def peermsg.Definition) (Entry, error) {
	if len(u.Values) != len(def.Fields) {
		return Entry{}, fmt.Errorf("%d values for %d fields", len(u.Values), len(def.Fields))
	}
	e := Entry{UpdateID: u.ID, Timed: u.Timed, Received: u.Received}
	for i, f := range def.Fields {
		v := u.Values[i]
		if v.Type != f.Type || v.Array != nil {
			return Entry{}, fmt.Errorf("value %d is %v, field is %v", i, v.Type, f)
		}
		switch f.Type {
		case peermsg.DataHTTPReqCnt:
			if v.Freq != (peermsg.FreqCounter{}) {
				return Entry{}, fmt.Errorf("%v carries a counter", f)
			}
			e.Count = v.Uint
		case peermsg.DataHTTPReqRate:
			if v.Uint != 0 {
				return Entry{}, fmt.Errorf("%v carries an integer", f)
			}
			e.Rate, e.Period = v.Freq, f.Period
		default:
			return Entry{}, fmt.Errorf("unsupported field %v", f)
		}
	}
	e.Deadline = u.Received.Add(u.Lifetime(def.Expiry).Duration())
	return e, nil
}

// readTime is when the session read the message an event of a current
// session reports.
func readTime(body peersession.Event) time.Time {
	switch b := body.(type) {
	case peersession.SessionDown:
		return b.At
	case peersession.TableRejected:
		return b.Received
	case peersession.TableDefined:
		return b.Received
	case peersession.EntryUpdated:
		return b.Update.Received
	case peersession.SyncFinished:
		return b.Received
	default:
		return time.Time{}
	}
}

// settle runs src's pending reconciliation if it is due at at: it
// releases, as of the settle deadline itself, every unconfirmed
// earlier-session entry of each table the session announced, so that
// the outcome does not depend on which operation noticed the deadline
// first. Callers hold s.mu.
func (s *Store) settle(src *source, at time.Time) {
	if src.settleAt.IsZero() || at.Before(src.settleAt) {
		return
	}
	due := src.settleAt
	src.settleAt = time.Time{}
	for _, t := range src.tables {
		if t.defined {
			s.release(src, due, t)
		}
	}
}

// settleAll runs every source's reconciliation due at now. Callers hold
// s.mu.
func (s *Store) settleAll(now time.Time) {
	for _, src := range s.sources {
		s.settle(src, now)
	}
}

// release removes every entry of table t of src delivered by an earlier
// session than its current one. An entry still unexpired beyond LossGrace
// is recorded as lost history (noteLoss). Callers hold s.mu.
func (s *Store) release(src *source, now time.Time, t *table) {
	for _, st := range t.entries {
		e := st.Entry
		if e.Session >= src.session {
			continue
		}
		src.remove(st)
		if !e.Deadline.After(now) {
			src.expired++
			continue
		}
		src.released++
		s.noteLoss(src, t, e, now, false, true)
	}
	t.shrink()
}

// noteLoss records that src no longer holds the history old (an entry of
// table t) represents, unless old was due to expire within LossGrace
// anyway: the source then expired it on its own clock. recreated
// distinguishes a lower value from an entry absent from a later
// session. The loss windows cover the history old reported and, when
// the loss spans sessions (spans), whatever the entry counted
// unreported before the current session came up (see Recovery in the
// package documentation). Callers hold s.mu.
func (s *Store) noteLoss(src *source, t *table, old Entry, now time.Time, recreated, spans bool) {
	if !old.Deadline.After(now.Add(LossGrace)) {
		return
	}
	l := &src.loss
	if recreated {
		l.Recreated++
	} else {
		l.Absent++
	}
	l.Session, l.At = src.session, now
	// Reported history: until the last report's estimate reaches 0 or
	// its entry would have expired.
	countUntil := old.Deadline
	rateUntil := rate.Counter{Value: old.Rate, Period: old.Period, Received: old.Received}.ZeroAt()
	if old.Deadline.Before(rateUntil) {
		rateUntil = old.Deadline
	}
	if !spans {
		// Within a session every change was reported as it happened,
		// so the last report is the history lost.
		s.extendLoss(l, countUntil, rateUntil, now)
		return
	}
	// Unreported history: no session reported the entry from the end of
	// old's session until the current one came up, so the source may
	// have counted events up to then, each weighing in its native rate
	// for at most two periods after it, in an entry living at most its
	// table expiry beyond it.
	life := old.Deadline.Sub(old.Received)
	if t.def.Expiry > 0 {
		life = t.def.Expiry.Duration()
	}
	if until := src.upAt.Add(life); until.After(countUntil) {
		countUntil = until
	}
	// old.Period is at most MaxInt32 ms (config), so 2P+1 ms fits.
	unreported := src.upAt.Add(time.Duration(2*int64(old.Period)+1) * time.Millisecond)
	if life < unreported.Sub(src.upAt) {
		unreported = src.upAt.Add(life)
	}
	if unreported.After(rateUntil) {
		rateUntil = unreported
	}
	s.extendLoss(l, countUntil, rateUntil, now)
}

// extendLoss extends l's windows to countUntil and rateUntil.
func (s *Store) extendLoss(l *Loss, countUntil, rateUntil, now time.Time) {
	if countUntil.After(l.CountUntil) {
		l.CountUntil = countUntil
	}
	if rateUntil.After(now) && rateUntil.After(l.RateUntil) {
		l.RateUntil = rateUntil
	}
}

func (src *source) touch(at time.Time) {
	if at.After(src.lastRx) {
		src.lastRx = at
	}
}

// Observe records that the source's session read a message at lastRx,
// typically peersession.Stats.LastRx from sources.Manager.Status: the
// only evidence of heartbeats, which produce no events. It is ignored
// unless session is the source's current session.
func (s *Store) Observe(sourceName string, session uint64, lastRx time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if src := s.sources[sourceName]; src != nil && src.up && src.session == session {
		src.touch(lastRx)
	}
}

// ObserveStatus calls Observe for every source status that is up.
func (s *Store) ObserveStatus(statuses []sources.SourceStatus) {
	for _, st := range statuses {
		if st.Up {
			s.Observe(st.Name, st.Session, st.Stats.LastRx)
		}
	}
}

// Expire removes every entry whose deadline has passed and returns how
// many it removed. Reads already ignore such entries; Expire releases
// them and their capacity.
func (s *Store) Expire() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, n := s.now(), 0
	for _, src := range s.sources {
		n += s.expireSource(src, now)
	}
	return n
}

// expireSource runs src's reconciliation if it is due, then removes its
// entries whose deadline has passed, earliest first, at O(log n) each:
// entries that do not expire cost nothing. Reconciling first lets it
// judge each released entry's loss at the settle deadline, before expiry
// at a later now could hide it. Callers hold s.mu.
func (s *Store) expireSource(src *source, now time.Time) int {
	s.settle(src, now)
	n := 0
	for len(src.expiry) > 0 && !src.expiry[0].Deadline.After(now) {
		src.remove(src.expiry[0])
		n++
	}
	if n > 0 {
		for _, t := range src.tables {
			t.shrink()
		}
	}
	src.expired += uint64(n)
	return n
}

// NextDeadline returns the earliest entry deadline, if any entry is
// stored, so that a caller can schedule Expire. It costs one comparison
// per source, besides any reconciliation now due.
func (s *Store) NextDeadline() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.settleAll(s.now())
	var next time.Time
	found := false
	for _, src := range s.sources {
		if len(src.expiry) > 0 && (!found || src.expiry[0].Deadline.Before(next)) {
			next, found = src.expiry[0].Deadline, true
		}
	}
	return next, found
}

// Lookup returns the source's unexpired entry for the table and key.
func (s *Store) Lookup(sourceName, tableName string, key peermsg.Key) (Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.sources[sourceName]
	if src == nil || src.tables[tableName] == nil {
		return Entry{}, false
	}
	now := s.now()
	s.settle(src, now)
	st, ok := src.tables[tableName].entries[key]
	if !ok || !st.Deadline.After(now) {
		return Entry{}, false
	}
	return st.Entry, true
}

// Contributions returns every source's unexpired entry for the table and
// key, in roster order: one per source at most, never combined. It does
// not consider source state; use KeyView to read entries with the roster
// state that certifies them.
func (s *Store) Contributions(tableName string, key peermsg.Key) []Contribution {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.settleAll(now)
	var out []Contribution
	for _, name := range s.order {
		t := s.sources[name].tables[tableName]
		if t == nil {
			continue
		}
		if st, ok := t.entries[key]; ok && st.Deadline.After(now) {
			out = append(out, Contribution{Source: name, Entry: st.Entry})
		}
	}
	return out
}

// Source reports one source now, after removing its expired entries.
func (s *Store) Source(name string) (SourceReport, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.sources[name]
	if src == nil {
		return SourceReport{}, false
	}
	now := s.now()
	s.expireSource(src, now)
	return s.report(src, now), true
}

// Roster reports every source now, after removing expired entries. Its
// Ready is the roster readiness that aggregate authority requires: every
// configured source Ready.
func (s *Store) Roster() Roster {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.roster(s.now())
}

// KeyView reports the roster and every source's unexpired entry for the
// table and key, in roster order, at one moment under one lock, so that
// a reader can tell which contributions the roster's state certifies.
// Contributions alone, like Lookup, does not consider source state. ok
// is false if tableName is not a configured input table.
func (s *Store) KeyView(tableName string, key peermsg.Key) (r Roster, contributions []Contribution, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isTable(tableName) {
		return Roster{}, nil, false
	}
	now := s.now()
	r = s.roster(now)
	for _, name := range s.order {
		if st, found := s.sources[name].tables[tableName].entries[key]; found && st.Deadline.After(now) {
			contributions = append(contributions, Contribution{Source: name, Entry: st.Entry})
		}
	}
	return r, contributions, true
}

// KeyViews is KeyView for several keys: one roster and every key's
// contributions (contributions[i] for keys[i]), all read at one moment
// under one lock. The roster is built once for the batch rather than once
// per key; callers bound the batch, since the lock is held throughout.
func (s *Store) KeyViews(tableName string, keys []peermsg.Key) (r Roster, contributions [][]Contribution, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isTable(tableName) {
		return Roster{}, nil, false
	}
	now := s.now()
	r = s.roster(now)
	// One backing array for the batch: each key has at most one
	// contribution per source.
	contributions = make([][]Contribution, len(keys))
	backing := make([]Contribution, 0, len(keys)*len(s.order))
	for i, key := range keys {
		start := len(backing)
		for _, name := range s.order {
			if st, found := s.sources[name].tables[tableName].entries[key]; found && st.Deadline.After(now) {
				backing = append(backing, Contribution{Source: name, Entry: st.Entry})
			}
		}
		contributions[i] = backing[start:len(backing):len(backing)]
	}
	return r, contributions, true
}

// Keys returns every key for which any source, whatever its state, holds
// an unexpired entry in the table, each once, in no particular order. A
// publisher evaluates these keys; whether a source's entry counts is
// decided when the key is read (KeyView).
func (s *Store) Keys(tableName string) []peermsg.Key {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isTable(tableName) {
		return nil
	}
	now := s.now()
	s.settleAll(now)
	seen := map[peermsg.Key]bool{}
	var out []peermsg.Key
	for _, name := range s.order {
		for k, st := range s.sources[name].tables[tableName].entries {
			if !seen[k] && st.Deadline.After(now) {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	return out
}

// Table returns the configured input table named name. The configuration
// is fixed at New, so no lock is needed.
func (s *Store) Table(name string) (Table, bool) {
	for _, t := range s.tables {
		if t.Name == name {
			return t, true
		}
	}
	return Table{}, false
}

func (s *Store) isTable(name string) bool {
	_, ok := s.Table(name)
	return ok
}

// roster reports every source at now, after removing expired entries.
// Callers hold s.mu.
func (s *Store) roster(now time.Time) Roster {
	r := Roster{At: now, Ready: true}
	for _, name := range s.order {
		src := s.sources[name]
		s.expireSource(src, now)
		rep := s.report(src, now)
		if rep.State != Ready {
			r.Ready = false
		}
		r.Sources = append(r.Sources, rep)
	}
	return r
}

// report describes src at now. Callers hold s.mu.
func (s *Store) report(src *source, now time.Time) SourceReport {
	rep := SourceReport{
		Name: src.name, Session: src.session, Up: src.up, Synced: src.synced, PartialReplies: src.partials,
		Fault: src.fault, Entries: src.entries,
		Accepted: src.accepted, Refused: src.refused, Stale: src.stale, Expired: src.expired,
		Decreases: src.decreases, Released: src.released, Loss: src.loss, SettleUntil: src.settleAt,
	}
	if src.up {
		rep.LastRx, rep.UpAt = src.lastRx, src.upAt
		rep.Healthy = now.Sub(src.lastRx) < s.health
	}
	var missing []string
	for _, spec := range s.tables {
		t := src.tables[spec.Name]
		tr := TableReport{Name: spec.Name, Defined: src.up && t.defined, Entries: len(t.entries), Rejected: t.rejected}
		if tr.Defined {
			tr.Expiry = t.def.Expiry
		} else {
			missing = append(missing, spec.Name)
		}
		rep.Tables = append(rep.Tables, tr)
	}
	switch {
	case src.fault != nil:
		rep.State, rep.Cause, rep.Reason = Degraded, faultCause(src.fault), "fault: "+src.fault.Error()
	case !src.up:
		rep.State, rep.Cause, rep.Reason = Disconnected, CauseNoSession, "no session"
	case !rep.Healthy:
		rep.State, rep.Cause = Degraded, CauseUnhealthy
		rep.Reason = fmt.Sprintf("unhealthy: last message read %v ago, bound %v",
			now.Sub(src.lastRx).Round(time.Millisecond), s.health)
	case !src.synced && src.partials > 0:
		rep.State, rep.Cause = Syncing, CauseResyncPartial
		rep.Reason = fmt.Sprintf("source answered %d resync request(s) partial; retrying", src.partials)
	case !src.synced:
		rep.State, rep.Cause, rep.Reason = Syncing, CauseResyncPending, "awaiting the resync reply"
	case !src.settleAt.IsZero():
		rep.State, rep.Cause = Syncing, CauseResyncSettling
		rep.Reason = fmt.Sprintf("resync finished; awaiting entries the source pushes right after it for %v",
			src.settleAt.Sub(now).Round(time.Millisecond))
	case len(missing) > 0:
		rep.State, rep.Cause, rep.Reason = Degraded, CauseTablesMissing, fmt.Sprintf("synchronized without announcing input tables %v", missing)
	case now.Before(src.loss.RateUntil):
		rep.State, rep.Cause = Degraded, CauseHistoryLost
		rep.Reason = fmt.Sprintf("history lost: %d entries absent from a later session and %d recreated "+
			"lower (last in session %d); rates complete again in %v", src.loss.Absent, src.loss.Recreated,
			src.loss.Session, src.loss.RateUntil.Sub(now).Round(time.Millisecond))
	default:
		rep.State, rep.Cause = Ready, CauseReady
	}
	return rep
}

func refuse(cause error, format string, args ...any) error {
	return fmt.Errorf("%w: %w: %s", ErrRefused, cause, fmt.Sprintf(format, args...))
}
