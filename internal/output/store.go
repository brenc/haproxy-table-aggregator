package output

import (
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
)

// ErrInvalid is wrapped by every error Store methods return for invalid
// arguments.
var ErrInvalid = errors.New("output: invalid")

// ErrCapacity is returned by Set for a new key that would take the
// aggregate tables beyond StoreOptions.MaxKeys. The store is unchanged.
var ErrCapacity = errors.New("output: published key capacity reached")

// Key capacity bounds. A teach sends every entry in one go (package
// peersession queues it whole), so MaxMaxKeys entries, at most
// MaxUpdateLen bytes each, must fit a session's hard backlog with room
// to spare; package peersession tests that they do.
const (
	DefaultMaxKeys = 1 << 18
	MaxMaxKeys     = 1 << 20
	// MaxUpdateLen bounds the encoded size of one aggregate entry update
	// as a session sends it: frame header and length, explicit update
	// ID, the 16-byte key, and the gpt(4) array at its largest values.
	MaxUpdateLen = 48
)

// Table configures one output table of a Store.
type Table struct {
	// Name is the HAProxy stick-table name. It must differ from every
	// input table's name.
	Name string
	// Kind fixes the slot layout.
	Kind Kind
	// Expiry is the HAProxy table's configured expire, which the source
	// announces and the aggregator announces back. A metadata table's
	// must be at most MaxLease (see NewStore).
	Expiry peermsg.Millis
}

// Entry is one published output entry.
type Entry struct {
	// Table is the output table name.
	Table string
	// Key is the entry key.
	Key peermsg.Key
	// Values is the gpt array.
	Values Values
	// Seq is the store change sequence at which the entry last changed.
	Seq uint64
}

// Lease is a Store's readiness: the publisher's statement that every value
// set up to sequence Seq is authoritative until Until.
type Lease struct {
	// Gen counts lease changes (SetLease and Revoke) from 1; 0 means no
	// lease was ever set, and nothing is to be sent.
	Gen uint64
	// Seq is the store change sequence the lease certifies: the values
	// current when it was set.
	Seq uint64
	// Valid is false after Revoke.
	Valid bool
	// Until is when authority ends, a reading of time.Now (with its
	// monotonic clock) when Valid.
	Until time.Time
	// WallUntil is Until on the store's wall clock, read once when the
	// lease was set: the deadline every marker of this lease carries.
	WallUntil time.Time
}

// StoreOptions configures NewStore.
type StoreOptions struct {
	// WallClock returns the wall-clock time lease deadlines are encoded
	// against; nil means time.Now. HAProxy compares a deadline with its
	// own wall clock, so this clock must agree with every source's within
	// the skew bound. Tests use it to simulate skew.
	WallClock func() time.Time
	// MaxKeys bounds the entries all aggregate tables hold together:
	// Set refuses a new key beyond it with ErrCapacity. Zero means
	// DefaultMaxKeys; at most MaxMaxKeys.
	MaxKeys int
}

// Store is the current output state that every peers session teaches to
// its source: the latest values per aggregate table and key, each stamped
// with the store-wide change sequence at which it last changed, and the
// lease that makes them authoritative. Sessions read a full copy for a
// teach, then only the entries changed since the sequence they last sent,
// and write the lease marker into the metadata tables after the values it
// certifies. It is safe for concurrent use.
//
// Sessions re-send every entry periodically, so HAProxy keeps each one for
// as long as it stays in the store. The peers protocol has no deletion:
// Retire removes a key from the store, and from then on no session sends
// it, so HAProxy expires its copy after the aggregate table's expire (see
// Retire for when a session must also make that copy non-authoritative
// at once). A Store holds at most one entry per table and key and at most
// StoreOptions.MaxKeys entries in all, so its size, and every teach and
// refresh, are bounded; when to retire is the publisher's policy (package
// publish retires zero-rate keys in batches, and keys it cannot evaluate
// at once). Reading the changes since a sequence (Since) costs the
// changes, not the store's size.
type Store struct {
	defs    []peermsg.Definition
	kinds   map[string]Kind
	index   map[string]int
	wall    func() time.Time
	maxKeys int

	mu      sync.Mutex
	retired Retirements
	seq     uint64
	lease   Lease
	keys    int                       // entries in all tables
	entries []map[peermsg.Key]*stored // by table index
	peak    []int                     // by table index: see RetireBatch
	// head and tail list every stored entry in the order of its last
	// change (seq), oldest first, so Since costs the entries it returns,
	// not a scan of the store.
	head, tail *stored
	changed    chan struct{}
	// cursors are the open Cursors, which unlink keeps valid.
	cursors []*Cursor
}

type stored struct {
	values     Values
	seq        uint64
	table      int
	key        peermsg.Key
	prev, next *stored
}

// unlink removes e from the change list, first moving any cursor that
// stands on e to the entry after it. Callers hold s.mu.
func (s *Store) unlink(e *stored) {
	for _, c := range s.cursors {
		if c.at == e {
			c.at = e.next
		}
	}
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// append adds e as the most recent change. Callers hold s.mu.
func (s *Store) append(e *stored) {
	e.prev = s.tail
	if s.tail != nil {
		s.tail.next = e
	} else {
		s.head = e
	}
	s.tail = e
}

// NewStore returns an empty store for tables, which must have distinct,
// valid names, known kinds, and non-zero expiries; a metadata table's
// expiry must be at most MaxLease, which bounds how long HAProxy keeps a
// marker on its own clock.
func NewStore(tables []Table, opts StoreOptions) (*Store, error) {
	s := &Store{
		kinds:   map[string]Kind{},
		index:   map[string]int{},
		wall:    opts.WallClock,
		changed: make(chan struct{}),
	}
	if s.wall == nil {
		s.wall = time.Now
	}
	switch s.maxKeys = opts.MaxKeys; {
	case s.maxKeys == 0:
		s.maxKeys = DefaultMaxKeys
	case s.maxKeys < 0 || s.maxKeys > MaxMaxKeys:
		return nil, fmt.Errorf("%w: key capacity %d outside 1..%d", ErrInvalid, opts.MaxKeys, MaxMaxKeys)
	}
	for _, t := range tables {
		if t.Kind != KindAggregate && t.Kind != KindMetadata {
			return nil, fmt.Errorf("%w: table %s: %v", ErrInvalid, t.Name, t.Kind)
		}
		if t.Kind == KindMetadata && t.Expiry.Duration() > MaxLease {
			return nil, fmt.Errorf("%w: metadata table %s expires after %v, more than the %v lease bound",
				ErrInvalid, t.Name, t.Expiry, MaxLease)
		}
		def := Definition(t.Name, t.Expiry)
		if err := def.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		if _, dup := s.index[t.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate table %s", ErrInvalid, t.Name)
		}
		s.index[t.Name] = len(s.defs)
		s.kinds[t.Name] = t.Kind
		s.defs = append(s.defs, def)
		s.entries = append(s.entries, map[peermsg.Key]*stored{})
		s.peak = append(s.peak, 0)
	}
	return s, nil
}

// Tables returns the output table definitions in configuration order,
// which is the order sessions announce them in.
func (s *Store) Tables() []peermsg.Definition {
	out := make([]peermsg.Definition, len(s.defs))
	for i, d := range s.defs {
		d.Fields = slices.Clone(d.Fields)
		out[i] = d
	}
	return out
}

// Kind returns the kind of the output table named table.
func (s *Store) Kind(table string) (Kind, bool) {
	k, ok := s.kinds[table]
	return k, ok
}

// Set publishes values for key in the aggregate table named table.
// Setting the values an entry already has changes nothing and wakes no
// session. It fails, wrapping ErrInvalid, for an unknown or metadata
// table (whose marker only sessions write, from the lease) or values the
// schema does not allow (a wrong version, or a non-zero generation or
// reserved slot: each session writes its own generation).
//
// A new value is not authoritative until a later SetLease certifies it;
// until then HAProxy may already apply it under the current lease, which
// certified an older value no staler than the lease allows.
func (s *Store) Set(table string, key peermsg.Key, values Values) error {
	i, ok := s.index[table]
	if !ok {
		return fmt.Errorf("%w: unknown output table %q", ErrInvalid, table)
	}
	if s.kinds[table] != KindAggregate {
		return fmt.Errorf("%w: %v table %s is written from the lease, not set", ErrInvalid, s.kinds[table], table)
	}
	if err := checkAggregate(values); err != nil {
		return fmt.Errorf("%w: table %s: %w", ErrInvalid, table, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[i][key]
	if e != nil && e.values == values {
		return nil
	}
	if e == nil {
		if s.keys >= s.maxKeys {
			return fmt.Errorf("%w: table %s: %d keys published", ErrCapacity, table, s.keys)
		}
		e = &stored{table: i, key: key}
		s.entries[i][key] = e
		s.peak[i] = max(s.peak[i], len(s.entries[i]))
		s.keys++
	} else {
		s.unlink(e)
	}
	s.seq++
	e.values, e.seq = values, s.seq
	s.append(e)
	s.notify()
	return nil
}

// Retirements summarizes every key a Store has removed (Retire and
// RetireBatch), so that a session can tell whether a retirement may have
// left a value it certified behind in HAProxy. It is cumulative; compare
// two readings with Decertifies.
type Retirements struct {
	// Keys counts every key removed.
	Keys uint64
	// Live counts removed keys whose rate slot was not 0 when removed.
	Live uint64
	// ZeroSeq is the highest change sequence at which a key removed
	// with a zero rate was last set.
	ZeroSeq uint64
}

// Decertifies reports whether a session that last saw prev, and that had
// read every change up to sequence seq before reading r together with the
// changes after seq (Changes), must switch to a new generation before it
// writes another marker.
//
// HAProxy keeps a retired key's last value under the generation the
// session sent it with, and every later marker of that generation
// certifies it until it expires there. That is harmless when the value is
// a zero rate the session has sent: a certified zero decides exactly as a
// missing key (the aggregate limit, at least 1, can only add denials), so
// nothing needs de-certifying. It is not when the removed value was not
// zero (a withdrawn key), or when the session has not read the key's last
// change (its copy may still hold an earlier, non-zero rate): then the
// session must rotate. Comparing the highest such sequence with seq is
// conservative: it may ask for a rotation a session did not strictly need.
func (r Retirements) Decertifies(prev Retirements, seq uint64) bool {
	return r.Live != prev.Live || r.Keys != prev.Keys && r.ZeroSeq > seq
}

// Retire removes key from the aggregate table named table, if present, so
// that no session teaches or refreshes it again; HAProxy expires its copy
// after the table's expire. It fails, wrapping ErrInvalid, for an unknown
// or metadata table.
//
// Retiring a key whose rate is 0 costs a session nothing more, provided
// the session has already read that zero: its copy is a certified zero,
// which decides as a missing key does. Retiring a key whose rate is not 0
// (the publisher withdrawing a value it cannot certify) costs every
// session a new generation and a full re-send before its next marker, so
// that HAProxy's copy keeps the old generation and no later marker
// certifies it; until then the copy stays as authoritative as the marker
// already there, the bound a value change has. A session that had not yet
// read a zero-rate key's last change rotates likewise (see Decertifies).
// Retirements one session read sees share one rotation, and every
// remaining key reads as local from its re-send until the new marker
// arrives, so a publisher should retire keys together (RetireBatch).
func (s *Store) Retire(table string, key peermsg.Key) error {
	return s.RetireBatch(map[string][]peermsg.Key{table: {key}})
}

// RetireBatch retires every listed key of every listed aggregate table at
// once, as Retire does for one: the removals are one change, so a session
// that must rotate for them rotates and re-sends once for the whole
// batch. It fails, wrapping ErrInvalid, before removing anything if any
// table is unknown or a metadata table.
func (s *Store) RetireBatch(keys map[string][]peermsg.Key) error {
	for table := range keys {
		if _, ok := s.index[table]; !ok || s.kinds[table] != KindAggregate {
			return fmt.Errorf("%w: %q is not an aggregate output table", ErrInvalid, table)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for table, ks := range keys {
		i := s.index[table]
		for _, key := range ks {
			if e := s.entries[i][key]; e != nil {
				s.unlink(e)
				delete(s.entries[i], key)
				s.keys--
				removed++
				if e.values[SlotRate] != 0 {
					s.retired.Live++
				} else {
					s.retired.ZeroSeq = max(s.retired.ZeroSeq, e.seq)
				}
			}
		}
		// Go maps keep their peak size: rebuild one that is mostly
		// empty, so a burst of keys gives its memory back once retired.
		if m := s.entries[i]; s.peak[i] >= 1024 && len(m) < s.peak[i]/4 {
			s.entries[i] = make(map[peermsg.Key]*stored, len(m))
			for k, e := range m {
				s.entries[i][k] = e
			}
			s.peak[i] = len(m)
		}
	}
	if removed == 0 {
		return nil
	}
	s.retired.Keys += uint64(removed)
	s.notify()
	return nil
}

// Retired returns how many keys Retire and RetireBatch have removed so
// far.
func (s *Store) Retired() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retired.Keys
}

// Retirements returns the current Retirements.
func (s *Store) Retirements() Retirements {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retired
}

// SetLease declares every value set so far authoritative until until,
// which must be in the future and at most MaxLeaseLength away. The publisher
// computes it from the moment its data was current, not from when it
// calls, so that a slow publisher cannot certify stale data for a full
// lease. Sessions write the lease after the values it certifies.
//
// The deadline markers carry is fixed here, on the store's wall clock,
// and never recomputed: a lease written late (after a suspend, a stalled
// session, or a wall-clock step) keeps its original deadline.
func (s *Store) SetLease(until time.Time) error {
	now := time.Now()
	left := until.Sub(now)
	if left <= 0 || left > MaxLeaseLength {
		return fmt.Errorf("%w: lease ends in %v, want (0, %v]", ErrInvalid, left, MaxLeaseLength)
	}
	wall := s.wall().Add(left)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lease = Lease{Gen: s.lease.Gen + 1, Seq: s.seq, Valid: true, Until: until, WallUntil: wall}
	s.notify()
	return nil
}

// Revoke withdraws authority: sessions write a revocation marker, which
// makes HAProxy fall back to local protection at once.
func (s *Store) Revoke() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lease = Lease{Gen: s.lease.Gen + 1, Seq: s.seq}
	s.notify()
}

// Lease returns the current lease.
func (s *Store) Lease() Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lease
}

// Marker returns the metadata entry with which a session of generation
// gen writes lease l now, and the remaining lifetime to send it with, or
// false when there is nothing to write: no lease was ever set, or a valid
// lease has already run out by either the monotonic or the wall clock (a
// marker sent then would certify nothing). A valid lease's marker carries
// the deadline fixed by SetLease and lives as long as the lease has left
// by both clocks; a revocation lives MaxLease, outlasting any marker it
// replaces.
func (s *Store) Marker(l Lease, gen uint32) (Values, peermsg.Millis, bool) {
	if l.Gen == 0 {
		return Values{}, 0, false
	}
	if !l.Valid {
		return RevocationValues(), LeaseWindowMillis, true
	}
	left := min(time.Until(l.Until), l.WallUntil.Sub(s.wall()), MaxLease)
	if left < time.Millisecond {
		return Values{}, 0, false
	}
	return MarkerValues(DeadlineValue(l.WallUntil), gen), peermsg.Millis(left / time.Millisecond), true
}

// NewGeneration returns a random non-zero session generation.
func NewGeneration() (uint32, error) {
	for {
		var b [4]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, fmt.Errorf("output: generation: %w", err)
		}
		if g := binary.BigEndian.Uint32(b[:]); g != 0 {
			return g, nil
		}
	}
}

// notify wakes every waiter. Callers hold s.mu.
func (s *Store) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// Get returns the values published for key in table.
func (s *Store) Get(table string, key peermsg.Key) (Values, bool) {
	i, ok := s.index[table]
	if !ok {
		return Values{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[i][key]; e != nil {
		return e.values, true
	}
	return Values{}, false
}

// Changed returns a channel that is closed by the next change of a value
// or of the lease. Take it before reading with Since or Lease so that no
// change between the two is missed.
func (s *Store) Changed() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// Since returns every entry that changed after sequence seq, ordered by
// table (in Tables order) and then by change sequence, and the sequence
// the result is current to. Since(0) is a full copy. Passing the returned
// sequence to the next call yields exactly the later changes. It costs
// the entries it returns (O(r log r)), however large the store.
func (s *Store) Since(seq uint64) ([]Entry, uint64) {
	out, cur, _ := s.Changes(seq)
	return out, cur
}

// Changes is Since, and also returns the Retirements as of the same
// instant, so that a session can tell whether a key retired before it
// read its last change (see Retirements.Decertifies).
func (s *Store) Changes(seq uint64) ([]Entry, uint64, Retirements) {
	type change struct {
		Entry
		table int
	}
	s.mu.Lock()
	n := 0
	first := s.tail
	for ; first != nil && first.seq > seq; first = first.prev {
		n++
	}
	changes := make([]change, 0, n)
	e := s.head
	if first != nil {
		e = first.next
	}
	for ; e != nil; e = e.next {
		changes = append(changes, change{Entry{Table: s.defs[e.table].Name, Key: e.key, Values: e.values, Seq: e.seq}, e.table})
	}
	cur, retired := s.seq, s.retired
	s.mu.Unlock()
	// The list is in sequence order already; a stable sort by table
	// keeps it within each table.
	slices.SortStableFunc(changes, func(a, b change) int { return cmp.Compare(a.table, b.table) })
	out := make([]Entry, len(changes))
	for i, c := range changes {
		out[i] = c.Entry
	}
	return out, cur, retired
}

// Cursor walks the entries a Store held when the cursor was opened, in
// the order of their last change (oldest first), a bounded slice at a
// time, without copying the store; package peersession uses one per
// periodic refresh pass. It returns each entry at most once, with the
// values current when Next reads it, and only while the entry's last
// change is at most the sequence the cursor was opened with: an entry
// changed after that (Set moves it to the end of the change order) or
// retired is skipped, and an entry added later is never returned. So
// every entry is either returned by the walk or changed or removed
// before the walk reached it. Each Next costs the entries it returns.
//
// A Cursor is not safe for concurrent use; Close it when done, since
// every open cursor adds a pointer comparison to each change of the
// store.
type Cursor struct {
	s     *Store
	at    *stored // next entry to consider; nil at the end (under s.mu)
	upTo  uint64
	total int
}

// Cursor opens a Cursor over the entries whose last change is at most
// sequence upTo (normally a sequence the caller has already read every
// change up to, so the walk re-sends only values it has sent before).
func (s *Store) Cursor(upTo uint64) *Cursor {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &Cursor{s: s, at: s.head, upTo: upTo, total: s.keys}
	s.cursors = append(s.cursors, c)
	return c
}

// Total returns how many entries the store held when c was opened, an
// upper bound on how many the walk returns.
func (c *Cursor) Total() int { return c.total }

// Next appends to buf up to limit further entries of the walk, in change
// order, and reports whether any remain. An entry changed by the time
// Next reaches it is not returned (see Cursor).
func (c *Cursor) Next(buf []Entry, limit int) ([]Entry, bool) {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	for n := 0; n < limit && c.at != nil && c.at.seq <= c.upTo; n++ {
		e := c.at
		buf = append(buf, Entry{Table: s.defs[e.table].Name, Key: e.key, Values: e.values, Seq: e.seq})
		c.at = e.next
	}
	return buf, c.at != nil && c.at.seq <= c.upTo
}

// Close releases c; it returns nothing more. Closing twice is harmless.
func (c *Cursor) Close() {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	c.at, c.upTo = nil, 0
	if i := slices.Index(s.cursors, c); i >= 0 {
		s.cursors = slices.Delete(s.cursors, i, i+1)
	}
}

// Len returns the number of entries the aggregate tables hold.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keys
}

// MaxKeys returns the key capacity (StoreOptions.MaxKeys).
func (s *Store) MaxKeys() int { return s.maxKeys }
