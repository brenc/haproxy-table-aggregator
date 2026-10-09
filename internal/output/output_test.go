package output_test

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
)

const gen = 0x5eed

var tables = []output.Table{
	{Name: "out", Kind: output.KindAggregate, Expiry: 30000},
	{Name: "meta", Kind: output.KindMetadata, Expiry: 2000},
}

func key(t *testing.T, s string) peermsg.Key {
	t.Helper()
	k, err := peermsg.KeyFromAddr(netip.MustParseAddr(s))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func newStore(t *testing.T, opts output.StoreOptions) *output.Store {
	t.Helper()
	s, err := output.NewStore(tables, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// stamped is an aggregate entry as the store keeps it: without a
// generation, which each session writes.
func stamped(rate uint32) output.Values { return output.AggregateValues(rate) }

func TestSchema(t *testing.T) {
	def := output.Definition("out", 30000)
	if err := def.Validate(); err != nil {
		t.Fatal(err)
	}
	if want := []peermsg.Field{{Type: peermsg.DataGPT, ArrayLen: 4}}; !slices.Equal(def.Fields, want) ||
		def.KeyType != peermsg.KeyTypeIPv6 || def.Expiry != 30000 {
		t.Fatalf("definition %+v", def)
	}
	if v := output.AggregateValues(1234); v != (output.Values{2, 1234, 0, 0}) {
		t.Fatalf("aggregate values %v", v)
	}
	if v := output.MarkerValues(77, 9); v != (output.Values{2, 77, 9, 0}) {
		t.Fatalf("marker values %v", v)
	}
	if v := output.RevocationValues(); v != (output.Values{2, 0, 0, 0}) {
		t.Fatalf("revocation values %v", v)
	}
	if output.MetadataKey.String() != "::" {
		t.Fatalf("metadata key %v", output.MetadataKey)
	}
	for _, k := range []output.Kind{output.KindAggregate, output.KindMetadata} {
		if got, err := output.ParseKind(k.String()); err != nil || got != k {
			t.Errorf("ParseKind(%v) = %v, %v", k, got, err)
		}
	}
	if _, err := output.ParseKind("rate"); err == nil {
		t.Error("ParseKind accepted an unknown kind")
	}
	if output.LeaseWindowMillis != output.MaxLease.Milliseconds() {
		t.Fatalf("lease window %d ms, MaxLease %v", output.LeaseWindowMillis, output.MaxLease)
	}
}

// TestDeadlineArithmetic checks the deadline encoding against what the
// HAProxy expressions compute: the low 32 bits of the Unix time in
// milliseconds, compared modulo 2^32, so a lease stays correct across the
// 49.7-day wrap of the 32-bit value.
func TestDeadlineArithmetic(t *testing.T) {
	base := time.UnixMilli(1791140245262)
	if got := output.DeadlineValue(base); got != uint32(1791140245262%(1<<32)) {
		t.Fatalf("DeadlineValue = %d", got)
	}
	wrap := time.UnixMilli(3 << 32) // low 32 bits are 0 here
	for _, now := range []time.Time{base, wrap.Add(-time.Second), wrap, wrap.Add(-time.Millisecond)} {
		for _, tc := range []struct {
			offset time.Duration
			live   bool
		}{
			{1500 * time.Millisecond, true},
			{output.MaxLease, true},
			{output.MaxLease + time.Millisecond, false}, // too far ahead
			{0, true},                  // the deadline's own millisecond
			{-time.Millisecond, false}, // expired
			{-time.Hour, false},
		} {
			left := output.LeaseLeft(output.DeadlineValue(now.Add(tc.offset)), now)
			if live := left <= output.LeaseWindowMillis; live != tc.live {
				t.Errorf("now %d offset %v: left %d, live %v, want %v", now.UnixMilli(), tc.offset, left, live, tc.live)
			}
		}
	}
	if output.DeadlineValue(time.UnixMilli(-1)) != math.MaxUint32 {
		t.Fatal("pre-1970 time does not wrap like HAProxy's and()")
	}
}

func TestStoreSinceAndChanged(t *testing.T) {
	s := newStore(t, output.StoreOptions{})
	if defs := s.Tables(); len(defs) != 2 || defs[0].Name != "out" || defs[1].Name != "meta" {
		t.Fatalf("tables %+v", defs)
	}
	if e, seq := s.Since(0); len(e) != 0 || seq != 0 {
		t.Fatalf("empty store: %v %d", e, seq)
	}
	ch := s.Changed()
	k1, k2 := key(t, "2001:db8::"), key(t, "::ffff:192.0.2.1")
	set := func(k peermsg.Key, v output.Values) {
		t.Helper()
		if err := s.Set("out", k, v); err != nil {
			t.Fatal(err)
		}
	}
	set(k2, output.AggregateValues(2))
	select {
	case <-ch:
	default:
		t.Fatal("Set did not close the change channel")
	}
	ch = s.Changed()
	set(k1, output.AggregateValues(1))
	select {
	case <-ch:
	default:
		t.Fatal("Set did not close the next change channel")
	}
	all, seq := s.Since(0)
	want := []output.Entry{
		{Table: "out", Key: k2, Values: stamped(2), Seq: 1},
		{Table: "out", Key: k1, Values: stamped(1), Seq: 2},
	}
	if !slices.Equal(all, want) || seq != 2 {
		t.Fatalf("Since(0) = %v, %d; want %v, 2", all, seq, want)
	}
	// Unchanged values are not a change.
	ch = s.Changed()
	set(k1, output.AggregateValues(1))
	set(k1, stamped(1))
	select {
	case <-ch:
		t.Fatal("unchanged Set closed the change channel")
	default:
	}
	set(k2, output.AggregateValues(7))
	if got, cur := s.Since(seq); !slices.Equal(got, []output.Entry{{Table: "out", Key: k2, Values: stamped(7), Seq: 3}}) ||
		cur != 3 {
		t.Fatalf("Since(%d) = %v, %d", seq, got, cur)
	}
	if v, ok := s.Get("out", k2); !ok || v != stamped(7) {
		t.Fatalf("Get = %v, %v", v, ok)
	}
	if _, ok := s.Get("out", key(t, "::1")); ok {
		t.Fatal("Get found an unpublished key")
	}
}

func TestNewGeneration(t *testing.T) {
	seen := map[uint32]bool{}
	for range 8 {
		g, err := output.NewGeneration()
		if err != nil {
			t.Fatal(err)
		}
		if g == 0 {
			t.Fatal("generation 0")
		}
		seen[g] = true
	}
	if len(seen) < 2 {
		t.Fatalf("eight generations alike: %v", seen)
	}
}

// TestLeaseDeadlineIsFixed checks that a lease's deadline is read from
// the wall clock once, when it is set: a marker written after the wall
// clock moved on without the monotonic clock (a suspend, or a step
// forward) carries the original deadline, or is not written at all once
// that deadline has passed; a step back neither extends nor moves it.
func TestLeaseDeadlineIsFixed(t *testing.T) {
	var jump atomic.Int64
	s := newStore(t, output.StoreOptions{WallClock: func() time.Time { return time.Now().Add(time.Duration(jump.Load())) }})
	if err := s.SetLease(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	l := s.Lease()
	before, _, ok := s.Marker(l, gen)
	if !ok {
		t.Fatal("no marker for a live lease")
	}
	jump.Store(int64(time.Hour))
	if v, rem, live := s.Marker(l, gen); live {
		t.Fatalf("an hour later on the wall clock the lease still writes %v with %v left", v, rem)
	}
	jump.Store(-int64(time.Hour))
	after, rem, ok := s.Marker(l, gen)
	if !ok || after != before || rem > 1000 {
		t.Fatalf("after a step back: %v (%v, %v), want %v within the lease", after, rem, ok, before)
	}
}

func TestLease(t *testing.T) {
	skew := 1500 * time.Millisecond
	s := newStore(t, output.StoreOptions{WallClock: func() time.Time { return time.Now().Add(skew) }})
	if l := s.Lease(); l.Gen != 0 {
		t.Fatalf("new store lease %+v", l)
	}
	if _, _, ok := s.Marker(s.Lease(), gen); ok {
		t.Fatal("marker without a lease")
	}
	if err := s.Set("out", key(t, "2001:db8::"), output.AggregateValues(5)); err != nil {
		t.Fatal(err)
	}
	ch := s.Changed()
	until := time.Now().Add(time.Second)
	if err := s.SetLease(until); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("SetLease did not close the change channel")
	}
	l := s.Lease()
	if l.Gen != 1 || l.Seq != 1 || !l.Valid || !l.Until.Equal(until) {
		t.Fatalf("lease %+v", l)
	}
	v, rem, ok := s.Marker(l, gen)
	wall := time.Now().Add(skew)
	if !ok || rem < 900 || rem > 1000 || v[0] != output.SchemaVersion || v[output.SlotGeneration] != gen || v[3] != 0 {
		t.Fatalf("marker %v, %v, %v", v, rem, ok)
	}
	// The deadline is on the (skewed) wall clock, as far ahead of it as
	// the lifetime the marker is sent with.
	if got := output.LeaseLeft(v[output.SlotDeadline], wall); got > uint32(rem)+1 || got+50 < uint32(rem) {
		t.Fatalf("marker deadline %d leaves %d ms on the skewed wall clock, lifetime %d ms", v[output.SlotDeadline],
			got, rem)
	}
	if got := output.LeaseLeft(v[output.SlotDeadline], time.Now()); got <= output.LeaseWindowMillis {
		t.Fatalf("deadline 1.5 s ahead on the skewed clock is live (%d ms left) on an unskewed one", got)
	}
	short := time.Now().Add(20 * time.Millisecond)
	if err := s.SetLease(short); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(short))
	if _, _, ok := s.Marker(s.Lease(), gen); ok {
		t.Fatal("marker for a lease that has run out")
	}

	ch = s.Changed()
	s.Revoke()
	select {
	case <-ch:
	default:
		t.Fatal("Revoke did not close the change channel")
	}
	l = s.Lease()
	if l.Gen != 3 || l.Valid {
		t.Fatalf("revoked lease %+v", l)
	}
	if v, rem, ok := s.Marker(l, gen); !ok || v != output.RevocationValues() || rem != 2000 {
		t.Fatalf("revocation %v, %v, %v", v, rem, ok)
	}

	for name, until := range map[string]time.Time{
		"past":     time.Now().Add(-time.Millisecond),
		"zero":     {},
		"too long": time.Now().Add(output.MaxLeaseLength + 50*time.Millisecond),
	} {
		if err := s.SetLease(until); !errors.Is(err, output.ErrInvalid) {
			t.Errorf("SetLease %s: %v", name, err)
		}
	}
	if l := s.Lease(); l.Gen != 3 {
		t.Fatalf("refused leases changed the lease: %+v", l)
	}
}

func TestStoreErrors(t *testing.T) {
	for name, tbls := range map[string][]output.Table{
		"duplicate":     {tables[0], tables[0]},
		"no expiry":     {{Name: "out", Kind: output.KindAggregate}},
		"bad name":      {{Name: "o ut", Kind: output.KindAggregate, Expiry: 1}},
		"unknown kind":  {{Name: "out", Expiry: 1}},
		"long metadata": {{Name: "meta", Kind: output.KindMetadata, Expiry: 2001}},
	} {
		if _, err := output.NewStore(tbls, output.StoreOptions{}); !errors.Is(err, output.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s := newStore(t, output.StoreOptions{})
	k := key(t, "2001:db8::")
	for name, set := range map[string]func() error{
		"unknown table":  func() error { return s.Set("in", k, output.AggregateValues(1)) },
		"version 0":      func() error { return s.Set("out", k, output.Values{0, 1}) },
		"version 1":      func() error { return s.Set("out", k, output.Values{1, 1}) },
		"generation set": func() error { return s.Set("out", k, output.Values{2, 1, gen, 0}) },
		"reserved set":   func() error { return s.Set("out", k, output.Values{2, 1, 0, 1}) },
		"metadata table": func() error { return s.Set("meta", output.MetadataKey, output.MarkerValues(1, gen)) },
	} {
		if err := set(); !errors.Is(err, output.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if e, _ := s.Since(0); len(e) != 0 {
		t.Fatalf("rejected values were stored: %v", e)
	}
}

func TestRetire(t *testing.T) {
	s := newStore(t, output.StoreOptions{})
	k1, k2 := key(t, "2001:db8:1::"), key(t, "2001:db8:2::")
	for _, k := range []peermsg.Key{k1, k2} {
		if err := s.Set("out", k, output.AggregateValues(5)); err != nil {
			t.Fatal(err)
		}
	}
	ch := s.Changed()
	if err := s.Retire("out", k2); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("Retire did not close the change channel")
	}
	if all, _ := s.Since(0); len(all) != 1 || all[0].Key != k1 || s.Retired() != 1 {
		t.Fatalf("after Retire: %v, retired %d", all, s.Retired())
	}
	if _, ok := s.Get("out", k2); ok {
		t.Fatal("retired key still published")
	}
	ch = s.Changed()
	if err := s.Retire("out", k2); err != nil || s.Retired() != 1 {
		t.Fatalf("retiring an absent key: %v, retired %d", err, s.Retired())
	}
	select {
	case <-ch:
		t.Fatal("retiring an absent key woke sessions")
	default:
	}
	for _, table := range []string{"meta", "in"} {
		if err := s.Retire(table, k1); !errors.Is(err, output.ErrInvalid) {
			t.Errorf("Retire on %s: %v", table, err)
		}
	}
	if output.MaxLeaseLength != time.Second {
		t.Fatalf("lease limit %v", output.MaxLeaseLength)
	}
}

// TestRetireBatch checks that a batch removes every listed key as one
// change: the change channel closes once, and nothing is removed if any
// table is invalid.
func TestRetireBatch(t *testing.T) {
	s := newStore(t, output.StoreOptions{})
	var ks []peermsg.Key
	for i := 1; i <= 5; i++ {
		k := key(t, fmt.Sprintf("2001:db8:%d::", i))
		ks = append(ks, k)
		if err := s.Set("out", k, output.AggregateValues(5)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RetireBatch(map[string][]peermsg.Key{"out": ks[:2], "meta": ks[2:]}); !errors.Is(err, output.ErrInvalid) {
		t.Fatalf("batch with a metadata table: %v", err)
	}
	if all, _ := s.Since(0); len(all) != 5 || s.Retired() != 0 {
		t.Fatalf("invalid batch removed keys: %d left, retired %d", len(all), s.Retired())
	}
	ch := s.Changed()
	if err := s.RetireBatch(map[string][]peermsg.Key{"out": ks[:4]}); err != nil {
		t.Fatal(err)
	}
	after := s.Changed()
	select {
	case <-ch:
	default:
		t.Fatal("RetireBatch did not wake sessions")
	}
	select {
	case <-after:
		t.Fatal("RetireBatch notified more than once")
	default:
	}
	if all, _ := s.Since(0); len(all) != 1 || all[0].Key != ks[4] || s.Retired() != 4 {
		t.Fatalf("after RetireBatch: %v, retired %d", all, s.Retired())
	}
	if err := s.RetireBatch(map[string][]peermsg.Key{"out": ks[:4]}); err != nil || s.Retired() != 4 {
		t.Fatalf("retiring absent keys: %v, retired %d", err, s.Retired())
	}
	select {
	case <-after:
		t.Fatal("retiring absent keys woke sessions")
	default:
	}
}

// TestRetirementsDecertify checks when a retirement requires a session
// to switch generation: never for a zero rate the session read before
// the retirement (its copy is a certified zero, which decides as a
// missing key), always for a rate that is not 0 (a withdrawal), and for a
// zero rate the session had not read when it was retired (its copy may
// still hold an earlier rate). Changes reads the changes and the
// retirements at one instant.
func TestRetirementsDecertify(t *testing.T) {
	s := newStore(t, output.StoreOptions{})
	k1, k2, k3 := key(t, "2001:db8:1::"), key(t, "2001:db8:2::"), key(t, "2001:db8:3::")
	for _, k := range []peermsg.Key{k1, k2, k3} {
		if err := s.Set("out", k, output.AggregateValues(5)); err != nil {
			t.Fatal(err)
		}
	}
	_, seq, seen := s.Changes(0)

	// k1 decays to 0; a session reads the zero, then k1 retires.
	if err := s.Set("out", k1, output.AggregateValues(0)); err != nil {
		t.Fatal(err)
	}
	if _, cur, r := s.Changes(seq); r != seen {
		t.Fatalf("retirements changed without a retirement: %+v", r)
	} else {
		seq = cur
	}
	if err := s.Retire("out", k1); err != nil {
		t.Fatal(err)
	}
	e, cur, r := s.Changes(seq)
	if len(e) != 0 || r.Keys != 1 || r.Live != 0 || r.Decertifies(seen, seq) {
		t.Fatalf("zero read before its retirement: changes %v, %+v decertifies at %d", e, r, seq)
	}
	seen, seq = r, cur

	// k2 decays to 0 and retires before the session reads the zero.
	if err := s.Set("out", k2, output.AggregateValues(0)); err != nil {
		t.Fatal(err)
	}
	if err := s.Retire("out", k2); err != nil {
		t.Fatal(err)
	}
	e, cur, r = s.Changes(seq)
	if len(e) != 0 || !r.Decertifies(seen, seq) {
		t.Fatalf("zero retired unread: changes %v, %+v does not decertify at %d", e, r, seq)
	}
	// A session that had read the zero would not have rotated.
	if r.Decertifies(seen, cur) {
		t.Fatalf("%+v decertifies a session current to %d", r, cur)
	}
	seen, seq = r, cur

	// k3 is withdrawn at 5, however current the session.
	if err := s.Retire("out", k3); err != nil {
		t.Fatal(err)
	}
	if _, cur, r = s.Changes(seq); r.Live != 1 || !r.Decertifies(seen, cur) {
		t.Fatalf("withdrawal of a non-zero rate: %+v does not decertify", r)
	}
	if r.Decertifies(r, cur) {
		t.Fatal("unchanged retirements decertify")
	}
}

func keyN(t *testing.T, i int) peermsg.Key {
	t.Helper()
	var b [16]byte
	b[0], b[1], b[14], b[15] = 0x20, 0x01, byte(i>>8), byte(i)
	k, err := peermsg.KeyFromAddr(netip.AddrFrom16(b))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func cursorKeys(es []output.Entry) []peermsg.Key {
	out := make([]peermsg.Key, len(es))
	for i, e := range es {
		out[i] = e.Key
	}
	return out
}

// TestCursor checks the refresh cursor: it walks the entries up to its
// sequence in change order, a bounded slice at a time, with the values
// current when it reads them; it skips an entry changed or retired
// before it reaches it, whether or not the cursor stands on it, never
// returns one added later, and is unaffected by changes to entries it
// has passed.
func TestCursor(t *testing.T) {
	s := newStore(t, output.StoreOptions{})
	k := make([]peermsg.Key, 8)
	for i := range k {
		k[i] = keyN(t, i)
		if err := s.Set("out", k[i], stamped(uint32(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	_, upTo := s.Since(0)
	c := s.Cursor(upTo)
	defer c.Close()
	if c.Total() != 8 {
		t.Fatalf("total %d", c.Total())
	}
	got, more := c.Next(nil, 2)
	if !more || !slices.Equal(cursorKeys(got), k[:2]) || got[0].Values != stamped(1) || got[0].Table != "out" {
		t.Fatalf("first slice %+v, more %v", got, more)
	}
	// Changes to entries already passed do not affect the walk.
	if err := s.Set("out", k[0], stamped(100)); err != nil {
		t.Fatal(err)
	}
	if err := s.RetireBatch(map[string][]peermsg.Key{"out": {k[1]}}); err != nil {
		t.Fatal(err)
	}
	// k[2] is where the cursor stands: retiring it moves the cursor on.
	// k[3] is changed (it moves past upTo) and k[5] retired before the
	// walk reaches them; a new key is added after upTo.
	if err := s.RetireBatch(map[string][]peermsg.Key{"out": {k[2], k[5]}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("out", k[3], stamped(300)); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("out", keyN(t, 100), stamped(7)); err != nil {
		t.Fatal(err)
	}
	// k[4] is unchanged in value but read afresh.
	got, more = c.Next(got[:0], 2)
	if !more || !slices.Equal(cursorKeys(got), []peermsg.Key{k[4], k[6]}) || got[0].Values != stamped(5) {
		t.Fatalf("second slice %+v, more %v", got, more)
	}
	// The last entry in range ends the walk exactly at the limit.
	got, more = c.Next(got[:0], 1)
	if more || !slices.Equal(cursorKeys(got), []peermsg.Key{k[7]}) {
		t.Fatalf("third slice %+v, more %v", got, more)
	}
	if got, more = c.Next(got[:0], 10); more || len(got) != 0 {
		t.Fatalf("after the end %+v, more %v", got, more)
	}
	c.Close()
	c.Close()
	// A closed cursor returns nothing, and changes keep working.
	if got, more = c.Next(nil, 10); more || len(got) != 0 {
		t.Fatalf("closed cursor %+v, more %v", got, more)
	}
	if err := s.Set("out", k[4], stamped(9)); err != nil {
		t.Fatal(err)
	}
}

// TestCursorCoverage checks the property the refresh relies on under
// random interleavings of changes, retirements, additions, and slices:
// every entry present when the cursor opened is either returned exactly
// once, with its then-current values, or changed or retired before the
// walk reached it; nothing changed after the cursor opened is returned
// with a sequence beyond it. Several cursors walk at once.
func TestCursorCoverage(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 50 {
		s := newStore(t, output.StoreOptions{})
		const n = 300
		for i := range n {
			if err := s.Set("out", keyN(t, i), stamped(uint32(rng.IntN(5)))); err != nil {
				t.Fatal(err)
			}
		}
		_, upTo := s.Since(0)
		cursors := []*output.Cursor{s.Cursor(upTo), s.Cursor(upTo)}
		seen := []map[peermsg.Key]int{{}, {}}
		touched := map[peermsg.Key]bool{} // changed or retired since upTo
		done := []bool{false, false}
		for !done[0] || !done[1] {
			switch op := rng.IntN(4); op {
			case 0:
				k := keyN(t, rng.IntN(n+50))
				if err := s.Set("out", k, stamped(uint32(5+rng.IntN(1000)))); err != nil {
					t.Fatal(err)
				}
				touched[k] = true
			case 1:
				k := keyN(t, rng.IntN(n))
				if err := s.RetireBatch(map[string][]peermsg.Key{"out": {k}}); err != nil {
					t.Fatal(err)
				}
				touched[k] = true
			default:
				i := op - 2
				if done[i] {
					continue
				}
				got, more := cursors[i].Next(nil, 1+rng.IntN(20))
				for _, e := range got {
					if e.Seq > upTo {
						t.Fatalf("round %d: entry %+v beyond %d", round, e, upTo)
					}
					if v, ok := s.Get("out", e.Key); !ok || v != e.Values {
						t.Fatalf("round %d: entry %+v not current (%v %v)", round, e, v, ok)
					}
					seen[i][e.Key]++
				}
				done[i] = !more
			}
		}
		for i := range cursors {
			cursors[i].Close()
			for j := range n {
				k := keyN(t, j)
				if c := seen[i][k]; c > 1 || c == 0 && !touched[k] {
					t.Fatalf("round %d cursor %d: key %d returned %d times (touched %v)", round, i, j, c,
						touched[k])
				}
			}
		}
	}
}

// BenchmarkCursorSlice measures one refresh slice of 1024 entries from a
// store of 440000 keys (the frozen load's peak), with three other open
// cursors, and the cost they add to Set (against Set with none).
func BenchmarkCursorSlice(b *testing.B) {
	const n = 440000
	s, err := output.NewStore(tables, output.StoreOptions{MaxKeys: 1 << 20})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]peermsg.Key, n)
	for i := range keys {
		var a [16]byte
		a[0], a[1], a[13], a[14], a[15] = 0x20, 0x01, byte(i>>16), byte(i>>8), byte(i)
		keys[i], _ = peermsg.KeyFromAddr(netip.AddrFrom16(a))
		if err := s.Set("out", keys[i], stamped(uint32(i%1000+1))); err != nil {
			b.Fatal(err)
		}
	}
	set := func(b *testing.B) {
		i := 0
		for b.Loop() {
			i++
			if err := s.Set("out", keys[i%n], stamped(uint32(i%1000+2))); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.Run("SetNoCursor", set)
	_, upTo := s.Since(0)
	for range 3 {
		defer s.Cursor(upTo).Close()
	}
	b.Run("Next1024", func(b *testing.B) {
		var buf []output.Entry
		c := s.Cursor(upTo)
		defer c.Close()
		for b.Loop() {
			var more bool
			if buf, more = c.Next(buf[:0], 1024); !more {
				c.Close()
				c = s.Cursor(upTo)
			}
		}
	})
	b.Run("Set4Cursors", set)
}
