package snapshot_test

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
)

// nthKey returns the i-th synthetic key: 2001:db8::/32 with i in the low
// 64 bits.
func nthKey(i uint64) peermsg.Key {
	var k peermsg.Key
	k[0], k[1], k[2], k[3] = 0x20, 0x01, 0x0d, 0xb8
	binary.BigEndian.PutUint64(k[8:], i)
	return k
}

// TestExpiryIndex checks the deadline index against a brute-force model
// under random updates, lifetimes, removals, expiry, and reconciliation:
// NextDeadline is the earliest stored deadline, Expire removes exactly
// the entries due, and the index always holds exactly the stored entries.
func TestExpiryIndex(t *testing.T) {
	rng := rand.New(rand.NewPCG(14, 1))
	h := newHarness(t, 512, "a", "b")
	model := map[string]map[peermsg.Key]time.Time{"a": {}, "b": {}}
	sessions := map[string]uint64{"a": 1, "b": 1}
	h.sync("a", 1)
	h.sync("b", 1)
	id := peermsg.UpdateID(0)
	for step := range 20000 {
		src := []string{"a", "b"}[rng.IntN(2)]
		switch r := rng.IntN(100); {
		case r < 85:
			id++
			k := nthKey(uint64(rng.IntN(400)))
			remaining := peermsg.Millis(rng.IntN(int(expiry) + 1))
			if err := h.apply(src, sessions[src], h.timed(id, k, uint32(rng.IntN(50)), remaining)); err != nil {
				t.Fatalf("step %d: %v", step, err)
			}
			if remaining == 0 {
				delete(model[src], k)
			} else {
				model[src][k] = h.clock.Now().Add(remaining.Duration())
			}
		case r < 98:
			h.clock.Advance(time.Duration(rng.IntN(800)) * time.Millisecond)
			h.observe(sessions)
			now := h.clock.Now()
			due := 0
			for _, m := range model {
				for k, dl := range m {
					if !dl.After(now) {
						delete(m, k)
						due++
					}
				}
			}
			if n := h.s.Expire(); n != due {
				t.Fatalf("step %d: Expire removed %d, model %d", step, n, due)
			}
		default:
			// A new session teaches a random half of the keys and
			// finishes: the rest is released.
			h.down(src, sessions[src])
			sessions[src]++
			h.up(src, sessions[src])
			h.define(src, sessions[src], inDef)
			kept := map[peermsg.Key]time.Time{}
			for k := range model[src] {
				if rng.IntN(2) == 0 {
					id++
					h.must(src, sessions[src], h.timed(id, k, 1, expiry))
					kept[k] = h.clock.Now().Add(expiry.Duration())
				}
			}
			model[src] = kept
			h.finish(src, sessions[src], false)
		}
		var want time.Time
		for _, m := range model {
			for _, dl := range m {
				if want.IsZero() || dl.Before(want) {
					want = dl
				}
			}
		}
		got, ok := h.s.NextDeadline()
		if ok != !want.IsZero() || !got.Equal(want) {
			t.Fatalf("step %d: NextDeadline %v %v, model %v", step, got, ok, want)
		}
		for _, src := range []string{"a", "b"} {
			if n, _ := h.s.IndexLen(src); n != len(model[src]) {
				t.Fatalf("step %d: source %s index holds %d, model %d entries", step, src, n, len(model[src]))
			}
		}
	}
}

// TestChurnBounded runs keys through many expiry windows at a steady
// arrival rate: stored entries stay within the declared capacity, the
// deadline index holds exactly the stored entries, a key beyond the
// capacity is refused and degrades its source (no entry is evicted to
// make room), and once traffic stops everything expires without input
// and the index gives back its peak memory.
func TestChurnBounded(t *testing.T) {
	const capacity = 4096
	h := newHarness(t, capacity, "a", "b")
	sessions := map[string]uint64{"a": 1, "b": 1}
	h.sync("a", 1)
	h.sync("b", 1)
	// 100 new keys per source per second, each living expiry (30 s):
	// about 3000 live entries per source, 10 windows of churn.
	next := uint64(0)
	peak := 0
	for range 300 {
		for _, src := range []string{"a", "b"} {
			for range 100 {
				next++
				h.must(src, 1, h.upd(peermsg.UpdateID(next), nthKey(next), 1))
			}
		}
		h.clock.Advance(time.Second)
		h.observe(sessions)
		h.s.Expire()
		for _, src := range []string{"a", "b"} {
			r := h.wantState(src, snapshot.Ready)
			n, _ := h.s.IndexLen(src)
			if r.Entries > capacity || n != r.Entries {
				t.Fatalf("source %s: %d entries (index %d), capacity %d", src, r.Entries, n, capacity)
			}
			peak = max(peak, r.Entries)
		}
	}
	if peak < 2900 || peak > 3100 {
		t.Fatalf("peak %d entries per source, want about 3000", peak)
	}
	// Exhaustion: fill a to capacity; the next new key is refused, the
	// source degrades, and nothing it held was evicted.
	for h.state("a").Entries < capacity {
		next++
		h.must("a", 1, h.upd(peermsg.UpdateID(next), nthKey(next), 1))
	}
	next++
	h.refused("a", 1, h.upd(peermsg.UpdateID(next), nthKey(next), 1), snapshot.ErrCapacity)
	r := h.wantState("a", snapshot.Degraded)
	if r.Entries != capacity || h.s.Roster().Ready {
		t.Fatalf("after exhaustion: %d entries, roster ready %v", r.Entries, h.s.Roster().Ready)
	}
	h.wantCount("a", nthKey(next-1), 1)
	// Silence: everything expires without input, and the index shrinks.
	h.clock.Advance(expiry.Duration())
	h.s.Expire()
	for _, src := range []string{"a", "b"} {
		n, c := h.s.IndexLen(src)
		if r := h.state(src); r.Entries != 0 || n != 0 || c > 2048 {
			t.Fatalf("source %s after expiry: %d entries, index %d (capacity %d)", src, r.Entries, n, c)
		}
	}
	if _, ok := h.s.NextDeadline(); ok {
		t.Fatal("a deadline remains after everything expired")
	}
}

// fill gives source a, session 1 (Ready), n entries with distinct keys.
func fill(tb testing.TB, n int) *harness {
	tb.Helper()
	h := newHarness(tb, n, "a")
	h.sync("a", 1)
	for i := range n {
		h.must("a", 1, h.upd(peermsg.UpdateID(i+1), nthKey(uint64(i)), 1))
	}
	return h
}

// BenchmarkStoreOps measures the per-operation cost of the operations
// that used to scan every entry (Expire and NextDeadline, and the roster
// that every key view reads), with an update of a stored key, at several
// store sizes: each must not grow with the size.
func BenchmarkStoreOps(b *testing.B) {
	for _, n := range []int{2000, 20000, 131072} {
		b.Run(fmt.Sprint("update/", n), func(b *testing.B) {
			h := fill(b, n)
			i := 0
			for b.Loop() {
				h.clock.Advance(time.Microsecond)
				h.must("a", 1, h.upd(peermsg.UpdateID(n+i), nthKey(uint64(i%n)), 2))
				i++
			}
		})
		b.Run(fmt.Sprint("next-deadline+expire/", n), func(b *testing.B) {
			h := fill(b, n)
			for b.Loop() {
				h.s.NextDeadline()
				h.s.Expire()
			}
		})
		b.Run(fmt.Sprint("key-view/", n), func(b *testing.B) {
			h := fill(b, n)
			i := 0
			for b.Loop() {
				h.s.KeyView(inTable, nthKey(uint64(i%n)))
				i++
			}
		})
	}
}

// BenchmarkReteach measures the store's side of one full re-teach of n
// entries: a new session's timed records replacing the previous
// session's (as after every reconnect, and after every "partial" resync
// reply, which sources retries after sources.DefaultResyncRetry), then
// the finished reply's reconciliation.
func BenchmarkReteach(b *testing.B) {
	for _, n := range []int{2000, 20000, 131072} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			h := fill(b, n)
			s := uint64(1)
			for b.Loop() {
				s++
				h.up("a", s)
				h.define("a", s, inDef)
				for i := range n {
					h.must("a", s, h.timed(peermsg.UpdateID(i+1), nthKey(uint64(i)), 1, expiry))
				}
				h.finish("a", s, false)
				h.down("a", s)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/entry")
		})
	}
}

// TestPartialAndAbortedTeachesBounded: teaches are applied in place, so
// repeated "partial" replies, each followed by a full re-teach, and
// teaches cut off mid-way keep one entry per key and no staging state;
// the next finished snapshot releases whatever it did not confirm.
func TestPartialAndAbortedTeachesBounded(t *testing.T) {
	const n = 300
	h := newHarness(t, 2*n, "a")
	h.up("a", 1)
	h.define("a", 1, inDef)
	id := peermsg.UpdateID(0)
	teach := func(session uint64, from, to int) {
		for i := from; i < to; i++ {
			id++
			h.must("a", session, h.timed(id, nthKey(uint64(i)), 3, expiry))
		}
	}
	for range 20 {
		teach(1, 0, n)
		h.finish("a", 1, true)
		r := h.wantState("a", snapshot.Syncing)
		if idx, _ := h.s.IndexLen("a"); r.Entries != n || idx != n || r.Released != 0 {
			t.Fatalf("after a partial reply: %d entries (index %d), %d released", r.Entries, idx, r.Released)
		}
	}
	// Session 2 is cut off half-way through a teach of other keys: the
	// store holds both sets (bounded by the capacity), nothing staged.
	h.down("a", 1)
	h.up("a", 2)
	h.define("a", 2, inDef)
	teach(2, n, n+n/2)
	h.down("a", 2)
	if r := h.wantState("a", snapshot.Disconnected); r.Entries != n+n/2 {
		t.Fatalf("after an aborted teach: %d entries", r.Entries)
	}
	// Session 3 finishes with a third of the original keys: the rest
	// goes, as lost history.
	h.up("a", 3)
	h.define("a", 3, inDef)
	teach(3, 0, n/3)
	h.finish("a", 3, false)
	r := h.wantState("a", snapshot.Degraded)
	if idx, _ := h.s.IndexLen("a"); r.Entries != n/3 || idx != n/3 || r.Released != uint64(n+n/2-n/3) {
		t.Fatalf("after the finished snapshot: %d entries (index %d), %d released", r.Entries, idx, r.Released)
	}
}
