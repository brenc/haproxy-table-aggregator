package publish_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// scaleKey returns the i-th synthetic key, 2001:db8::/32 with i in the
// low bits.
func scaleKey(i int) peermsg.Key {
	var k peermsg.Key
	k[0], k[1], k[2], k[3] = 0x20, 0x01, 0x0d, 0xb8
	binary.BigEndian.PutUint64(k[8:], uint64(i))
	return k
}

// scaleHarness is a two-source store and publisher sized for n keys per
// source, both sources Ready, each holding every key.
func scaleHarness(tb testing.TB, n int) *harness {
	tb.Helper()
	c := &fakeClock{t: time.Now()}
	snap, err := snapshot.New(snapshot.Options{
		Sources: []string{"a", "b"}, Tables: []snapshot.Table{{Name: inTable, Period: period}},
		HealthTimeout: healthTO, MaxSourceEntries: n, Now: c.Now,
	})
	if err != nil {
		tb.Fatal(err)
	}
	out, err := output.NewStore([]output.Table{
		{Name: outTable, Kind: output.KindAggregate, Expiry: 3 * period},
		{Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000},
	}, output.StoreOptions{})
	if err != nil {
		tb.Fatal(err)
	}
	pub, err := publish.New(publish.Options{
		Snapshot: snap, Output: out, Now: c.Now, Routes: []publish.Route{{Input: inTable, Output: outTable}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	h := &harness{t: tb, clock: c, snap: snap, out: out, pub: pub, ids: map[string]peermsg.UpdateID{}}
	def := h.def()
	for _, src := range []string{"a", "b"} {
		// Each source finished its resync a settle window ago.
		now := c.Now().Add(-snapshot.TeachSettle)
		for _, ev := range []peersession.Event{
			peersession.SessionUp{Direction: peersession.Inbound, At: now},
			peersession.TableDefined{ID: 1, Definition: def, Received: now},
		} {
			if err := pub.Apply(sources.Event{Source: src, Session: 1, Body: ev}); err != nil {
				tb.Fatal(err)
			}
		}
		for i := range n {
			u := peersession.EntryUpdated{ID: 1, Table: inTable, Expiry: 3 * period, Update: peermsg.Update{
				ID: peermsg.UpdateID(i + 1), Key: scaleKey(i), Received: now,
				Values: []peermsg.Value{
					{Type: peermsg.DataHTTPReqCnt, Uint: 5},
					{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 100, Curr: 5}},
				},
			}}
			if err := pub.Apply(sources.Event{Source: src, Session: 1, Body: u}); err != nil {
				tb.Fatal(err)
			}
		}
		if err := pub.Apply(sources.Event{Source: src, Session: 1, Body: peersession.SyncFinished{Received: now}}); err != nil {
			tb.Fatal(err)
		}
	}
	return h
}

// BenchmarkFullPass measures a publisher pass that reevaluates every key
// (the first ready pass after a restart or a source state change), with
// two sources holding the same n keys. Each iteration also replays a
// finished resync, which triggers the full pass.
func BenchmarkFullPass(b *testing.B) {
	for _, n := range []int{2000, 20000, 131072} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			h := scaleHarness(b, n)
			for b.Loop() {
				h.apply("a", 1, peersession.SyncFinished{Received: h.clock.Now().Add(-snapshot.TeachSettle)})
				h.pub.Pass()
			}
		})
	}
}

// BenchmarkIncrementalPass measures a pass after one key's update with n
// keys stored and published: it must not depend on n.
func BenchmarkIncrementalPass(b *testing.B) {
	for _, n := range []int{2000, 20000, 131072} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			h := scaleHarness(b, n)
			h.pub.Pass()
			i := 0
			for b.Loop() {
				h.counter("a", scaleKey(i%n), uint32(6+i%100), 0)
				h.pub.Pass()
				i++
			}
		})
	}
}

// TestIncrementalPassCost checks that once every key is published, a
// pass after one update evaluates that key alone, however many keys are
// stored; and that a full pass over 2000 retained keys (the phase 11
// restart that outlasted its lease under the race detector) stays well
// inside the lease.
func TestIncrementalPassCost(t *testing.T) {
	const n = 2000
	h := scaleHarness(t, n)
	h.pub.Pass()
	st := h.pub.Stats()
	if !st.Leased || st.Published != n || st.Evaluations != n {
		t.Fatalf("full pass: %+v", st)
	}
	if st.LastPass > publish.DefaultLease/4 {
		t.Errorf("full pass over %d keys took %v, more than a renewal interval", n, st.LastPass)
	}
	t.Logf("full pass over %d keys: %v", n, st.LastPass)
	for i := range 50 {
		h.counter("b", scaleKey(i*7), 9, 0)
		h.pub.Pass()
		got := h.pub.Stats()
		if d := got.Evaluations - st.Evaluations; d != 1 {
			t.Fatalf("pass after one update evaluated %d keys", d)
		}
		st = got
	}
}

// memScales are the per-source key counts TestMemoryBounds measures: one
// by default, the configured default capacity and below with
// HTA_SCALE=1.
func memScales() []int {
	if os.Getenv("HTA_SCALE") == "1" {
		return []int{16384, 65536, 131072}
	}
	return []int{16384}
}

// heapNow returns the live heap after a collection, and the heap before
// it (live plus garbage not yet collected).
func heapNow() (live, before uint64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	before = m.HeapAlloc
	runtime.GC()
	runtime.ReadMemStats(&m)
	return m.HeapAlloc, before
}

// TestMemoryBounds measures the whole in-memory path (snapshot store,
// publisher, output store) at its configured caps: two sources each
// holding n distinct keys (n = the per-source capacity, so 2n keys are
// published, the output cap), one full publication pass, then silence
// until every entry expires and every key retires. It reports the
// configured caps, live heap per stored key, the peak heap seen
// (including garbage of the full pass), and what is retained after
// expiry, and requires the retention to return to the baseline.
func TestMemoryBounds(t *testing.T) {
	for _, n := range memScales() {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			base, _ := heapNow()
			c := &fakeClock{t: time.Now()}
			snap, err := snapshot.New(snapshot.Options{
				Sources: []string{"a", "b"}, Tables: []snapshot.Table{{Name: inTable, Period: period}},
				HealthTimeout: healthTO, MaxSourceEntries: n, Now: c.Now,
			})
			if err != nil {
				t.Fatal(err)
			}
			out, err := output.NewStore([]output.Table{
				{Name: outTable, Kind: output.KindAggregate, Expiry: 3 * period},
				{Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000},
			}, output.StoreOptions{MaxKeys: 2 * n})
			if err != nil {
				t.Fatal(err)
			}
			pub, err := publish.New(publish.Options{
				Snapshot: snap, Output: out, Now: c.Now, Routes: []publish.Route{{Input: inTable, Output: outTable}},
				RetireInterval: time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			h := &harness{t: t, clock: c, snap: snap, out: out, pub: pub, ids: map[string]peermsg.UpdateID{}}
			peak := uint64(0)
			sample := func() uint64 {
				live, before := heapNow()
				peak = max(peak, before, live)
				return live
			}
			for si, src := range []string{"a", "b"} {
				now := c.Now().Add(-snapshot.TeachSettle)
				h.apply(src, 1, peersession.SessionUp{Direction: peersession.Inbound, At: now})
				h.apply(src, 1, peersession.TableDefined{ID: 1, Definition: h.def(), Received: now})
				for i := range n {
					h.apply(src, 1, peersession.EntryUpdated{
						ID: 1, Table: inTable, Expiry: 3 * period,
						Update: peermsg.Update{
							ID: peermsg.UpdateID(i + 1), Key: scaleKey(si*n + i), Received: now,
							Values: []peermsg.Value{
								{Type: peermsg.DataHTTPReqCnt, Uint: 5},
								{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 100, Curr: 5}},
							},
						},
					})
				}
				h.apply(src, 1, peersession.SyncFinished{Received: now})
			}
			stored := sample()
			pub.Pass()
			st := pub.Stats()
			full := st.LastPass
			// A full pass that outlasts the lease cannot certify its
			// values; the next, incremental, pass does.
			pub.Pass()
			if st = pub.Stats(); !st.Leased || st.Published != 2*n || out.Len() != 2*n || st.Evaluations != uint64(2*n) {
				t.Fatalf("full pass: %+v, output holds %d", st, out.Len())
			}
			published := sample()
			// Silence: rates decay within two periods and entries expire
			// after three; the keys retire.
			c.Advance(3*time.Duration(period)*time.Millisecond + time.Second)
			h.heartbeat()
			time.Sleep(2 * time.Millisecond)
			pub.Pass()
			time.Sleep(2 * time.Millisecond)
			pub.Pass()
			snap.Expire()
			r := snap.Roster()
			if ps := pub.Stats(); !r.Ready || ps.Published != 0 || out.Len() != 0 ||
				r.Sources[0].Entries+r.Sources[1].Entries != 0 {
				t.Fatalf("after expiry: roster %+v, publisher %+v, output %d", r, ps, out.Len())
			}
			after := sample()
			perKey := func(v uint64) float64 { return float64(v-base) / float64(2*n) }
			t.Logf("caps: max_source_entries %d x 2 sources, published keys %d; full pass %v, lease errors %d",
				n, 2*n, full, st.LeaseErrors)
			t.Logf("heap: baseline %.1f MiB; after fill %.1f MiB (%.0f B/entry); after publishing %.1f MiB "+
				"(%.0f B/key incl. publisher and output); peak seen %.1f MiB; after expiry %.1f MiB (retained %+d B)",
				mib(base), mib(stored), perKey(stored), mib(published), perKey(published), mib(peak), mib(after),
				int64(after)-int64(base))
			// Hold the stores until the last sample, so what remains is
			// what they retain.
			runtime.KeepAlive(snap)
			runtime.KeepAlive(out)
			runtime.KeepAlive(pub)
			if slack := max(uint64(1<<20), (published-base)/50); after > base+slack {
				t.Fatalf("retained %d bytes after expiry, more than %d above the %d-byte baseline", after-base,
					slack, base)
			}
		})
	}
}

func mib(v uint64) float64 { return float64(v) / (1 << 20) }

// TestOutputCapacityWithholdsAuthority: when a key that needs publishing
// does not fit the output store's key capacity, the publisher grants no
// lease (a partial set of published keys is never certified) and evicts
// nothing that is live; zero-rate keys still retire on schedule, and once
// a full reevaluation publishes every key, authority returns.
func TestOutputCapacityWithholdsAuthority(t *testing.T) {
	h := newHarnessOut(t, publish.Options{RetireInterval: time.Millisecond}, output.StoreOptions{MaxKeys: 3})
	h.sync("a")
	h.sync("b")
	old := []peermsg.Key{scaleKey(1), scaleKey(2), scaleKey(3)}
	for _, k := range old {
		h.counter("a", k, 1, 0)
	}
	h.pub.Pass()
	if st := h.pub.Stats(); !st.Leased || st.Published != 3 {
		t.Fatalf("three keys: %+v", st)
	}
	// A fourth live key while the three are still live: no room.
	h.clock.Advance(5 * time.Second)
	h.heartbeat()
	fresh := scaleKey(4)
	h.counter("b", fresh, 7, 0)
	h.pub.Pass()
	st := h.pub.Stats()
	if st.Leased || st.Capacity == 0 || h.out.Lease().Valid || h.out.Len() != 3 {
		t.Fatalf("over capacity: %+v, output %d keys, lease %+v", st, h.out.Len(), h.out.Lease())
	}
	for _, k := range old {
		if v, ok := h.published(k); !ok || v != 1 {
			t.Fatalf("live key %v evicted or changed: %d %v", k, v, ok)
		}
	}
	// While over capacity, passes stay incremental: only the refused key
	// is retried, not every key.
	h.pub.Pass()
	if again := h.pub.Stats(); again.Evaluations-st.Evaluations != 1 || again.Capacity != st.Capacity+1 {
		t.Fatalf("retry pass: %d evaluations, capacity refusals %d -> %d", again.Evaluations-st.Evaluations,
			st.Capacity, again.Capacity)
	}
	// The three decay to 0 and retire; then everything fits again.
	leasedAt := -1
	for i := range 40 {
		h.clock.Advance(500 * time.Millisecond)
		h.heartbeat()
		time.Sleep(2 * time.Millisecond)
		h.pub.Pass()
		if h.pub.Stats().Leased {
			leasedAt = i
			break
		}
		if h.out.Lease().Valid {
			t.Fatal("lease valid while a key needing publication is missing")
		}
	}
	st = h.pub.Stats()
	if leasedAt < 0 || st.Published != 1 {
		t.Fatalf("authority did not return: %+v", st)
	}
	if v, ok := h.published(fresh); !ok || v == 0 {
		t.Fatalf("new key %d %v", v, ok)
	}
	t.Logf("authority back after %d passes (%v of decay); %d passes refused for capacity", leasedAt+1,
		5*time.Second+time.Duration(leasedAt+1)*500*time.Millisecond, st.Capacity)
}

// TestSourceCapacityRevokes: a source whose entry capacity is exhausted
// refuses the new key (nothing it holds is evicted to make room), is
// degraded, and the lease is revoked, so every proxy falls back to local
// protection instead of reading an aggregate that lacks the key. A later
// session's complete resync is the recovery path; a timer alone is not.
func TestSourceCapacityRevokes(t *testing.T) {
	h := newHarness(t, publish.Options{})
	h.sync("a")
	h.sync("b")
	for i := range 64 {
		h.counter("a", scaleKey(i), 2, 0)
	}
	h.pub.Pass()
	if st := h.pub.Stats(); !st.Leased || st.Published != 64 {
		t.Fatalf("at capacity: %+v", st)
	}
	err := h.pub.Apply(sources.Event{Source: "a", Session: 1, Body: peersession.EntryUpdated{
		ID: 1, Table: inTable, Expiry: 3 * period, Update: peermsg.Update{
			ID: 999, Key: scaleKey(64), Received: h.clock.Now(),
			Values: []peermsg.Value{
				{Type: peermsg.DataHTTPReqCnt, Uint: 1},
				{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Curr: 1}},
			},
		},
	}})
	if !errors.Is(err, snapshot.ErrCapacity) {
		t.Fatalf("65th key: %v", err)
	}
	h.pub.Pass()
	st := h.pub.Stats()
	if st.Leased || h.out.Lease().Valid || len(st.NotReady) != 1 || !strings.Contains(st.NotReady[0], "capacity") {
		t.Fatalf("after exhaustion: %+v", st)
	}
	for i := range 64 {
		if v, ok := h.published(scaleKey(i)); !ok || v != 2 {
			t.Fatalf("key %d changed to %d (%v) by the exhaustion", i, v, ok)
		}
	}
	// Time alone does not restore authority while the fault stands.
	h.clock.Advance(5 * time.Second)
	h.heartbeat()
	h.pub.Pass()
	if h.pub.Stats().Leased {
		t.Fatal("leased again without a recovery")
	}
	// The session ends (a refusal ends it); the next one teaches the
	// source's 64 keys and finishes.
	now := h.clock.Now()
	h.apply("a", 1, peersession.SessionDown{At: now})
	h.apply("a", 2, peersession.SessionUp{Direction: peersession.Inbound, At: now})
	h.apply("a", 2, peersession.TableDefined{ID: 1, Definition: h.def(), Received: now})
	for i := range 64 {
		h.apply("a", 2, peersession.EntryUpdated{ID: 1, Table: inTable, Expiry: 3 * period, Update: peermsg.Update{
			ID: peermsg.UpdateID(i + 1), Key: scaleKey(i), Received: now, Timed: true, Remaining: 25000,
			Values: []peermsg.Value{
				{Type: peermsg.DataHTTPReqCnt, Uint: 2},
				{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 5000, Curr: 2}},
			},
		}})
	}
	h.apply("a", 2, peersession.SyncFinished{Received: now})
	h.clock.Advance(snapshot.TeachSettle)
	h.snap.Observe("b", 1, h.clock.Now())
	h.pub.Pass()
	if st := h.pub.Stats(); !st.Leased {
		t.Fatalf("after the complete resync: %+v", st)
	}
}

// TestOutputCapacityTrafficShift: a hot key set replaces an old one at
// the output's key capacity, starting from a roster that was not ready.
// The first ready pass decides every key, leaving only the refused ones
// pending (later passes retry just those); once the old keys decay they
// are written as 0 in the same pass that still refuses the hot ones, so
// they retire and authority returns within a pass or two, while the hot
// keys are still live. Stats agree with the output store throughout.
func TestOutputCapacityTrafficShift(t *testing.T) {
	const capacity, hot = 50, 30
	h := newHarnessOut(t, publish.Options{RetireInterval: time.Millisecond}, output.StoreOptions{MaxKeys: capacity})
	check := func(what string) publish.Stats {
		t.Helper()
		st := h.pub.Stats()
		if st.Published != h.out.Len() {
			t.Fatalf("%s: stats report %d published, output holds %d", what, st.Published, h.out.Len())
		}
		return st
	}
	h.sync("a") // b not yet ready
	for i := range capacity {
		h.counter("a", scaleKey(i), 1, 0)
	}
	h.pub.Pass()
	if st := check("not ready"); st.Leased || st.Evaluations != 0 {
		t.Fatalf("not ready: %+v", st)
	}
	h.sync("b")
	h.pub.Pass()
	st := check("old keys")
	if !st.Leased || st.Published != capacity {
		t.Fatalf("old keys: %+v", st)
	}
	// The shift: hot keys arrive while the old ones are still live.
	hotKey := func(i int) peermsg.Key { return scaleKey(1000 + i) }
	h.clock.Advance(5 * time.Second)
	h.heartbeat()
	for i := range hot {
		h.counter("b", hotKey(i), 5, 0)
	}
	h.pub.Pass()
	st = check("shift")
	if st.Leased || st.Capacity == 0 || h.out.Lease().Valid || h.out.Len() != capacity {
		t.Fatalf("shift: %+v, output %d", st, h.out.Len())
	}
	before := st.Evaluations
	h.pub.Pass()
	if st = check("retry"); st.Evaluations-before != hot {
		t.Fatalf("retry pass evaluated %d keys, want the %d refused", st.Evaluations-before, hot)
	}
	// Old keys decay while the hot ones keep their traffic: recovery
	// takes the pass that writes the zeros and retires them, and the next.
	h.clock.Advance(16 * time.Second)
	h.heartbeat()
	for i := range hot {
		h.counter("b", hotKey(i), 5, 0)
	}
	passes := 0
	for !h.pub.Stats().Leased {
		if passes++; passes > 2 {
			t.Fatalf("authority not back within 2 passes of the old keys decaying: %+v", h.pub.Stats())
		}
		time.Sleep(2 * time.Millisecond)
		h.pub.Pass()
		check(fmt.Sprint("recovery pass ", passes))
	}
	st = check("recovered")
	if st.Published != hot {
		t.Fatalf("recovered with %d published, want the %d hot keys", st.Published, hot)
	}
	for i := range hot {
		if v, ok := h.published(hotKey(i)); !ok || v == 0 {
			t.Fatalf("hot key %d: %d %v", i, v, ok)
		}
	}
	t.Logf("authority back %d passes after the old keys decayed; %d passes refused for capacity", passes, st.Capacity)
}

// TestOutputCapacityFromNotReady: when the first ready pass after an
// unready roster has more live keys than fit, it still covers every key
// (the next pass retries only the refused ones), and authority returns
// once enough keys decay and retire.
func TestOutputCapacityFromNotReady(t *testing.T) {
	const capacity = 20
	h := newHarnessOut(t, publish.Options{RetireInterval: time.Millisecond}, output.StoreOptions{MaxKeys: capacity})
	h.sync("a")
	// 20 short-lived rates and 10 lasting ones.
	for i := range capacity {
		h.counter("a", scaleKey(i), 1, 0)
	}
	h.clock.Advance(15 * time.Second)
	for i := range 10 {
		h.counter("a", scaleKey(100+i), 9, 0)
	}
	h.sync("b")
	h.pub.Pass()
	st := h.pub.Stats()
	if st.Leased || st.Capacity != 1 || st.Evaluations != capacity+10 || h.out.Len() != capacity {
		t.Fatalf("first ready pass: %+v, output %d", st, h.out.Len())
	}
	before := st.Evaluations
	h.pub.Pass()
	if st = h.pub.Stats(); st.Evaluations-before != 10 {
		t.Fatalf("second pass evaluated %d keys, want the 10 refused", st.Evaluations-before)
	}
	h.clock.Advance(6 * time.Second) // the short-lived rates reach 0
	h.heartbeat()
	for passes := 1; !h.pub.Stats().Leased; passes++ {
		if passes > 2 {
			t.Fatalf("authority not back: %+v", h.pub.Stats())
		}
		time.Sleep(2 * time.Millisecond)
		h.pub.Pass()
	}
	if st = h.pub.Stats(); st.Published != 10 || st.Published != h.out.Len() {
		t.Fatalf("recovered: %+v, output %d", st, h.out.Len())
	}
}
