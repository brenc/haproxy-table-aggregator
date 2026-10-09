package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/rate"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// TestLiveSourceEviction fills node a's 8-entry input table so that stock
// HAProxy evicts its least recently used entries, which the peers
// protocol never reports, then lets traffic recreate an evicted key that
// still had live rate history in the same session. It checks the stated
// limits (package snapshot, Source eviction): until the recreation the
// daemon keeps the evicted entry (an overstatement, at most until its
// deadline); the recreated entry's lower count reveals the eviction, so
// the source is degraded and authority revoked until the lost estimate
// would have decayed to 0, after which authority returns on the same
// session.
func TestLiveSourceEviction(t *testing.T) {
	e := startE2EWith(t, hooks{}, lab.Options{LabTableSize: 8})
	e.waitLeased()
	const client = "2001:db8:e0::1"
	k := key(t, client)
	e.sendTo(e.a, client, 5)
	before := e.waitSource("a", "the key's 5 requests", 5*time.Second, func(snapshot.SourceReport) bool {
		got, ok := e.d.snap.Lookup("a", lab.LabTable, k)
		return ok && got.Count == 5
	})
	held, _ := e.d.snap.Lookup("a", lab.LabTable, k)

	// Fill the table through the runtime API until HAProxy has evicted
	// the key.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	filled := 0
	for {
		if _, present := tableEntry(t, e.a, lab.LabTable, k); !present {
			break
		}
		if filled == 64 {
			t.Fatal("node a never evicted the key")
		}
		filled++
		cmd := fmt.Sprintf("set table %s key 2001:db8:e1:%x:: data.http_req_cnt 1", lab.LabTable, filled)
		if _, err := e.a.Runtime(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	evicted := time.Now()
	// The wire said nothing: the daemon still counts the evicted entry
	// and the source is still ready.
	time.Sleep(200 * time.Millisecond)
	if got, ok := e.d.snap.Lookup("a", lab.LabTable, k); !ok || got.Count != 5 {
		t.Fatalf("after the eviction the daemon holds %+v (present %v), want the retained count 5", got, ok)
	}
	if r, _ := e.d.snap.Source("a"); r.State != snapshot.Ready || r.Session != before.Session {
		t.Fatalf("source a after an unreported eviction: %+v", r)
	}
	t.Logf("key evicted after %d runtime insertions; daemon still holds count 5 (deadline in %v)", filled,
		time.Until(held.Deadline).Round(time.Millisecond))

	// Traffic recreates the key in the same session, at count 1.
	e.sendTo(e.a, client, 1)
	recreated := time.Now()
	r := e.waitSource("a", "lost history", 5*time.Second, func(r snapshot.SourceReport) bool {
		return r.State == snapshot.Degraded && r.Loss.Recreated > 0
	})
	if r.Session != before.Session || !strings.Contains(r.Reason, "history lost") || r.Fault != nil {
		t.Fatalf("source a after the recreation: %+v", r)
	}
	if got, _ := e.d.snap.Lookup("a", lab.LabTable, k); got.Count != 1 || got.Decreases != 1 {
		t.Fatalf("recreated entry %+v", got)
	}
	want := rate.Counter{Value: held.Rate, Period: held.Period, Received: held.Received}.ZeroAt()
	if !r.Loss.RateUntil.Equal(want) {
		t.Fatalf("degraded until %v after the last report, want the lost estimate's zero at %v",
			r.Loss.RateUntil.Sub(held.Received), want.Sub(held.Received))
	}
	// Authority is withdrawn from both nodes.
	deadline := time.Now().Add(2 * time.Second)
	for e.d.pub.Stats().Leased || liveMarker(e.probe(e.b, "2001:db8:ffff::1")) {
		if time.Now().After(deadline) {
			t.Fatalf("authority kept after the loss: %+v", e.d.pub.Stats())
		}
		time.Sleep(20 * time.Millisecond)
	}
	revoked := time.Now()
	// It returns once the lost history could no longer change a rate.
	e.waitSource("a", "ready again", 30*time.Second, func(r snapshot.SourceReport) bool {
		return r.State == snapshot.Ready
	})
	ready := time.Now()
	e.waitLeased()
	if r, _ := e.d.snap.Source("a"); r.Session != before.Session {
		t.Fatalf("source a reconnected (session %d, was %d)", r.Session, before.Session)
	}
	t.Logf("eviction to recreation %v; revoked %v after the recreation; ready %v after it (lost estimate "+
		"zero %v after its last report, %v after the recreation); leased again %v after ready",
		recreated.Sub(evicted).Round(time.Millisecond), revoked.Sub(recreated).Round(time.Millisecond),
		ready.Sub(recreated).Round(time.Millisecond), want.Sub(held.Received).Round(time.Millisecond),
		want.Sub(recreated).Round(time.Millisecond), time.Since(ready).Round(time.Millisecond))
	if late := ready.Sub(want); late < 0 || late > 2*time.Second {
		t.Fatalf("ready %v after the lost estimate's zero", late)
	}
}

// TestLiveCapacityFallback fills node a's input past the daemon's
// max_source_entries: the refused key degrades the source visibly
// (reason capacity), the lease is revoked, and every node falls back to
// local protection at once, measured by HAProxy's decisions, and stays
// local while the overload lasts.
func TestLiveCapacityFallback(t *testing.T) {
	var refusedAt atomic.Pointer[time.Time]
	h := hooks{applied: func(_ sources.Event, err error) {
		if errors.Is(err, snapshot.ErrCapacity) {
			now := time.Now()
			refusedAt.CompareAndSwap(nil, &now)
		}
	}}
	e := startE2EFull(t, h, lab.Options{}, e2eOptions{extra: `"max_source_entries": 64`})
	e.waitLeased()
	w := e.watchNodes()
	time.Sleep(300 * time.Millisecond)
	preload(t, e.a, 0xca, 80)
	deadline := time.Now().Add(10 * time.Second)
	for refusedAt.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatal("no key refused for capacity")
		}
		time.Sleep(5 * time.Millisecond)
	}
	refused := *refusedAt.Load()
	time.Sleep(output.MaxLease + 500*time.Millisecond)
	obs := w.end()
	for _, n := range e.nodes {
		v := labtest.MeasureAuthorityEnd(t, "fallback_after_capacity_exhaustion",
			"node "+n.Name+": the daemon refused node a's 65th key (max_source_entries 64)", refused,
			leaseDecisions(obs[n.Name]), output.MaxLease, faultProbeEvery)
		if v > output.MaxLease {
			t.Errorf("node %s fell back %v after the capacity refusal", n.Name, v)
		}
	}
	ds := e.d.diag.Status()
	if a := diagSource(t, ds, "a"); a.Reason != snapshot.CauseCapacity || ds.Authority.Leased {
		t.Errorf("capacity diagnostics: source a %s, authority %+v", a.Reason, ds.Authority)
	}
	rep, _ := e.d.snap.Source("a")
	if rep.Entries > 64 {
		t.Errorf("source a holds %d entries above its cap of 64", rep.Entries)
	}
	t.Logf("capacity: source a %s (%s), %d entries; authority %s", rep.State, rep.Reason, rep.Entries,
		ds.Authority.Reason)
}
