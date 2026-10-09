package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
)

// The fault-relay experiments (phase 16) route every session of the
// complete daemon through a lab.Relay on a real TCP path and judge each
// fault by HAProxy's own decisions. A node's decision is authoritative
// when the request HAProxy answered found a live lease marker (the
// frozen rule's agg_meta and agg_lease conditions; see liveMarker), so
// destination authority is measured independently of any one key's rate.
// The daemon dials every node, so through its relay lab.Up carries the
// daemon's output (values and markers) to HAProxy and lab.Down carries
// HAProxy's input (teaches and updates) to the daemon.
const (
	// faultProbeEvery is the spacing of each node's probes.
	faultProbeEvery = 10 * time.Millisecond
	// silentBound is the contract's bound on local fallback after a
	// silent source or network failure.
	silentBound = 10 * time.Second
	faultClient = "2001:db8:f0::1"
)

var fourNodes = []string{"a", "b", "c", "d"}

// probeObs is one decision HAProxy made for a probe request.
type probeObs struct {
	sent time.Time
	p    lab.ProbeResponse
}

// nodeWatch probes every node of an e2e every faultProbeEvery.
type nodeWatch struct {
	stop, done chan struct{}
	mu         sync.Mutex
	obs        map[string][]probeObs
}

func (e *e2e) watchNodes() *nodeWatch {
	w := &nodeWatch{stop: make(chan struct{}), done: make(chan struct{}), obs: map[string][]probeObs{}}
	var wg sync.WaitGroup
	for _, n := range e.nodes {
		wg.Go(func() {
			tick := time.NewTicker(faultProbeEvery)
			defer tick.Stop()
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				sent := time.Now()
				p, err := e.c.Probe(ctx, n.ProbeAddr, faultClient)
				cancel()
				if err == nil {
					w.mu.Lock()
					w.obs[n.Name] = append(w.obs[n.Name], probeObs{sent, p})
					w.mu.Unlock()
				}
				select {
				case <-w.stop:
					return
				case <-tick.C:
				}
			}
		})
	}
	go func() {
		wg.Wait()
		close(w.done)
	}()
	return w
}

// end stops the watch and returns each node's decisions in send order.
func (w *nodeWatch) end() map[string][]probeObs {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.obs
}

// releaseMargin keeps decisions sent just before a fault is lifted out
// of a measurement of that fault: HAProxy may answer such a probe after
// the released bytes arrived.
const releaseMargin = 50 * time.Millisecond

// until keeps the decisions sent before t.
func until(obs []probeObs, t time.Time) []probeObs {
	i, _ := slices.BinarySearchFunc(obs, t, func(o probeObs, t time.Time) int { return o.sent.Compare(t) })
	return obs[:i]
}

func leaseDecisions(obs []probeObs) []labtest.Decision {
	out := make([]labtest.Decision, 0, len(obs))
	for _, o := range obs {
		out = append(out, labtest.Decision{Sent: o.sent, Aggregate: liveMarker(o.p)})
	}
	return out
}

// lastPublication is the latest wall-clock time a lease marker HAProxy
// held certified data at, as its decisions reveal it: the marker's
// deadline (the request's send time plus the lease left HAProxy computed
// for it) minus the lease length. HAProxy computes the lease left after
// the request was sent, so this errs early, which only lengthens the
// interval measured from it.
func lastPublication(t *testing.T, node string, obs []probeObs) time.Time {
	t.Helper()
	var last time.Time
	for _, o := range obs {
		if liveMarker(o.p) {
			deadline := o.sent.Add(time.Duration(o.p.LeaseLeft) * time.Millisecond)
			if w := deadline.Add(-output.MaxLeaseLength); w.After(last) {
				last = w
			}
		}
	}
	if last.IsZero() {
		t.Fatalf("node %s: no live lease marker observed", node)
	}
	return last
}

// measureLeaseEnd measures how long after its last publication node's
// decisions (sent before cutoff, less releaseMargin) stopped being
// authoritative, and requires the 2 s bound.
func measureLeaseEnd(t *testing.T, node string, obs []probeObs, cutoff time.Time, what string) {
	t.Helper()
	obs = until(obs, cutoff.Add(-releaseMargin))
	last := lastPublication(t, node, obs)
	v := labtest.MeasureAuthorityEnd(t, "authority_end_after_last_publication",
		fmt.Sprintf("node %s: the last publication its lease markers certified (%s)", node, what), last,
		leaseDecisions(obs), output.MaxLease, faultProbeEvery)
	if v > output.MaxLease {
		t.Errorf("node %s: authority ended %v after the last publication, beyond %v", node, v, output.MaxLease)
	}
}

// measureFallback measures how long after start node's decisions (sent
// before cutoff, less releaseMargin) stopped being authoritative, and
// requires the 10 s bound of a silent failure.
func measureFallback(t *testing.T, node string, obs []probeObs, start, cutoff time.Time, what string) {
	t.Helper()
	v := labtest.MeasureAuthorityEnd(t, "fallback_after_silent_failure", fmt.Sprintf("node %s: %s", node, what),
		start, leaseDecisions(until(obs, cutoff.Add(-releaseMargin))), silentBound, faultProbeEvery)
	if v > silentBound {
		t.Errorf("node %s: fell back %v after %s, beyond %v", node, v, what, silentBound)
	}
}

// regained returns when node's decisions after from were authoritative
// again: the first authoritative decision after the first local one, or
// from itself when none after from was local. It returns the zero time
// when authority had not returned by the last decision.
func regained(obs []probeObs, from time.Time) time.Time {
	interrupted := false
	for _, o := range obs {
		switch {
		case !o.sent.After(from):
		case !liveMarker(o.p):
			interrupted = true
		case interrupted:
			return o.sent
		}
	}
	if !interrupted {
		return from
	}
	return time.Time{}
}

// waitAllLocal waits until no node holds a live marker.
func (e *e2e) waitAllLocal(within time.Duration, what string) {
	e.t.Helper()
	for deadline := time.Now().Add(within); ; {
		live := 0
		for _, n := range e.nodes {
			if liveMarker(e.probe(n, faultClient)) {
				live++
			}
		}
		if live == 0 {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: %d nodes still authoritative after %v", what, live, within)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// checkTotal requires the daemon's complete total for faultClient to
// equal the requests the responder saw, and records the excess.
func (e *e2e) checkTotal(what string) {
	const client = faultClient
	e.t.Helper()
	want := e.responderTotal(client)
	var tot aggregate.Total
	var err error
	for deadline := time.Now().Add(5 * time.Second); ; {
		tot, err = aggregate.Count(e.d.snap, lab.LabTable, key(e.t, client))
		if err == nil && tot.Complete && tot.Sum == uint64(want) {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		e.t.Fatal(err)
	}
	measureExcess(e.t, what, tot.Sum, want)
	if !tot.Complete || tot.Sum != uint64(want) {
		e.t.Errorf("%s: total %+v, responder %d", what, tot, want)
	}
}

func (e *e2e) sendEach(client string, count int) {
	e.t.Helper()
	for _, n := range e.nodes {
		e.sendTo(n, client, count)
	}
}

// TestLiveFaultRelay injects network faults on the daemon's sessions
// with a local TCP relay (no privileges) and checks the readiness and
// accounting contract through HAProxy's decisions: loss of progress,
// half-open connections in either direction, fragmentation and delayed
// delivery across a full replay, late lease markers, an interrupted
// teach, and a failure during a failure (a source resynchronizing while
// another destination is stalled). Where several destinations matter it
// runs four nodes.
func TestLiveFaultRelay(t *testing.T) {
	t.Run("fragmented delayed replay", func(t *testing.T) {
		e := startE2EFull(t, hooks{}, lab.Options{Nodes: fourNodes}, e2eOptions{relays: true})
		for _, r := range e.relays {
			for _, dir := range []lab.Direction{lab.Up, lab.Down} {
				r.Set(dir, lab.Fault{Fragment: 7, Delay: 50 * time.Millisecond})
			}
		}
		e.waitLeased()
		e.sendEach(faultClient, 5)
		e.matchTables("fragmented, delayed sessions")
		e.checkTotal("four sources through fragmenting, delaying relays")
		e.stop()
		e.launch(hooks{})
		e.waitLeased()
		e.matchTables("full replay through fragmenting, delaying relays")
		e.checkTotal("daemon restart and full replay through fragmenting, delaying relays")
		for name, r := range e.relays {
			t.Logf("relay %s: %+v", name, r.Stats())
		}
	})

	t.Run("loss of progress", func(t *testing.T) {
		e := startE2EFull(t, hooks{}, lab.Options{Nodes: fourNodes}, e2eOptions{relays: true})
		e.waitLeased()
		w := e.watchNodes()
		time.Sleep(300 * time.Millisecond)
		cut := time.Now()
		r := e.relays["a"]
		r.Set(lab.Up, lab.Fault{Hold: true})
		r.Set(lab.Down, lab.Fault{Hold: true})
		e.waitAllLocal(silentBound+time.Second, "loss of progress on a")
		// Requests during the outage: counted by HAProxy only, until a
		// new session resynchronizes.
		e.sendTo(e.a, faultClient, 3)
		e.sendTo(e.b, faultClient, 2)
		time.Sleep(500 * time.Millisecond)
		released := time.Now()
		obs := w.end()
		r.Clear()
		measureLeaseEnd(t, "a", obs["a"], released, "a's path stopped making progress")
		for _, n := range e.nodes {
			measureFallback(t, n.Name, obs[n.Name], cut, released, "node a's path stopped making progress both ways")
		}
		e.waitLeased()
		e.matchTables("after progress resumed")
		e.checkTotal("loss of progress, then resynchronization")
		t.Logf("relay a: %+v; authority back %v after the release", r.Stats(),
			time.Since(released).Round(time.Millisecond))
	})

	t.Run("half-open, HAProxy side reset", func(t *testing.T) {
		// Node a's HAProxy loses its connection (an RST) while the
		// daemon's end stays established and hears nothing: a silent
		// source to the daemon until its idle timeout.
		e := startE2EFull(t, hooks{}, lab.Options{Nodes: fourNodes}, e2eOptions{relays: true})
		e.waitLeased()
		e.sendEach(faultClient, 2)
		sessionA := status(t, e, "a").Session
		w := e.watchNodes()
		time.Sleep(300 * time.Millisecond)
		cut := time.Now()
		e.relays["a"].Abandon(lab.Target)
		e.waitAllLocal(silentBound+time.Second, "half-open connection to a")
		// Measure up to a moment safely after every node fell back and
		// well before the daemon's idle timeout restores a session.
		time.Sleep(300 * time.Millisecond)
		local := time.Now()
		e.sendTo(e.a, faultClient, 2)
		// The daemon ends the silent session at its idle timeout and
		// dials again; a new session resynchronizes and authority
		// returns everywhere.
		e.waitLeased()
		back := time.Now()
		obs := w.end()
		measureLeaseEnd(t, "a", obs["a"], local, "a's HAProxy lost its connection; the daemon's end stayed open")
		for _, n := range e.nodes {
			measureFallback(t, n.Name, obs[n.Name], cut, local, "node a's connection went half-open (HAProxy side reset)")
		}
		if st := status(t, e, "a"); st.Session <= sessionA {
			t.Errorf("a's session %d did not change after the half-open connection", st.Session)
		}
		e.matchTables("after the half-open connection")
		e.checkTotal("half-open connection (HAProxy side), then resynchronization")
		t.Logf("all nodes local %v after the fault, authority back %v after it; relay a %+v",
			local.Sub(cut).Round(time.Millisecond), back.Sub(cut).Round(time.Millisecond), e.relays["a"].Stats())
	})

	t.Run("half-open, daemon side reset", func(t *testing.T) {
		// The daemon's connection to a is reset while a's HAProxy keeps
		// its end established and silent. The daemon notices at once,
		// revokes, and dials again; a's HAProxy must take the new
		// session although the old one never closed.
		e := startE2EFull(t, hooks{}, lab.Options{Nodes: fourNodes}, e2eOptions{relays: true})
		e.waitLeased()
		e.sendEach(faultClient, 2)
		sessionA := status(t, e, "a").Session
		w := e.watchNodes()
		time.Sleep(300 * time.Millisecond)
		cut := time.Now()
		e.relays["a"].Abandon(lab.Dialer)
		for status(t, e, "a").Session == sessionA {
			if time.Since(cut) > silentBound {
				t.Fatal("no new session with a after the reset")
			}
			time.Sleep(10 * time.Millisecond)
		}
		e.sendTo(e.a, faultClient, 2)
		e.waitLeased()
		back := time.Now()
		time.Sleep(300 * time.Millisecond)
		obs := w.end()
		labtest.Measure(t, labtest.Measurement{
			Name: "authority_regained_after_half_open", Value: labtest.MS(back.Sub(cut)), Unit: "ms", Bound: 10000,
			Start: "the daemon's connection to a reset, a's end left open and silent",
			End:   "every node holding a live lease marker again (polled every 50 ms)", ResolutionMS: 50,
		})
		// No decision may rest on a marker certifying data older than
		// the lease bound, whatever the session switch did.
		for _, n := range e.nodes {
			for _, o := range obs[n.Name] {
				if liveMarker(o.p) && o.p.LeaseLeft > output.MaxLeaseLength.Milliseconds() {
					t.Errorf("node %s: lease left %d ms exceeds the %v lease", n.Name, o.p.LeaseLeft, output.MaxLeaseLength)
				}
			}
		}
		e.matchTables("after the half-open connection")
		e.checkTotal("half-open connection (daemon side), then a new session")
		t.Logf("new session with a, authority back on all nodes %v after the reset; relay a %+v",
			back.Sub(cut).Round(time.Millisecond), e.relays["a"].Stats())
	})

	t.Run("stalled destination during a resync", func(t *testing.T) {
		e := startE2EFull(t, hooks{}, lab.Options{Nodes: fourNodes}, e2eOptions{relays: true})
		e.waitLeased()
		e.sendEach(faultClient, 2)
		sessionB := status(t, e, "b").Session
		w := e.watchNodes()
		time.Sleep(300 * time.Millisecond)
		stalled := time.Now()
		e.relays["b"].Set(lab.Up, lab.Fault{Hold: true})
		time.Sleep(700 * time.Millisecond)
		// Failure during failure: a's session is reset while b's
		// destination is stalled. a resynchronizes; the roster is
		// unready meanwhile and the daemon revokes, so c and d fall
		// back until a's new session is ready, then regain authority
		// although b still is stalled. a's own decisions may show no
		// gap: its marker can outlast the brief resync, so its
		// measurement may be 0.
		resync := time.Now()
		e.relays["a"].Reset()
		e.sendTo(e.b, faultClient, 2) // b's input must still be read
		e.sendTo(e.l.Node("c"), faultClient, 2)
		time.Sleep(time.Until(stalled.Add(3200 * time.Millisecond)))
		released := time.Now()
		e.relays["b"].Clear()
		e.waitLeased()
		obs := w.end()
		measureLeaseEnd(t, "b", obs["b"], released, "b's destination stalled")
		for _, n := range []string{"a", "c", "d"} {
			back := regained(obs[n], resync)
			if back.IsZero() || !back.Before(released) {
				t.Errorf("node %s did not regain authority while b was stalled (regained %v after the resync)",
					n, back.Sub(resync))
				continue
			}
			labtest.Measure(t, labtest.Measurement{
				Name: "authority_regained_after_resync", Value: labtest.MS(back.Sub(resync)), Unit: "ms",
				Bound: 3000, Start: "node a's session reset while node b's destination was stalled",
				End:          "first authoritative decision on node " + n,
				ResolutionMS: labtest.MS(faultProbeEvery),
			})
		}
		// Outside a's resynchronization (from its reset until each node
		// regained authority), the healthy destinations never fell back.
		// A probe sent just before the reset may be answered after the
		// revocation it causes, hence the margin.
		stray := 0
		for _, n := range []string{"c", "d"} {
			back := regained(obs[n], resync)
			for _, o := range until(obs[n], released) {
				if o.sent.After(stalled) && !liveMarker(o.p) && (o.sent.Before(resync.Add(-releaseMargin)) || o.sent.After(back)) {
					t.Logf("node %s local %v after a's reset (regained %v after it): %+v", n,
						o.sent.Sub(resync), back.Sub(resync), o.p)
					stray++
				}
			}
		}
		labtest.Measure(t, labtest.Measurement{
			Name: "healthy_destination_local_decisions", Value: float64(stray), Unit: "count", Bound: 0,
			Start: "node b's destination stalled", End: "the stall released (3.2 s)",
			Note: "decisions on nodes c and d outside node a's resynchronization that were local",
		})
		if stray != 0 {
			t.Errorf("%d local decisions on healthy destinations outside a's resynchronization", stray)
		}
		if got := status(t, e, "b").Session; got != sessionB {
			t.Errorf("b's session changed from %d to %d during its stall", sessionB, got)
		}
		e.matchTables("after the stall and the resync")
		e.checkTotal("resync of a while b's destination was stalled")
	})

	t.Run("late lease markers", func(t *testing.T) {
		e := startE2EFull(t, hooks{}, lab.Options{}, e2eOptions{relays: true})
		e.waitLeased()
		w := e.watchNodes()
		time.Sleep(300 * time.Millisecond)
		delayed := time.Now()
		// Every marker now reaches b 1.5 s late, after the deadline it
		// carries: b must fall back and stay local, and a must not.
		e.relays["b"].Set(lab.Up, lab.Fault{Delay: 1500 * time.Millisecond})
		time.Sleep(4 * time.Second)
		cleared := time.Now()
		obs := w.end()
		e.relays["b"].Clear()
		measureLeaseEnd(t, "b", obs["b"], cleared, "markers delivered 1.5 s late")
		late := 0
		for _, o := range until(obs["b"], cleared) {
			if o.sent.After(delayed.Add(output.MaxLease)) && liveMarker(o.p) {
				late++
			}
		}
		aLocal := 0
		for _, o := range until(obs["a"], cleared) {
			if o.sent.After(delayed) && !liveMarker(o.p) {
				aLocal++
			}
		}
		if late != 0 || aLocal != 0 {
			t.Errorf("late markers: %d authoritative decisions on b after %v, %d local on a", late, output.MaxLease,
				aLocal)
		}
		labtest.Measure(t, labtest.Measurement{
			Name: "healthy_destination_local_decisions", Value: float64(aLocal), Unit: "count", Bound: 0,
			Start: "node b's markers delayed 1.5 s", End: "the delay removed (4 s)",
			Note: "decisions on node a, whose path was not delayed, that were local",
		})
		e.waitLeased()
	})

	t.Run("interrupted teach", func(t *testing.T) {
		e := startE2EFull(t, hooks{}, lab.Options{}, e2eOptions{relays: true})
		e.waitLeased()
		preload(t, e.a, 0xf1, 900) // the lab table holds 1024
		e.sendEach(faultClient, 3)
		e.matchTables("before the restart")
		e.stop()
		// The restarted daemon's first session with a is cut after
		// 8 KiB of a's teach (target to daemon); the next one completes.
		e.relays["a"].CutNextAfter(lab.Down, 8<<10)
		log := &applyLog{}
		e.launch(hooks{applied: log.applied})
		lw := watchLease(e.d)
		e.waitLeased()
		first := lw.end()
		if st := e.relays["a"].Stats(); st.Cut != 1 {
			t.Fatalf("relay a cut %d links, want 1", st.Cut)
		}
		var cutSession, done uint64
		var finished time.Time
		for _, a := range log.snapshot() {
			if a.ev.Source != "a" || a.err != nil {
				continue
			}
			switch b := a.ev.Body.(type) {
			case peersession.SessionUp:
				if cutSession == 0 {
					cutSession = a.ev.Session
				}
			case peersession.SyncFinished:
				if !b.Partial && done == 0 {
					done, finished = a.ev.Session, a.at
				}
			}
		}
		if done == 0 || done == cutSession {
			t.Fatalf("a's first session %d, first finished resync in session %d", cutSession, done)
		}
		if first == nil || first.Before(finished.Add(-passEdge)) {
			t.Errorf("first lease %v certified data before a's completed resync at %v", first, finished)
		}
		e.matchTables("after the interrupted teach")
		e.checkTotal("teach interrupted after 8 KiB, then completed in a new session")
		t.Logf("teach cut in session %d, completed in session %d; first lease %v after it", cutSession, done,
			first.Sub(finished).Round(time.Millisecond))
	})
}
