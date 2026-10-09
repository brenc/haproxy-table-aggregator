package peersession_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// TestLiveTeachUnderUpdates is the reproduction and gate of the teach
// anomaly phase 17 found (docs/plans/17-compatibility-ci.md, U4): it
// requests resynchronizations from one stock HAProxy node, over and over,
// while concurrent requests keep updating a few hot keys. Every teach is
// a new session of one source in a snapshot store, as the daemon applies
// it, so that each teach reconciles the entries the previous one
// delivered. It runs once with nbthread 1 and once with nbthread 4.
//
// It logs, as wire statistics, how many teaches' "finished" replies left
// out a key that existed before the request, which keys, and how long
// after the reply each arrived as an ordinary update. It fails when the
// store reports any lost history or released entry, when the source is
// not Ready once the teach settled, or when the store lacks a key the
// node held, so it fails on an omission the source pushed later than
// snapshot.TeachSettle after the reply, or never.
//
// It saturates the node with requests (tens of thousands a minute),
// which would perturb the timing-sensitive live tests `make lab-test`
// runs in parallel packages, so it runs only when HTA_TEACH_REPRO=1 is
// set as well as HTA_HAPROXY.
func TestLiveTeachUnderUpdates(t *testing.T) {
	if os.Getenv("HTA_TEACH_REPRO") != "1" {
		t.Skip("HTA_TEACH_REPRO=1 not set; this load-heavy reproduction runs only on request")
	}
	for _, threads := range []int{1, 4} {
		t.Run(fmt.Sprintf("nbthread_%d", threads), func(t *testing.T) { testTeachUnderUpdates(t, threads) })
	}
}

const (
	// teachHotKeys is the number of keys the background traffic updates.
	teachHotKeys = 8
	// teachCount is the number of teaches per thread setting.
	teachCount = 50
	// teachListen is how long each session stays up after its finished
	// reply: past the settle window, so that a push arriving after it
	// shows in the arrival statistics as well as failing the gate.
	teachListen = snapshot.TeachSettle + 500*time.Millisecond
)

func testTeachUnderUpdates(t *testing.T, threads int) {
	l := labtest.Start(t, lab.Options{
		Nodes: []string{"a"}, Threads: threads,
		Aggregator: &lab.Aggregator{Name: "agg", Addr: "127.0.0.1:1"},
	})
	n := l.Node("a")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	expected := map[peermsg.Key]string{}
	// setFixtures (re)sets 100 fixtures, which renews their lifetime:
	// the run outlasts the lab table's expiry.
	setFixtures := func() {
		for i := range 100 {
			addr := fmt.Sprintf("2001:db8:f:%x::", i)
			if _, err := n.Runtime(ctx, fmt.Sprintf("set table %s key %s data.http_req_cnt %d", lab.LabTable,
				addr, i+1)); err != nil {
				t.Fatal(err)
			}
			expected[addrKey(t, addr)] = "fixture"
		}
	}
	setFixtures()
	refreshed := time.Now()
	c, err := lab.NewClient(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdle()
	var hot []string
	for i := range teachHotKeys {
		ip := fmt.Sprintf("2001:db8:e:%x::1", i)
		if _, err = c.Send(ctx, n.LabAddr, ip); err != nil {
			t.Fatal(err)
		}
		hot = append(hot, ip)
		expected[addrKey(t, fmt.Sprintf("2001:db8:e:%x::", i))] = "hot " + ip
	}
	store, err := snapshot.New(snapshot.Options{
		Sources: []string{"a"}, Tables: []snapshot.Table{{Name: lab.LabTable, Period: 10000}},
		HealthTimeout: time.Minute, MaxSourceEntries: 10000,
	})
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var sent atomic.Int64
	for _, ip := range hot {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := c.Send(ctx, n.LabAddr, ip); err == nil {
					sent.Add(1)
				}
			}
		})
	}
	defer func() {
		close(stop)
		wg.Wait()
	}()

	var short, late, never int
	var delays []time.Duration
	missing := map[string]int{}
	for session := uint64(1); session <= teachCount; session++ {
		if time.Since(refreshed) > 10*time.Second {
			setFixtures()
			refreshed = time.Now()
		}
		w, err := teachOnce(ctx, n.PeersAddr, store, session)
		if err != nil {
			t.Fatalf("teach %d: %v", session, err)
		}
		var left []string
		for k, what := range expected {
			if _, ok := w.before[k]; ok {
				continue
			}
			left = append(left, what)
			missing[what]++
			if at, ok := w.after[k]; ok {
				late++
				delays = append(delays, at.Sub(w.finished))
			} else {
				never++
			}
		}
		if len(left) > 0 {
			short++
			t.Logf("teach %d: %d of %d keys taught before finished; left out %v", session, len(w.before),
				len(expected), left)
		}
		checkSettled(t, store, session, w.report, expected)
	}
	slices.Sort(delays)
	t.Logf("nbthread %d: %d teaches under %d concurrent requests; %d left out at least one existing key "+
		"(%.1f%%); left-out keys %v; %d of those arrived after the finished reply as ordinary updates, "+
		"after %v; %d never within %v", threads, teachCount, sent.Load(), short,
		100*float64(short)/float64(teachCount), missing, late, delays, never, teachListen)
	r, _ := store.Source("a")
	t.Logf("nbthread %d: store after %d sessions: %d accepted, %d released, %d absent and %d recreated "+
		"reported as lost history", threads, teachCount, r.Accepted, r.Released, r.Loss.Absent, r.Loss.Recreated)
}

// checkSettled fails unless the store, once session's teach settled,
// reported the source Ready with no lost history or released entry and
// held every expected key from session itself.
func checkSettled(t *testing.T, store *snapshot.Store, session uint64, r snapshot.SourceReport,
	expected map[peermsg.Key]string,
) {
	t.Helper()
	if r.State != snapshot.Ready || r.Released != 0 || r.Loss.Absent != 0 || r.Loss.Recreated != 0 {
		t.Errorf("teach %d settled: source %v (%s), %d released, %d absent and %d recreated reported lost",
			session, r.State, r.Reason, r.Released, r.Loss.Absent, r.Loss.Recreated)
	}
	for k, what := range expected {
		if e, ok := store.Lookup("a", lab.LabTable, k); !ok || e.Session != session {
			t.Errorf("teach %d settled: store lacks %s %v from the session (held %v, from session %d)", session,
				what, k, ok, e.Session)
		}
	}
}

// teachWire is what one teach session saw on the wire, and the store's
// report of the source once its teach settled.
type teachWire struct {
	// before holds the keys of lab.LabTable taught before the finished
	// reply, after those first read after it, with when.
	before, after map[peermsg.Key]time.Time
	// finished is when the finished reply was read.
	finished time.Time
	report   snapshot.SourceReport
}

// teachOnce opens a session to the node's peers bind as "agg", requests
// a resync (again after each "partial" reply: a fresh node answers
// partial until its own startup resync gives up), applies every event to
// store as source "a"'s session, keeps the session up for teachListen
// after the "finished" reply, and reports the source before ending the
// session.
func teachOnce(ctx context.Context, addr string, store *snapshot.Store, session uint64) (teachWire, error) {
	w := teachWire{before: map[peermsg.Key]time.Time{}, after: map[peermsg.Key]time.Time{}}
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return w, err
	}
	pc, err := peersession.NewConn(nc, peersession.Options{
		LocalPeer: "agg", Tables: map[string]peersession.TableSpec{lab.LabTable: {Period: 10000}},
		Heartbeat: time.Second, IdleTimeout: 5 * time.Second, HandshakeTimeout: 2 * time.Second,
		MaxTables: 16, RequestResync: true, ResyncRetry: 200 * time.Millisecond,
	})
	if err != nil {
		_ = nc.Close()
		return w, err
	}
	defer func() { _ = pc.Close() }()
	if err := pc.Greet(ctx, "a"); err != nil {
		return w, err
	}
	apply := func(body peersession.Event) error {
		return store.Apply(sources.Event{Source: "a", Session: session, Body: body})
	}
	if err := apply(peersession.SessionUp{At: time.Now()}); err != nil {
		return w, err
	}
	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	var finished bool
	done := make(chan error, 1)
	go func() {
		done <- pc.Run(sctx, func(_ context.Context, ev peersession.Event) error {
			if err := apply(ev); err != nil {
				return err
			}
			switch b := ev.(type) {
			case peersession.EntryUpdated:
				if b.Table != lab.LabTable {
					break
				}
				switch _, seen := w.after[b.Update.Key]; {
				case !finished:
					w.before[b.Update.Key] = b.Update.Received
				case !seen:
					w.after[b.Update.Key] = b.Update.Received
				}
			case peersession.SyncFinished:
				if !b.Partial && !finished {
					finished, w.finished = true, b.Received
					time.AfterFunc(teachListen, scancel)
				}
			}
			return nil
		})
	}()
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(20 * time.Second):
		scancel()
		runErr = <-done
	}
	w.report, _ = store.Source("a")
	if err := apply(peersession.SessionDown{Err: errors.New("teach done"), At: time.Now()}); err != nil {
		return w, err
	}
	if !finished {
		return w, fmt.Errorf("no finished reply within 20 s: %w", runErr)
	}
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return w, runErr
	}
	return w, nil
}

func addrKey(t *testing.T, addr string) peermsg.Key {
	t.Helper()
	k, err := peermsg.KeyFromAddr(netip.MustParseAddr(addr))
	if err != nil {
		t.Fatal(err)
	}
	return k
}
