package peersession_test

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
)

// TestLiveTeachUnderUpdates is the smallest reproduction of the teach
// anomaly phase 17 found (docs/plans/17-compatibility-ci.md, U4): it
// requests resynchronizations from one stock HAProxy node, over and over,
// while concurrent requests keep updating a few hot keys, and checks
// whether every key that existed before a resync request is taught
// before the node's "finished" reply. It runs once with nbthread 1 and
// once with nbthread 4, and logs, per setting, how many teaches left out
// a key, which keys, and whether each arrived afterwards as an ordinary
// update. It measures; it fails only when the harness itself fails.
//
// It saturates the node with requests (tens of thousands in 20 s), which
// would perturb the timing-sensitive live tests `make lab-test` runs in
// parallel packages, so it runs only when HTA_TEACH_REPRO=1 is set as
// well as HTA_HAPROXY.
func TestLiveTeachUnderUpdates(t *testing.T) {
	if os.Getenv("HTA_TEACH_REPRO") != "1" {
		t.Skip("HTA_TEACH_REPRO=1 not set; this load-heavy reproduction runs only on request")
	}
	for _, threads := range []int{1, 4} {
		t.Run(fmt.Sprintf("nbthread_%d", threads), func(t *testing.T) { testTeachUnderUpdates(t, threads) })
	}
}

// teachHotKeys is the number of keys the background traffic updates.
const teachHotKeys = 8

func testTeachUnderUpdates(t *testing.T, threads int) {
	l := labtest.Start(t, lab.Options{
		Nodes: []string{"a"}, Threads: threads,
		Aggregator: &lab.Aggregator{Name: "agg", Addr: "127.0.0.1:1"},
	})
	n := l.Node("a")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	expected := map[peermsg.Key]string{}
	for i := range 100 {
		addr := fmt.Sprintf("2001:db8:f:%x::", i)
		if _, err := n.Runtime(ctx, fmt.Sprintf("set table %s key %s data.http_req_cnt %d", lab.LabTable, addr,
			i+1)); err != nil {
			t.Fatal(err)
		}
		expected[addrKey(t, addr)] = "fixture"
	}
	c, err := lab.NewClient(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdle()
	var hot []string
	for i := range teachHotKeys {
		ip := fmt.Sprintf("2001:db8:e:%x::1", i)
		if _, err := c.Send(ctx, n.LabAddr, ip); err != nil {
			t.Fatal(err)
		}
		hot = append(hot, ip)
		expected[addrKey(t, fmt.Sprintf("2001:db8:e:%x::", i))] = "hot " + ip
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

	var teaches, short int
	missing := map[string]int{}
	late := 0
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got, after, err := teachOnce(ctx, n.PeersAddr)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("teach %d: %v", teaches+1, err)
		}
		teaches++
		var left []string
		for k, what := range expected {
			if !got[k] {
				left = append(left, what)
				missing[what]++
				if after[k] {
					late++
				}
			}
		}
		if len(left) > 0 {
			short++
			t.Logf("teach %d: %d of %d keys taught before finished; left out %v (arrived after it: %d)",
				teaches, len(got), len(expected), left, countTrue(after, expected, got))
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("nbthread %d: %d teaches under %d concurrent requests; %d left out at least one existing key "+
		"(%.1f%%); left-out keys %v; %d of those arrived after the finished reply as ordinary updates",
		threads, teaches, sent.Load(), short, 100*float64(short)/float64(max(teaches, 1)), missing, late)
}

func countTrue(after map[peermsg.Key]bool, expected map[peermsg.Key]string, got map[peermsg.Key]bool) int {
	n := 0
	for k := range expected {
		if !got[k] && after[k] {
			n++
		}
	}
	return n
}

// teachOnce opens a session to the node's peers bind as "agg", requests
// a resync (again after each "partial" reply: a fresh node answers
// partial until its own startup resync gives up), and returns the keys of
// lab.LabTable taught before the "finished" reply and those received in
// the 200 ms after it.
func teachOnce(ctx context.Context, addr string) (before, after map[peermsg.Key]bool, err error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	pc, err := peersession.NewConn(nc, peersession.Options{
		LocalPeer: "agg", Tables: map[string]peersession.TableSpec{lab.LabTable: {Period: 10000}},
		Heartbeat: time.Second, IdleTimeout: 5 * time.Second, HandshakeTimeout: 2 * time.Second,
		MaxTables: 16, RequestResync: true, ResyncRetry: 200 * time.Millisecond,
	})
	if err != nil {
		_ = nc.Close()
		return nil, nil, err
	}
	defer func() { _ = pc.Close() }()
	if err := pc.Greet(ctx, "a"); err != nil {
		return nil, nil, err
	}
	before, after = map[peermsg.Key]bool{}, map[peermsg.Key]bool{}
	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	var finished atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- pc.Run(sctx, func(_ context.Context, ev peersession.Event) error {
			switch b := ev.(type) {
			case peersession.EntryUpdated:
				if b.Table != lab.LabTable {
					break
				}
				if finished.Load() {
					after[b.Update.Key] = true
				} else {
					before[b.Update.Key] = true
				}
			case peersession.SyncFinished:
				if !b.Partial && !finished.Load() {
					finished.Store(true)
					time.AfterFunc(200*time.Millisecond, scancel)
				}
			}
			return nil
		})
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		scancel()
		<-done
		return nil, nil, fmt.Errorf("no finished reply within 20 s")
	}
	if !finished.Load() {
		return nil, nil, fmt.Errorf("session ended before a finished reply")
	}
	return before, after, nil
}

func addrKey(t *testing.T, addr string) peermsg.Key {
	t.Helper()
	k, err := peermsg.KeyFromAddr(netip.MustParseAddr(addr))
	if err != nil {
		t.Fatal(err)
	}
	return k
}
