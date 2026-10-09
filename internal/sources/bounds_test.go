package sources_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// dialFrom connects to addr from the local IP from.
func dialFrom(t *testing.T, from, addr string) net.Conn {
	t.Helper()
	d := net.Dialer{Timeout: fakeTimeout, LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// closedSoon reports whether the daemon closes conn within d without
// sending anything.
func closedSoon(conn net.Conn, d time.Duration) bool {
	_ = conn.SetReadDeadline(time.Now().Add(d))
	var b [1]byte
	_, err := conn.Read(b[:])
	return errors.Is(err, io.EOF)
}

// TestPendingPerAddress: connections that never complete a handshake can
// hold at most twice the configured sources' places per remote address
// (at least 8), so one address cannot keep a source connecting from
// another from establishing its session; the places come back when those
// connections end.
func TestPendingPerAddress(t *testing.T) {
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.HandshakeTimeout = 10 * time.Second // the holders outlast the test
	ln := listen(t)
	_, r := startManager(t, sources.Options{Config: cfg, Listener: ln})
	addr := ln.Addr().String()
	holders := holdPending(t, "127.0.0.1", addr, 8)
	// The source, from another loopback address, still gets in.
	f := newFake(t, dialFrom(t, "127.0.0.2", addr))
	f.hello(peerwire.ProtocolVersion, "a")
	if code := f.status(); code != peerwire.StatusSucceeded {
		t.Fatalf("source from another address: status %d", code)
	}
	f.established()
	r.waitFor("session up", fakeTimeout, func(evs []sources.Event) bool { return len(ups(evs, "a")) == 1 })
	// Once the holders go, their address may connect again.
	for _, c := range holders {
		_ = c.Close()
	}
	deadline := time.Now().Add(fakeTimeout)
	for {
		c := dialFrom(t, "127.0.0.1", addr)
		if !closedSoon(c, 50*time.Millisecond) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the address's places did not come back")
		}
	}
}

// holdPending opens n connections from the local IP from that never send
// a hello, checks that the daemon keeps them all and refuses one more at
// once, and returns them.
func holdPending(t *testing.T, from, addr string, n int) []net.Conn {
	t.Helper()
	var holders []net.Conn
	for range n {
		holders = append(holders, dialFrom(t, from, addr))
	}
	// Each holder has been accepted once a later connection from the
	// same address is refused at once.
	if !closedSoon(dialFrom(t, from, addr), 2*time.Second) {
		t.Fatalf("connection %d in handshake from one address was not refused", n+1)
	}
	for _, c := range holders {
		if closedSoon(c, 10*time.Millisecond) {
			t.Fatal("a holder within the per-address bound was closed")
		}
	}
	return holders
}

// TestPendingRosterBehindOneAddress: with ten sources configured, one
// address may hold twenty connections in handshake, so a whole roster
// behind one NAT reconnecting at once (as after a daemon restart) is
// never refused, while another address still gets in.
func TestPendingRosterBehindOneAddress(t *testing.T) {
	var srcs []config.Source
	for i := range 10 {
		srcs = append(srcs, config.Source{Name: fmt.Sprintf("s%d", i)})
	}
	cfg := fastConfig(srcs...)
	cfg.HandshakeTimeout = 10 * time.Second
	ln := listen(t)
	_, r := startManager(t, sources.Options{Config: cfg, Listener: ln})
	addr := ln.Addr().String()
	holders := holdPending(t, "127.0.0.1", addr, 20)
	for _, c := range holders {
		_ = c.Close()
	}
	// All ten connect at once from one address: each holds a place
	// until its hello, and none is refused.
	var fakes []*fakePeer
	for range srcs {
		fakes = append(fakes, newFake(t, dialFrom(t, "127.0.0.3", addr)))
	}
	for i, f := range fakes {
		f.hello(peerwire.ProtocolVersion, srcs[i].Name)
	}
	for i, f := range fakes {
		if code := f.status(); code != peerwire.StatusSucceeded {
			t.Fatalf("source %s: status %d", srcs[i].Name, code)
		}
		f.established()
	}
	r.waitFor("ten sessions", fakeTimeout, func(evs []sources.Event) bool {
		n := 0
		for _, s := range srcs {
			n += len(ups(evs, s.Name))
		}
		return n == len(srcs)
	})
}

// TestStalledQueueFreesSlot: a consumer that stops draining the event
// queue makes a session fail with ErrQueueFull, and its SessionDown can
// then not be queued. The source's slot is still released within
// sources.LifecycleWait, so the next connection of the source is
// established instead of waiting for the consumer; the dropped events are
// counted and flagged on the source's next queued event; and the
// application (Apply) still sees every session end.
func TestStalledQueueFreesSlot(t *testing.T) {
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.EventQueue = 1
	ln := listen(t)
	var applyMu sync.Mutex
	applied := map[string]int{}
	apply := func(ev sources.Event) error {
		applyMu.Lock()
		defer applyMu.Unlock()
		applied[fmt.Sprintf("%T", ev.Body)]++
		return nil
	}
	m, err := sources.Start(context.Background(), sources.Options{Config: cfg, Listener: ln, Apply: apply})
	if err != nil {
		t.Fatal(err)
	}
	// The consumer takes SessionUp, then stops.
	stall, resume := make(chan struct{}), make(chan struct{})
	var evs []sources.Event
	var evMu sync.Mutex
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range m.Events() {
			evMu.Lock()
			evs = append(evs, ev)
			n := len(evs)
			evMu.Unlock()
			if n == 1 {
				close(stall)
				<-resume
			}
		}
	}()
	var resumed sync.Once
	resumeAll := func() { resumed.Do(func() { close(resume) }) }
	defer func() {
		resumeAll()
		_ = m.Close()
		<-done
	}()
	addr := ln.Addr().String()
	f := connectFake(t, addr, "a")
	f.established()
	<-stall
	f.define(1, inDef)                         // fills the queue
	f.update(inDef, 1, "2001:db8::", 1)        // cannot be queued
	if got := f.expectClose(); len(got) != 0 { // no acknowledgement
		t.Fatalf("daemon sent %v", got)
	}
	ended := time.Now()
	// While its SessionDown waits for room, the closed session is no
	// longer reported up.
	waitStatus(t, m, "a", "closed session not up", func(st sources.SourceStatus) bool {
		return !st.Up && st.Session == 1
	})
	// The next connection gets the slot within the lifecycle bound.
	f2 := connectFake(t, addr, "a")
	waited := time.Since(ended)
	// Its SessionUp waits for room: the session is not reported, neither
	// up nor by its number, before the application could have seen it.
	if st := status(t, m, "a"); st.Up || st.Session != 1 {
		t.Fatalf("status %+v while session 2's SessionUp waits, want session 1, not up", st)
	}
	if bound := sources.LifecycleWait(cfg) + time.Second; waited > bound {
		t.Fatalf("next session established %v after the stalled one ended, bound %v", waited, bound)
	}
	t.Logf("next session established %v after the stalled one ended (lifecycle wait %v)", waited,
		sources.LifecycleWait(cfg))
	// Its SessionUp cannot be queued either: it ends before it runs.
	if got := f2.expectClose(); len(got) != 0 {
		t.Fatalf("a session whose SessionUp was not queued sent %v", got)
	}
	st := status(t, m, "a")
	if st.Up || st.Gaps != 2 || st.Session != 1 {
		t.Fatalf("status %+v, want session 1 not up with 2 dropped lifecycle events", st)
	}
	applyMu.Lock()
	if applied["peersession.SessionUp"] != 1 || applied["peersession.SessionDown"] != 1 {
		t.Fatalf("applied %v: want the queued session's up and down only", applied)
	}
	applyMu.Unlock()
	// Once the consumer drains again, the next session is queued with
	// the gap flagged.
	resumeAll()
	f3 := connectFake(t, addr, "a")
	f3.established()
	deadline := time.Now().Add(fakeTimeout)
	for {
		evMu.Lock()
		got := append([]sources.Event(nil), evs...)
		evMu.Unlock()
		if u := ups(got, "a"); len(u) == 2 {
			if !u[1].Gap {
				t.Fatalf("session after dropped events not flagged: %+v", u[1])
			}
			checkLifecycle(t, got)
			if st := status(t, m, "a"); !st.Up || st.Session != u[1].Session {
				t.Fatalf("status %+v, want the queued session %d up", st, u[1].Session)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no second session queued\n%s", describe(got))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestReconnectCyclesBounded runs many reconnect cycles that end badly:
// malformed input mid-teach, a source that goes silent until the idle
// timeout, and a teach interrupted before its finished reply. Retained
// state stays bounded: the store holds at most one entry per key and the
// last complete snapshot's keys once one finishes, goroutines return to
// their level, and the heap does not grow with the number of cycles.
func TestReconnectCyclesBounded(t *testing.T) {
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.HealthTimeout, cfg.MaxSourceEntries = time.Minute, 256
	store, err := snapshot.New(snapshot.OptionsFrom(cfg))
	if err != nil {
		t.Fatal(err)
	}
	ln := listen(t)
	addr := ln.Addr().String()
	m, err := sources.Start(context.Background(), sources.Options{Config: cfg, Listener: ln, Apply: store.Apply})
	if err != nil {
		t.Fatal(err)
	}
	// Drain without keeping the events: a recorder's log would grow with
	// the cycles.
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for range m.Events() {
		}
	}()
	defer func() {
		_ = m.Close()
		<-drained
	}()
	heap := func() uint64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}
	cycle := func(i int) {
		f := connectFake(t, addr, "a")
		f.established()
		f.define(1, inDef)
		// 16 keys from a window that shifts each cycle.
		for j := range 16 {
			f.update(inDef, peermsg.UpdateID(j+1), fmt.Sprintf("2001:db8::%x", (i*5+j)%64), uint32(i+1))
		}
		f.expectAck(16)
		switch i % 4 {
		case 0:
			f.send([]byte{0xff, 0xff, 0xff}) // an unknown message class
			f.expectClose()
		case 1:
			// Silent: the daemon gives up after the idle timeout.
			f.expectClose()
		case 2:
			_ = f.conn.Close() // interrupted teach
		default:
			f.control(peerwire.ControlResyncFinished)
			f.expect(peerwire.ClassControl, peerwire.ControlResyncConfirm)
			r := waitBeating(t, store, "a", "finished and settled", func(r snapshot.SourceReport) bool {
				return r.Synced && r.SettleUntil.IsZero()
			}, f)
			if r.Entries != 16 {
				t.Fatalf("cycle %d: %d entries after a finished snapshot of 16", i, r.Entries)
			}
			_ = f.conn.Close()
		}
		waitSource(t, store, "a", "disconnected", inState(snapshot.Disconnected))
	}
	for i := range 8 {
		cycle(i)
	}
	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	goroutines, before := runtime.NumGoroutine(), heap()
	const cycles = 80
	for i := 8; i < 8+cycles; i++ {
		cycle(i)
		if r, _ := store.Source("a"); r.Entries > 64 {
			t.Fatalf("cycle %d: %d entries, more than the 64 keys ever sent", i, r.Entries)
		}
	}
	time.Sleep(50 * time.Millisecond)
	after := heap()
	if g := runtime.NumGoroutine(); g > goroutines+4 {
		t.Fatalf("goroutines grew from %d to %d over %d cycles", goroutines, g, cycles)
	}
	if after > before+512<<10 {
		t.Fatalf("heap grew from %d to %d bytes over %d cycles", before, after, cycles)
	}
	t.Logf("%d cycles: goroutines %d, heap %d -> %d bytes", cycles, goroutines, before, after)
}

// TestMaintenanceDoesNotStarveSessions runs the heaviest store and
// publisher work next to a healthy session: source b teaches n keys that
// all expire at once, the publisher's first ready pass reevaluates every
// key, and the store expires them all, while source a keeps sending
// updates. a's updates are acknowledged and the daemon's heartbeats keep
// coming within bounds far below HAProxy's timeouts: expiry and
// publication hold the store only briefly at a time.
func TestMaintenanceDoesNotStarveSessions(t *testing.T) {
	const n = 20000
	cfg := fastConfig(config.Source{Name: "a"}, config.Source{Name: "b"})
	cfg.IdleTimeout = 10 * time.Second // b stops talking after its teach
	cfg.HealthTimeout, cfg.MaxSourceEntries = time.Minute, n
	store, err := snapshot.New(snapshot.OptionsFrom(cfg))
	if err != nil {
		t.Fatal(err)
	}
	out, err := output.NewStore([]output.Table{
		{Name: "t_out", Kind: output.KindAggregate, Expiry: 30000},
	}, output.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var m *sources.Manager
	pub, err := publish.New(publish.Options{
		Snapshot: store, Output: out, Routes: []publish.Route{{Input: "t_in", Output: "t_out"}},
		Status: func() []sources.SourceStatus { return m.Status() },
	})
	if err != nil {
		t.Fatal(err)
	}
	ln := listen(t)
	m, err = sources.Start(context.Background(), sources.Options{Config: cfg, Listener: ln, Apply: pub.Apply})
	if err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for range m.Events() {
		}
	}()
	stop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Go(func() { pub.Run(stop) })
	bg.Go(func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				store.Expire()
			}
		}
	})
	defer func() {
		close(stop)
		bg.Wait()
		_ = m.Close()
		<-drained
	}()
	addr := ln.Addr().String()

	a := connectFake(t, addr, "a")
	a.teachAll(nil)
	// b's teach: n keys whose entries live 3 s, sent in one go.
	short := inDef
	short.Expiry = 3000
	b := connectFake(t, addr, "b")
	b.established()
	b.define(1, short)
	var batch []byte
	for i := range n {
		var k peermsg.Key
		k[0], k[1] = 0x20, 0x01
		k[14], k[15] = byte(i>>8), byte(i)
		k[13] = byte(i >> 16)
		batch, err = peermsg.AppendUpdate(batch, short, peermsg.Update{
			ID: peermsg.UpdateID(i + 1), ExplicitID: true, Key: k,
			Values: []peermsg.Value{
				{Type: peermsg.DataHTTPReqCnt, Uint: 3},
				{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 5, Curr: 3}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	finished, err := peerwire.AppendFrame(nil, peerwire.ClassControl, peerwire.ControlResyncFinished, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, b.conn) }() // b's acks and heartbeats
	b.send(append(batch, finished...))
	waitSource(t, store, "b", "taught", func(r snapshot.SourceReport) bool { return r.Synced && r.Entries == n })
	taught := time.Now()

	// a sends an update every 10 ms until b's entries are gone and the
	// publisher has passed over them.
	var acks, gaps []time.Duration
	lastFrame := time.Now()
	id := peermsg.UpdateID(0)
	for time.Since(taught) < 4*time.Second {
		id++
		a.update(inDef, id, "2001:db8:ffff::1", uint32(id))
		sent := time.Now()
		for {
			fr, err := a.frame(fakeTimeout)
			if err != nil {
				t.Fatalf("a: %v", err)
			}
			now := time.Now()
			gaps = append(gaps, now.Sub(lastFrame))
			lastFrame = now
			if fr.Class != peerwire.ClassStickTable || fr.Type != peerwire.StickTableAck {
				continue
			}
			if _, upd, err := peermsg.DecodeAck(fr.Body); err == nil && upd == id {
				acks = append(acks, now.Sub(sent))
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r, _ := store.Source("b"); r.Entries != 0 {
		t.Fatalf("b still holds %d entries", r.Entries)
	}
	st := pub.Stats()
	maxAck, maxGap := slices.Max(acks), slices.Max(gaps)
	t.Logf("%d updates from a: ack latency max %v; longest silence from the daemon %v; publisher max pass %v, "+
		"evaluations %d", len(acks), maxAck, maxGap, st.MaxPass, st.Evaluations)
	if st.Evaluations < n {
		t.Fatalf("the publisher evaluated %d keys, fewer than b's %d", st.Evaluations, n)
	}
	// HAProxy's own peer timeout is 5 s and its heartbeat 3 s; the
	// configured heartbeat here is 50 ms.
	if maxAck > time.Second || maxGap > time.Second {
		t.Fatalf("a's session stalled: ack latency up to %v, silence up to %v", maxAck, maxGap)
	}
}
