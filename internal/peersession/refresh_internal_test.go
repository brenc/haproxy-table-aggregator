package peersession

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
)

// TestRefreshSliceBounds checks the static bounds of the refresh
// schedule: a slice stays well under the soft backlog, slices of a pass
// are due evenly over the pacing span from the pass start, and two
// consecutive passes leave at most 7R/8 between visits of one entry,
// whatever the store's size, in every pass.
func TestRefreshSliceBounds(t *testing.T) {
	if refreshSlice*output.MaxUpdateLen > SoftBacklog/4 {
		t.Fatalf("a slice of %d updates may take %d bytes, too close to the %d soft backlog", refreshSlice,
			refreshSlice*output.MaxUpdateLen, SoftBacklog)
	}
	const r = 200 * time.Second
	start := time.Unix(1000, 0)
	span := refreshPeriod(r) * refreshPaceNum / refreshPaceDen
	if refreshPeriod(r)+span > r*7/8 {
		t.Fatalf("period %v + pacing span %v exceed 7R/8", refreshPeriod(r), span)
	}
	for _, total := range []int{0, 1, refreshSlice, refreshSlice + 1, 250000, 440000, output.MaxMaxKeys} {
		prev := start
		for sent := 0; sent < total; sent += refreshSlice {
			due := sliceDue(start, r, sent, total)
			if due.Before(prev) || !due.Before(start.Add(span)) {
				t.Fatalf("total %d: slice after %d due at %v, want in [%v, %v)", total, sent, due.Sub(start),
					prev.Sub(start), span)
			}
			if sent > 0 {
				if gap, want := due.Sub(prev), span*refreshSlice/time.Duration(total); gap < want-time.Millisecond {
					t.Fatalf("total %d: slices %v apart, want about %v", total, gap, want)
				}
			}
			prev = due
		}
	}
}

// sent is one message a session wrote, as its source decodes it.
type sent struct {
	marker bool
	key    peermsg.Key
	gen    uint32
	rate   uint32
}

// drain decodes what c queued since the last call, taking it from the
// queue as its writer would.
func drain(t *testing.T, c *Conn, in *peermsg.Inbound) []sent {
	t.Helper()
	q := c.wq
	q.mu.Lock()
	data := bytes.Clone(q.buf[q.off:])
	q.buf, q.off = q.buf[:0], 0
	q.mu.Unlock()
	q.queued.Store(0)
	dec, err := peerwire.NewDecoder(peerwire.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	var out []sent
	for len(data) > 0 || dec.Buffered() > 0 {
		n := min(len(data), dec.Free())
		if err := dec.Feed(data[:n]); err != nil {
			t.Fatal(err)
		}
		data = data[n:]
		for {
			f, err := dec.NextFrame()
			if errors.Is(err, peerwire.ErrNeedMore) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			m, err := in.Decode(f, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if u, ok := m.(peermsg.UpdateMessage); ok {
				a := u.Update.Values[0].Array
				out = append(out, sent{
					marker: u.Table == "t_meta", key: u.Update.Key, gen: a[output.SlotGeneration],
					rate: a[output.SlotRate],
				})
			}
		}
		if len(data) == 0 {
			break
		}
	}
	return out
}

// TestRefreshSchedule drives a session's refresh on a simulated clock,
// as Run does (refresh, then publish), over several refresh intervals,
// with a change, a zero-rate retirement, and a withdrawal (rotation) in
// the middle of passes. It checks the new rule: every entry is re-sent
// under the current generation within R (here at most 7R/8 plus one
// step) of its previous send, from the teach and from the rotation on; a
// pass is spread over slices of at most refreshSlice entries, never the
// whole output at one instant; each slice's values precede the marker
// written after them; a retired key is never sent again; and a rotation
// re-sends everything once and restarts the schedule.
func TestRefreshSchedule(t *testing.T) {
	const (
		n    = 2500
		r    = 60 * time.Second
		step = 100 * time.Millisecond
	)
	store, err := output.NewStore([]output.Table{
		{Name: "t_out", Kind: output.KindAggregate, Expiry: 180000},
		{Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000},
	}, output.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]peermsg.Key, n)
	for i := range keys {
		var a [16]byte
		a[0], a[1], a[14], a[15] = 0x20, 0x01, byte(i>>8), byte(i)
		if keys[i], err = peermsg.KeyFromAddr(netip.AddrFrom16(a)); err != nil {
			t.Fatal(err)
		}
		if err = store.Set("t_out", keys[i], output.AggregateValues(uint32(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	a, b := net.Pipe()
	defer func() { _ = a.Close(); _ = b.Close() }()
	c, err := NewConn(a, Options{
		LocalPeer: "agg", Heartbeat: time.Second, IdleTimeout: 5 * time.Second, HandshakeTimeout: time.Second,
		MaxTables: 8, RequestResync: true, Output: store, Generation: 7, Refresh: r,
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.opts.Refresh != r {
		t.Fatalf("refresh %v", c.opts.Refresh)
	}
	for _, o := range c.outs {
		o.ready = true
	}
	// A queue without a writer goroutine: drain takes what is queued.
	c.wq = &sendQueue{wake: make(chan struct{}, 1)}
	ctx := context.Background()
	in := peermsg.NewInbound(8)
	lease := func() {
		if err := store.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
	}
	lease()

	// The teach.
	now := time.Now()
	if err := c.resend(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := c.publish(ctx); err != nil {
		t.Fatal(err)
	}
	msgs := drain(t, c, in)
	if len(msgs) != n+1 || !msgs[n].marker {
		t.Fatalf("teach sent %d messages", len(msgs))
	}
	last := map[peermsg.Key]time.Time{}
	for _, m := range msgs[:n] {
		last[m.key] = now
	}
	gen := c.gen
	var maxGap time.Duration
	retired := map[peermsg.Key]bool{}
	bigSteps, slices := 0, 0
	// run advances the simulated clock by steps until until, as Run
	// does: a refresh slice when due, then publish; and checks each
	// step's output.
	run := func(until time.Time) {
		t.Helper()
		for ; now.Before(until); now = now.Add(step) {
			lease()
			if err := c.refresh(ctx, now); err != nil {
				t.Fatal(err)
			}
			if err := c.publish(ctx); err != nil {
				t.Fatal(err)
			}
			msgs := drain(t, c, in)
			if len(msgs) == 0 {
				continue
			}
			if !msgs[len(msgs)-1].marker {
				t.Fatalf("step at %v: values without a marker after them", now)
			}
			updates, rotated := 0, 0
			for _, m := range msgs[:len(msgs)-1] {
				if m.marker {
					t.Fatalf("step at %v: a marker before values of the same step", now)
				}
				if retired[m.key] {
					t.Fatalf("retired key %v sent again", m.key)
				}
				switch m.gen {
				case gen:
					updates++
					if gap := now.Sub(last[m.key]); gap > maxGap {
						maxGap = gap
					}
					last[m.key] = now
				case c.gen:
					rotated++ // the rotation's re-send, after any slice
				default:
					t.Fatalf("sent under generation %d, session at %d (was %d)", m.gen, c.gen, gen)
				}
			}
			if c.gen != gen {
				if rotated != len(last) {
					t.Fatalf("rotation re-sent %d of %d keys", rotated, len(last))
				}
				gen = c.gen
				for k := range last {
					last[k] = now
				}
			} else if rotated != 0 {
				t.Fatalf("%d updates under a generation the session never had", rotated)
			}
			if updates > refreshSlice {
				bigSteps++
			}
			if updates > 0 {
				slices++
			}
		}
	}
	start := now
	run(start.Add(r + r/4)) // the first pass and part of the second
	// Passes start at R/2 and R; each sends 3 slices paced over 3R/8.
	if st := c.Stats(); st.Refreshes != 1 || st.RefreshSlices != 5 {
		t.Fatalf("after %v: %d passes, %d slices", r+r/4, st.Refreshes, st.RefreshSlices)
	}
	// Mid-pass (the second pass started at R and has sent two of its
	// three slices): change one key the walk has not reached yet, and
	// publish a zero for another.
	zero := keys[n-2]
	if err := store.Set("t_out", keys[n-1], output.AggregateValues(9999)); err != nil {
		t.Fatal(err)
	}
	if err := store.Set("t_out", zero, output.AggregateValues(0)); err != nil {
		t.Fatal(err)
	}
	run(now.Add(step))
	// The zero is sent (by publish); retiring it costs no rotation.
	if err := store.RetireBatch(map[string][]peermsg.Key{"t_out": {zero}}); err != nil {
		t.Fatal(err)
	}
	retired[zero] = true
	delete(last, zero)
	run(start.Add(3 * r))
	if c.rotations.Load() != 0 {
		t.Fatal("a sent zero's retirement rotated the generation")
	}
	// Withdraw a non-zero key in the middle of a pass: the session
	// rotates, re-sends everything once, and restarts the schedule.
	for c.pass.cur == nil {
		run(now.Add(step))
	}
	withdrawn := keys[n/2]
	if err := store.RetireBatch(map[string][]peermsg.Key{"t_out": {withdrawn}}); err != nil {
		t.Fatal(err)
	}
	retired[withdrawn] = true
	delete(last, withdrawn)
	// resend restarts the schedule from the real clock.
	now = time.Now()
	run(now.Add(step))
	if c.rotations.Load() != 1 || c.pass.cur != nil {
		t.Fatalf("withdrawal: %d rotations, pass open %v", c.rotations.Load(), c.pass.cur != nil)
	}
	if due := c.refreshAt.Sub(now); due < refreshPeriod(r)-time.Second || due > refreshPeriod(r) {
		t.Fatalf("after the rotation the next pass is due in %v, want %v", due, refreshPeriod(r))
	}
	run(now.Add(2 * r))
	for k, at := range last {
		if gap := now.Sub(at); gap > r {
			t.Fatalf("key %v last sent %v ago", k, gap)
		}
	}
	if maxGap > r*7/8+step {
		t.Fatalf("an entry went %v between sends, beyond 7R/8 = %v", maxGap, r*7/8)
	}
	if bigSteps != 0 {
		t.Fatalf("%d steps sent more than a slice", bigSteps)
	}
	st := c.Stats()
	t.Logf("max gap %v (R %v); %d passes, %d slices, %d rotations", maxGap, r, st.Refreshes, st.RefreshSlices,
		st.Rotations)
	if st.Refreshes != 8 {
		t.Fatalf("%d passes, want 5 before the rotation and 3 after", st.Refreshes)
	}
}
