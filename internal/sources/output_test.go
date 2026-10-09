package sources_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// The fake configuration's output tables.
var (
	outCfg = []config.Output{
		{Name: "t_out", Kind: output.KindAggregate, Expire: 30 * time.Second},
		{Name: "t_meta", Kind: output.KindMetadata, Expire: 2 * time.Second},
	}
	aggDef  = output.Definition("t_out", 30000)
	metaDef = output.Definition("t_meta", 2000)
)

// outputManager starts a manager for inbound source "a" with the output
// tables and store, which may hold entries already.
func outputManager(t *testing.T, store *output.Store) (*sources.Manager, *recorder, string) {
	t.Helper()
	return refreshingManager(t, store, 0)
}

// refreshingManager is outputManager with sources.Options.OutputRefresh.
func refreshingManager(t *testing.T, store *output.Store, refresh time.Duration) (*sources.Manager, *recorder, string) {
	t.Helper()
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.Outputs = outCfg
	ln := listen(t)
	m, r := startManager(t, sources.Options{Config: cfg, Listener: ln, Output: store, OutputRefresh: refresh})
	return m, r, ln.Addr().String()
}

func newStore(t *testing.T) *output.Store {
	t.Helper()
	cfg := config.Config{Outputs: outCfg}
	s, err := output.NewStore(cfg.OutputTables(), output.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// daemonMsg is one decoded message from the daemon, as the source's
// side of the session sees it: the daemon's table IDs are remote IDs.
type daemonMsg struct {
	frame peerwire.Frame
	msg   peermsg.Message
}

// readDaemon decodes the daemon's next non-heartbeat messages until stop
// holds for the last one.
func readDaemon(f *fakePeer, in *peermsg.Inbound, stop func(daemonMsg) bool) []daemonMsg {
	f.t.Helper()
	var out []daemonMsg
	for {
		fr, err := f.nonHeartbeat(fakeTimeout)
		if err != nil {
			f.t.Fatalf("reading the daemon after %d messages: %v", len(out), err)
		}
		msg, err := in.Decode(fr, time.Now())
		if err != nil {
			f.t.Fatalf("daemon message %v: %v", fr, err)
		}
		dm := daemonMsg{fr, msg}
		out = append(out, dm)
		if stop(dm) {
			return out
		}
	}
}

// summarize renders definitions as "def NAME/ID", aggregate updates as
// "upd NAME ID KEY VALUES", lease markers as "mark NAME ID EPOCH" (after
// checking that the deadline is live and the lifetime within the lease
// bound), revocations as "revoke NAME ID", and other messages by type.
func summarize(t *testing.T, msgs []daemonMsg) []string {
	t.Helper()
	var out []string
	for _, m := range msgs {
		switch v := m.msg.(type) {
		case peermsg.DefinitionMessage:
			if !slices.Equal(v.Definition.Fields, aggDef.Fields) || v.Definition.KeyType != peermsg.KeyTypeIPv6 {
				t.Errorf("daemon announced %v", v.Definition)
			}
			out = append(out, fmt.Sprintf("def %s/%d", v.Definition.Name, v.ID))
		case peermsg.UpdateMessage:
			a := v.Update.Values[0].Array
			if v.Table == metaDef.Name {
				out = append(out, summarizeMarker(t, v))
				continue
			}
			if !v.Update.ExplicitID || v.Update.Timed {
				t.Errorf("update %+v: want explicit and untimed", v.Update)
			}
			out = append(out, fmt.Sprintf("upd %s %d %v %v", v.Table, v.Update.ID, v.Update.Key, a))
		case peermsg.Control:
			out = append(out, fmt.Sprintf("ctl %d", v.Type))
		default:
			out = append(out, "other")
		}
	}
	return out
}

func summarizeMarker(t *testing.T, v peermsg.UpdateMessage) string {
	t.Helper()
	u, a := v.Update, v.Update.Values[0].Array
	if !u.ExplicitID || !u.Timed || u.Key != output.MetadataKey || u.Remaining > 2000 || u.Remaining == 0 ||
		a[0] != output.SchemaVersion || a[3] != 0 {
		t.Errorf("marker %+v: want an explicit timed update of :: within the lease bound", u)
	}
	if a[output.SlotGeneration] == 0 {
		if a[output.SlotDeadline] != 0 {
			t.Errorf("revocation %v carries a deadline", a)
		}
		return fmt.Sprintf("revoke %s %d", v.Table, u.ID)
	}
	if left := output.LeaseLeft(a[output.SlotDeadline], time.Now()); left > output.LeaseWindowMillis {
		t.Errorf("marker %v is not live: %d ms left", a, left)
	}
	return fmt.Sprintf("mark %s %d %d", v.Table, u.ID, a[output.SlotGeneration])
}

// TestOutputTeachAndLive checks what the daemon sends a source: nothing
// for an output table until the source announces a matching definition
// of it, then that table's definition and every entry; live changes with a
// definition only on table switches; a full teach per resync request;
// never an input table; explicit untimed aggregate update IDs; lease
// markers as explicit timed updates, only once every output table is
// taught and always after the values they certify, never taught from the
// store; and acknowledgements routed by the daemon's own table IDs even
// where the source's IDs collide with them.
func TestOutputTeachAndLive(t *testing.T) {
	store := newStore(t)
	k1, k2 := mustKey(t, "2001:db8:1::"), mustKey(t, "::ffff:192.0.2.1")
	if err := store.Set("t_out", k1, output.AggregateValues(5)); err != nil {
		t.Fatal(err)
	}
	m, r, addr := outputManager(t, store)
	f := connectFake(t, addr, "a")
	f.established()
	in := peermsg.NewInbound(8)
	isUpdate := func(m daemonMsg) bool { _, ok := m.msg.(peermsg.UpdateMessage); return ok }
	isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
	lease := func() {
		t.Helper()
		if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
	}
	// Every entry the session writes carries its generation.
	g := status(t, m, "a").Stats.Generation
	if g == 0 {
		t.Fatal("session without a generation")
	}
	mark := func(id int) string { return fmt.Sprintf("mark t_meta %d %d", id, g) }
	upd := func(id int, key string, rate int) string {
		return fmt.Sprintf("upd t_out %d %s [2 %d %d 0]", id, key, rate, g)
	}

	// Nothing is sent before the source announces a table, however much
	// is published or leased.
	if err := m.Publish("t_out", k2, output.AggregateValues(9)); err != nil {
		t.Fatal(err)
	}
	lease()
	// (Shorter than the fake configuration's 300 ms idle timeout.)
	if fr, err := f.nonHeartbeat(150 * time.Millisecond); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("daemon sent %v (%v) before the source announced any output table", fr, err)
	}
	f.control(peerwire.ControlHeartbeat)

	// The source announces its t_meta (its ID 3) first: the daemon
	// announces it back but writes no marker while t_out is untaught.
	f.define(3, metaDef)
	got := summarize(t, readDaemon(f, in, func(daemonMsg) bool { return true }))
	if want := []string{"def t_meta/2"}; !slices.Equal(got, want) {
		t.Fatalf("t_meta announced: sent %q, want %q", got, want)
	}
	if fr, err := f.nonHeartbeat(100 * time.Millisecond); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("daemon sent %v (%v) with t_out still untaught", fr, err)
	}
	f.control(peerwire.ControlHeartbeat)

	// The source announces its t_out (its ID 2): the daemon teaches that
	// table, then writes the lease after the values.
	lease()
	f.define(2, aggDef)
	got = summarize(t, readDaemon(f, in, isMeta))
	want := []string{
		"def t_out/1", upd(1, "2001:db8:1::", 5), upd(2, "::ffff:192.0.2.1", 9),
		"def t_meta/2", mark(1),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("t_out announced: sent %q, want %q", got, want)
	}
	// Re-announcing (as HAProxy does to switch tables) teaches nothing.
	f.define(2, aggDef)

	// Live: t_meta is selected, so switching to t_out needs a definition;
	// unchanged values send nothing, and a value alone writes no marker.
	if err := m.Publish("t_out", k1, output.AggregateValues(6)); err != nil {
		t.Fatal(err)
	}
	if err := m.Publish("t_out", k1, output.AggregateValues(6)); err != nil {
		t.Fatal(err)
	}
	got = summarize(t, readDaemon(f, in, isUpdate))
	if wantLive := []string{"def t_out/1", upd(3, "2001:db8:1::", 6)}; !slices.Equal(got, wantLive) {
		t.Fatalf("live switch sent %q, want %q", got, wantLive)
	}
	// A value and the lease that certifies it: the marker follows it.
	if err := m.Publish("t_out", k2, output.AggregateValues(10)); err != nil {
		t.Fatal(err)
	}
	lease()
	got = summarize(t, readDaemon(f, in, isMeta))
	want = []string{upd(4, "::ffff:192.0.2.1", 10), "def t_meta/2", mark(2)}
	if !slices.Equal(got, want) {
		t.Fatalf("value and lease sent %q, want %q", got, want)
	}

	// A resync request gets a full teach (in change order) with no
	// marker from the store, then "finished", and only then the lease
	// again.
	f.control(peerwire.ControlResyncRequest)
	got = summarize(t, readDaemon(f, in, isMeta))
	want = []string{
		"def t_out/1", upd(5, "2001:db8:1::", 6), upd(6, "::ffff:192.0.2.1", 10),
		"def t_meta/2", fmt.Sprintf("ctl %d", peerwire.ControlResyncFinished), mark(3),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("teach sent %q, want %q", got, want)
	}
	f.control(peerwire.ControlResyncConfirm)

	// Revocation is written at once.
	m.Revoke()
	got = summarize(t, readDaemon(f, in, isMeta))
	if want := []string{"revoke t_meta 4"}; !slices.Equal(got, want) {
		t.Fatalf("revocation sent %q, want %q", got, want)
	}

	// The source's IDs collide with the daemon's: its input t_in is its
	// ID 1 (the daemon's t_out), its copy of t_out its ID 2 (the daemon's
	// t_meta).
	f.define(1, inDef)
	f.update(inDef, 50, "2001:db8:9::", 7)
	ack := f.expect(peerwire.ClassStickTable, peerwire.StickTableAck)
	if id, upd, err := peermsg.DecodeAck(ack.Body); err != nil || id != 1 || upd != 50 {
		t.Fatalf("ack of the input update: table %d update %d %v", id, upd, err)
	}
	f.define(2, aggDef)
	f.update(aggDef, 900, "2001:db8:1::", 0) // the source's replayed copy
	ack = f.expect(peerwire.ClassStickTable, peerwire.StickTableAck)
	if id, upd, err := peermsg.DecodeAck(ack.Body); err != nil || id != 2 || upd != 900 {
		t.Fatalf("ack of the echoed output: table %d update %d %v", id, upd, err)
	}
	// The source acknowledges the daemon's t_out (its ID 1) and t_meta.
	sendAck := func(id peermsg.RemoteTableID, upd peermsg.UpdateID) {
		b, err := peermsg.AppendAck(nil, id, upd)
		if err != nil {
			t.Fatal(err)
		}
		f.send(b)
	}
	sendAck(1, 6)
	sendAck(2, 4)
	f.control(peerwire.ControlHeartbeat)
	deadline := time.Now().Add(fakeTimeout)
	for status(t, m, "a").Stats.AcksReceived < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("acks not processed: %+v", status(t, m, "a").Stats)
		}
		time.Sleep(5 * time.Millisecond)
	}
	st := status(t, m, "a").Stats
	wantOut := []peersession.OutputStats{
		{Table: "t_out", LocalID: 1, SourceID: 2, Sent: 6, LastSent: 6, Acked: true, LastAcked: 6},
		{Table: "t_meta", LocalID: 2, SourceID: 3, Sent: 4, LastSent: 4, Acked: true, LastAcked: 4},
	}
	if !slices.Equal(st.Outputs, wantOut) || st.EchoedUpdates != 1 || st.Teaches != 3 || st.TaughtUpdates != 4 ||
		st.OutputUpdates != 6 || st.Updates != 1 || st.Markers != 4 || st.Revocations != 1 ||
		st.LastDeadline != 0 || st.LastMarker.IsZero() {
		t.Fatalf("stats %+v", st)
	}
	evs := r.waitFor("input update", fakeTimeout, func(evs []sources.Event) bool {
		return count[peersession.EntryUpdated](evs, "a") == 1
	})
	for _, ev := range evs {
		switch b := ev.Body.(type) {
		case peersession.TableDefined:
			if b.Definition.Name != "t_in" || b.ID != 1 {
				t.Errorf("definition event %s/%d", b.Definition.Name, b.ID)
			}
		case peersession.EntryUpdated:
			if b.Table != "t_in" || b.ID != 1 || reqCnt(b) != 7 {
				t.Errorf("update event %s/%d %d", b.Table, b.ID, reqCnt(b))
			}
		}
	}
}

// TestOutputFailures covers acknowledgements and output definitions the
// daemon must refuse. A source whose table of an output's name stores
// anything else (an input schema, another gpt length, another expiry) gets
// no definition or entry of it before the session ends: stock HAProxy
// would apply them to that table.
func TestOutputFailures(t *testing.T) {
	ack := func(id peermsg.RemoteTableID, upd peermsg.UpdateID) []byte {
		b, err := peermsg.AppendAck(nil, id, upd)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	def := func(d peermsg.Definition) []byte {
		b, err := peermsg.AppendDefinition(nil, 3, d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	short := output.Definition("t_out", 30000)
	short.Fields = []peermsg.Field{{Type: peermsg.DataGPT, ArrayLen: 3}}
	cases := []struct {
		name     string
		announce bool // the source announces t_out first and reads its teach
		send     []byte
		want     error
	}{
		{"ack for an unannounced table", true, ack(3, 1), peersession.ErrProtocol},
		{"ack for an update never sent", true, ack(1, 2), peersession.ErrProtocol},
		{"ack for a table with nothing sent", true, ack(2, 1), peersession.ErrProtocol},
		{"ack before any teach", false, ack(1, 1), peersession.ErrProtocol},
		{"output table with fewer slots", false, def(short), peersession.ErrSchema},
		{"output table with another expiry", false, def(output.Definition("t_out", 60000)), peersession.ErrSchema},
		{"output name on an input-schema table", false, def(peermsg.Definition{
			Name: "t_out", KeyType: peermsg.KeyTypeIPv6, Expiry: 30000, Fields: inDef.Fields,
		}), peersession.ErrSchema},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			if err := store.Set("t_out", mustKey(t, "2001:db8::"), output.AggregateValues(1)); err != nil {
				t.Fatal(err)
			}
			_, r, addr := outputManager(t, store)
			f := connectFake(t, addr, "a")
			f.t = t
			f.established()
			if tc.announce {
				f.define(2, aggDef)
				f.expect(peerwire.ClassStickTable, peerwire.StickTableDefine)
				f.expect(peerwire.ClassStickTable, peerwire.StickTableUpdate)
			}
			f.send(tc.send)
			for _, fr := range f.expectClose() {
				if !tc.announce && fr.Class == peerwire.ClassStickTable {
					t.Errorf("daemon sent stick-table message %#02x for a table the source never matched", uint8(fr.Type))
				}
			}
			evs := r.waitFor("down", fakeTimeout, func(evs []sources.Event) bool { return len(downs(evs, "a")) == 1 })
			if err := downs(evs, "a")[0].Err; !errors.Is(err, tc.want) {
				t.Fatalf("ended with %v, want %v", err, tc.want)
			}
		})
	}
}

func TestPublishErrors(t *testing.T) {
	m, _, _ := inboundManager(t, "a")
	if err := m.Publish("t_out", mustKey(t, "::1"), output.AggregateValues(1)); !errors.Is(err, output.ErrInvalid) {
		t.Fatalf("publish without outputs: %v", err)
	}
	if err := m.SetLease(time.Now().Add(time.Second)); !errors.Is(err, output.ErrInvalid) {
		t.Fatalf("lease without outputs: %v", err)
	}
	m.Revoke()
	m, _, _ = outputManager(t, nil)
	k := mustKey(t, "2001:db8::")
	for name, publish := range map[string]func() error{
		"unknown table":  func() error { return m.Publish("t_in", k, output.AggregateValues(1)) },
		"wrong version":  func() error { return m.Publish("t_out", k, output.Values{1, 1}) },
		"reserved slot":  func() error { return m.Publish("t_out", k, output.Values{2, 1, 0, 1}) },
		"metadata table": func() error { return m.Publish("t_meta", output.MetadataKey, output.MarkerValues(1, 1)) },
		"past lease":     func() error { return m.SetLease(time.Now().Add(-time.Second)) },
		"long lease":     func() error { return m.SetLease(time.Now().Add(output.MaxLeaseLength + 50*time.Millisecond)) },
	} {
		if err := publish(); !errors.Is(err, output.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestStartRejectsMismatchedStore(t *testing.T) {
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.Outputs = outCfg
	for name, tables := range map[string][]output.Table{
		"fewer":  {{Name: "t_out", Kind: output.KindAggregate, Expiry: 30000}},
		"expiry": {{Name: "t_out", Kind: output.KindAggregate, Expiry: 1}, {Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000}},
		"kind":   {{Name: "t_out", Kind: output.KindMetadata, Expiry: 2000}, {Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000}},
		"order":  {{Name: "t_meta", Kind: output.KindMetadata, Expiry: 2000}, {Name: "t_out", Kind: output.KindAggregate, Expiry: 30000}},
	} {
		s, err := output.NewStore(tables, output.StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if m, err := sources.Start(t.Context(), sources.Options{Config: cfg, Listener: listen(t), Output: s}); err == nil {
			_ = m.Close()
			t.Errorf("%s: accepted", name)
		}
	}
	cfg.RequestResync = false
	if m, err := sources.Start(t.Context(), sources.Options{Config: cfg, Listener: listen(t)}); err == nil {
		_ = m.Close()
		t.Error("outputs without RequestResync: accepted")
	}
	cfg.RequestResync = true
	cfg.Outputs = []config.Output{{Name: "t_in", Kind: output.KindAggregate, Expire: time.Second}}
	if m, err := sources.Start(t.Context(), sources.Options{Config: cfg, Listener: listen(t)}); err == nil {
		_ = m.Close()
		t.Error("output named like an input table: accepted")
	}
}

// TestOutputRefresh checks the periodic refresh on the wire: once every
// output table is taught, the session re-sends every entry, unchanged
// ones included, under its generation within each refresh interval R,
// in slices spread over the interval rather than the whole output at
// one instant. Each slice switches to the aggregate table with its
// definition and is followed by the lease marker, never preceded by it;
// no slice exceeds the slice bound (1024 entries).
func TestOutputRefresh(t *testing.T) {
	const (
		refresh = 800 * time.Millisecond
		n       = 2500
		slice   = 1024
	)
	store := newStore(t)
	for i := range n {
		if err := store.Set("t_out", refreshKey(t, i), output.AggregateValues(uint32(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.Outputs = outCfg
	cfg.IdleTimeout = 30 * time.Second // the fake peer only reads
	ln := listen(t)
	m, _ := startManager(t, sources.Options{Config: cfg, Listener: ln, Output: store, OutputRefresh: refresh})
	f := connectFake(t, ln.Addr().String(), "a")
	f.established()
	in := peermsg.NewInbound(8)
	defer renewLease(t, store)()
	g := status(t, m, "a").Stats.Generation
	f.define(2, aggDef)
	f.define(3, metaDef)

	// Every message until 2.5 R after the teach, with when it arrived.
	type msg struct {
		at  time.Time
		dm  daemonMsg
		sum string // summarized on arrival, while a marker is live
		agg bool   // an aggregate update, u
		u   peermsg.UpdateMessage
	}
	var msgs []msg
	var taught time.Time
	for taught.IsZero() || time.Since(taught) < refresh*5/2 {
		fr, err := f.nonHeartbeat(fakeTimeout)
		if err != nil {
			t.Fatalf("after %d messages: %v", len(msgs), err)
		}
		dm, err := in.Decode(fr, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		u, isUpd := dm.(peermsg.UpdateMessage)
		agg := isUpd && u.Table == "t_out"
		d := daemonMsg{fr, dm}
		msgs = append(msgs, msg{time.Now(), d, summarize(t, []daemonMsg{d})[0], agg, u})
		if taught.IsZero() && isUpd && u.Table == "t_meta" {
			taught = time.Now() // the teach's marker
		}
	}
	// Split the stream into runs of aggregate updates; check what
	// surrounds each run and each key's sends.
	last := map[peermsg.Key]time.Time{}
	var maxGap time.Duration
	var runs []time.Time // when each refresh slice (run after the teach) began
	for i := 0; i < len(msgs); {
		if !msgs[i].agg {
			i++
			continue
		}
		j := i
		for j < len(msgs) && msgs[j].agg {
			u := msgs[j].u
			if gen := u.Update.Values[0].Array[output.SlotGeneration]; gen != g {
				t.Fatalf("update under generation %d, want %d", gen, g)
			}
			if prev, ok := last[u.Update.Key]; ok && msgs[j].at.Sub(prev) > maxGap {
				maxGap = msgs[j].at.Sub(prev)
			}
			last[u.Update.Key] = msgs[j].at
			j++
		}
		if before := msgs[i-1].sum; before != "def t_out/1" {
			t.Fatalf("run of updates preceded by %q", before)
		}
		if j+1 >= len(msgs) {
			break // the stream was cut in the middle of the last slice
		}
		after := []string{msgs[j].sum, msgs[j+1].sum}
		if after[0] != "def t_meta/2" || !strings.HasPrefix(after[1], "mark t_meta ") ||
			!strings.HasSuffix(after[1], fmt.Sprintf(" %d", g)) {
			t.Fatalf("run of updates followed by %q, want the marker", after)
		}
		if size := j - i; len(runs) > 0 || msgs[i].at.After(taught) {
			if size > slice {
				t.Fatalf("a refresh slice of %d updates, beyond %d", size, slice)
			}
			runs = append(runs, msgs[i].at)
		} else if size != n {
			t.Fatalf("teach sent %d of %d keys", size, n)
		}
		i = j
	}
	if len(last) != n {
		t.Fatalf("%d of %d keys sent", len(last), n)
	}
	for k, at := range last {
		if gap := msgs[len(msgs)-1].at.Sub(at); gap > refresh {
			t.Fatalf("key %v last sent %v before the end, beyond R = %v", k, gap, refresh)
		}
	}
	if maxGap > refresh {
		t.Fatalf("a key went %v between sends, beyond R = %v", maxGap, refresh)
	}
	// Passes start every R/2; each spreads 3 slices over 3R/8, so slices
	// arrive at least about R/8 · 1024/2500 apart, never together.
	for i := 1; i < len(runs); i++ {
		if gap := runs[i].Sub(runs[i-1]); gap < refresh/40 {
			t.Fatalf("slices %d and %d only %v apart", i-1, i, gap)
		}
	}
	st := status(t, m, "a").Stats
	if st.Refreshes < 3 || st.RefreshSlices < 9 || st.Teaches != 2 {
		t.Fatalf("stats %+v", st)
	}
	t.Logf("%d slices over %v, max gap %v (R %v); %d passes", len(runs), msgs[len(msgs)-1].at.Sub(taught), maxGap,
		refresh, st.Refreshes)
}

// refreshKey returns the IPv6 key 2001:db8::i.
func refreshKey(t *testing.T, i int) peermsg.Key {
	t.Helper()
	return mustKey(t, fmt.Sprintf("2001:db8::%x", i))
}

// retireFixture is a session taught k1 and k2 at rate 5 under generation
// g, with a live lease marker after them.
type retireFixture struct {
	m      *sources.Manager
	store  *output.Store
	f      *fakePeer
	in     *peermsg.Inbound
	g      uint32
	k1, k2 peermsg.Key
}

func newRetireFixture(t *testing.T) *retireFixture {
	t.Helper()
	x := &retireFixture{store: newStore(t), in: peermsg.NewInbound(8)}
	x.k1, x.k2 = mustKey(t, "2001:db8:1::"), mustKey(t, "2001:db8:2::")
	for _, k := range []peermsg.Key{x.k1, x.k2} {
		if err := x.store.Set("t_out", k, output.AggregateValues(5)); err != nil {
			t.Fatal(err)
		}
	}
	var addr string
	x.m, _, addr = outputManager(t, x.store)
	x.f = connectFake(t, addr, "a")
	x.f.established()
	x.lease(t)
	x.g = status(t, x.m, "a").Stats.Generation
	x.f.define(2, aggDef)
	x.f.define(3, metaDef)
	want := []string{
		"def t_out/1", fmt.Sprintf("upd t_out 1 2001:db8:1:: [2 5 %d 0]", x.g),
		fmt.Sprintf("upd t_out 2 2001:db8:2:: [2 5 %d 0]", x.g), "def t_meta/2", fmt.Sprintf("mark t_meta 1 %d", x.g),
	}
	if got := x.read(t); !slices.Equal(got, want) {
		t.Fatalf("teach sent %q, want %q", got, want)
	}
	return x
}

func (x *retireFixture) lease(t *testing.T) {
	t.Helper()
	if err := x.m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
		t.Fatal(err)
	}
}

// read returns what the daemon sends up to and including the next marker.
func (x *retireFixture) read(t *testing.T) []string {
	t.Helper()
	return summarize(t, readDaemon(x.f, x.in, func(m daemonMsg) bool {
		u, ok := m.msg.(peermsg.UpdateMessage)
		return ok && u.Table == "t_meta"
	}))
}

// TestOutputRetire checks what retiring a key costs a session. Retiring a
// key whose zero rate the session has sent (the publisher's ordinary
// retirement) sends nothing and keeps the generation: HAProxy's copy is a
// certified zero, which decides as a missing key, and a later publication
// of the key is certified under the same generation. Withdrawing a key
// whose rate is not 0 makes the session switch to a new generation and
// re-send the remaining output under it before the next marker, never
// sending the withdrawn key again, so no later marker certifies the copy.
func TestOutputRetire(t *testing.T) {
	t.Run("zero sent", func(t *testing.T) {
		x := newRetireFixture(t)
		if err := x.store.Set("t_out", x.k2, output.AggregateValues(0)); err != nil {
			t.Fatal(err)
		}
		x.lease(t)
		want := []string{
			"def t_out/1", fmt.Sprintf("upd t_out 3 2001:db8:2:: [2 0 %d 0]", x.g), "def t_meta/2",
			fmt.Sprintf("mark t_meta 2 %d", x.g),
		}
		if got := x.read(t); !slices.Equal(got, want) {
			t.Fatalf("zero sent %q, want %q", got, want)
		}
		if err := x.m.Retire("t_out", x.k2); err != nil {
			t.Fatal(err)
		}
		// Only the next lease follows: no re-send, same generation.
		x.lease(t)
		want = []string{fmt.Sprintf("mark t_meta 3 %d", x.g)}
		if got := x.read(t); !slices.Equal(got, want) {
			t.Fatalf("after Retire sent %q, want %q", got, want)
		}
		if st := status(t, x.m, "a").Stats; st.Generation != x.g || st.Rotations != 0 {
			t.Fatalf("after Retire: generation %d -> %d, %d rotations", x.g, st.Generation, st.Rotations)
		}
		// Published again, the key is sent and certified as before.
		if err := x.store.Set("t_out", x.k2, output.AggregateValues(7)); err != nil {
			t.Fatal(err)
		}
		x.lease(t)
		want = []string{
			"def t_out/1", fmt.Sprintf("upd t_out 4 2001:db8:2:: [2 7 %d 0]", x.g), "def t_meta/2",
			fmt.Sprintf("mark t_meta 4 %d", x.g),
		}
		if got := x.read(t); !slices.Equal(got, want) {
			t.Fatalf("republished %q, want %q", got, want)
		}
	})
	t.Run("withdrawn", func(t *testing.T) {
		x := newRetireFixture(t)
		if err := x.m.Retire("t_out", x.k2); err != nil {
			t.Fatal(err)
		}
		got := x.read(t)
		st := status(t, x.m, "a").Stats
		g2 := st.Generation
		want := []string{
			"def t_out/1", fmt.Sprintf("upd t_out 3 2001:db8:1:: [2 5 %d 0]", g2), "def t_meta/2",
			fmt.Sprintf("mark t_meta 2 %d", g2),
		}
		if g2 == x.g || st.Rotations != 1 || !slices.Equal(got, want) {
			t.Fatalf("after Retire (generation %d -> %d, %d rotations) sent %q, want %q", x.g, g2, st.Rotations, got,
				want)
		}
	})
}

// TestOutputRetireUnsent checks a stalled session that has not read a
// key's zero when the publisher retires it: its source may still hold the
// key's earlier, non-zero rate under the session's generation, so the
// session rotates its generation before its next marker, as for a
// withdrawal, and never sends the key again.
func TestOutputRetireUnsent(t *testing.T) {
	store := newStore(t)
	k := mustKey(t, "2001:db8:ffff::")
	if err := store.Set("t_out", k, output.AggregateValues(5000)); err != nil {
		t.Fatal(err)
	}
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.Outputs = outCfg
	cfg.IdleTimeout = 30 * time.Second
	ln := smallBuffers{listen(t)}
	m, _ := startManager(t, sources.Options{Config: cfg, Listener: ln, Output: store, OutputRefresh: -1})
	f := connectFake(t, ln.Addr().String(), "a")
	if tc, ok := f.conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}
	f.established()
	in := peermsg.NewInbound(8)
	isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
	if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
		t.Fatal(err)
	}
	f.define(2, aggDef)
	f.define(3, metaDef)
	readDaemon(f, in, isMeta)
	g := status(t, m, "a").Stats.Generation
	// The source stops reading until the session defers its output.
	for round := uint32(1); status(t, m, "a").Stats.OutDeferred == 0; round++ {
		if round > 50 {
			t.Fatal("no output deferred")
		}
		for i := range 2000 {
			if err := store.Set("t_out", mustKey(t, fmt.Sprintf("2001:db8:%x::", i+1)), output.AggregateValues(round)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Behind the stall, k decays to 0 and retires.
	if err := store.Set("t_out", k, output.AggregateValues(0)); err != nil {
		t.Fatal(err)
	}
	if err := m.Retire("t_out", k); err != nil {
		t.Fatal(err)
	}
	renewing, renewed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(renewed)
		for {
			select {
			case <-renewing:
				return
			case <-time.After(200 * time.Millisecond):
				_ = m.SetLease(time.Now().Add(output.MaxLeaseLength))
			}
		}
	}()
	defer func() { close(renewing); <-renewed }()
	var g2 uint32
	sentK := false
	readDaemon(f, in, func(dm daemonMsg) bool {
		u, ok := dm.msg.(peermsg.UpdateMessage)
		if !ok {
			return false
		}
		a := u.Update.Values[0].Array
		if u.Table == "t_out" && u.Update.Key == k && a[output.SlotGeneration] != g {
			sentK = true
		}
		if u.Table == "t_meta" && a[output.SlotGeneration] != g && a[output.SlotGeneration] != 0 {
			g2 = a[output.SlotGeneration]
			return true
		}
		return false
	})
	if st := status(t, m, "a").Stats; st.Rotations != 1 || st.Generation != g2 || sentK {
		t.Fatalf("after the stall: generation %d -> %d (marker %d), %d rotations, retired key re-sent %v", g,
			st.Generation, g2, st.Rotations, sentK)
	}
}

// smallBuffers shrinks the kernel send buffer of every accepted
// connection, so that a source that stops reading backs the daemon's
// writes up at once.
type smallBuffers struct{ net.Listener }

func (l smallBuffers) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetWriteBuffer(4096)
	}
	return c, err
}

// TestOutputBacklog checks a source that stops reading: the session keeps
// reading and accepting its input, defers output once more than
// peersession.SoftBacklog bytes wait, so its queue stays bounded however
// much is published, and once the source reads again it receives each
// key's latest value (superseded values coalesced) and then a marker.
func TestOutputBacklog(t *testing.T) {
	store := newStore(t)
	cfg := fastConfig(config.Source{Name: "a"})
	cfg.Outputs = outCfg
	cfg.IdleTimeout = 30 * time.Second // the writer's deadline per write
	ln := smallBuffers{listen(t)}
	m, r := startManager(t, sources.Options{Config: cfg, Listener: ln, Output: store, OutputRefresh: -1})
	f := connectFake(t, ln.Addr().String(), "a")
	if tc, ok := f.conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}
	f.established()
	in := peermsg.NewInbound(8)
	isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
	if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
		t.Fatal(err)
	}
	f.define(2, aggDef)
	f.define(3, metaDef)
	readDaemon(f, in, isMeta)
	f.define(1, inDef) // selects t_in for the updates below

	const keys = 2000
	ks := make([]peermsg.Key, keys)
	for i := range ks {
		ks[i] = mustKey(t, fmt.Sprintf("2001:db8:%x::", i+1))
	}
	// The source stops reading but keeps sending input.
	rounds, sentUpdates, deferredAt := 0, 0, 0
	var st peersession.Stats
	for deadline := time.Now().Add(20 * time.Second); ; {
		rounds++
		for _, k := range ks {
			if err := store.Set("t_out", k, output.AggregateValues(uint32(rounds))); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
		sentUpdates++
		f.update(inDef, peermsg.UpdateID(sentUpdates), "2001:db8::", uint32(sentUpdates))
		time.Sleep(20 * time.Millisecond)
		st = status(t, m, "a").Stats
		if st.OutDeferred > 0 && deferredAt == 0 {
			deferredAt = rounds
		}
		// Ten more rounds once deferred, within the writer's deadline.
		if deferredAt > 0 && rounds >= deferredAt+10 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no output deferred after %d rounds: %+v", rounds, st)
		}
	}
	// One round is at most every key once: about 30 bytes each.
	if bound := int64(peersession.SoftBacklog + 2*keys*40); st.MaxOutQueued > bound {
		t.Errorf("queue reached %d bytes, bound %d", st.MaxOutQueued, bound)
	}
	r.waitFor("input read during the backlog", fakeTimeout, func(evs []sources.Event) bool {
		return count[peersession.EntryUpdated](evs, "a") == sentUpdates
	})
	t.Logf("%d rounds of %d keys published, deferred from round %d; queue %d bytes (max %d); %d input updates "+
		"accepted", rounds, keys, deferredAt, st.OutQueued, st.MaxOutQueued, sentUpdates)

	// The source reads again: every key's latest value arrives, then a
	// marker certifying it. The publisher keeps renewing meanwhile.
	renewing := make(chan struct{})
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		for {
			select {
			case <-renewing:
				return
			case <-time.After(200 * time.Millisecond):
				_ = m.SetLease(time.Now().Add(output.MaxLeaseLength))
			}
		}
	}()
	defer func() { close(renewing); <-renewed }()
	latest := map[peermsg.Key]uint32{}
	updates := 0
	readDaemon(f, in, func(dm daemonMsg) bool {
		u, ok := dm.msg.(peermsg.UpdateMessage)
		if !ok {
			return false
		}
		if u.Table == "t_out" {
			updates++
			latest[u.Update.Key] = u.Update.Values[0].Array[output.SlotRate]
			return false
		}
		if len(latest) < keys {
			return false
		}
		for _, v := range latest {
			if v != uint32(rounds) {
				return false
			}
		}
		return true
	})
	if updates >= rounds*keys {
		t.Errorf("%d updates for %d rounds of %d keys: nothing coalesced", updates, rounds, keys)
	}
	t.Logf("after the backlog: %d updates carried %d rounds of %d keys", updates, rounds, keys)
	if st := status(t, m, "a"); !st.Up || st.Session != 1 {
		t.Fatalf("session did not survive the backlog: %+v", st)
	}
}

// TestLiveMarkerStat checks Stats.LiveMarker, which tells shutdown whether
// a session's source may hold authority: false before any marker, true
// once a lease marker is written, true while a later revocation waits
// behind a backlog, false once the revocation is written, and never true
// without a metadata table, where no marker is ever written.
func TestLiveMarkerStat(t *testing.T) {
	t.Run("metadata", func(t *testing.T) {
		store := newStore(t)
		m, _, addr := outputManager(t, store)
		f := connectFake(t, addr, "a")
		f.established()
		in := peermsg.NewInbound(8)
		isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
		f.define(2, aggDef)
		f.define(3, metaDef)
		readDaemon(f, in, func(dm daemonMsg) bool {
			d, ok := dm.msg.(peermsg.DefinitionMessage)
			return ok && d.Definition.Name == "t_meta"
		})
		if st := status(t, m, "a").Stats; st.LiveMarker || st.Markers != 0 {
			t.Fatalf("before any lease: %+v", st)
		}
		if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
		readDaemon(f, in, isMeta)
		waitStat(t, m, "lease marker", func(st peersession.Stats) bool { return st.LiveMarker && st.Markers == 1 })
		m.Revoke()
		readDaemon(f, in, isMeta)
		waitStat(t, m, "revocation", func(st peersession.Stats) bool { return !st.LiveMarker && st.Revocations == 1 })
	})
	t.Run("revocation behind a backlog", func(t *testing.T) {
		store := newStore(t)
		cfg := fastConfig(config.Source{Name: "a"})
		cfg.Outputs = outCfg
		cfg.IdleTimeout = 30 * time.Second
		ln := smallBuffers{listen(t)}
		m, _ := startManager(t, sources.Options{Config: cfg, Listener: ln, Output: store, OutputRefresh: -1})
		f := connectFake(t, ln.Addr().String(), "a")
		if tc, ok := f.conn.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(4096)
		}
		f.established()
		in := peermsg.NewInbound(8)
		isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
		if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
		f.define(2, aggDef)
		f.define(3, metaDef)
		readDaemon(f, in, isMeta)
		waitStat(t, m, "lease marker", func(st peersession.Stats) bool { return st.LiveMarker })
		// The source stops reading; output piles up ahead of the
		// revocation.
		for i := range 4000 {
			if err := store.Set("t_out", mustKey(t, fmt.Sprintf("2001:db8:%x::", i+1)), output.AggregateValues(1)); err != nil {
				t.Fatal(err)
			}
		}
		waitStat(t, m, "backlog", func(st peersession.Stats) bool { return st.OutQueued > 0 })
		m.Revoke()
		time.Sleep(100 * time.Millisecond)
		if st := status(t, m, "a").Stats; !st.LiveMarker {
			t.Fatalf("revocation not written yet, but LiveMarker false: %+v", st)
		}
		// The source reads again: once the revocation is written the
		// marker is withdrawn.
		readDaemon(f, in, func(dm daemonMsg) bool {
			u, ok := dm.msg.(peermsg.UpdateMessage)
			return ok && u.Table == "t_meta" && u.Update.Values[0].Array[output.SlotGeneration] == 0
		})
		waitStat(t, m, "revocation written", func(st peersession.Stats) bool { return !st.LiveMarker })
	})
	t.Run("no metadata table", func(t *testing.T) {
		cfg := config.Config{Outputs: outCfg[:1]}
		store, err := output.NewStore(cfg.OutputTables(), output.StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		c := fastConfig(config.Source{Name: "a"})
		c.Outputs = outCfg[:1]
		ln := listen(t)
		m, _ := startManager(t, sources.Options{Config: c, Listener: ln, Output: store})
		f := connectFake(t, ln.Addr().String(), "a")
		f.established()
		f.define(2, aggDef)
		in := peermsg.NewInbound(8)
		readDaemon(f, in, func(dm daemonMsg) bool { _, ok := dm.msg.(peermsg.DefinitionMessage); return ok })
		for range 3 {
			if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
				t.Fatal(err)
			}
			m.Revoke()
		}
		f.control(peerwire.ControlHeartbeat)
		time.Sleep(50 * time.Millisecond)
		if st := status(t, m, "a").Stats; st.LiveMarker || st.Markers != 0 || st.Revocations != 0 {
			t.Fatalf("without a metadata table: %+v", st)
		}
	})
}

func waitStat(t *testing.T, m *sources.Manager, what string, pred func(peersession.Stats) bool) {
	t.Helper()
	for deadline := time.Now().Add(fakeTimeout); ; {
		st := status(t, m, "a").Stats
		if pred(st) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %+v", what, st)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestOutputRetireBatch checks that retiring many keys as one batch
// costs a session nothing when it has sent their zeros, and one
// generation rotation and one re-send, whatever the batch size, when the
// batch withdraws rates that are not 0.
func TestOutputRetireBatch(t *testing.T) {
	store := newStore(t)
	var ks []peermsg.Key
	for i := 1; i <= 100; i++ {
		k := mustKey(t, fmt.Sprintf("2001:db8:%x::", i))
		ks = append(ks, k)
		if err := store.Set("t_out", k, output.AggregateValues(5)); err != nil {
			t.Fatal(err)
		}
	}
	m, _, addr := outputManager(t, store)
	f := connectFake(t, addr, "a")
	f.established()
	in := peermsg.NewInbound(8)
	isMeta := func(m daemonMsg) bool { u, ok := m.msg.(peermsg.UpdateMessage); return ok && u.Table == "t_meta" }
	lease := func() {
		if err := m.SetLease(time.Now().Add(output.MaxLeaseLength)); err != nil {
			t.Fatal(err)
		}
	}
	lease()
	f.define(2, aggDef)
	f.define(3, metaDef)
	readDaemon(f, in, isMeta)
	updates := func(got []string) int {
		n := 0
		for _, g := range got {
			if strings.HasPrefix(g, "upd ") {
				n++
			}
		}
		return n
	}

	// 49 keys decay to 0, are sent, then retire together.
	for _, k := range ks[51:] {
		if err := store.Set("t_out", k, output.AggregateValues(0)); err != nil {
			t.Fatal(err)
		}
	}
	lease()
	if got := summarize(t, readDaemon(f, in, isMeta)); updates(got) != 49 {
		t.Fatalf("zeros sent %q", got)
	}
	if err := store.RetireBatch(map[string][]peermsg.Key{"t_out": ks[51:]}); err != nil {
		t.Fatal(err)
	}
	lease()
	if got := summarize(t, readDaemon(f, in, isMeta)); updates(got) != 0 {
		t.Fatalf("batch of 49 zeros re-sent %q", got)
	}
	if st := status(t, m, "a").Stats; st.Rotations != 0 {
		t.Fatalf("batch of 49 zeros: %d rotations", st.Rotations)
	}

	// 49 keys still at 5 are withdrawn together.
	if err := store.RetireBatch(map[string][]peermsg.Key{"t_out": ks[2:51]}); err != nil {
		t.Fatal(err)
	}
	got := summarize(t, readDaemon(f, in, isMeta))
	if st := status(t, m, "a").Stats; st.Rotations != 1 || updates(got) != 2 {
		t.Fatalf("batch of 49 withdrawals: %d rotations, re-sent %q", st.Rotations, got)
	}
	time.Sleep(50 * time.Millisecond)
	if st := status(t, m, "a").Stats; st.Rotations != 1 {
		t.Fatalf("%d rotations after the batch", st.Rotations)
	}
}
