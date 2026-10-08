package diag

import (
	"bufio"
	"io"
	"math"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
)

// ContentType is the media type of WriteMetrics' output: the Prometheus
// text exposition format, version 0.0.4.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// label is one metric label.
type label struct{ name, value string }

// sample is one series of a family.
type sample struct {
	labels []label
	value  float64
}

// family is one metric with its samples.
type family struct {
	name, help, typ string
	samples         []sample
}

// exposition accumulates families in output order.
type exposition struct{ fams []*family }

func (e *exposition) family(name, typ, help string) *family {
	f := &family{name: name, help: help, typ: typ}
	e.fams = append(e.fams, f)
	return f
}

func (f *family) add(v float64, labels ...label) {
	f.samples = append(f.samples, sample{labels: labels, value: v})
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func secs(d time.Duration) float64 { return d.Seconds() }

// escapeLabel escapes a label value for the text format.
var escapeLabel = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// escapeHelp escapes HELP text for the text format.
var escapeHelp = strings.NewReplacer(`\`, `\\`, "\n", `\n`)

func formatValue(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}

func (e *exposition) write(w io.Writer) error {
	bw := bufio.NewWriter(w)
	for _, f := range e.fams {
		if len(f.samples) == 0 {
			continue
		}
		_, _ = bw.WriteString("# HELP " + f.name + " " + escapeHelp.Replace(f.help) + "\n")
		_, _ = bw.WriteString("# TYPE " + f.name + " " + f.typ + "\n")
		for _, s := range f.samples {
			_, _ = bw.WriteString(f.name)
			if len(s.labels) > 0 {
				_ = bw.WriteByte('{')
				for i, l := range s.labels {
					if i > 0 {
						_ = bw.WriteByte(',')
					}
					_, _ = bw.WriteString(l.name + `="` + escapeLabel.Replace(l.value) + `"`)
				}
				_ = bw.WriteByte('}')
			}
			_, _ = bw.WriteString(" " + formatValue(s.value) + "\n")
		}
	}
	return bw.Flush()
}

// WriteMetrics writes every metric in the Prometheus text format.
func (c *Collector) WriteMetrics(w io.Writer) error {
	return c.metrics(c.read()).write(w)
}

func src(name string) label       { return label{"source", name} }
func reason(r string) label       { return label{"reason", r} }
func table(name string) label     { return label{"table", name} }
func stateLabel(s string) label   { return label{"state", s} }
func kindLabel(kind string) label { return label{"kind", kind} }

// states are every snapshot state, for one-hot series.
var states = []snapshot.State{snapshot.Disconnected, snapshot.Syncing, snapshot.Ready, snapshot.Degraded}

func (c *Collector) metrics(v view) *exposition {
	e := &exposition{}
	cfg := c.opts.Config
	st := c.status(v)

	e.family("htad_build_info", "gauge", "Build information; the value is always 1.").
		add(1, label{"go_version", runtime.Version()})
	e.family("htad_start_time_seconds", "gauge", "Process start time, Unix seconds.").
		add(float64(c.start.UnixNano()) / 1e9)
	e.family("htad_live", "gauge", "1 while the maintenance loop runs (process liveness).").add(b2f(st.Live))
	c.processMetrics(e)

	e.family("htad_config_max_source_entries", "gauge", "Configured max_source_entries.").
		add(float64(cfg.MaxSourceEntries))
	e.family("htad_config_max_published_keys", "gauge", "Configured max_published_keys.").
		add(float64(cfg.MaxPublishedKeys))
	e.family("htad_event_queue_depth", "gauge", "Session events waiting in the event queue.").
		add(float64(v.depth))
	e.family("htad_event_queue_capacity", "gauge", "Capacity of the event queue (event_queue).").
		add(float64(v.capacity))
	ref := e.family("htad_inbound_refused_total", "counter",
		"Inbound connections refused before they claimed a source, by reason.")
	for _, r := range RefusedReasons() {
		ref.add(float64(st.InboundRefused[r]), reason(string(r)))
	}
	if st.CertificateNotAfter != nil {
		e.family("htad_tls_certificate_not_after_seconds", "gauge",
			"When this daemon's TLS certificate chain expires, Unix seconds; replace it before then.").
			add(float64(st.CertificateNotAfter.Unix()))
	}
	e.family("htad_roster_ready", "gauge", "1 while every configured source is Ready (global source completeness).").
		add(b2f(v.roster.Ready))

	c.sourceMetrics(e, v, st)
	if st.Authority != nil {
		c.destinationMetrics(e, st)
		authorityMetrics(e, v, st.Authority)
	}
	return e
}

func (c *Collector) sourceMetrics(e *exposition, v view, st Status) {
	state := e.family("htad_source_state", "gauge", "1 for the source's current state, 0 for the others.")
	why := e.family("htad_source_reason", "gauge", "1 for the reason code of the source's state, 0 for the others.")
	up := e.family("htad_source_up", "gauge", "1 while the source has an established session.")
	synced := e.family("htad_source_synced", "gauge", "1 once the current session finished a complete resync.")
	healthy := e.family("htad_source_healthy", "gauge",
		"1 while the session read a message (heartbeats included) within the health timeout.")
	sessions := e.family("htad_source_sessions_total", "counter",
		"Sessions the source has had; increments once per (re)connection.")
	rxAge := e.family("htad_source_last_rx_age_seconds", "gauge",
		"Time since the session last read a message, heartbeats included (snapshot age).")
	sessAge := e.family("htad_source_session_age_seconds", "gauge", "Time since the current session came up.")
	entries := e.family("htad_source_entries", "gauge", "Unexpired snapshot entries retained for the source.")
	tEntries := e.family("htad_source_table_entries", "gauge", "Unexpired snapshot entries per input table.")
	tDefined := e.family("htad_source_table_defined", "gauge",
		"1 while the current session announced the input table with the configured schema.")
	tRejected := e.family("htad_source_table_rejected", "gauge",
		"1 while the input table's last definition was refused (schema mismatch).")
	updates := e.family("htad_source_updates_total", "counter",
		"Entry updates applied to the snapshot (accepted) or ignored as older than the stored value (stale).")
	expired := e.family("htad_source_expired_entries_total", "counter", "Snapshot entries removed by expiry.")
	decreases := e.family("htad_source_decreases_total", "counter",
		"Accepted updates that lowered a stored count (reset, recreation, or wrap).")
	released := e.family("htad_source_released_entries_total", "counter",
		"Entries of an earlier session released by reconciliation or at capacity.")
	lost := e.family("htad_source_lost_history_total", "counter",
		"Detected lost source history: entries absent from a later snapshot or recreated lower.")
	lostLeft := e.family("htad_source_lost_history_remaining_seconds", "gauge",
		"Time until detected lost history can no longer change a rate (the source is degraded until then).")
	rejected := e.family("htad_source_rejected_events_total", "counter",
		"Events the snapshot refused, and input tables a session rejected, by reason (schema = rejected schemas).")
	ends := e.family("htad_source_session_ends_total", "counter", "Session ends by reason.")
	failed := e.family("htad_source_failed_attempts_total", "counter",
		"Connections to or from the source that failed before becoming a session.")
	lastErr := e.family("htad_source_last_error", "gauge",
		"1 for the reason of the source's last failed attempt or session end, 0 for the others.")
	gaps := e.family("htad_source_lifecycle_gaps_total", "counter",
		"Session lifecycle events dropped because the event queue stayed full.")
	rx := e.family("htad_session_rx_messages_total", "counter", "Messages read in the current session.")
	sUpdates := e.family("htad_session_updates_total", "counter", "Entry updates read in the current session.")
	resyncs := e.family("htad_session_resync_requests_total", "counter",
		"Resync requests sent in the current session.")

	for i, s := range st.Sources {
		rep := v.roster.Sources[i]
		ss := v.statuses[s.Name]
		n := src(s.Name)
		for _, x := range states {
			state.add(b2f(rep.State == x), n, stateLabel(x.String()))
		}
		for _, x := range snapshot.Causes() {
			why.add(b2f(rep.Cause == x), n, reason(string(x)))
		}
		up.add(b2f(s.Up), n)
		synced.add(b2f(s.Synced), n)
		healthy.add(b2f(s.Healthy), n)
		sessions.add(float64(s.Session), n)
		if s.LastRxAgeMS != nil {
			rxAge.add(float64(*s.LastRxAgeMS)/1e3, n)
		}
		if s.SessionAgeMS != nil {
			sessAge.add(float64(*s.SessionAgeMS)/1e3, n)
		}
		entries.add(float64(s.Entries), n)
		for _, t := range rep.Tables {
			tEntries.add(float64(t.Entries), n, table(t.Name))
			tDefined.add(b2f(t.Defined), n, table(t.Name))
			tRejected.add(b2f(t.Rejected != nil), n, table(t.Name))
		}
		updates.add(float64(rep.Accepted), n, label{"result", "accepted"})
		updates.add(float64(rep.Stale), n, label{"result", "stale"})
		expired.add(float64(rep.Expired), n)
		decreases.add(float64(rep.Decreases), n)
		released.add(float64(rep.Released), n)
		lost.add(float64(rep.Loss.Absent), n, kindLabel("absent"))
		lost.add(float64(rep.Loss.Recreated), n, kindLabel("recreated"))
		lostLeft.add(math.Max(0, rep.Loss.RateUntil.Sub(v.now).Seconds()), n)
		for _, r := range RejectReasons() {
			rejected.add(float64(s.Rejected[r]), n, reason(string(r)))
		}
		for _, r := range EndReasons() {
			if r != EndNone {
				ends.add(float64(s.SessionEnds[r]), n, reason(string(r)))
			}
		}
		failed.add(float64(s.FailedAttempts), n)
		last := EndNone
		if s.LastError != nil {
			last = s.LastError.Reason
		}
		for _, r := range EndReasons() {
			lastErr.add(b2f(last == r), n, reason(string(r)))
		}
		gaps.add(float64(s.Gaps), n)
		if ss.Up {
			rx.add(float64(ss.Stats.RxMessages), n)
			sUpdates.add(float64(ss.Stats.Updates), n)
			resyncs.add(float64(ss.Stats.ResyncRequests), n)
		}
	}
}

func (c *Collector) destinationMetrics(e *exposition, st Status) {
	ready := e.family("htad_destination_ready", "gauge",
		"1 while the destination receives current publication (per-destination publication readiness).")
	why := e.family("htad_destination_reason", "gauge",
		"1 for the reason code of the destination's readiness, 0 for the others.")
	left := e.family("htad_destination_lease_remaining_seconds", "gauge",
		"What the last live lease marker written to the destination has left; HAProxy's authority ends then.")
	lag := e.family("htad_destination_publication_lag_seconds", "gauge",
		"Age of the data the destination's last live marker certifies (absent without one).")
	taught := e.family("htad_destination_tables_taught", "gauge",
		"Output tables the destination announced; output is sent only for those.")
	queued := e.family("htad_destination_output_queued_bytes", "gauge", "Output bytes waiting to be written.")
	peak := e.family("htad_destination_output_queued_max_bytes", "gauge",
		"Most output bytes that waited in the current session.")
	deferred := e.family("htad_destination_output_deferred_total", "counter",
		"Backlogs during which output was deferred in the current session.")
	markers := e.family("htad_destination_markers_total", "counter",
		"Lease markers written in the current session, revocations included.")
	revs := e.family("htad_destination_revocations_total", "counter",
		"Revocation markers written in the current session.")
	outUpdates := e.family("htad_destination_output_updates_total", "counter",
		"Aggregate entry updates sent in the current session.")
	for _, s := range st.Sources {
		d, n := s.Destination, src(s.Name)
		ready.add(b2f(d.Ready), n)
		for _, r := range DestReasons() {
			why.add(b2f(d.Reason == r), n, reason(string(r)))
		}
		left.add(float64(d.LeaseRemainingMS)/1e3, n)
		if d.PublicationLagMS != nil {
			lag.add(float64(*d.PublicationLagMS)/1e3, n)
		}
		taught.add(float64(d.TablesTaught), n)
		queued.add(float64(d.OutputQueuedBytes), n)
		peak.add(float64(d.MaxOutputQueuedBytes), n)
		deferred.add(float64(d.Deferred), n)
		markers.add(float64(d.Markers), n)
		revs.add(float64(d.Revocations), n)
		outUpdates.add(float64(d.OutputUpdates), n)
	}
}

func authorityMetrics(e *exposition, v view, a *Authority) {
	p := v.pub
	e.family("htad_authority_leased", "gauge", "1 while the publisher holds the aggregate lease.").add(b2f(a.Leased))
	why := e.family("htad_authority_reason", "gauge", "1 for the reason code of the authority decision.")
	for _, r := range publish.Reasons() {
		why.add(b2f(a.Reason == r), reason(string(r)))
	}
	e.family("htad_authority_lease_seconds", "gauge", "Configured lease length.").add(secs(p.Lease))
	e.family("htad_authority_lease_remaining_seconds", "gauge", "What the current lease has left; 0 when not leased.").
		add(float64(a.LeaseRemainingMS) / 1e3)
	if a.LastLeaseAgeMS != nil {
		e.family("htad_authority_last_lease_age_seconds", "gauge", "Time since the last lease's data was current.").
			add(float64(*a.LastLeaseAgeMS) / 1e3)
	}
	counters := []struct {
		name, help string
		v          uint64
	}{
		{"htad_publish_passes_total", "Publisher evaluation passes.", p.Passes},
		{"htad_publish_evaluations_total", "Key evaluations.", p.Evaluations},
		{"htad_publish_leases_total", "Leases granted or renewed.", p.Leases},
		{"htad_publish_revocations_total", "Leases revoked.", p.Revocations},
		{"htad_publish_lease_errors_total", "Leases refused because a pass outlasted the lease.", p.LeaseErrors},
		{"htad_publish_incomplete_total", "Passes abandoned on an incomplete view.", p.Incomplete},
		{
			"htad_publish_capacity_failures_total",
			"Passes that withheld authority at the published key capacity.", p.Capacity,
		},
		{"htad_publish_overflows_total", "Times a key's rate started saturating the output slot.", p.Overflows},
		{"htad_publish_retired_total", "Keys retired from the output.", p.Retired},
		{"htad_publish_errors_total", "Keys that could not be evaluated.", p.Errors},
	}
	for _, x := range counters {
		e.family(x.name, "counter", x.help).add(float64(x.v))
	}
	e.family("htad_publish_last_pass_seconds", "gauge", "Duration of the last pass.").add(secs(p.LastPass))
	e.family("htad_publish_max_pass_seconds", "gauge", "Longest pass so far.").add(secs(p.MaxPass))
	e.family("htad_published_keys", "gauge", "Keys in the aggregate output.").add(float64(p.Published))
	e.family("htad_published_keys_saturated", "gauge", "Published keys saturated at the slot maximum.").
		add(float64(p.Saturated))
	e.family("htad_published_keys_uncertain", "gauge", "Published keys whose rate was uncertain.").
		add(float64(p.Uncertain))
}

// runtimeSamples are the runtime/metrics read for process metrics.
var runtimeSamples = []struct{ name, metric, typ, help string }{
	{"htad_go_goroutines", "/sched/goroutines:goroutines", "gauge", "Live goroutines."},
	{"htad_go_heap_objects_bytes", "/memory/classes/heap/objects:bytes", "gauge", "Heap memory in live and unswept objects."},
	{"htad_go_memory_total_bytes", "/memory/classes/total:bytes", "gauge", "Memory mapped by the Go runtime."},
	{"htad_go_gc_cycles_total", "/gc/cycles/total:gc-cycles", "counter", "Completed GC cycles."},
}

func (c *Collector) processMetrics(e *exposition) {
	ss := make([]metrics.Sample, len(runtimeSamples))
	for i, r := range runtimeSamples {
		ss[i].Name = r.metric
	}
	metrics.Read(ss)
	for i, r := range runtimeSamples {
		var v float64
		switch ss[i].Value.Kind() {
		case metrics.KindUint64:
			v = float64(ss[i].Value.Uint64())
		case metrics.KindFloat64:
			v = ss[i].Value.Float64()
		default:
			continue // not supported by this runtime
		}
		e.family(r.name, r.typ, r.help).add(v)
	}
	p := readProcess()
	if p.ok {
		e.family("htad_process_cpu_seconds_total", "counter", "User and system CPU time.").add(p.cpu)
		e.family("htad_process_resident_memory_bytes", "gauge", "Resident set size.").add(p.rss)
		e.family("htad_process_open_fds", "gauge", "Open file descriptors.").add(p.fds)
		e.family("htad_process_max_fds", "gauge", "File descriptor limit.").add(p.maxFDs)
	}
}

// Series counts per scope, for SeriesBound. TestSeriesBound checks them
// against the output with every optional series present.
const (
	fixedSeries       = 13 // build, start, live, config (2), queue (2), roster, certificate, process (4)
	perSourceFixed    = 4 + 7 + 2 + 3 + 2 + 1 + 1 + 1 + 3
	perSourceTable    = 3
	perDestFixed      = 1 + 1 + 1 + 7
	authorityFixed    = 1 + 1 + 1 + 1 + 10 + 2 + 3
	maxRuntimeSamples = 4
)

// SeriesBound returns the most series WriteMetrics can write for cfg,
// counting the TLS certificate series. It depends only on the configured
// sources, input tables, and whether an aggregate output exists, never on
// traffic, keys, or sessions.
func SeriesBound(cfg config.Config) int {
	s, t := len(cfg.Sources), len(cfg.Tables)
	perSource := perSourceFixed + len(snapshot.Causes()) + len(RejectReasons()) + 2*len(EndReasons()) - 1
	n := fixedSeries + maxRuntimeSamples + len(RefusedReasons()) + s*(perSource+perSourceTable*t)
	for _, o := range cfg.Outputs {
		if o.Kind == output.KindAggregate {
			n += s*(perDestFixed+len(DestReasons())) + authorityFixed + len(publish.Reasons())
			break
		}
	}
	return n
}
