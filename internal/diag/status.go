package diag

import (
	"bytes"
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// MaxDetail bounds every free-text detail in the status document, in
// bytes.
const MaxDetail = 256

// MaxStatusBytes bounds the encoded status document. A configuration
// with many long table names could exceed it with every source's table
// details, which are then omitted (Status.TablesOmitted).
const MaxStatusBytes = 4 << 20

// Status is the status document: the three readiness states and what
// explains them. Durations are milliseconds; times are wall-clock RFC
// 3339. Omitted optional values were unknown or not applicable.
type Status struct {
	Time      time.Time `json:"time"`
	StartTime time.Time `json:"start_time"`
	// Live is process liveness (see the package documentation).
	Live bool `json:"live"`
	// RosterReady is global source completeness: every source Ready.
	RosterReady bool `json:"roster_ready"`
	// Authority is the publisher's state, absent without aggregate
	// outputs.
	Authority *Authority `json:"authority,omitempty"`
	// Tables are the configured input tables, in configuration order.
	Tables []string `json:"tables"`
	// TablesOmitted reports that per-source table details were dropped
	// to keep the document within MaxStatusBytes.
	TablesOmitted bool           `json:"tables_omitted,omitempty"`
	Sources       []SourceStatus `json:"sources"`
	EventQueue    Queue          `json:"event_queue"`
	// InboundRefused counts inbound connections refused before they
	// claimed a source, by reason (only reasons that occurred).
	InboundRefused map[Reason]uint64 `json:"inbound_refused,omitempty"`
	Limits         Limits            `json:"limits"`
	// CertificateNotAfter is when this daemon's certificate chain
	// expires (absent in plaintext mode); replace it before then.
	CertificateNotAfter *time.Time `json:"certificate_not_after,omitempty"`
}

// Authority is the publisher's authority decision.
type Authority struct {
	Leased bool `json:"leased"`
	// Reason is a publish.Reason.
	Reason publish.Reason `json:"reason"`
	// Since is when Leased last changed.
	Since *time.Time `json:"since,omitempty"`
	// LeaseMS is the configured lease; LeaseRemainingMS what the last
	// lease has left (0 when not leased).
	LeaseMS          int64 `json:"lease_ms"`
	LeaseRemainingMS int64 `json:"lease_remaining_ms"`
	// LastLeaseAgeMS is how long ago the last lease's data was current.
	LastLeaseAgeMS *int64 `json:"last_lease_age_ms,omitempty"`
	PublishedKeys  int    `json:"published_keys"`
	SaturatedKeys  int    `json:"saturated_keys"`
	UncertainKeys  int    `json:"uncertain_keys"`
	// CapacityFailures counts passes that withheld authority at the
	// published key capacity.
	CapacityFailures uint64  `json:"capacity_failures"`
	Leases           uint64  `json:"leases"`
	Revocations      uint64  `json:"revocations"`
	LeaseErrors      uint64  `json:"lease_errors"`
	Passes           uint64  `json:"passes"`
	LastPassMS       float64 `json:"last_pass_ms"`
	MaxPassMS        float64 `json:"max_pass_ms"`
}

// SourceStatus is one source, which is also one destination.
type SourceStatus struct {
	Name string `json:"name"`
	// State and Reason are the snapshot state and its snapshot.Cause;
	// Detail explains it, truncated to MaxDetail.
	State  string         `json:"state"`
	Reason snapshot.Cause `json:"reason"`
	Detail string         `json:"detail,omitempty"`
	// Session counts the sessions delivered so far (the current or
	// last one's number).
	Session   uint64 `json:"session"`
	Up        bool   `json:"up"`
	Direction string `json:"direction,omitempty"`
	Synced    bool   `json:"synced"`
	Healthy   bool   `json:"healthy"`
	// LastRxAgeMS is how long ago the session last read a message
	// (heartbeats included); SessionAgeMS how long the session is up.
	LastRxAgeMS  *int64 `json:"last_rx_age_ms,omitempty"`
	SessionAgeMS *int64 `json:"session_age_ms,omitempty"`
	// Entries counts retained unexpired entries; MaxEntries is
	// max_source_entries.
	Entries    int           `json:"entries"`
	MaxEntries int           `json:"max_entries"`
	Tables     []TableStatus `json:"tables,omitempty"`
	Counters   Counters      `json:"counters"`
	Loss       *Loss         `json:"lost_history,omitempty"`
	// SessionEnds and Rejected count session ends and refused events by
	// reason (only reasons that occurred).
	SessionEnds map[Reason]uint64 `json:"session_ends,omitempty"`
	Rejected    map[Reason]uint64 `json:"rejected,omitempty"`
	// FailedAttempts counts connections that ended before a session.
	FailedAttempts uint64 `json:"failed_attempts"`
	// LastError is why the last attempt or session failed.
	LastError *Error `json:"last_error,omitempty"`
	// Gaps counts lifecycle events dropped at a full event queue.
	Gaps        uint64       `json:"lifecycle_gaps"`
	Destination *Destination `json:"destination,omitempty"`
}

// TableStatus is one input table of one source.
type TableStatus struct {
	Name     string `json:"name"`
	Defined  bool   `json:"defined"`
	Entries  int    `json:"entries"`
	Rejected bool   `json:"rejected,omitempty"`
}

// Counters are a source's snapshot counters (snapshot.SourceReport).
type Counters struct {
	Accepted  uint64 `json:"accepted"`
	Refused   uint64 `json:"refused"`
	Stale     uint64 `json:"stale"`
	Expired   uint64 `json:"expired"`
	Decreases uint64 `json:"decreases"`
	Released  uint64 `json:"released"`
}

// Loss is a source's detected lost history.
type Loss struct {
	Absent    uint64 `json:"absent"`
	Recreated uint64 `json:"recreated"`
	// RateCompleteInMS is how long until the lost history can no longer
	// change a rate; 0 once it cannot.
	RateCompleteInMS int64 `json:"rate_complete_in_ms"`
}

// Error is a classified error.
type Error struct {
	Reason Reason `json:"reason"`
	Detail string `json:"detail"`
}

// Destination is a source's publication readiness.
type Destination struct {
	Ready  bool   `json:"ready"`
	Reason Reason `json:"reason"`
	// LeaseRemainingMS is what the last live marker written has left.
	LeaseRemainingMS int64 `json:"lease_remaining_ms"`
	// PublicationLagMS is how old the data the last live marker
	// certifies is; absent without a live marker.
	PublicationLagMS *int64 `json:"publication_lag_ms,omitempty"`
	// TablesTaught counts the output tables the source announced, of
	// TablesTotal.
	TablesTaught int `json:"tables_taught"`
	TablesTotal  int `json:"tables_total"`
	// OutputQueuedBytes wait to be written; MaxOutputQueuedBytes is
	// the session's peak; Deferred counts backlogs.
	OutputQueuedBytes    int64  `json:"output_queued_bytes"`
	MaxOutputQueuedBytes int64  `json:"max_output_queued_bytes"`
	Deferred             uint64 `json:"deferred"`
	Markers              uint64 `json:"markers"`
	Revocations          uint64 `json:"revocations"`
	OutputUpdates        uint64 `json:"output_updates"`
}

// Queue is the event queue's occupancy.
type Queue struct {
	Depth    int `json:"depth"`
	Capacity int `json:"capacity"`
}

// Limits are the configured capacity bounds.
type Limits struct {
	MaxSourceEntries int `json:"max_source_entries"`
	MaxPublishedKeys int `json:"max_published_keys"`
	EventQueue       int `json:"event_queue"`
}

// view is one reading of every input, shared by the status document and
// the metrics.
type view struct {
	now time.Time
	// wall is the real clock's reading: the lease is set and judged on
	// it (output.Store.SetLease), whatever Options.Now is.
	wall     time.Time
	roster   snapshot.Roster
	statuses map[string]sources.SourceStatus
	pub      *publish.Stats
	refused  sources.Refused
	depth    int
	capacity int
}

func (c *Collector) read() view {
	v := view{statuses: map[string]sources.SourceStatus{}}
	if c.opts.Sources != nil {
		sts := c.opts.Sources()
		// Feed heartbeats first, as the publisher does, so that a quiet
		// healthy source does not read as unhealthy here.
		c.opts.Snapshot.ObserveStatus(sts)
		for _, st := range sts {
			v.statuses[st.Name] = st
		}
	}
	v.roster = c.opts.Snapshot.Roster()
	if c.opts.Publisher != nil {
		s := c.opts.Publisher.Stats()
		v.pub = &s
	}
	if c.opts.Refused != nil {
		v.refused = c.opts.Refused()
	}
	if c.opts.EventQueue != nil {
		v.depth, v.capacity = c.opts.EventQueue()
	}
	v.now, v.wall = c.opts.Now(), time.Now()
	return v
}

// leased reports whether the publisher holds a lease that has not run
// out: the publisher's own flag can trail a lease that lapsed because a
// pass outlasted it or passes stopped.
func (v view) leased() bool {
	return v.pub != nil && v.pub.Leased && v.wall.Before(v.pub.LastLease.Add(v.pub.Lease))
}

// authorityReason is the publisher's reason, or lease_error for a lease
// that ran out while the publisher still counted it held.
func (v view) authorityReason() publish.Reason {
	if v.pub.Leased && !v.leased() {
		return publish.ReasonLeaseError
	}
	return v.pub.Reason
}

// destination judges one source's publication readiness.
func (v view) destination(st sources.SourceStatus, outputs int) Destination {
	s := st.Stats
	d := Destination{
		TablesTotal: outputs, OutputQueuedBytes: s.OutQueued, MaxOutputQueuedBytes: s.MaxOutQueued,
		Deferred: s.OutDeferred, Markers: s.Markers, Revocations: s.Revocations, OutputUpdates: s.OutputUpdates,
	}
	for _, o := range s.Outputs {
		if o.SourceID != 0 {
			d.TablesTaught++
		}
	}
	live := st.Up && s.LiveMarker && !s.LeaseUntil.IsZero()
	if live {
		d.LeaseRemainingMS = max(0, s.LeaseUntil.Sub(v.now).Milliseconds())
		if v.pub != nil {
			lag := v.now.Sub(s.LeaseUntil.Add(-v.pub.Lease)).Milliseconds()
			d.PublicationLagMS = &lag
		}
	}
	switch {
	case !st.Up:
		d.Reason = DestNoSession
	case d.TablesTaught < outputs:
		d.Reason = DestNotTaught
	case !v.leased():
		d.Reason = DestRevoked
	case s.OutQueued > peersession.SoftBacklog:
		d.Reason = DestBacklog
	case s.LeaseUntil.IsZero():
		// No live marker written in this session yet (or the last one
		// was revoked): nothing has ever been certified to it.
		d.Reason = DestNoMarker
	case !live || !s.LeaseUntil.After(v.now):
		d.Reason = DestExpired
	default:
		d.Reason, d.Ready = DestReady, true
	}
	return d
}

// Status returns the status document now.
func (c *Collector) Status() Status {
	return c.status(c.read())
}

func (c *Collector) status(v view) Status {
	cfg := c.opts.Config
	s := Status{
		Time: v.now, StartTime: c.start, Live: c.Live(), RosterReady: v.roster.Ready,
		EventQueue: Queue{Depth: v.depth, Capacity: v.capacity},
		Limits: Limits{
			MaxSourceEntries: cfg.MaxSourceEntries, MaxPublishedKeys: cfg.MaxPublishedKeys, EventQueue: cfg.EventQueue,
		},
	}
	for _, t := range cfg.Tables {
		s.Tables = append(s.Tables, t.Name)
	}
	c.mu.Lock()
	na := c.opts.CertificateNotAfter
	c.mu.Unlock()
	if !na.IsZero() {
		s.CertificateNotAfter = &na
	}
	refused := map[Reason]uint64{
		RefusedPending: v.refused.Pending, RefusedTLS: v.refused.TLS, RefusedHello: v.refused.Hello,
		RefusedTimeout: v.refused.Timeout,
	}
	for r, n := range refused {
		if n > 0 {
			if s.InboundRefused == nil {
				s.InboundRefused = map[Reason]uint64{}
			}
			s.InboundRefused[r] = n
		}
	}
	if p := v.pub; p != nil {
		a := &Authority{
			Leased: v.leased(), Reason: v.authorityReason(), LeaseMS: p.Lease.Milliseconds(), PublishedKeys: p.Published,
			SaturatedKeys: p.Saturated, UncertainKeys: p.Uncertain, CapacityFailures: p.Capacity, Leases: p.Leases,
			Revocations: p.Revocations, LeaseErrors: p.LeaseErrors, Passes: p.Passes,
			LastPassMS: ms(p.LastPass), MaxPassMS: ms(p.MaxPass),
		}
		if !p.Since.IsZero() {
			since := p.Since
			a.Since = &since
		}
		if !p.LastLease.IsZero() {
			age := v.wall.Sub(p.LastLease).Milliseconds()
			a.LastLeaseAgeMS = &age
			if a.Leased {
				a.LeaseRemainingMS = max(0, p.LastLease.Add(p.Lease).Sub(v.wall).Milliseconds())
			}
		}
		s.Authority = a
	}
	for i, rep := range v.roster.Sources {
		s.Sources = append(s.Sources, c.sourceStatus(v, i, rep))
	}
	return s
}

func (c *Collector) sourceStatus(v view, i int, rep snapshot.SourceReport) SourceStatus {
	cfg := c.opts.Config
	st := v.statuses[rep.Name]
	out := SourceStatus{
		Name: rep.Name, State: rep.State.String(), Reason: rep.Cause, Detail: truncate(rep.Reason),
		Session: st.Session, Up: st.Up, Synced: rep.Synced, Healthy: rep.Healthy,
		Entries: rep.Entries, MaxEntries: cfg.MaxSourceEntries, FailedAttempts: st.FailedAttempts, Gaps: st.Gaps,
		Counters: Counters{
			Accepted: rep.Accepted, Refused: rep.Refused, Stale: rep.Stale, Expired: rep.Expired,
			Decreases: rep.Decreases, Released: rep.Released,
		},
	}
	if st.Up {
		out.Direction = st.Direction.String()
	}
	if rep.Up {
		if !rep.LastRx.IsZero() {
			age := v.now.Sub(rep.LastRx).Milliseconds()
			out.LastRxAgeMS = &age
		}
		if !rep.UpAt.IsZero() {
			age := v.now.Sub(rep.UpAt).Milliseconds()
			out.SessionAgeMS = &age
		}
	}
	for _, t := range rep.Tables {
		out.Tables = append(out.Tables, TableStatus{
			Name: t.Name, Defined: t.Defined, Entries: t.Entries, Rejected: t.Rejected != nil,
		})
	}
	if l := rep.Loss; l.Absent > 0 || l.Recreated > 0 {
		out.Loss = &Loss{
			Absent: l.Absent, Recreated: l.Recreated, RateCompleteInMS: max(0, l.RateUntil.Sub(v.now).Milliseconds()),
		}
	}
	if st.LastErr != nil {
		out.LastError = &Error{Reason: EndReason(st.LastErr), Detail: truncate(st.LastErr.Error())}
	}
	ends, rejects := c.counts(i)
	out.SessionEnds, out.Rejected = nonEmpty(ends), nonEmpty(rejects)
	if v.pub != nil {
		d := v.destination(st, len(cfg.Outputs))
		out.Destination = &d
	}
	return out
}

func nonEmpty(m map[Reason]uint64) map[Reason]uint64 {
	if len(m) == 0 {
		return nil
	}
	return m
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// truncate cuts s to at most MaxDetail bytes, on a rune boundary.
func truncate(s string) string {
	if len(s) <= MaxDetail {
		return s
	}
	const mark = "..."
	cut := MaxDetail - len(mark)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + mark
}

// MarshalStatus encodes s as indented JSON of at most MaxStatusBytes,
// dropping per-source table details if needed.
func MarshalStatus(s Status) ([]byte, error) {
	// Table details repeat every table name per source: skip encoding
	// them when the names alone would exceed the bound.
	names := 0
	for _, src := range s.Sources {
		for _, t := range src.Tables {
			names += len(t.Name)
		}
	}
	if names <= MaxStatusBytes {
		b, err := encode(s)
		if err != nil || len(b) <= MaxStatusBytes {
			return b, err
		}
	}
	s.TablesOmitted = true
	srcs := make([]SourceStatus, len(s.Sources))
	for i, src := range s.Sources {
		src.Tables = nil
		srcs[i] = src
	}
	s.Sources = srcs
	return encode(s)
}

func encode(s Status) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
