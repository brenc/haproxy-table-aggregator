// Package diag is the daemon's operational visibility: a bounded status
// document, Prometheus text metrics, and the HTTP handler that serves
// them with liveness and readiness probes. It reads the state the other
// packages already keep (sources.Manager, snapshot.Store,
// publish.Publisher) and adds only the counters they do not: session
// ends and refused events by reason.
//
// # Three readiness states
//
// The contract's three states are reported separately:
//
//   - Process liveness (/livez, htad_live): the maintenance loop that
//     feeds session liveness to the snapshot store and expires entries
//     ran within LivenessBound. A process that is not live renews no
//     lease, so every destination falls back to local protection when
//     its last marker runs out (at most the lease, 2 s by default).
//   - Global source completeness (htad_roster_ready, htad_source_*):
//     every configured source is Ready. While one is not, the publisher
//     revokes authority for every destination at once (a revocation
//     marker), so every proxy enforces only its local limit.
//   - Per-destination publication readiness (htad_destination_*): the
//     destination's session is up, has announced every output table, is
//     not backlogged, and its last live marker has not run out, while
//     the publisher holds authority. A destination that is not ready
//     falls back alone, when its own marker runs out; the others keep
//     authority.
//
// Authority (/readyz, htad_authority_*) is global completeness plus the
// publisher's lease: it can also be withheld at the published-key
// capacity or when a pass outlasts the lease.
//
// # Bounds
//
// Every metric label value is a configured source or table name or one
// of the finite reason sets below (Reason values); request keys,
// addresses, update IDs, and session numbers never label anything. So
// the series count depends only on the configuration (SeriesBound), not
// on traffic. The status document lists configured sources and tables
// only, truncates free-text details to MaxDetail bytes, and is at most
// MaxStatusBytes (per-source table details are dropped beyond that). No
// endpoint returns table contents, keys, certificates, or key material.
package diag

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// LivenessBound is how long after the maintenance loop last ran
// (Collector.Tick) the process stops counting as live.
const LivenessBound = 5 * time.Second

// Reason is a reason code: a short, fixed identifier for metric labels,
// log attributes, and status fields.
type Reason string

// Session end and connection failure reasons (EndReason). They tell the
// usual failures apart: a source restart or reload closes the connection
// (closed, io, peer_error); a partition is silence (idle) or failing
// dials (dial, handshake); a bad schema is schema; a slow destination is
// backlog; a slow event consumer is queue_full.
const (
	EndNone      Reason = "none"
	EndClosed    Reason = "closed"
	EndPeerError Reason = "peer_error"
	EndIO        Reason = "io"
	EndIdle      Reason = "idle"
	EndDial      Reason = "dial"
	EndTLS       Reason = "tls"
	EndHandshake Reason = "handshake"
	EndProtocol  Reason = "protocol"
	EndSchema    Reason = "schema"
	EndCapacity  Reason = "capacity"
	EndBacklog   Reason = "backlog"
	EndLimit     Reason = "limit"
	EndQueueFull Reason = "queue_full"
	EndRejected  Reason = "rejected"
	EndCancelled Reason = "cancelled"
	EndOther     Reason = "other"
)

// EndReasons returns every session end reason.
func EndReasons() []Reason {
	return []Reason{
		EndNone, EndClosed, EndPeerError, EndIO, EndIdle, EndDial, EndTLS, EndHandshake, EndProtocol, EndSchema,
		EndCapacity, EndBacklog, EndLimit, EndQueueFull, EndRejected, EndCancelled, EndOther,
	}
}

// EndReason classifies why a session ended or a connection attempt
// failed (a SessionDown error or sources.SourceStatus.LastErr).
func EndReason(err error) Reason {
	switch {
	case err == nil:
		return EndNone
	// Causes carried inside a rejected event come first: the session
	// error wraps them in peersession.ErrEventRejected.
	case errors.Is(err, sources.ErrQueueFull):
		return EndQueueFull
	case errors.Is(err, snapshot.ErrSchema), errors.Is(err, peersession.ErrSchema):
		return EndSchema
	case errors.Is(err, snapshot.ErrCapacity):
		return EndCapacity
	case errors.Is(err, peersession.ErrEventRejected):
		return EndRejected
	case errors.Is(err, sources.ErrTLS), tlsAlert(err):
		return EndTLS
	case errors.Is(err, sources.ErrDial):
		return EndDial
	case errors.Is(err, peersession.ErrBacklog):
		return EndBacklog
	case errors.Is(err, peersession.ErrLimit):
		return EndLimit
	case errors.Is(err, peersession.ErrIdle):
		return EndIdle
	case errors.Is(err, peersession.ErrClosed):
		return EndClosed
	case errors.Is(err, peersession.ErrPeerError):
		return EndPeerError
	case errors.Is(err, peersession.ErrIO):
		return EndIO
	case errors.Is(err, peersession.ErrHandshake):
		return EndHandshake
	case errors.Is(err, peersession.ErrProtocol):
		return EndProtocol
	case errors.Is(err, context.Canceled):
		return EndCancelled
	default:
		return EndOther
	}
}

// tlsAlert reports a TLS alert from the peer, which crypto/tls returns as
// a net.OpError with the operation "remote error": with TLS 1.3 a server
// refuses the client's certificate only after the client's handshake has
// completed, so the refusal surfaces while the hello is read.
func tlsAlert(err error) bool {
	var oe *net.OpError
	return errors.As(err, &oe) && oe.Op == "remote error"
}

// Reasons for events the snapshot store refused (RejectReason), and for
// input tables a session rejected (schema).
const (
	RejectSchema    Reason = "schema"
	RejectCapacity  Reason = "capacity"
	RejectNotInput  Reason = "not_input"
	RejectUndefined Reason = "undefined"
	RejectSession   Reason = "session"
	RejectOther     Reason = "other"
)

// RejectReasons returns every rejected event reason.
func RejectReasons() []Reason {
	return []Reason{RejectSchema, RejectCapacity, RejectNotInput, RejectUndefined, RejectSession, RejectOther}
}

// RejectReason classifies an error snapshot.Store.Apply returned.
func RejectReason(err error) Reason {
	switch {
	case errors.Is(err, snapshot.ErrSchema):
		return RejectSchema
	case errors.Is(err, snapshot.ErrCapacity):
		return RejectCapacity
	case errors.Is(err, snapshot.ErrNotInput):
		return RejectNotInput
	case errors.Is(err, snapshot.ErrUndefined):
		return RejectUndefined
	case errors.Is(err, snapshot.ErrSession):
		return RejectSession
	default:
		return RejectOther
	}
}

// Destination readiness reasons (see the package documentation).
const (
	DestReady     Reason = "ready"
	DestNoSession Reason = "no_session"
	DestNotTaught Reason = "not_taught"
	DestRevoked   Reason = "authority_revoked"
	DestBacklog   Reason = "backlog"
	DestNoMarker  Reason = "no_marker"
	DestExpired   Reason = "lease_expired"
)

// DestReasons returns every destination reason.
func DestReasons() []Reason {
	return []Reason{DestReady, DestNoSession, DestNotTaught, DestRevoked, DestBacklog, DestNoMarker, DestExpired}
}

// Refusal reasons for inbound connections refused before they claimed a
// source (sources.Refused).
const (
	RefusedPending Reason = "pending"
	RefusedTLS     Reason = "tls"
	RefusedHello   Reason = "hello"
	RefusedTimeout Reason = "timeout"
)

// RefusedReasons returns every inbound refusal reason.
func RefusedReasons() []Reason {
	return []Reason{RefusedPending, RefusedTLS, RefusedHello, RefusedTimeout}
}

// Options configures New. Config and Snapshot are required.
type Options struct {
	// Config is the validated configuration: it fixes every label value.
	Config config.Config
	// Snapshot is the snapshot store.
	Snapshot *snapshot.Store
	// Publisher is the publisher, or nil without aggregate outputs; then
	// no destination or authority state is reported.
	Publisher *publish.Publisher
	// Sources returns every source's session status
	// (sources.Manager.Status); nil reports none.
	Sources func() []sources.SourceStatus
	// Refused returns the inbound refusal counts (sources.Manager.Refused);
	// nil reports zeros.
	Refused func() sources.Refused
	// EventQueue returns the event queue's depth and capacity; nil
	// reports zeros.
	EventQueue func() (depth, capacity int)
	// CertificateNotAfter is when this daemon's TLS certificate chain
	// expires; zero in plaintext mode.
	CertificateNotAfter time.Time
	// Now is the clock; nil means time.Now. The snapshot store and the
	// sessions read the same monotonic clock.
	Now func() time.Time
}

// Collector gathers the daemon's state for the status document and the
// metrics, and counts what no other package counts. It is safe for
// concurrent use.
type Collector struct {
	opts  Options
	start time.Time
	index map[string]int // source name to position in Config.Sources
	// tick is when the maintenance loop last ran (UnixNano), or 0.
	tick atomic.Int64

	mu sync.Mutex
	// ends and rejects count, per source (by index), session ends and
	// refused events by reason.
	ends    []map[Reason]uint64
	rejects []map[Reason]uint64
}

// New returns a Collector for opts.
func New(opts Options) *Collector {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	c := &Collector{opts: opts, start: opts.Now(), index: map[string]int{}}
	for i, s := range opts.Config.Sources {
		c.index[s.Name] = i
		c.ends = append(c.ends, map[Reason]uint64{})
		c.rejects = append(c.rejects, map[Reason]uint64{})
	}
	return c
}

// SetCertificateNotAfter records when this daemon's certificate chain
// expires, known once the credentials are loaded; call it before serving.
func (c *Collector) SetCertificateNotAfter(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opts.CertificateNotAfter = t
}

// Tick records that the maintenance loop ran; liveness is judged from it.
func (c *Collector) Tick() { c.tick.Store(c.opts.Now().UnixNano()) }

// Live reports whether the maintenance loop ran within LivenessBound.
func (c *Collector) Live() bool {
	n := c.tick.Load()
	return n != 0 && c.opts.Now().Sub(time.Unix(0, n)) < LivenessBound
}

// Apply wraps an event sink (sources.Options.Apply) to count session ends
// and refused events by reason. Accepted updates cost one type switch and
// no lock.
func (c *Collector) Apply(inner func(sources.Event) error) func(sources.Event) error {
	return func(ev sources.Event) error {
		err := inner(ev)
		switch b := ev.Body.(type) {
		case peersession.SessionDown:
			c.count(c.ends, ev.Source, EndReason(b.Err))
		case peersession.TableRejected:
			c.count(c.rejects, ev.Source, RejectSchema)
		}
		if err != nil {
			c.count(c.rejects, ev.Source, RejectReason(err))
		}
		return err
	}
}

func (c *Collector) count(m []map[Reason]uint64, source string, r Reason) {
	i, ok := c.index[source]
	if !ok {
		return
	}
	c.mu.Lock()
	m[i][r]++
	c.mu.Unlock()
}

// counts returns a copy of source i's session end and rejected event
// counts.
func (c *Collector) counts(i int) (ends, rejects map[Reason]uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ends, rejects = make(map[Reason]uint64, len(c.ends[i])), make(map[Reason]uint64, len(c.rejects[i]))
	for k, v := range c.ends[i] {
		ends[k] = v
	}
	for k, v := range c.rejects[i] {
		rejects[k] = v
	}
	return ends, rejects
}
