// Command htad is the aggregator daemon. It keeps one peers-protocol
// session per configured HAProxy source, keeps each source's validated,
// expiring snapshot in memory (package snapshot), and publishes the
// aggregate rate of each input table into its aggregate output table on
// every source, with the readiness lease that makes the output
// authoritative while every source is ready (package publish). HAProxy
// enforces locally from those tables; nothing calls the daemon per
// request. It keeps no state across restarts: a restarted daemon
// rebuilds every source's snapshot from the full resync it requests and
// grants no authority until every source has finished one (package
// snapshot, Recovery).
//
//	htad -config htad.json [-log-level info] [-log-format text|json]
//	     [-events lifecycle|all|none]
//
// Logs go to stderr as structured records (logfmt-style text or JSON):
// session, source state, destination readiness, and authority changes,
// each with the source, session, table, and a reason code where they
// apply (package diag lists the codes). Nothing is logged per update or
// per key, and no request key or credential is logged. Stdout carries a
// JSON event line per session lifecycle and table event (-events
// lifecycle, the default); -events all adds a line per entry update,
// keys included, for debugging only: its volume follows the update
// rate, and a stdout that cannot keep up slows the sessions (see
// package sources, Event queue). With a "diagnostics" block in the
// configuration, an HTTP listener (loopback by default) serves /livez,
// /readyz, /status, and /metrics (package diag).
//
// SIGINT or SIGTERM revokes the lease, waits at most 500 ms for every
// session to write the revocation, closes every session, and exits 0.
// The configuration format is documented in internal/config.
//
// Peers sessions use mutual TLS with explicit per-source certificate
// identities (the policy is in internal/peertls); plaintext requires the
// configuration's explicit isolated loopback lab switch and is refused
// off loopback. Both ends verify each other, with a different scope:
// htad binds each source's certificate name to its peer name, while
// stock HAProxy, accepting a connection, checks only that the certificate
// comes from a CA it trusts (the aggregator's CA, or its own CA, which its
// reload handover needs). So a party holding a node's own private key can
// pose as the aggregator to that node alone; see internal/peertls.
// Certificates are replaced by restarting:
//
//   - This daemon's certificate, key, or trusted source CAs: replace the
//     files and restart htad. The files are read only at startup (an
//     unusable or expired certificate fails the start); the restart
//     revokes authority and rebuilds every source from a full resync,
//     as any restart does, before granting it again.
//   - A source's certificate: replace the files HAProxy references and
//     reload (or restart) that HAProxy. Its new process connects with
//     the new certificate, and the source recovers through the ordinary
//     reconnect and resync path; other sources are not affected.
//   - Replace a certificate before it expires: an expired certificate is
//     refused at the next connection, and the source (or every source,
//     for this daemon's certificate) stays unavailable, falling back to
//     local protection, until it is replaced.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/diag"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/publish"
	"github.com/brenc/haproxy-table-aggregator/internal/snapshot"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the first signal, restore the default disposition so that a
	// second one terminates the process even if shutdown is stuck.
	context.AfterFunc(ctx, stop)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "htad:", err)
		os.Exit(1)
	}
}

// run starts the daemon and returns after ctx ends and every session has
// closed, or on a startup error. A failure to write events also stops the
// daemon. Updates are acknowledged when the event queue accepts them, before
// they are written, so events queued when a write fails may already be
// acknowledged; this phase stores nothing, so they are only lost from the
// output. If stdout stops accepting writes, shutdown waits at most
// outputDrainTimeout for queued events to be written and then returns an
// error.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runWith(ctx, args, stdout, stderr, hooks{})
}

// maintainInterval is how often the daemon feeds session liveness into the
// snapshot store, expires entries, and reports state changes. Reads judge
// health and expiry at their own time, so it only bounds how late a
// change is logged and expired memory is released.
const maintainInterval = 250 * time.Millisecond

// maintain runs the snapshot store's housekeeping until ctx ends: it
// records each session's last message read (heartbeats included, which
// produce no events; the collector's status read does this), removes
// expired entries, marks the process live, and logs every change of a
// source's state or reason, of a destination's readiness, and of roster
// readiness. Its log volume follows those transitions, never traffic.
func maintain(ctx context.Context, store *snapshot.Store, c *diag.Collector, log *slog.Logger) {
	tick := time.NewTicker(maintainInterval)
	defer tick.Stop()
	type seen struct {
		cause snapshot.Cause
		dest  diag.Reason
	}
	last := map[string]seen{}
	ready := false
	for {
		store.Expire()
		st := c.Status()
		c.Tick()
		for _, src := range st.Sources {
			prev, now := last[src.Name], seen{cause: src.Reason}
			if src.Destination != nil {
				now.dest = src.Destination.Reason
			}
			if prev.cause != now.cause {
				logSource(log, src)
			}
			if d := src.Destination; d != nil && prev.dest != now.dest {
				log.Info("destination readiness", "source", src.Name, "session", src.Session, "ready", d.Ready,
					"reason", d.Reason, "lease_remaining_ms", d.LeaseRemainingMS,
					"output_queued_bytes", d.OutputQueuedBytes, "tables_taught", d.TablesTaught)
			}
			last[src.Name] = now
		}
		if st.RosterReady != ready {
			ready = st.RosterReady
			if ready {
				log.Info("roster ready", "sources", len(st.Sources))
			} else {
				n := 0
				for _, src := range st.Sources {
					if src.Reason != snapshot.CauseReady {
						n++
					}
				}
				log.Info("roster not ready", "not_ready", n)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// logSource logs a source's state: its reason code, the detail, and, for
// a schema fault, the input tables whose definitions were refused.
func logSource(log *slog.Logger, src diag.SourceStatus) {
	args := []any{
		"source", src.Name, "state", src.State, "reason", src.Reason, "session", src.Session,
		"entries", src.Entries,
	}
	var rejected []string
	for _, t := range src.Tables {
		if t.Rejected {
			rejected = append(rejected, t.Name)
		}
	}
	switch len(rejected) {
	case 0:
	case 1:
		args = append(args, "table", rejected[0])
	default:
		args = append(args, "tables", rejected)
	}
	if src.Detail != "" {
		args = append(args, "detail", src.Detail)
	}
	if e := src.LastError; e != nil {
		args = append(args, "last_error", e.Reason)
	}
	level := slog.LevelInfo
	if src.Reason != snapshot.CauseReady && src.State == snapshot.Degraded.String() {
		level = slog.LevelWarn
	}
	log.Log(context.Background(), level, "source state", args...)
}

// revocationDrain bounds how long shutdown waits for every session to
// write the revocation marker. A source the revocation does not reach in
// time falls back to local protection when its last marker runs out (at
// most output.MaxLeaseLength later).
const revocationDrain = 500 * time.Millisecond

// revocationsWritten reports whether no established session may still
// leave its source holding a live lease marker (peersession.Stats
// LiveMarker): each wrote no live marker, or a revocation queued after its
// last one has been entirely written to the connection. Sessions that
// ended are not waited for.
func revocationsWritten(statuses []sources.SourceStatus) bool {
	for _, st := range statuses {
		if st.Up && st.Stats.LiveMarker {
			return false
		}
	}
	return true
}

// awaitRevocation waits at most bound for revocationsWritten, reading the
// sessions afresh each time, and reports whether it held.
func awaitRevocation(m *sources.Manager, bound time.Duration) bool {
	deadline := time.Now().Add(bound)
	for !revocationsWritten(m.Status()) {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// start builds the stores and the publisher and starts the sessions.
func start(ctx context.Context, cfg config.Config, log *slog.Logger, h hooks) (*daemon, error) {
	snap, err := snapshot.New(snapshot.OptionsFrom(cfg))
	if err != nil {
		return nil, err
	}
	out, err := output.NewStore(cfg.OutputTables(), output.StoreOptions{MaxKeys: cfg.MaxPublishedKeys})
	if err != nil {
		return nil, err
	}
	d := &daemon{snap: snap, out: out}
	// The manager exists before anything reads the collector.
	status := func() []sources.SourceStatus { return d.m.Status() }
	apply := snap.Apply
	var routes []publish.Route
	for _, o := range cfg.Outputs {
		if o.Kind == output.KindAggregate {
			routes = append(routes, publish.Route{Input: o.Input, Output: o.Name})
		}
	}
	if len(routes) > 0 {
		opts := publish.Options{
			Snapshot: snap, Output: out, Routes: routes, Logger: log,
			// The manager exists before the publisher runs.
			Status: status,
		}
		if h.publish != nil {
			h.publish(&opts)
		}
		if d.pub, err = publish.New(opts); err != nil {
			return nil, err
		}
		apply = d.pub.Apply
	}
	d.diag = diag.New(diag.Options{
		Config: cfg, Snapshot: snap, Publisher: d.pub, Sources: status,
		Refused:    func() sources.Refused { return d.m.Refused() },
		EventQueue: func() (int, int) { return len(d.m.Events()), cap(d.m.Events()) },
	})
	apply = d.diag.Apply(apply)
	if h.applied != nil {
		inner := apply
		apply = func(ev sources.Event) error {
			applyErr := inner(ev)
			h.applied(ev, applyErr)
			return applyErr
		}
	}
	var lc net.ListenConfig
	if dc := cfg.Diagnostics; dc != nil {
		// Validated with the rest of the configuration; re-checked here
		// for a Config built directly.
		if cerr := config.CheckDiagnosticsAddr(dc.Listen, dc.AllowNonLoopback); cerr != nil {
			return nil, fmt.Errorf("diagnostics: %w: %w", config.ErrInvalid, cerr)
		}
		if d.diagLn, err = lc.Listen(ctx, "tcp", dc.Listen); err != nil {
			return nil, fmt.Errorf("diagnostics listen: %w", err)
		}
	}
	closeDiag := func() {
		if d.diagLn != nil {
			_ = d.diagLn.Close()
		}
	}
	var ln net.Listener
	if h.listener != nil && cfg.Listen != "" {
		raw, lerr := lc.Listen(ctx, "tcp", cfg.Listen)
		if lerr != nil {
			closeDiag()
			return nil, fmt.Errorf("listen: %w", lerr)
		}
		ln = h.listener(raw)
	}
	sopts := sources.Options{
		Config: cfg, Logger: log, Apply: apply, Dial: h.dial, Listener: ln,
		Classify: func(err error) string { return string(diag.EndReason(err)) },
	}
	if len(cfg.Outputs) > 0 {
		sopts.Output = out
	}
	d.m, err = sources.Start(ctx, sopts)
	if err != nil {
		if ln != nil {
			_ = ln.Close()
		}
		closeDiag()
		return nil, err
	}
	d.diag.SetCertificateNotAfter(d.m.CertificateNotAfter())
	return d, nil
}

// Values of the -events flag.
const (
	eventsLifecycle = "lifecycle"
	eventsAll       = "all"
	eventsNone      = "none"
)

// wanted reports whether the -events mode writes ev.
func wanted(mode string, ev sources.Event) bool {
	_, update := ev.Body.(peersession.EntryUpdated)
	switch mode {
	case eventsAll:
		return true
	case eventsLifecycle:
		return !update
	default:
		return false
	}
}

// outputDrainTimeout bounds how long shutdown waits for the event writer.
var outputDrainTimeout = 5 * time.Second

// daemon is the running daemon's state, as tests see it.
type daemon struct {
	m    *sources.Manager
	snap *snapshot.Store
	out  *output.Store
	pub  *publish.Publisher // nil without aggregate outputs
	diag *diag.Collector
	// diagLn is the diagnostics listener, nil without one.
	diagLn net.Listener
}

// hooks lets tests observe and steer the daemon.
type hooks struct {
	// ready receives the daemon once it is running.
	ready func(*daemon)
	// dial replaces the TCP dialer for outbound sessions.
	dial func(ctx context.Context, address string) (net.Conn, error)
	// listener wraps the listener accepting inbound sessions.
	listener func(net.Listener) net.Listener
	// publish adjusts the publisher's options.
	publish func(*publish.Options)
	// applied sees every session event after the store applied it, with
	// the store's verdict, in wire order per source.
	applied func(sources.Event, error)
}

// runWith is run with test hooks.
func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, h hooks) (err error) {
	fs := flag.NewFlagSet("htad", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "configuration file (JSON, see internal/config)")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn, or error")
	logFormat := fs.String("log-format", "text", "log format: text or json")
	events := fs.String("events", eventsLifecycle,
		"stdout event lines: lifecycle (sessions and tables), all (also every entry update, keys included), or none")
	if err = fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %q", fs.Args())
	}
	if *cfgPath == "" {
		return errors.New("no configuration: pass -config")
	}
	var level slog.Level
	if err = level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("-log-level: %w", err)
	}
	if *logFormat != "text" && *logFormat != "json" {
		return fmt.Errorf("-log-format: %q is not text or json", *logFormat)
	}
	if *events != eventsLifecycle && *events != eventsAll && *events != eventsNone {
		return fmt.Errorf("-events: %q is not lifecycle, all, or none", *events)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil // signalled during startup: nothing to shut down yet
	}
	var handler slog.Handler = slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level})
	if *logFormat == "json" {
		handler = slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level})
	}
	log := slog.New(handler)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d, err := start(ctx, cfg, log, h)
	if err != nil {
		return err
	}
	m, store := d.m, d.snap
	maintained := make(chan struct{})
	go func() {
		defer close(maintained)
		maintain(ctx, store, d.diag, log)
	}()
	defer func() {
		cancel()
		<-maintained
	}()
	if d.diagLn != nil {
		served := make(chan struct{})
		go func() {
			defer close(served)
			if serr := diag.Serve(ctx, d.diagLn, d.diag.Handler()); serr != nil {
				log.Error("diagnostics listener failed", "err", serr)
			}
		}()
		defer func() {
			cancel()
			<-served
		}()
		log.Info("diagnostics listening", "address", d.diagLn.Addr().String())
	}
	published := make(chan struct{})
	stopPublishing := make(chan struct{})
	go func() {
		defer close(published)
		if d.pub != nil {
			d.pub.Run(stopPublishing)
		}
	}()
	// On shutdown the publisher revokes its lease first, and the sessions
	// get a bounded time to write the revocation before they close.
	stopPublisher := sync.OnceFunc(func() {
		close(stopPublishing)
		<-published
		if d.pub != nil && !awaitRevocation(m, revocationDrain) {
			log.Warn("revocation not written to every source before shutdown; their markers expire on their own",
				"bound", revocationDrain)
		}
	})
	defer stopPublisher()
	if addr := m.Addr(); addr != nil {
		log.Info("listening", "address", addr.String(), "local_peer", cfg.LocalPeer)
	}
	if h.ready != nil {
		h.ready(d)
	}

	out := bufio.NewWriter(stdout)
	writeErr := make(chan error, 1)
	go func() {
		var werr error
		for ev := range m.Events() {
			if werr != nil {
				continue // keep draining so sessions can finish
			}
			if wanted(*events, ev) {
				werr = writeEvent(out, ev)
			}
			if werr == nil && len(m.Events()) == 0 {
				werr = out.Flush()
			}
			if werr != nil {
				log.Error("writing events failed; shutting down", "err", werr)
				cancel()
			}
		}
		if werr == nil {
			werr = out.Flush()
		}
		writeErr <- werr
	}()

	<-ctx.Done()
	log.Info("shutting down")
	stopPublisher()
	err = m.Close()
	drain := time.NewTimer(outputDrainTimeout)
	defer drain.Stop()
	select {
	case werr := <-writeErr:
		if werr != nil {
			err = errors.Join(err, fmt.Errorf("writing events: %w", werr))
		}
	case <-drain.C:
		// The writer is blocked in stdout; it cannot be interrupted, and
		// the process exits on this error.
		err = errors.Join(err, fmt.Errorf("event output blocked for %v; events lost", outputDrainTimeout))
	}
	if err == nil {
		log.Info("stopped")
	}
	return err
}
