package diag

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"time"
)

// Endpoints served by Handler. There is deliberately no endpoint that
// returns table contents or keys.
const (
	PathLive    = "/livez"
	PathReady   = "/readyz"
	PathStatus  = "/status"
	PathMetrics = "/metrics"
)

// maxConcurrent bounds the requests Handler serves at once; more are
// answered 503 at once, so a scraper loop cannot pile up work.
const maxConcurrent = 4

// Readiness is the /readyz body.
type Readiness struct {
	// Ready is authority: every source Ready and a lease held that has
	// not run out (or, without aggregate outputs, every source Ready).
	Ready       bool   `json:"ready"`
	Reason      string `json:"reason"`
	RosterReady bool   `json:"roster_ready"`
	// NotReady names the sources that are not Ready.
	NotReady []string `json:"not_ready,omitempty"`
}

// Handler returns the diagnostics HTTP handler (GET, and HEAD, which the
// GET patterns also accept):
//
//   - GET /livez: 200 "ok" while live, else 503 (process liveness).
//   - GET /readyz: 200 while aggregate authority is granted, else 503,
//     with a small JSON Readiness body.
//   - GET /status: the status document (Status), JSON.
//   - GET /metrics: Prometheus text metrics.
//
// Other paths are 404 and other methods 405.
func (c *Collector) Handler() http.Handler {
	sem := make(chan struct{}, maxConcurrent)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+PathLive, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if !c.Live() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not live\n"))
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET "+PathReady, func(w http.ResponseWriter, _ *http.Request) {
		r := c.Readiness()
		code := http.StatusOK
		if !r.Ready {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, r)
	})
	mux.HandleFunc("GET "+PathStatus, func(w http.ResponseWriter, _ *http.Request) {
		b, err := MarshalStatus(c.Status())
		if err != nil {
			http.Error(w, "status unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET "+PathMetrics, func(w http.ResponseWriter, _ *http.Request) {
		var buf bytes.Buffer
		if err := c.WriteMetrics(&buf); err != nil {
			http.Error(w, "metrics unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentType)
		_, _ = w.Write(buf.Bytes())
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}

// Readiness reports aggregate authority (see Handler).
func (c *Collector) Readiness() Readiness {
	v := c.read()
	r := Readiness{RosterReady: v.roster.Ready, Ready: v.roster.Ready, Reason: reasonRosterReady}
	for _, s := range v.roster.NotReady() {
		r.NotReady = append(r.NotReady, s.Name)
	}
	switch {
	case v.pub != nil:
		r.Ready, r.Reason = v.leased(), string(v.authorityReason())
	case !v.roster.Ready:
		r.Reason = "sources_not_ready"
	}
	return r
}

// reasonRosterReady is the readiness reason without a publisher when
// every source is Ready.
const reasonRosterReady = "roster_ready"

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(append(b, '\n'))
}

// Server timeouts and limits: requests are tiny and local, so anything
// slow is a stuck or hostile client.
const (
	readTimeout    = 5 * time.Second
	writeTimeout   = 10 * time.Second
	idleTimeout    = 30 * time.Second
	maxHeaderBytes = 8 << 10
	shutdownGrace  = time.Second
)

// Serve serves h on ln until ctx ends, then shuts down within a second.
// It returns nil after a shutdown, or the server's error.
func Serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{
		Handler: h, ReadHeaderTimeout: readTimeout, ReadTimeout: readTimeout, WriteTimeout: writeTimeout,
		IdleTimeout: idleTimeout, MaxHeaderBytes: maxHeaderBytes,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		sctx, stop := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		defer stop()
		if err := srv.Shutdown(sctx); err != nil {
			_ = srv.Close()
		}
	}()
	err := srv.Serve(ln)
	cancel()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
