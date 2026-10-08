package diag_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/diag"
)

func get(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), method, path, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

// TestHandler checks every endpoint, the probes' transitions, and that
// nothing else is served.
func TestHandler(t *testing.T) {
	r := newRig(t, labConfig)
	h := r.c.Handler()

	// Not ready before any source: /readyz is 503 with the reason.
	w := get(t, h, http.MethodGet, diag.PathReady)
	var rd diag.Readiness
	if err := json.Unmarshal(w.Body.Bytes(), &rd); err != nil || w.Code != http.StatusServiceUnavailable ||
		rd.Ready || rd.RosterReady || len(rd.NotReady) != 2 {
		t.Fatalf("readyz before sources: %d %s", w.Code, w.Body)
	}
	r.ready()
	if w = get(t, h, http.MethodGet, diag.PathReady); w.Code != http.StatusOK {
		t.Fatalf("readyz when leased: %d %s", w.Code, w.Body)
	}
	if w = get(t, h, http.MethodGet, diag.PathLive); w.Code != http.StatusOK || w.Body.String() != "ok\n" {
		t.Fatalf("livez: %d %q", w.Code, w.Body)
	}
	// The maintenance loop stops: not live after LivenessBound.
	r.mu.Lock()
	r.now = r.now.Add(diag.LivenessBound)
	r.mu.Unlock()
	if w = get(t, h, http.MethodGet, diag.PathLive); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("livez with a stalled loop: %d", w.Code)
	}
	r.c.Tick()

	w = get(t, h, http.MethodGet, diag.PathStatus)
	var st diag.Status
	if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil || w.Code != http.StatusOK ||
		w.Header().Get("Content-Type") != "application/json" || len(st.Sources) != 2 || !st.Live {
		t.Fatalf("status: %d %v %s", w.Code, err, w.Body)
	}
	w = get(t, h, http.MethodGet, diag.PathMetrics)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != diag.ContentType ||
		!strings.Contains(w.Body.String(), "# TYPE htad_source_state gauge\n") {
		t.Fatalf("metrics: %d %s", w.Code, w.Header())
	}
	for _, c := range []struct {
		method, path string
		code         int
	}{
		{http.MethodPost, diag.PathStatus, http.StatusMethodNotAllowed},
		{http.MethodGet, "/", http.StatusNotFound},
		{http.MethodGet, "/debug/pprof/", http.StatusNotFound},
		{http.MethodGet, "/status/a", http.StatusNotFound},
		{http.MethodGet, "/tables", http.StatusNotFound},
		{http.MethodHead, diag.PathLive, http.StatusOK},
	} {
		if w := get(t, h, c.method, c.path); w.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.method, c.path, w.Code, c.code)
		}
	}
}

// TestServe serves on a loopback listener and shuts down with ctx.
func TestServe(t *testing.T) {
	r := newRig(t, labConfig)
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- diag.Serve(ctx, ln, r.c.Handler()) }()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+diag.PathLive, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok\n" {
		t.Fatalf("livez over HTTP: %d %q", resp.StatusCode, body)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after ctx ended")
	}
}
