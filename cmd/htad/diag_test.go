package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/diag"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
)

func httpGet(ctx context.Context, t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

// TestRunDiagnostics runs the daemon in-process with a diagnostics
// listener and a scripted source: the probes and status follow the
// source from missing to ready, the logs carry reason codes and no key,
// and the default stdout events carry no entry updates.
func TestRunDiagnostics(t *testing.T) {
	cfg := writeConfig(t, `{"local_peer": "agg", "insecure_plaintext_loopback_lab": true,
		"listen": "127.0.0.1:0", "sources": [{"name": "a"}],
		"tables": [{"name": "t_in", "period": "10s"}], "diagnostics": {"listen": "127.0.0.1:0"}}`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out, errOut syncBuffer
	addrs := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- runWith(ctx, []string{"-config", cfg, "-log-format", "json"}, &out, &errOut,
			hooks{ready: func(d *daemon) {
				addrs <- [2]string{d.m.Addr().String(), d.diagLn.Addr().String()}
			}})
	}()
	var a [2]string
	select {
	case a = <-addrs:
	case err := <-done:
		t.Fatalf("run: %v\n%s", err, errOut.String())
	}
	base := "http://" + a[1]
	if !strings.HasPrefix(a[1], "127.0.0.1:") {
		t.Fatalf("diagnostics on %s", a[1])
	}
	waitHTTP := func(what, path string, ok func(int, string) bool) string {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; {
			code, body := httpGet(ctx, t, base+path)
			if ok(code, body) {
				return body
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d %s", what, code, body)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitHTTP("live", diag.PathLive, func(code int, _ string) bool { return code == http.StatusOK })
	body := waitHTTP("not ready without the source", diag.PathReady, func(code int, b string) bool {
		return code == http.StatusServiceUnavailable && strings.Contains(b, `"not_ready":["a"]`)
	})
	t.Logf("readyz before the source: %s", strings.TrimSpace(body))

	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", a[0])
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	hello, _ := peerwire.AppendHello(nil, peerwire.Hello{
		Version: peerwire.ProtocolVersion, RemotePeer: "agg", LocalPeer: "a", PID: 7, RelativePID: 1,
	})
	def := peermsg.Definition{
		Name: "t_in", KeyType: peermsg.KeyTypeIPv6, Expiry: 30000,
		Fields: []peermsg.Field{{Type: peermsg.DataHTTPReqCnt}, {Type: peermsg.DataHTTPReqRate, Period: 10000}},
	}
	msg, err := peermsg.AppendDefinition(hello, 1, def)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := peermsg.KeyFromAddr(netip.MustParseAddr("2001:db8::"))
	if msg, err = peermsg.AppendUpdate(msg, def, peermsg.Update{
		ID: 9, ExplicitID: true, Key: key, Values: []peermsg.Value{
			{Type: peermsg.DataHTTPReqCnt, Uint: 4},
			{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 100, Curr: 4}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	msg, _ = peerwire.AppendFrame(msg, peerwire.ClassControl, peerwire.ControlResyncFinished, nil)
	if _, err := conn.Write(msg); err != nil {
		t.Fatal(err)
	}
	waitHTTP("ready", diag.PathReady, func(code int, _ string) bool { return code == http.StatusOK })
	body = waitHTTP("status", diag.PathStatus, func(code int, _ string) bool { return code == http.StatusOK })
	var st diag.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Sources) != 1 || st.Sources[0].Reason != "ready" || st.Sources[0].Entries != 1 ||
		st.Sources[0].Session != 1 || !st.Sources[0].Up || !st.Live || !st.RosterReady || st.Authority != nil {
		t.Fatalf("status: %s", body)
	}
	metrics := waitHTTP("metrics", diag.PathMetrics, func(code int, _ string) bool { return code == http.StatusOK })
	for _, want := range []string{
		`htad_source_state{source="a",state="ready"} 1`, `htad_source_entries{source="a"} 1`, "htad_live 1",
	} {
		if !strings.Contains(metrics, want+"\n") {
			t.Errorf("metrics lack %q", want)
		}
	}
	for _, text := range []string{body, metrics} {
		if strings.Contains(text, "2001:db8") {
			t.Fatal("diagnostics reveal a key")
		}
	}

	// The maintenance loop logs the transition within its interval.
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(errOut.String(),
		`"msg":"source state","source":"a","state":"ready","reason":"ready"`); {
		if time.Now().After(deadline) {
			t.Fatalf("no ready transition logged:\n%s", errOut.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = conn.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v\n%s", err, errOut.String())
	}
	logs := errOut.String()
	var sawReady, sawDown bool
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		switch rec["msg"] {
		case "source state":
			sawReady = sawReady || (rec["reason"] == "ready" && rec["source"] == "a")
		case "session down":
			sawDown = rec["reason"] != nil && rec["reason"] != ""
		}
	}
	if !sawReady || !sawDown || strings.Contains(logs, "2001:db8") {
		t.Fatalf("logs: ready %v, session down with a reason %v, or a key logged:\n%s", sawReady, sawDown, logs)
	}
	if bytes.Contains([]byte(out.String()), []byte("entry_updated")) || !strings.Contains(out.String(), "session_up") {
		t.Fatalf("default stdout events:\n%s", out.String())
	}
	// The listener is closed once run returns.
	if c, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "tcp", a[1]); err == nil {
		_ = c.Close()
		t.Fatal("diagnostics listener still open after shutdown")
	}
}

// TestDiagnosticsListenFailure: a diagnostics address that cannot be
// bound fails the start before any peers listener opens.
func TestDiagnosticsListenFailure(t *testing.T) {
	var lc net.ListenConfig
	busy, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()
	cfg := writeConfig(t, `{"local_peer": "agg", "insecure_plaintext_loopback_lab": true,
		"listen": "127.0.0.1:0", "sources": [{"name": "a"}],
		"tables": [{"name": "t_in", "period": "10s"}], "diagnostics": {"listen": "`+busy.Addr().String()+`"}}`)
	var out, errOut bytes.Buffer
	err = run(context.Background(), []string{"-config", cfg}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "diagnostics listen") {
		t.Fatalf("run with a busy diagnostics address: %v", err)
	}
}

// diagSource returns one source's entry in a status document.
func diagSource(t *testing.T, st diag.Status, name string) diag.SourceStatus {
	t.Helper()
	for _, s := range st.Sources {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no source %s in the status", name)
	return diag.SourceStatus{}
}

// scriptedRun runs the daemon in-process with default flags while a
// scripted source teaches keys distinct keys and finishes its resync,
// then stops it, and returns its stdout and stderr.
func scriptedRun(t *testing.T, keys int) (stdout, stderr string) {
	t.Helper()
	cfg := writeConfig(t, `{"local_peer": "agg", "insecure_plaintext_loopback_lab": true,
		"listen": "127.0.0.1:0", "sources": [{"name": "a"}],
		"tables": [{"name": "t_in", "period": "10s"}],
		"outputs": [{"name": "t_out", "kind": "aggregate", "input": "t_in", "expire": "30s"},
			{"name": "t_meta", "kind": "metadata", "expire": "2s"}]}`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out, errOut syncBuffer
	addr := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- runWith(ctx, []string{"-config", cfg}, &out, &errOut, hooks{ready: func(d *daemon) {
			addr <- d.m.Addr().String()
		}})
	}()
	var a string
	select {
	case a = <-addr:
	case err := <-done:
		t.Fatalf("run: %v\n%s", err, errOut.String())
	}
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", a)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	msg, _ := peerwire.AppendHello(nil, peerwire.Hello{
		Version: peerwire.ProtocolVersion, RemotePeer: "agg", LocalPeer: "a", PID: 7, RelativePID: 1,
	})
	def := peermsg.Definition{
		Name: "t_in", KeyType: peermsg.KeyTypeIPv6, Expiry: 30000,
		Fields: []peermsg.Field{{Type: peermsg.DataHTTPReqCnt}, {Type: peermsg.DataHTTPReqRate, Period: 10000}},
	}
	if msg, err = peermsg.AppendDefinition(msg, 1, def); err != nil {
		t.Fatal(err)
	}
	for i := range keys {
		k, _ := peermsg.KeyFromAddr(netip.AddrFrom16([16]byte{0x20, 0x01, 0x0d, 0xb8, 14: byte(i >> 8), 15: byte(i)}))
		if msg, err = peermsg.AppendUpdate(msg, def, peermsg.Update{
			ID: peermsg.UpdateID(i + 1), ExplicitID: true, Key: k, Values: []peermsg.Value{
				{Type: peermsg.DataHTTPReqCnt, Uint: 3},
				{Type: peermsg.DataHTTPReqRate, Freq: peermsg.FreqCounter{Age: 100, Curr: 3}},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	msg, _ = peerwire.AppendFrame(msg, peerwire.ClassControl, peerwire.ControlResyncFinished, nil)
	if _, err := conn.Write(msg); err != nil {
		t.Fatal(err)
	}
	// The scripted source announces no output table, so its destination
	// stays not_taught; the roster is ready and authority granted.
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(errOut.String(), "aggregate authority granted") ||
		!strings.Contains(errOut.String(), `msg="source state" source=a state=ready`); {
		if time.Now().After(deadline) {
			t.Fatalf("no authority with %d keys:\n%s", keys, errOut.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = conn.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v\n%s", err, errOut.String())
	}
	return out.String(), errOut.String()
}

// TestOutputVolumeIndependentOfKeys: with default flags, the daemon
// writes the same stdout events, and as many log records up to timing,
// for 2000 distinct keys as for 2, none of them carrying a key.
func TestOutputVolumeIndependentOfKeys(t *testing.T) {
	kinds := func(text string, field string) []string {
		var out []string
		for line := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
			if i := strings.Index(line, field); i >= 0 {
				rest := line[i+len(field):]
				if j := strings.IndexAny(rest, ` ,`); j >= 0 {
					rest = rest[:j]
				}
				out = append(out, rest)
			}
		}
		return out
	}
	outFew, errFew := scriptedRun(t, 2)
	outMany, errMany := scriptedRun(t, 2000)
	if a, b := kinds(outFew, `"type":`), kinds(outMany, `"type":`); strings.Join(a, " ") != strings.Join(b, " ") {
		t.Errorf("stdout events with 2 keys %v, with 2000 keys %v", a, b)
	}
	// Timing may add a transition or two (a syncing state the slower
	// teach makes visible to the maintenance loop), never a record per
	// key.
	if a, b := kinds(errFew, "msg="), kinds(errMany, "msg="); len(b) > len(a)+4 {
		t.Errorf("log records with 2 keys %v, with 2000 keys %v", a, b)
	}
	for _, text := range []string{outMany, errMany} {
		if strings.Contains(text, "2001:db8") {
			t.Fatal("a key in the daemon's output")
		}
	}
	t.Logf("2000 keys: %d stdout lines, %d log lines", len(kinds(outMany, `"type":`)), len(kinds(errMany, "msg=")))
}
