package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
)

// shadowExample is the staging shadow example (phase 19).
var shadowExample = filepath.Join("..", "..", "examples", "staging-shadow")

// shadowNode is one proxy of the staging shadow example running on
// loopback: its HAProxy process and the address of its frontend.
type shadowNode struct {
	name string
	c    *lab.Custom
	fe   string // fe_staging's address
	peer string // the htad_shadow peers bind
}

// The distributed client's key: as the shadow records it (the key
// expression's IPv4 result) and as an ipv6 stick table stores it
// (IPv4-mapped).
const (
	clientKey      = "127.0.0.2"
	clientTableKey = "::ffff:127.0.0.2"
)

// shadowRecord is one "htad-shadow v=1" log record, by field.
type shadowRecord map[string]string

// records returns n's shadow records and the number of other request log
// lines (the existing log format names the frontend), in log order.
func (n *shadowNode) records(t *testing.T) (recs []shadowRecord, existing int) {
	t.Helper()
	b, err := os.ReadFile(n.c.Node.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		rest, ok := strings.CutPrefix(line, "htad-shadow v=1 ")
		if !ok {
			if strings.Contains(line, " fe_staging ") {
				if strings.Contains(line, "htad-shadow") || strings.Contains(line, "auth=") {
					t.Errorf("node %s: shadow fields in an existing log line: %q", n.name, line)
				}
				existing++
			}
			continue
		}
		r := shadowRecord{}
		for f := range strings.FieldsSeq(rest) {
			k, v, _ := strings.Cut(f, "=")
			r[k] = v
		}
		recs = append(recs, r)
	}
	return recs, existing
}

// replaceOnce replaces old by repl in doc and fails unless old occurs
// exactly once, so the live test stays bound to the example's text.
func replaceOnce(t *testing.T, doc, old, repl string) string {
	t.Helper()
	if n := strings.Count(doc, old); n != 1 {
		t.Fatalf("example: %q occurs %d times, want once", old, n)
	}
	return strings.Replace(doc, old, repl, 1)
}

// startShadowNode starts the example's shadow configuration for node on
// loopback. Only addresses, credential paths, and log targets change:
// the frontend and the htad_shadow peers bind take inherited listeners,
// "peers cluster" uses Unix sockets in sockDir, the application servers
// are apps, the htad server line points at htadAddr (nothing listens:
// htad dials the proxies), and both log lines go to standard output
// (raw), which the lab keeps in the node's log file.
func startShadowNode(t *testing.T, node, sockDir, htadAddr string, apps [2]string, set *peertlstest.Set) *shadowNode {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(shadowExample, "haproxy-"+node+".shadow.cfg"))
	if err != nil {
		t.Fatal(err)
	}
	ip := map[string]string{"a": "192.0.2.21", "b": "192.0.2.22"}[node]
	other := map[string]string{"a": "b", "b": "a"}[node]
	sock := func(n string) string { return filepath.Join(sockDir, n+".cl") }
	c := labtest.StartCustom(t, lab.CustomOptions{
		Name:      node,
		Listeners: 2,
		Config: func(p lab.CustomParams) ([]byte, error) {
			doc := string(b)
			doc = replaceOnce(t, doc, "\nglobal\n", "\nglobal\n    stats socket "+p.Socket+" mode 600 level admin\n")
			doc = replaceOnce(t, doc, "    log /dev/log local0\n", "    log stdout format raw daemon\n")
			doc = replaceOnce(t, doc, "    log /dev/log len 2048 profile htad_shadow local6\n",
				"    log stdout len 2048 format raw profile htad_shadow daemon\n")
			doc = replaceOnce(t, doc, "    bind "+ip+":10100\n", "    bind "+sock(node)+"\n")
			doc = replaceOnce(t, doc, "    server "+other+" "+map[string]string{"a": "192.0.2.21", "b": "192.0.2.22"}[other]+":10100\n",
				"    server "+other+" "+sock(other)+"\n")
			doc = replaceOnce(t, doc, "    bind "+ip+":80\n", "    bind "+p.Binds[0]+"\n")
			doc = replaceOnce(t, doc, "    bind "+ip+":10200 ssl", "    bind "+p.Binds[1]+" ssl")
			doc = replaceOnce(t, doc, "    server htad 192.0.2.10:10200 ", "    server htad "+htadAddr+" ")
			doc = replaceOnce(t, doc, " 198.51.100.11:8080 ", " "+apps[0]+" ")
			doc = replaceOnce(t, doc, " 198.51.100.12:8080 ", " "+apps[1]+" ")
			doc = strings.NewReplacer("/etc/haproxy/htad-shadow/peer.pem", set.SourceCert(node),
				"/etc/haproxy/htad-shadow/trust.pem", set.SourceTrust(node)).Replace(doc)
			labtest.RecordConfig(t, "haproxy-"+node+".cfg", []byte(doc))
			return []byte(doc), nil
		},
	})
	return &shadowNode{name: node, c: c, fe: c.Node.Listeners[0], peer: c.Node.Listeners[1]}
}

// shadowClient sends requests to the example's frontend from a chosen
// loopback source address, which is the client key HAProxy tracks.
type shadowClient struct {
	t    *testing.T
	http *http.Client
}

func newShadowClient(t *testing.T, source string) *shadowClient {
	d := &net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(source)}, Timeout: 5 * time.Second}
	tr := &http.Transport{DialContext: d.DialContext, MaxIdleConnsPerHost: 4}
	t.Cleanup(tr.CloseIdleConnections)
	return &shadowClient{t: t, http: &http.Client{Transport: tr, Timeout: 10 * time.Second}}
}

// get requests path on addr, with cookie if non-empty, and returns the
// status and body.
func (c *shadowClient) get(addr, path, cookie string) (int, string) {
	c.t.Helper()
	req, err := http.NewRequestWithContext(c.t.Context(), http.MethodGet, "http://"+addr+path, http.NoBody)
	if err != nil {
		c.t.Fatal(err)
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	res, err := c.http.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<12))
	if err != nil {
		c.t.Fatal(err)
	}
	return res.StatusCode, string(body)
}

// TestLiveStagingShadow runs the staging shadow example (phase 19) on
// stock HAProxy with the real daemon over mutual TLS, changing only
// addresses, credential paths, and log targets, and checks that the
// shadow observes without deciding:
//   - a key whose combined rate crosses the limit while each proxy stays
//     below it is recorded as "agg=deny" under aggregate authority on
//     both proxies, and every one of those requests is answered 200;
//   - the existing local limiter still denies at the 100th request on
//     one proxy, and the shadow's own local rule records exactly those
//     denials ("local=deny" if and only if status 429);
//   - the existing replicated Guard and affinity state still reaches the
//     other proxy with the shadow section present;
//   - with htad stopped, the shadow records local authority and requests
//     are still answered;
//   - each request yields exactly one existing log line, without shadow
//     fields, and one shadow record; the key appears only in records of
//     a proposed denial; scripts/shadow-summary.sh counts the changed
//     decisions.
func TestLiveStagingShadow(t *testing.T) {
	labtest.HAProxy(t)
	set, err := peertlstest.NewSet(t.TempDir(), "htad.staging.example",
		map[string]string{"a": "a.staging.example", "b": "b.staging.example"})
	if err != nil {
		t.Fatal(err)
	}
	sockDir := t.TempDir()
	var apps [2]string
	for i := range apps {
		name := fmt.Sprintf("app%d", i+1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, name)
		}))
		t.Cleanup(srv.Close)
		apps[i] = srv.Listener.Addr().String()
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	htadAddr := ln.Addr().String()
	_ = ln.Close()
	nodes := map[string]*shadowNode{}
	for _, n := range []string{"a", "b"} {
		nodes[n] = startShadowNode(t, n, sockDir, htadAddr, apps, set)
	}
	a, b := nodes["a"], nodes["b"]

	// The example's htad.json with loopback addresses and test credentials.
	raw, err := os.ReadFile(filepath.Join(shadowExample, "htad.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc config.File
	if err = json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc.TLS = &config.FileTLS{CertFile: set.AggCert(), KeyFile: set.AggKey(), CAFile: set.SourcesCA()}
	doc.Listen, doc.Diagnostics = "", nil
	for i, s := range doc.Sources {
		doc.Sources[i].Address = nodes[s.Name].peer
	}
	reconnectMin, reconnectMax := config.Duration(50*time.Millisecond), config.Duration(500*time.Millisecond)
	doc.ReconnectMin, doc.ReconnectMax = &reconnectMin, &reconnectMax
	cfgJSON, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	e := &e2e{t: t, errOut: &syncBuffer{}, cfg: writeConfig(t, string(cfgJSON))}
	e.launch(hooks{})

	sent := map[string]int{}
	send := func(c *shadowClient, n *shadowNode, path, cookie string) (int, string) {
		sent[n.name]++
		return c.get(n.fe, path, cookie)
	}
	last := func(n *shadowNode, want int) shadowRecord {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			recs, _ := n.records(t)
			if len(recs) >= want {
				return recs[want-1]
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s: %d shadow records, want %d", n.name, len(recs), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Authority on both proxies, probed with a key of its own.
	probe := newShadowClient(t, "127.0.0.9")
	for _, n := range []*shadowNode{a, b} {
		deadline := time.Now().Add(30 * time.Second)
		for {
			status, _ := send(probe, n, "/", "")
			if status != http.StatusOK {
				t.Fatalf("node %s: probe status %d", n.name, status)
			}
			if last(n, sent[n.name])["auth"] == "aggregate" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s: no shadow authority within 30 s\n%s", n.name, e.errOut.String())
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	// Distributed: requests in pairs, one on each proxy, until both read
	// an aggregate at the limit for the client (each local rate stays at
	// most 90, below the limit of 100), then 5 more pairs.
	client := newShadowClient(t, "127.0.0.2")
	firstA, firstB := sent["a"]+1, sent["b"]+1
	pair := func() {
		for _, n := range []*shadowNode{a, b} {
			if status, _ := send(client, n, "/", ""); status != http.StatusOK {
				t.Fatalf("node %s: status %d below every local limit", n.name, status)
			}
		}
	}
	pairs := 0
	for ; pairs < 90; pairs++ {
		if pairs >= 50 && pairs%5 == 0 && clientAggregate(t, a) >= 100 && clientAggregate(t, b) >= 100 {
			break
		}
		pair()
	}
	if clientAggregate(t, a) < 100 || clientAggregate(t, b) < 100 {
		t.Fatalf("the aggregate for the client did not reach 100 within %d pairs", pairs)
	}
	for range 5 {
		pair()
	}
	for _, n := range []*shadowNode{a, b} {
		recs := checkRecords(t, n, sent[n.name])
		from := map[string]int{"a": firstA, "b": firstB}[n.name]
		var aggDeny int
		for i, r := range recs[from-1:] {
			if r["status"] != "200" || r["local"] != "-" {
				t.Errorf("node %s: distributed request %d: %v", n.name, i+1, r)
			}
			if r["agg"] == "deny" {
				aggDeny++
			}
		}
		for i, r := range recs[len(recs)-5:] {
			if r["auth"] != "aggregate" || r["agg"] != "deny" || r["key"] != clientKey {
				t.Errorf("node %s: request %d of 5 after the aggregate reached the limit: %v", n.name, i+1, r)
			}
		}
		t.Logf("node %s: %d of %d distributed requests recorded agg=deny, all answered 200; last record %v",
			n.name, aggDeny, pairs+5, recs[len(recs)-1])
	}

	// The existing limiter on one proxy: requests on node a until it
	// denies, then 5 more. The shadow's local rule, on its own count of
	// the same requests with the same limit, records exactly its denials.
	var statuses []int
	denied := 0
	for len(statuses) < 200 && denied < 6 {
		status, _ := send(client, a, "/", "")
		if status != http.StatusOK && status != http.StatusTooManyRequests {
			t.Fatalf("node a: status %d", status)
		}
		statuses = append(statuses, status)
		if status == http.StatusTooManyRequests {
			denied++
		}
	}
	if denied == 0 {
		t.Fatalf("node a: the existing limiter denied none of %d requests", len(statuses))
	}
	recs := checkRecords(t, a, sent["a"])
	for i, r := range recs[len(recs)-len(statuses):] {
		if (statuses[i] == http.StatusTooManyRequests) != (r["local"] == "deny") || r["status"] != fmt.Sprint(statuses[i]) {
			t.Errorf("node a: request %d of the local burst: status %d, record %v", i+1, statuses[i], r)
		}
	}
	t.Logf("node a: existing limiter denied from request %d of the local burst; shadow local=deny on exactly those",
		len(statuses)-denied+1)

	// Existing replicated state crosses to the other proxy: a Guard
	// verification on a admits the client on b; an affinity entry made
	// on a is on b before b sees the client.
	guard := newShadowClient(t, "127.0.0.3")
	if status, body := send(guard, b, "/protected/", ""); status != http.StatusForbidden || body != "challenge" {
		t.Fatalf("node b: unverified client: %d %q", status, body)
	}
	if status, body := send(guard, a, "/protected/", "guard_ok=1"); status != http.StatusOK || body != "verified" {
		t.Fatalf("node a: verification: %d %q", status, body)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, body := send(guard, b, "/protected/", "")
		if status == http.StatusOK && strings.HasPrefix(body, "app") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node b: Guard verification on a never reached b: %d %q", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
	sticky := newShadowClient(t, "127.0.0.4")
	_, server := send(sticky, a, "/", "")
	deadline = time.Now().Add(5 * time.Second)
	for !tableHas(t, b, "app", "::ffff:127.0.0.4") {
		if time.Now().After(deadline) {
			t.Fatal("node b: affinity entry made on a never reached b")
		}
		time.Sleep(50 * time.Millisecond)
	}
	for range 4 {
		if _, got := send(sticky, b, "/", ""); got != server {
			t.Fatalf("node b: affinity broken: %q, a chose %q", got, server)
		}
	}

	// Without htad: local authority is recorded, nothing else changes.
	e.stop()
	late := newShadowClient(t, "127.0.0.5")
	deadline = time.Now().Add(5 * time.Second)
	for {
		status, _ := send(late, b, "/", "")
		r := last(b, sent["b"])
		if status != http.StatusOK {
			t.Fatalf("node b: status %d without htad", status)
		}
		if r["auth"] == "local" && r["agg"] == "-" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node b: still %v with htad stopped", r)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// One existing line and one shadow record per request on each proxy.
	var logs bytes.Buffer
	for _, n := range []*shadowNode{a, b} {
		recs := checkRecords(t, n, sent[n.name])
		_, existing := n.records(t)
		if existing != sent[n.name] {
			t.Errorf("node %s: %d existing log lines for %d requests", n.name, existing, sent[n.name])
		}
		for _, r := range recs {
			if (r["key"] != "-") != (r["agg"] == "deny" || r["local"] == "deny") {
				t.Errorf("node %s: key recorded without a proposed denial or the reverse: %v", n.name, r)
			}
		}
		lb, rerr := os.ReadFile(n.c.Node.LogPath)
		if rerr != nil {
			t.Fatal(rerr)
		}
		logs.Write(lb)
	}
	cmd := exec.CommandContext(t.Context(), filepath.Join("..", "..", "scripts", "shadow-summary.sh"))
	cmd.Stdin = &logs
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("shadow-summary.sh: %v\n%s", err, out)
	}
	t.Logf("shadow-summary.sh:\n%s", out)
	sum := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) > 1 && f[0] == "key" {
			sum["key "+f[1]] = strings.Join(f[2:], " ")
		}
	}
	if v := sum["key "+clientKey]; !strings.Contains(v, "nodes=a,b") && !strings.Contains(v, "nodes=b,a") {
		t.Errorf("shadow-summary.sh: the distributed client is not a changed-decision key on both proxies: %q", v)
	}
	if len(sum) != 1 {
		t.Errorf("shadow-summary.sh: changed-decision keys %v, want only the distributed client", sum)
	}
}

// checkRecords waits until n has want shadow records and returns them.
func checkRecords(t *testing.T, n *shadowNode, want int) []shadowRecord {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		recs, _ := n.records(t)
		if len(recs) == want {
			return recs
		}
		if len(recs) > want || time.Now().After(deadline) {
			t.Fatalf("node %s: %d shadow records for %d requests", n.name, len(recs), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// tableHas reports whether n's table has an entry for key.
func tableHas(t *testing.T, n *shadowNode, table, key string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	out, err := n.c.Node.Runtime(ctx, "show table "+table+" key "+key)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(out, " key="+key+" ")
}

// clientAggregate returns slot 1 of n's shadow aggregate output for the
// distributed client, which the shadow ACLs compare with the limit; 0
// when there is no entry.
func clientAggregate(t *testing.T, n *shadowNode) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tb, err := n.c.Node.ShowTable(ctx, "htad_shadow_agg")
	if err != nil {
		t.Fatal(err)
	}
	en, _ := tb.Entry(clientTableKey)
	return en.Data["gpt1"]
}
