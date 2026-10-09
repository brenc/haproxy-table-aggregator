package load

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// manifestRecipe reads the recipe of a qualification manifest.
func manifestRecipe(t *testing.T, path string) *Recipe {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Recipe json.RawMessage `json:"recipe"`
	}
	if uerr := json.Unmarshal(b, &m); uerr != nil {
		t.Fatal(uerr)
	}
	r, err := ParseRecipe(m.Recipe)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return r
}

// TestFrozenRecipes checks that both load manifests carry valid recipes
// with the phase file's frozen values.
func TestFrozenRecipes(t *testing.T) {
	r := manifestRecipe(t, "../qualify/load.json")
	if len(r.Sources) != 4 || !r.TLS || r.ActiveKeys != 100000 || r.SharedKeys != 50000 ||
		r.Period.D() != time.Minute || r.SourceExpire.D() != 10*time.Minute || r.SourceTableSize != 300000 ||
		r.Rate != 10000 || r.HotSlots() != 10000 || r.HotPercent != 80 || r.Warmup.D() != time.Minute ||
		r.Steady.D() != 2*time.Minute || r.Churn.D() != 2*time.Minute || r.ChurnPerSource != 1000 ||
		r.LatencyTarget.D() != 250*time.Millisecond {
		t.Errorf("baseline recipe drifted from the phase 18 table: %+v", r)
	}
	if got := r.ActiveKeys + r.Replacements(); got != 220000 {
		t.Errorf("resident keys after churn %d, want 220000", got)
	}
	union := r.SharedKeys + len(r.Sources)*(r.ActiveKeys-r.SharedKeys)
	// Churn retires shared and unique keys in proportion; every retired
	// key may still be live (decaying) at the end of churn.
	retired := r.Replacements()*r.SharedKeys/r.ActiveKeys +
		len(r.Sources)*r.Replacements()*(r.ActiveKeys-r.SharedKeys)/r.ActiveKeys
	if r.MaxPublishedKeys < union+retired || r.OutputTableSize < union+retired {
		t.Errorf("published-key cap %d and output table %d below the churn union %d", r.MaxPublishedKeys,
			r.OutputTableSize, union+retired)
	}
	s := manifestRecipe(t, "../qualify/load-sweep.json")
	if len(s.Sweep) == 0 || s.ActiveKeys != r.ActiveKeys || s.Period != r.Period || s.TLS != r.TLS {
		t.Errorf("sweep recipe does not match the baseline workload: %+v", s)
	}
}

func smallRecipe() *Recipe {
	return &Recipe{
		Name: "t", Sources: []string{"a", "b", "c", "d"}, TLS: true, HAProxyThreads: 1,
		ActiveKeys: 2000, SharedKeys: 1000, IPv4Every: 16, HotEvery: 10, HotPercent: 80,
		Period: Duration(10 * time.Second), SourceExpire: Duration(30 * time.Second), SourceTableSize: 5000,
		OutputTableSize: 20000, MaxSourceEntries: 5000, MaxPublishedKeys: 20000, Rate: 1000, Connections: 4,
		MinAchieved: 0.99, MaxOverrun: Duration(time.Second), SyncTimeout: Duration(time.Minute),
		Steady: Duration(2 * time.Second), Churn: Duration(5 * time.Second), ChurnPerSource: 500, ChurnStride: 7,
		Sample: SampleSpec{
			Interval: Duration(time.Second), ProbeInterval: Duration(time.Millisecond), Timeout: Duration(time.Second),
			DecayEvery: 4, DecayPoll: Duration(time.Second), ProbeConnections: 1, IPv4Every: 8,
		},
		LatencyTarget: Duration(250 * time.Millisecond),
	}
}

func TestValidateRefuses(t *testing.T) {
	if err := smallRecipe().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Recipe){
		"churn not dividing the rate": func(r *Recipe) { r.ChurnPerSource = 300 },
		"stride sharing a factor":     func(r *Recipe) { r.ChurnStride = 10 },
		"source table below churn":    func(r *Recipe) { r.SourceTableSize = 3000 },
		"too many generations":        func(r *Recipe) { r.Churn = Duration(100 * time.Second) },
		"hot set not dividing":        func(r *Recipe) { r.HotEvery = 7 },
		"too many sources":            func(r *Recipe) { r.Sources = []string{"a", "b", "c", "d", "e", "f", "g"} },
		"expiry shorter than periods": func(r *Recipe) { r.SourceExpire = Duration(15 * time.Second) },
		"no latency target":           func(r *Recipe) { r.LatencyTarget = 0 },
		"expiry wait too short":       func(r *Recipe) { r.ExpiryTimeout = Duration(10 * time.Second) },
	} {
		r := smallRecipe()
		mutate(r)
		if err := r.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := ParseRecipe([]byte(`{"name": "x", "unknown": 1}`)); err == nil {
		t.Error("unknown field accepted")
	}
}

// TestKeysDistinct checks the source-key mapping: shared slots are one
// key on every source, unique slots and generations never collide, the
// IPv4 share is IPv4-mapped, and no load key is in the sample space.
func TestKeysDistinct(t *testing.T) {
	r := smallRecipe()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	seen := map[[16]byte]string{}
	v4 := 0
	for src := range r.Sources {
		for slot := range r.ActiveKeys {
			for gen := range r.MaxGeneration() + 1 {
				c := r.Client(src, slot, gen)
				k, err := TableKey(c)
				if err != nil {
					t.Fatal(err)
				}
				if IsSampleKey(k) {
					t.Fatalf("load key %s in the sample space", c)
				}
				id := c
				if !r.Shared(slot) {
					id = r.Sources[src] + "/" + c
				}
				if prev, ok := seen[k]; ok && prev != id {
					t.Fatalf("key %s for %s and %s", c, prev, id)
				}
				seen[k] = id
				if strings.Count(c, ".") == 3 {
					v4++
				}
			}
		}
	}
	gens := r.MaxGeneration() + 1
	if want := (r.SharedKeys + len(r.Sources)*(r.ActiveKeys-r.SharedKeys)) * gens; len(seen) != want {
		t.Errorf("%d distinct keys, want %d", len(seen), want)
	}
	if want := len(r.Sources) * r.ActiveKeys / r.IPv4Every * gens; v4 != want {
		t.Errorf("%d IPv4 clients, want %d", v4, want)
	}
	samples := map[[16]byte]bool{}
	for n := range 5000 {
		k, err := TableKey(r.Sample.SampleClient(n))
		if err != nil {
			t.Fatal(err)
		}
		if !IsSampleKey(k) || samples[k] {
			t.Fatalf("sample %d: key %v outside the sample space or repeated", n, k)
		}
		samples[k] = true
	}
}

func TestPickDistribution(t *testing.T) {
	r := smallRecipe()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	const n = 200000
	hot := 0
	counts := map[int]int{}
	for i := range uint64(n) {
		slot := r.Pick(42, 1, 2, i)
		if slot < 0 || slot >= r.ActiveKeys {
			t.Fatalf("slot %d out of range", slot)
		}
		if r.Hot(slot) {
			hot++
		}
		counts[slot]++
		if r.Pick(42, 1, 2, i) != slot {
			t.Fatal("Pick is not deterministic")
		}
	}
	if frac := float64(hot) / n; frac < 0.79 || frac > 0.81 {
		t.Errorf("hot share %.3f, want 0.80", frac)
	}
	if len(counts) != r.ActiveKeys {
		t.Errorf("%d slots drawn of %d", len(counts), r.ActiveKeys)
	}
	if r.Pick(42, 1, 2, 7) == r.Pick(43, 1, 2, 7) && r.Pick(42, 1, 2, 8) == r.Pick(43, 1, 2, 8) &&
		r.Pick(42, 1, 2, 9) == r.Pick(43, 1, 2, 9) {
		t.Error("the seed does not change the schedule")
	}
}

// TestGeneration checks the closed form against a brute-force replay of
// the churn order.
func TestGeneration(t *testing.T) {
	r := smallRecipe()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	gen := make([]int, r.ActiveKeys)
	for j := 0; j <= r.Replacements(); j++ {
		for _, slot := range []int{0, 1, 7, 999, 1000, 1999} {
			if got := r.Generation(slot, j); got != gen[slot] {
				t.Fatalf("slot %d after %d replacements: generation %d, want %d", slot, j, got, gen[slot])
			}
		}
		if j < r.Replacements() {
			gen[r.ChurnSlot(j)]++
		}
	}
	for slot, g := range gen {
		if g != r.Generation(slot, r.Replacements()) {
			t.Fatalf("slot %d: generation %d, want %d", slot, r.Generation(slot, r.Replacements()), g)
		}
	}
}

func TestReadResponse(t *testing.T) {
	resp := "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nX-Lab-Out-Rate: 7\r\nx-lab-authority: aggregate\r\n\r\nok" +
		"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
	r := bufio.NewReader(strings.NewReader(resp))
	status, vals, closeAfter, err := readResponse(r, []string{"X-Lab-Authority", "x-lab-out-rate", "X-Missing"})
	if err != nil || status != 200 || closeAfter || vals[0] != "aggregate" || vals[1] != "7" || vals[2] != "" {
		t.Fatalf("first: %d %q %v %v", status, vals, closeAfter, err)
	}
	status, _, closeAfter, err = readResponse(r, nil)
	if err != nil || status != 429 || !closeAfter {
		t.Fatalf("second: %d %v %v", status, closeAfter, err)
	}
	for _, bad := range []string{"HTTP/1.1 2x0 OK\r\n\r\n", "HTTP/1.1 200 OK\r\nno colon\r\n\r\n", "HTTP/1.1 200 OK\r\n\r\n"} {
		if _, _, _, err := readResponse(bufio.NewReader(strings.NewReader(bad)), nil); !errors.Is(err, ErrResponse) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, _, _, err := readResponse(bufio.NewReader(strings.NewReader("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nab")),
		nil); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("short body: %v", err)
	}
}

// TestConnRetriesStaleConnection: a keep-alive connection the server
// closed while idle is retried once on a new connection, and the server
// sees exactly one request per Get.
func TestConnRetriesStaleConnection(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var requests atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				br := bufio.NewReader(c)
				// One request per connection, then close: every reuse
				// finds a stale connection.
				for {
					line, err := br.ReadString('\n')
					if err != nil {
						return
					}
					if line == "\r\n" {
						break
					}
				}
				requests.Add(1)
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
			}()
		}
	}()
	c := Dial(ln.Addr().String())
	defer func() { _ = c.Close() }()
	for i := range 3 {
		status, _, err := c.Get(context.Background(), "X-Lab-Client", "::1", nil)
		if err != nil || status != 200 {
			t.Fatalf("request %d: %d %v", i, status, err)
		}
		time.Sleep(20 * time.Millisecond) // let the server close
	}
	if n := requests.Load(); n != 3 {
		t.Errorf("server saw %d requests, want 3", n)
	}
}

func TestHistogram(t *testing.T) {
	var h histogram
	for i := 1; i <= 1000; i++ {
		h.add(time.Duration(i) * 10 * time.Microsecond)
	}
	p := h.percentiles()
	if p.N != 1000 || p.Max != 10 || p.P50 < 4.9 || p.P50 > 5.1 || p.P99 < 9.7 || p.P99 > 9.95 {
		t.Errorf("percentiles %+v", p)
	}
	for _, us := range []uint64{0, 1, 127, 128, 1000, 123456, 1 << 40} {
		v := bucketValue(bucketOf(us))
		if us < 1<<30 && (v > us || float64(us-v) > 0.02*float64(us)) {
			t.Errorf("%d µs read back as %d", us, v)
		}
	}
}

// TestGeneratorRun drives two fake listeners for a short phase with
// churn and checks the counts, the schedule, and the churn keys.
func TestGeneratorRun(t *testing.T) {
	r := smallRecipe()
	r.Sources = r.Sources[:2]
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	clients := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		mu.Lock()
		clients[req.Header.Get(ClientHeader)]++
		mu.Unlock()
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	g, err := NewGenerator(r, 1, []string{addr, addr})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	p := Phase{Name: "churn", ID: 3, Rate: r.Rate, Duration: 2 * time.Second, Churn: true}
	res := g.Run(context.Background(), p)
	if res.Scheduled != 4000 || res.OK != 4000 || res.Errors != 0 || res.Shortfall != "" {
		t.Fatalf("result %+v", res)
	}
	if res.ElapsedS < 1.9 || res.ElapsedS > 3 {
		t.Errorf("elapsed %.2fs for a 2 s schedule", res.ElapsedS)
	}
	// Churn renewed 500 slots per second per source, each new key's
	// first request among the offered ones.
	renewed := 0
	for j := range 1000 {
		slot := r.ChurnSlot(j)
		if clients[r.Client(0, slot, r.Generation(slot, j+1))] > 0 {
			renewed++
		}
	}
	if renewed != 1000 {
		t.Errorf("%d of 1000 renewed keys requested", renewed)
	}
	sent, ok, failed := g.Totals()
	if sent != 4000 || ok != 4000 || failed != 0 {
		t.Errorf("totals %d %d %d", sent, ok, failed)
	}

	// A cancelled phase reports its shortfall instead of a lower rate.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	res = g.Run(ctx, Phase{Name: "cut", ID: 4, Rate: r.Rate, Duration: 2 * time.Second})
	if res.Shortfall == "" || res.OK >= res.Scheduled {
		t.Errorf("cut phase: %+v", res)
	}
}
