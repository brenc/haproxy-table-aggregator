package labtest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
)

// Environment variables the failure-qualification runner (cmd/htaqualify)
// sets for the tests it drives. Without them the helpers below only log.
const (
	// EnvQualifyDir names a directory receiving this process's
	// qualification records (records-<pid>.jsonl) and copies of the
	// configurations the tests ran with (configs/).
	EnvQualifyDir = "HTA_QUALIFY_DIR"
	// EnvQualifySeed is the run's random seed (a decimal uint64).
	EnvQualifySeed = "HTA_QUALIFY_SEED"
	// EnvQualifyRecipe carries the manifest's workload recipe (compact
	// JSON) when the manifest has one (the load qualification). Tests
	// that need it skip without it, so `make lab-test` never runs them.
	EnvQualifyRecipe = "HTA_QUALIFY_RECIPE"
)

// DefaultSeed is the seed Seed returns when the runner sets none, so a
// plain `go test` run is as reproducible as a qualification run.
const DefaultSeed uint64 = 16

// Record kinds written to records-<pid>.jsonl.
const (
	KindMeasurement = "measurement"
	KindLab         = "lab"
	KindTraffic     = "traffic"
	KindConfig      = "config"
	KindDetail      = "detail"
)

// Measurement is one timing or count a test measured for qualification.
// Timings are measured through HAProxy's own decisions (requests sent to
// a node's listeners), not through the daemon's internal state, unless
// Start and End say otherwise.
type Measurement struct {
	// Name identifies what was measured, stable across runs, e.g.
	// "authority_end_after_last_publication".
	Name string `json:"name"`
	// Value is the measured quantity in Unit ("ms", "count", "per_s",
	// "bytes", or "percent"; the manifest bounds each). For a
	// detection interval it is an upper bound: the time from Start to
	// the first decision that showed End.
	Value float64 `json:"value"`
	Unit  string  `json:"unit"`
	// Bound is the limit the test itself asserts, for reference; the
	// runner judges against its manifest, not this.
	Bound float64 `json:"bound"`
	// Start and End define the interval (or what was counted).
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`
	// ResolutionMS is the spacing of the decisions End was detected by;
	// UncertaintyMS bounds how much earlier than Value the true end may
	// lie (the gap between the last decision before End and the first
	// one showing it, plus any clock reading error stated in Note).
	ResolutionMS  float64 `json:"resolution_ms,omitempty"`
	UncertaintyMS float64 `json:"uncertainty_ms,omitempty"`
	// Samples is how many decisions or checks the value rests on.
	Samples int    `json:"samples,omitempty"`
	Note    string `json:"note,omitempty"`
}

// Record is one line of records-<pid>.jsonl: exactly one of
// Measurement, Lab (for KindLab and KindTraffic), and Config is set, as
// Kind says. A lab is recorded when it starts (KindLab: binary and
// configurations), so a test that never finishes still identifies what
// it ran, and again with its traffic once it closed (KindTraffic).
type Record struct {
	Kind string `json:"kind"`
	// Test is the full name of the test that wrote the record.
	Test        string        `json:"test"`
	Measurement *Measurement  `json:"measurement,omitempty"`
	Lab         *LabRecord    `json:"lab,omitempty"`
	Config      *ConfigRecord `json:"config,omitempty"`
	Detail      *DetailRecord `json:"detail,omitempty"`
}

// DetailRecord is a test's structured result beyond its measurements
// (the load qualification's phases, resources, and samples), carried
// into the report as is, with a short human summary for summary.txt.
type DetailRecord struct {
	Name string          `json:"name"`
	Text string          `json:"text,omitempty"`
	Data json.RawMessage `json:"data"`
}

// LabRecord identifies one lab a test started: the HAProxy binary, each
// node's configuration, and the traffic lab clients sent it.
type LabRecord struct {
	// Dir is the lab's directory, which identifies it within a run.
	Dir            string   `json:"dir"`
	HAProxyPath    string   `json:"haproxy_path"`
	HAProxySHA256  string   `json:"haproxy_sha256"`
	HAProxyVersion string   `json:"haproxy_version"`
	Period         string   `json:"period"`
	Nodes          []string `json:"nodes,omitempty"`
	// Configs maps each node to the SHA-256 of its HAProxy
	// configuration, kept under configs/ in the qualification directory.
	Configs map[string]string `json:"configs,omitempty"`
	// Traffic is set in KindTraffic records only.
	Traffic *lab.Traffic `json:"traffic,omitempty"`
}

// ConfigRecord names a configuration copy kept under the qualification
// directory.
type ConfigRecord struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	// Path is relative to the qualification directory.
	Path string `json:"path"`
}

var writeMu sync.Mutex

func writeRecord(tb testing.TB, r Record) {
	tb.Helper()
	dir := os.Getenv(EnvQualifyDir)
	if dir == "" {
		return
	}
	r.Test = tb.Name()
	b, err := json.Marshal(r)
	if err != nil {
		tb.Fatalf("qualification record: %v", err)
	}
	writeMu.Lock()
	defer writeMu.Unlock()
	path := filepath.Join(dir, fmt.Sprintf("records-%d.jsonl", os.Getpid()))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600) //nolint:gosec // G304: the runner's directory
	if err != nil {
		tb.Fatalf("qualification record: %v", err)
	}
	_, err = f.Write(append(b, '\n'))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		tb.Fatalf("qualification record: %v", err)
	}
}

// Measure logs m and, under the qualification runner, records it for
// the run's report.
func Measure(tb testing.TB, m Measurement) {
	tb.Helper()
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		tb.Fatalf("measurement %s: value %v", m.Name, m.Value)
	}
	tb.Logf("measure %s = %s %s (bound %s; start: %s; end: %s; resolution %s ms, uncertainty %s ms, %d samples)",
		m.Name, num(m.Value), m.Unit, num(m.Bound), m.Start, m.End, num(m.ResolutionMS), num(m.UncertaintyMS), m.Samples)
	writeRecord(tb, Record{Kind: KindMeasurement, Measurement: &m})
}

func num(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// Detail logs text and, under the qualification runner, records data
// (marshalled to JSON) and text as the test's named detail for the run's
// report.
func Detail(tb testing.TB, name, text string, data any) {
	tb.Helper()
	b, err := json.Marshal(data)
	if err != nil {
		tb.Fatalf("detail %s: %v", name, err)
	}
	tb.Logf("detail %s:\n%s", name, text)
	writeRecord(tb, Record{Kind: KindDetail, Detail: &DetailRecord{Name: name, Text: text, Data: b}})
}

// Recipe returns the manifest's workload recipe (EnvQualifyRecipe), or
// skips the test when there is none.
func Recipe(tb testing.TB) []byte {
	tb.Helper()
	v := os.Getenv(EnvQualifyRecipe)
	if v == "" {
		tb.Skipf("%s not set: load tests run only from a load manifest (make load)", EnvQualifyRecipe)
	}
	return []byte(v)
}

// Seed returns the run's random seed: EnvQualifySeed when set, else
// DefaultSeed. Tests use it for every randomized choice they make, so a
// run is repeatable from its report.
func Seed(tb testing.TB) uint64 {
	tb.Helper()
	v := os.Getenv(EnvQualifySeed)
	if v == "" {
		return DefaultSeed
	}
	s, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		tb.Fatalf("%s=%q: %v", EnvQualifySeed, v, err)
	}
	return s
}

// RecordConfig keeps a copy of a configuration a test ran with (a
// daemon's JSON, for example) under the qualification directory, with
// its SHA-256 in the run's records. It does nothing outside a
// qualification run. The content must hold no secrets; test
// configurations reference credential files, never embed them.
func RecordConfig(tb testing.TB, name string, content []byte) {
	tb.Helper()
	rel, sum, ok := keepConfig(tb, name, content)
	if ok {
		writeRecord(tb, Record{Kind: KindConfig, Config: &ConfigRecord{Name: name, SHA256: sum, Path: rel}})
	}
}

func keepConfig(tb testing.TB, name string, content []byte) (rel, sum string, ok bool) {
	tb.Helper()
	h := sha256.Sum256(content)
	sum = hex.EncodeToString(h[:])
	dir := os.Getenv(EnvQualifyDir)
	if dir == "" {
		return "", sum, false
	}
	rel = filepath.Join("configs", sum[:16]+"-"+sanitize(name))
	root, err := os.OpenRoot(dir)
	if err != nil {
		tb.Fatalf("keep configuration: %v", err)
	}
	defer func() { _ = root.Close() }()
	if err := root.MkdirAll("configs", 0o750); err != nil {
		tb.Fatalf("keep configuration: %v", err)
	}
	if err := root.WriteFile(rel, content, 0o600); err != nil {
		tb.Fatalf("keep configuration: %v", err)
	}
	return rel, sum, true
}

func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '.':
			return r
		default:
			return '_'
		}
	}, s)
}

// recordLab records a started lab's binary and node configurations,
// and returns a function recording its traffic once it closed (traffic
// may be nil: a custom node has no lab listeners).
func recordLab(tb testing.TB, dir string, rec lab.RunRecord, nodes []*lab.Node, traffic func() lab.Traffic) func() {
	tb.Helper()
	lr := &LabRecord{
		Dir: dir, HAProxyPath: rec.HAProxyPath, HAProxySHA256: rec.HAProxySHA256, HAProxyVersion: rec.HAProxyVersion,
		Period: rec.Period, Configs: map[string]string{},
	}
	for _, n := range nodes {
		lr.Nodes = append(lr.Nodes, n.Name)
		b, err := os.ReadFile(n.ConfigPath)
		if err != nil {
			tb.Fatalf("read node %s configuration: %v", n.Name, err)
		}
		_, sum, _ := keepConfig(tb, "haproxy-"+n.Name+".cfg", b)
		lr.Configs[n.Name] = sum
	}
	writeRecord(tb, Record{Kind: KindLab, Lab: lr})
	return func() {
		if traffic == nil {
			return
		}
		t := traffic()
		writeRecord(tb, Record{Kind: KindTraffic, Lab: &LabRecord{Dir: dir, Traffic: &t}})
	}
}

// Decision is one authority decision a test observed through HAProxy:
// when the request was sent and whether the frozen rule made it
// aggregate.
type Decision struct {
	Sent      time.Time
	Aggregate bool
}

// AuthorityEnd measures, from decisions sorted by Sent, how long after
// start HAProxy stopped deciding with aggregate authority: up to the
// first local decision that no aggregate decision follows. uncertainty
// is how much earlier the true end may lie: back to the last aggregate
// decision, or to start when none came after it. n counts the decisions
// sent after start. ok is false when no decision came after start or the
// last one was still aggregate.
func AuthorityEnd(ds []Decision, start time.Time) (value, uncertainty time.Duration, n int, ok bool) {
	lastAgg := start
	var end time.Time
	for _, d := range ds {
		if d.Sent.Before(start) {
			continue
		}
		n++
		switch {
		case d.Aggregate:
			lastAgg, end = d.Sent, time.Time{}
		case end.IsZero():
			end = d.Sent
		}
	}
	if end.IsZero() {
		return 0, 0, n, false
	}
	return end.Sub(start), end.Sub(lastAgg), n, true
}

// MeasureAuthorityEnd records AuthorityEnd of ds after startAt as
// measurement name (in ms), with startDesc defining startAt, and fails
// the test when authority never ended. resolution is the decisions'
// spacing; bound is the test's own limit.
func MeasureAuthorityEnd(tb testing.TB, name, startDesc string, startAt time.Time, ds []Decision,
	bound, resolution time.Duration,
) time.Duration {
	tb.Helper()
	v, u, n, ok := AuthorityEnd(ds, startAt)
	if !ok {
		tb.Errorf("%s: authority did not end after %s (%d decisions after it)", name, startDesc, n)
		return 0
	}
	Measure(tb, Measurement{
		Name: name, Value: MS(v), Unit: "ms", Bound: MS(bound),
		Start:        startDesc,
		End:          "first request decided locally by HAProxy with no aggregate decision after it",
		ResolutionMS: MS(resolution), UncertaintyMS: MS(u), Samples: n,
	})
	return v
}

// MS converts d to milliseconds for a Measurement.
func MS(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
