package qualify

import (
	"cmp"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
)

// ReportSchema identifies the report format.
const ReportSchema = "hta-qualify/1"

// Report is a qualification run's machine-readable result (report.json).
type Report struct {
	Schema string `json:"schema"`
	// Passed is true only when Violations is empty.
	Passed bool `json:"passed"`
	// Complete is false when scenarios were filtered out of the run, which
	// is itself a violation.
	Complete   bool              `json:"complete"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	DurationS  float64           `json:"duration_s"`
	RunDir     string            `json:"run_dir"`
	Identity   Identity          `json:"identity"`
	Packages   []PackageReport   `json:"packages"`
	Scenarios  []ScenarioReport  `json:"scenarios"`
	Acceptance []AcceptanceCheck `json:"acceptance"`
	Coverage   []CoverageCheck   `json:"coverage"`
	Configs    []ConfigRecord    `json:"configs"`
	// Details are the tests' structured results beyond measurements
	// (labtest.Detail), in record order.
	Details []Detail `json:"details,omitempty"`
	Totals  Totals   `json:"totals"`
	// Violations lists every reason the run did not pass.
	Violations []string `json:"violations"`
}

// Identity records exactly what ran.
type Identity struct {
	GitCommit string `json:"git_commit"`
	// GitDirty lists uncommitted changes (git status --porcelain).
	GitDirty       []string          `json:"git_dirty"`
	GoVersion      string            `json:"go_version"`
	GOOS           string            `json:"goos"`
	GOARCH         string            `json:"goarch"`
	CPUs           int               `json:"cpus"`
	Kernel         string            `json:"kernel,omitempty"`
	Race           bool              `json:"race"`
	Seed           uint64            `json:"seed"`
	Manifest       string            `json:"manifest"`
	ManifestSHA256 string            `json:"manifest_sha256"`
	Filter         string            `json:"filter,omitempty"`
	HAProxy        HAProxyIdentity   `json:"haproxy"`
	TestBinaries   map[string]Binary `json:"test_binaries"`
	TempRoot       string            `json:"temp_root"`
}

// HAProxyIdentity is the binary under test.
type HAProxyIdentity struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	Version   string `json:"version"`
	VV        string `json:"vv"`
	BuildInfo string `json:"build_info,omitempty"`
	// Guard is the verdict line of scripts/verify-haproxy.sh for this
	// binary ("<version> <sha256> <kind> (<dir>)", the kind saying
	// whether it is the pinned reference build or a host build), or ""
	// when the run did not come through the guarded matrix targets.
	Guard string `json:"guard,omitempty"`
}

// Binary is a test binary the runner built and ran.
type Binary struct {
	ImportPath string `json:"import_path"`
	SHA256     string `json:"sha256"`
	Size       int64  `json:"size"`
}

// PackageReport is one package's run.
type PackageReport struct {
	Path     string  `json:"path"`
	Action   string  `json:"action"`
	ElapsedS float64 `json:"elapsed_s"`
	TimedOut bool    `json:"timed_out"`
	Killed   bool    `json:"killed"`
	ExitErr  string  `json:"exit_error,omitempty"`
	Log      string  `json:"log"`
	// LeakedProcesses and LeakedFiles are what remained after the
	// package's binary exited; the runner removed them.
	LeakedProcesses []string `json:"leaked_processes"`
	LeakedFiles     []string `json:"leaked_files"`
	Output          []string `json:"output,omitempty"`
}

// ScenarioReport is one scenario's verdict.
type ScenarioReport struct {
	ID           string              `json:"id"`
	Package      string              `json:"package"`
	Test         string              `json:"test"`
	Status       string              `json:"status"`
	Passed       bool                `json:"passed"`
	ElapsedS     float64             `json:"elapsed_s"`
	Covers       []string            `json:"covers"`
	Subtests     map[string]string   `json:"subtests,omitempty"`
	Labs         int                 `json:"labs"`
	Traffic      lab.Traffic         `json:"traffic"`
	Measurements []MeasurementResult `json:"measurements"`
	Violations   []string            `json:"violations"`
	Output       []string            `json:"failure_output,omitempty"`
}

// Scenario statuses besides the test outcomes.
const (
	StatusNotApplicable = "not_applicable"
	StatusNotSelected   = "not_selected"
)

// MeasurementResult is one recorded measurement and its judgment.
type MeasurementResult struct {
	Test string `json:"test"`
	labtest.Measurement
	Max    float64  `json:"max"`
	Min    *float64 `json:"min,omitempty"`
	Within bool     `json:"within"`
}

// AcceptanceCheck is one acceptance item's verdict.
type AcceptanceCheck struct {
	ID         string   `json:"id"`
	Text       string   `json:"text"`
	Passed     bool     `json:"passed"`
	Scenarios  []string `json:"scenarios"`
	Checks     []string `json:"checks,omitempty"`
	Violations []string `json:"violations"`
}

// CoverageCheck is one required coverage tag's verdict.
type CoverageCheck struct {
	Tag       string   `json:"tag"`
	Scenarios []string `json:"scenarios"`
	Passed    bool     `json:"passed"`
}

// ConfigRecord is a configuration a test ran with, kept under the run
// directory.
type ConfigRecord struct {
	Test   string `json:"test"`
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Path   string `json:"path,omitempty"`
}

// Detail is one test's structured result (labtest.DetailRecord).
type Detail struct {
	Test string `json:"test"`
	labtest.DetailRecord
}

// Totals summarizes the run.
type Totals struct {
	Scenarios     int            `json:"scenarios"`
	ByStatus      map[string]int `json:"by_status"`
	Labs          int            `json:"labs"`
	Requests      uint64         `json:"requests"`
	Probes        uint64         `json:"probes"`
	RequestErrors uint64         `json:"request_errors"`
	Measurements  int            `json:"measurements"`
}

// WriteSummary writes a concise human summary of r.
func (r *Report) WriteSummary(w io.Writer) error {
	var b strings.Builder
	verdict := "PASSED"
	if !r.Passed {
		verdict = "FAILED"
	}
	dirty := ""
	if len(r.Identity.GitDirty) > 0 {
		dirty = fmt.Sprintf(" (+%d uncommitted changes)", len(r.Identity.GitDirty))
	}
	fmt.Fprintf(&b, "qualification %s in %s: haproxy %s sha256 %s\n", verdict,
		time.Duration(r.DurationS*float64(time.Second)).Round(time.Second), r.Identity.HAProxy.Version,
		r.Identity.HAProxy.SHA256)
	fmt.Fprintf(&b, "  commit %s%s, %s, race %v, seed %d, manifest sha256 %s\n", short(r.Identity.GitCommit), dirty,
		r.Identity.GoVersion, r.Identity.Race, r.Identity.Seed, short(r.Identity.ManifestSHA256))
	if g := r.Identity.HAProxy.Guard; g != "" {
		fmt.Fprintf(&b, "  guard: %s\n", g)
	} else {
		fmt.Fprintln(&b, "  guard: none (not run through scripts/verify-haproxy.sh; not an upstream-matrix result)")
	}
	fmt.Fprintln(&b, "acceptance:")
	for _, a := range r.Acceptance {
		mark := "pass"
		if !a.Passed {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "  [%s] %s %s\n", mark, a.ID, a.Text)
	}
	var st []string
	for _, k := range slices.Sorted(maps.Keys(r.Totals.ByStatus)) {
		st = append(st, fmt.Sprintf("%d %s", r.Totals.ByStatus[k], k))
	}
	fmt.Fprintf(&b, "scenarios: %d (%s)\n", r.Totals.Scenarios, strings.Join(st, ", "))
	fmt.Fprintln(&b, "measurements (worst recorded / bound):")
	for _, m := range worst(r.Scenarios) {
		fmt.Fprintf(&b, "  %-44s %10s / %-8s %s n=%d\n", m.name, num(m.worst), num(m.bound), m.unit, m.n)
	}
	for _, d := range r.Details {
		fmt.Fprintf(&b, "%s (%s):\n", d.Name, d.Test)
		for l := range strings.Lines(d.Text) {
			fmt.Fprintf(&b, "  %s", l)
		}
		if !strings.HasSuffix(d.Text, "\n") {
			fmt.Fprintln(&b)
		}
	}
	fmt.Fprintf(&b, "traffic: %d lab requests (%d errors), %d probes, %d labs\n", r.Totals.Requests,
		r.Totals.RequestErrors, r.Totals.Probes, r.Totals.Labs)
	if len(r.Violations) == 0 {
		fmt.Fprintln(&b, "violations: none")
	} else {
		fmt.Fprintf(&b, "violations (%d):\n", len(r.Violations))
		for _, v := range r.Violations {
			fmt.Fprintf(&b, "  - %s\n", v)
		}
	}
	fmt.Fprintf(&b, "report: %s\n", r.RunDir)
	_, err := io.WriteString(w, b.String())
	return err
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

type worstMeasurement struct {
	name, unit   string
	worst, bound float64
	n            int
}

// worst returns, per measurement name and unit, the largest value
// recorded and the tightest bound applied.
func worst(scs []ScenarioReport) []worstMeasurement {
	byKey := map[string]*worstMeasurement{}
	for _, s := range scs {
		for _, m := range s.Measurements {
			k := m.Name + "\x00" + m.Unit
			w := byKey[k]
			if w == nil {
				w = &worstMeasurement{name: m.Name, unit: m.Unit, worst: m.Value, bound: m.Max}
				byKey[k] = w
			}
			w.worst, w.bound = max(w.worst, m.Value), min(w.bound, m.Max)
			w.n++
		}
	}
	out := make([]worstMeasurement, 0, len(byKey))
	for _, w := range byKey {
		out = append(out, *w)
	}
	slices.SortFunc(out, func(a, b worstMeasurement) int { return cmp.Compare(a.name, b.name) })
	return out
}
