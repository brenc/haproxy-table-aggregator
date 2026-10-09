package qualify

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
)

func trace(t *testing.T, name string) *packageResult {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "traces", name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	pr, err := parseEvents(f)
	if err != nil {
		t.Fatal(err)
	}
	return pr
}

const testSHA = "0123456789abcdef"

// oneScenario is a judgment of scenario s (package "./p") against a
// trace, with the given records.
func oneScenario(t *testing.T, s Scenario, traceName string, recs ...labtest.Record) judgment {
	t.Helper()
	s.Package = "./p"
	if s.ID == "" {
		s.ID = "a"
	}
	if s.Test == "" {
		s.Test = "TestA"
	}
	if s.Covers == nil {
		s.Covers = []string{"tag"}
	}
	pr := trace(t, traceName)
	return judgment{
		manifest: &Manifest{
			Version: 1, Packages: []Package{{Path: "./p", Timeout: Duration(1)}}, Scenarios: []Scenario{s},
			Coverage:   []string{"tag"},
			Acceptance: []Acceptance{{ID: "X", Scenarios: []string{s.ID}, Checks: []string{CheckVerdicts}}},
		},
		version: "3.4.6-56332c5", sha256: testSHA,
		pkgs:     map[string]*pkgRun{"./p": {report: PackageReport{Path: "./p", Action: pr.Action}, result: pr}},
		records:  recs,
		identity: Identity{GitCommit: "c", ManifestSHA256: "m", HAProxy: HAProxyIdentity{SHA256: testSHA}},
	}
}

func judge(j judgment) *Report {
	r := &Report{}
	evaluate(j, r)
	return r
}

func wantViolation(t *testing.T, r *Report, substr string) {
	t.Helper()
	if r.Passed {
		t.Fatalf("run passed; want a violation containing %q", substr)
	}
	for _, v := range r.Violations {
		if strings.Contains(v, substr) {
			return
		}
	}
	t.Fatalf("no violation containing %q in %q", substr, r.Violations)
}

func labRecord(test, sha string) []labtest.Record {
	return []labtest.Record{
		{Kind: labtest.KindLab, Test: test, Lab: &labtest.LabRecord{
			Dir: "/tmp/l", HAProxySHA256: sha, HAProxyVersion: "3.4.6-56332c5", Nodes: []string{"a"},
			Configs: map[string]string{"a": "cfgsum"},
		}},
		{Kind: labtest.KindTraffic, Test: test, Lab: &labtest.LabRecord{
			Dir: "/tmp/l", Traffic: &lab.Traffic{Requests: 3, OK: 3, Probes: 7},
		}},
	}
}

func TestParseTraces(t *testing.T) {
	for name, want := range map[string]map[string]string{
		"pass.jsonl":         {"TestA": StatusPass, "TestA/sub": StatusPass},
		"skip-subtest.jsonl": {"TestA": StatusPass, "TestA/sub": StatusSkip},
		"timeout.jsonl":      {"TestA": StatusIncomplete},
		"killed.jsonl":       {"TestA": StatusIncomplete},
	} {
		pr := trace(t, name)
		for test, st := range want {
			if got := pr.Tests[test]; got == nil || got.Status != st {
				t.Errorf("%s: %s = %+v, want %s", name, test, got, st)
			}
		}
	}
	if pr := trace(t, "timeout.jsonl"); !pr.TimedOut || pr.Action != "fail" {
		t.Errorf("timeout trace: timed out %v, action %q", pr.TimedOut, pr.Action)
	}
	if pr := trace(t, "killed.jsonl"); pr.Action != "" || len(pr.Output) != 1 {
		t.Errorf("killed trace: action %q, output %q", pr.Action, pr.Output)
	}
}

func TestPassingRun(t *testing.T) {
	recs := append(labRecord("TestA/sub", testSHA), labtest.Record{
		Kind: labtest.KindMeasurement, Test: "TestA/sub",
		Measurement: &labtest.Measurement{Name: "authority_end", Value: 999, Unit: "ms"},
	})
	r := judge(oneScenario(t, Scenario{
		Live: true, Subtests: []string{"sub"},
		Measurements: []MeasureSpec{{Name: "authority_end", Unit: "ms", Max: 2000, Bound: "contract"}},
	}, "pass.jsonl", recs...))
	if !r.Passed || len(r.Violations) != 0 || !r.Acceptance[0].Passed || !r.Coverage[0].Passed {
		t.Fatalf("run did not pass: %q", r.Violations)
	}
	s := r.Scenarios[0]
	if s.Labs != 1 || s.Traffic.Requests != 3 || s.Traffic.Probes != 7 || len(s.Measurements) != 1 ||
		!s.Measurements[0].Within || r.Totals.Requests != 3 || r.Totals.Labs != 1 {
		t.Fatalf("scenario %+v totals %+v", s, r.Totals)
	}
}

// Every way a scenario can fall short is a violation, never a pass.
func TestViolations(t *testing.T) {
	m := func(v float64, unit string) labtest.Record {
		return labtest.Record{Kind: labtest.KindMeasurement, Test: "TestA", Measurement: &labtest.Measurement{
			Name: "authority_end", Value: v, Unit: unit,
		}}
	}
	spec := []MeasureSpec{{Name: "authority_end", Unit: "ms", Max: 2000, Bound: "contract"}}
	for name, c := range map[string]struct {
		s     Scenario
		trace string
		recs  []labtest.Record
		want  string
	}{
		"skipped subtest":     {Scenario{}, "skip-subtest.jsonl", nil, "TestA/sub skipped"},
		"timeout":             {Scenario{}, "timeout.jsonl", nil, "did not finish"},
		"killed":              {Scenario{}, "killed.jsonl", nil, "did not finish"},
		"missing test":        {Scenario{Test: "TestB"}, "pass.jsonl", nil, "never ran"},
		"missing subtest":     {Scenario{Subtests: []string{"other"}}, "pass.jsonl", nil, "required subtest other"},
		"live without lab":    {Scenario{Live: true}, "pass.jsonl", nil, "no lab record"},
		"bound exceeded":      {Scenario{Measurements: spec}, "pass.jsonl", []labtest.Record{m(2001, "ms")}, "outside the bound"},
		"wrong unit":          {Scenario{Measurements: spec}, "pass.jsonl", []labtest.Record{m(1, "count")}, "outside the bound"},
		"missing measurement": {Scenario{Measurements: spec}, "pass.jsonl", nil, "0 recorded"},
		"unknown measurement": {
			Scenario{},
			"pass.jsonl",
			[]labtest.Record{m(1, "ms")},
			"unknown measurement authority_end for scenario a",
		},
		"another binary's lab": {Scenario{Live: true}, "pass.jsonl", labRecord("TestA", "ffff"), "not the binary under test"},
	} {
		t.Run(name, func(t *testing.T) {
			r := judge(oneScenario(t, c.s, c.trace, c.recs...))
			wantViolation(t, r, c.want)
			if r.Acceptance[0].Passed {
				t.Error("acceptance passed despite the violation")
			}
		})
	}
}

func TestPackageLevelViolations(t *testing.T) {
	j := oneScenario(t, Scenario{}, "timeout.jsonl")
	pr := j.pkgs["./p"]
	pr.report.TimedOut = true
	pr.report.LeakedProcesses = []string{"pid 1: sleep 300"}
	pr.report.LeakedFiles = []string{"/tmp/x"}
	r := judge(j)
	for _, want := range []string{"timed out", "package result", "process left running", "file left behind"} {
		wantViolation(t, r, want)
	}

	j = oneScenario(t, Scenario{}, "pass.jsonl")
	j.pkgs["./p"].buildErr = "compile error"
	wantViolation(t, judge(j), "build failed")
}

func TestFilteredAndInapplicable(t *testing.T) {
	j := oneScenario(t, Scenario{}, "pass.jsonl")
	j.filter = regexp.MustCompile("^other$")
	r := judge(j)
	wantViolation(t, r, "not selected")
	if r.Complete {
		t.Error("a filtered run reported complete")
	}

	j = oneScenario(t, Scenario{Versions: []string{"3.2"}}, "pass.jsonl")
	r = judge(j)
	if r.Scenarios[0].Status != StatusNotApplicable {
		t.Fatalf("status %s", r.Scenarios[0].Status)
	}
	// The only scenario covering the tag did not apply: coverage fails.
	wantViolation(t, r, `coverage "tag"`)
}

func TestApplies(t *testing.T) {
	s := Scenario{Versions: []string{"3.4"}}
	for v, want := range map[string]bool{"3.4.6-56332c5": true, "3.4": true, "3.2.25-70469d3": false, "3.40.1": false} {
		if got := s.applies(v); got != want {
			t.Errorf("applies(%q) = %v", v, got)
		}
	}
}

func TestParseManifestRejects(t *testing.T) {
	for name, doc := range map[string]string{
		"unknown field":   `{"version": 1, "bogus": 1}`,
		"version":         `{"version": 2}`,
		"no timeout":      `{"version": 1, "packages": [{"path": "./p"}]}`,
		"unknown package": `{"version": 1, "scenarios": [{"id": "a", "package": "./q", "test": "TestA", "covers": ["x"]}]}`,
		"uncovered tag":   `{"version": 1, "coverage": ["x"]}`,
		"bad measurement": `{"version": 1, "packages": [{"path": "./p", "timeout": "1m"}], "scenarios": [{"id": "a",
			"package": "./p", "test": "TestA", "covers": ["x"], "measurements": [{"name": "m", "unit": "s", "max": 1}]}]}`,
		"unknown check":        `{"version": 1, "acceptance": [{"id": "A", "checks": ["vibes"]}]}`,
		"recipe not an object": `{"version": 1, "recipe": [1, 2]}`,
	} {
		if _, err := ParseManifest([]byte(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestDetailsAndUnits: a load run's per-second, byte, and percent
// measurements are judged like the others, and its detail record reaches
// the report and the summary.
func TestDetailsAndUnits(t *testing.T) {
	recs := append(labRecord("TestA", testSHA),
		labtest.Record{
			Kind: labtest.KindMeasurement, Test: "TestA",
			Measurement: &labtest.Measurement{Name: "achieved", Value: 98.5, Unit: "percent"},
		},
		labtest.Record{
			Kind: labtest.KindMeasurement, Test: "TestA",
			Measurement: &labtest.Measurement{Name: "rss", Value: 1 << 20, Unit: "bytes"},
		},
		labtest.Record{
			Kind: labtest.KindDetail, Test: "TestA",
			Detail: &labtest.DetailRecord{Name: "load", Text: "line one\nline two", Data: []byte(`{"x":1}`)},
		})
	minAchieved := 99.0
	r := judge(oneScenario(t, Scenario{
		Live: true,
		Measurements: []MeasureSpec{
			{Name: "achieved", Unit: "percent", Max: 100, Min: &minAchieved, Bound: "recipe"},
			{Name: "rss", Unit: "bytes", Max: 2 << 20, Bound: "caps"},
		},
	}, "pass.jsonl", recs...))
	wantViolation(t, r, "achieved = 98.5 percent outside the bound [99, 100]")
	if len(r.Details) != 1 || r.Details[0].Name != "load" || string(r.Details[0].Data) != `{"x":1}` {
		t.Fatalf("details %+v", r.Details)
	}
	var b strings.Builder
	if err := r.WriteSummary(&b); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "load (TestA):\n  line one\n  line two\n") {
		t.Errorf("summary lacks the detail text:\n%s", b.String())
	}
	for _, u := range []string{"ms", "count", "per_s", "bytes", "percent"} {
		doc := `{"version": 1, "packages": [{"path": "./p", "timeout": "1m"}], "scenarios": [{"id": "a",
			"package": "./p", "test": "TestA", "covers": ["x"], "measurements": [{"name": "m", "unit": "` + u +
			`", "max": 1, "bound": "b"}]}], "recipe": {"name": "r"}}`
		if _, err := ParseManifest([]byte(doc)); err != nil {
			t.Errorf("unit %s: %v", u, err)
		}
	}
}
