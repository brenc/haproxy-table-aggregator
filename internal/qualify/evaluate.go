package qualify

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
)

// pkgRun is one package's outcome: its report and parsed test2json
// stream (nil when the binary never ran).
type pkgRun struct {
	report PackageReport
	result *packageResult
	// buildErr is set when the test binary could not be built.
	buildErr string
}

// judgment is what evaluate needs besides the manifest.
type judgment struct {
	manifest *Manifest
	version  string // HAProxy's self-reported version
	sha256   string // the HAProxy binary's digest
	filter   *regexp.Regexp
	pkgs     map[string]*pkgRun
	records  []labtest.Record
	identity Identity
}

// evaluate judges a run and fills r's verdict fields.
func evaluate(j judgment, r *Report) {
	r.Complete = true
	r.Totals.ByStatus = map[string]int{}
	byID := map[string]*ScenarioReport{}
	for _, s := range j.manifest.Scenarios {
		sr := judgeScenario(j, s)
		if sr.Status == StatusNotSelected {
			r.Complete = false
		}
		r.Scenarios = append(r.Scenarios, sr)
		r.Totals.Scenarios++
		r.Totals.ByStatus[sr.Status]++
		r.Totals.Measurements += len(sr.Measurements)
		for _, v := range sr.Violations {
			r.Violations = append(r.Violations, sr.ID+": "+v)
		}
	}
	for i := range r.Scenarios {
		byID[r.Scenarios[i].ID] = &r.Scenarios[i]
	}

	identityViolations := checkIdentity(j)
	var cleanupViolations []string
	for _, p := range j.manifest.Packages {
		pr := j.pkgs[p.Path]
		if pr == nil {
			continue
		}
		var pv []string
		switch {
		case pr.buildErr != "":
			pv = append(pv, "build failed: "+pr.buildErr)
		case pr.result == nil:
			pv = append(pv, "did not run")
		default:
			if pr.report.TimedOut {
				pv = append(pv, "test binary timed out (-test.timeout)")
			}
			if pr.report.Killed {
				pv = append(pv, "test binary killed by the runner's watchdog")
			}
			if pr.report.Action != "pass" {
				pv = append(pv, fmt.Sprintf("package result %q (want pass)", pr.report.Action))
			}
		}
		for _, l := range pr.report.LeakedProcesses {
			cleanupViolations = append(cleanupViolations, p.Path+": process left running: "+l)
		}
		for _, l := range pr.report.LeakedFiles {
			cleanupViolations = append(cleanupViolations, p.Path+": file left behind: "+l)
		}
		for _, v := range pv {
			r.Violations = append(r.Violations, p.Path+": "+v)
		}
		r.Packages = append(r.Packages, pr.report)
	}
	r.Violations = append(r.Violations, identityViolations...)
	r.Violations = append(r.Violations, cleanupViolations...)

	for _, tag := range j.manifest.Coverage {
		c := CoverageCheck{Tag: tag}
		for _, s := range r.Scenarios {
			if slices.Contains(s.Covers, tag) {
				c.Scenarios = append(c.Scenarios, s.ID)
				c.Passed = c.Passed || (s.Passed && s.Status == StatusPass)
			}
		}
		if !c.Passed {
			r.Violations = append(r.Violations, fmt.Sprintf("coverage %q: no passing scenario (of %v)", tag, c.Scenarios))
		}
		r.Coverage = append(r.Coverage, c)
	}

	// Acceptance items are judged last: "verdicts" needs every other
	// violation known.
	others := len(r.Violations)
	for _, a := range j.manifest.Acceptance {
		ac := AcceptanceCheck{ID: a.ID, Text: a.Text, Scenarios: a.Scenarios, Checks: a.Checks}
		for _, id := range a.Scenarios {
			s := byID[id]
			if s.Status == StatusNotApplicable {
				continue
			}
			if !s.Passed {
				ac.Violations = append(ac.Violations, fmt.Sprintf("scenario %s: %s", id, s.Status))
			}
		}
		for _, c := range a.Checks {
			switch c {
			case CheckVerdicts:
				if others > 0 {
					ac.Violations = append(ac.Violations, fmt.Sprintf("%d violations in the run", others))
				}
			case CheckIdentity:
				ac.Violations = append(ac.Violations, identityViolations...)
			case CheckCleanup:
				ac.Violations = append(ac.Violations, cleanupViolations...)
			}
		}
		ac.Passed = len(ac.Violations) == 0
		r.Acceptance = append(r.Acceptance, ac)
	}
	for _, rec := range j.records {
		switch {
		case rec.Kind == labtest.KindConfig && rec.Config != nil:
			r.Configs = append(r.Configs, ConfigRecord{
				Test: rec.Test, Name: rec.Config.Name, SHA256: rec.Config.SHA256, Path: rec.Config.Path,
			})
		case rec.Kind == labtest.KindLab && rec.Lab != nil:
			r.Totals.Labs++
			for _, n := range rec.Lab.Nodes {
				r.Configs = append(r.Configs, ConfigRecord{
					Test: rec.Test, Name: "haproxy-" + n + ".cfg", SHA256: rec.Lab.Configs[n],
				})
			}
		case rec.Kind == labtest.KindDetail && rec.Detail != nil:
			r.Details = append(r.Details, Detail{Test: rec.Test, DetailRecord: *rec.Detail})
		case rec.Kind == labtest.KindTraffic && rec.Lab != nil:
			if t := rec.Lab.Traffic; t != nil {
				r.Totals.Requests += t.Requests
				r.Totals.Probes += t.Probes
				r.Totals.RequestErrors += t.Errors
			}
		}
	}
	r.Passed = len(r.Violations) == 0
	if r.Violations == nil {
		r.Violations = []string{}
	}
}

// inTree reports whether test is name or one of its subtests.
func inTree(test, name string) bool { return test == name || strings.HasPrefix(test, name+"/") }

func judgeScenario(j judgment, s Scenario) ScenarioReport {
	sr := ScenarioReport{ID: s.ID, Package: s.Package, Test: s.Test, Covers: s.Covers}
	if !s.applies(j.version) {
		sr.Status, sr.Passed, sr.Violations = StatusNotApplicable, true, []string{}
		return sr
	}
	if j.filter != nil && !j.filter.MatchString(s.ID) {
		sr.Status = StatusNotSelected
		sr.Violations = append(sr.Violations, "not selected by the -run filter; the run is incomplete")
		return sr
	}
	pr := j.pkgs[s.Package]
	if pr == nil || pr.result == nil {
		sr.Status = StatusMissing
		sr.Violations = append(sr.Violations, "package "+s.Package+" did not run")
		return sr
	}
	tree := pr.result.tree(s.Test)
	if len(tree) == 0 {
		sr.Status = StatusMissing
		sr.Violations = append(sr.Violations, "test "+s.Test+" never ran")
		return sr
	}
	top := tree[0]
	sr.Status, sr.ElapsedS = top.Status, top.Elapsed
	for _, t := range tree {
		switch t.Status {
		case StatusPass:
		case StatusSkip:
			sr.Violations = append(sr.Violations, t.Name+" skipped (a skip never counts as a pass)")
		case StatusFail:
			sr.Violations = append(sr.Violations, t.Name+" failed")
		default:
			sr.Violations = append(sr.Violations, t.Name+" did not finish (timeout, crash, or kill)")
		}
		if t.Status != StatusPass && len(t.Output) > 0 && t.Name != top.Name {
			sr.Output = append(sr.Output, t.Output...)
		}
	}
	if top.Status != StatusPass {
		sr.Output = append(sr.Output, top.Output...)
	}
	if len(s.Subtests) > 0 {
		sr.Subtests = map[string]string{}
	}
	for _, sub := range s.Subtests {
		t := pr.result.Tests[s.Test+"/"+sub]
		if t == nil {
			sr.Subtests[sub] = StatusMissing
			sr.Violations = append(sr.Violations, "required subtest "+sub+" never ran")
			continue
		}
		sr.Subtests[sub] = t.Status
	}

	for _, rec := range j.records {
		if !inTree(rec.Test, s.Test) || rec.Lab == nil || !ownsRecord(j, s, rec) {
			continue
		}
		if rec.Kind == labtest.KindLab {
			sr.Labs++
		}
		if t := rec.Lab.Traffic; rec.Kind == labtest.KindTraffic && t != nil {
			sr.Traffic.Requests += t.Requests
			sr.Traffic.OK += t.OK
			sr.Traffic.Denied += t.Denied
			sr.Traffic.OtherStatus += t.OtherStatus
			sr.Traffic.Errors += t.Errors
			sr.Traffic.Probes += t.Probes
			sr.Traffic.ProbeErrors += t.ProbeErrors
		}
	}
	if s.Live && sr.Labs == 0 {
		sr.Violations = append(sr.Violations, "no lab record: the scenario did not run against HAProxy")
	}

	for _, rec := range j.records {
		if rec.Kind != labtest.KindMeasurement || rec.Measurement == nil || !inTree(rec.Test, s.Test) ||
			!ownsRecord(j, s, rec) {
			continue
		}
		m := MeasurementResult{Test: rec.Test, Measurement: *rec.Measurement, Max: rec.Measurement.Bound}
		known := false
		for _, spec := range s.Measurements {
			if spec.Name == m.Name {
				known = true
				m.Max, m.Min = spec.Max, spec.Min
				m.Within = m.Unit == spec.Unit && m.Value <= spec.Max && (spec.Min == nil || m.Value >= *spec.Min)
			}
		}
		if !known {
			// A measurement the manifest does not bound would otherwise
			// go unjudged; every recorded one must be listed.
			sr.Violations = append(sr.Violations, fmt.Sprintf("%s: unknown measurement %s for scenario %s "+
				"(not in the manifest)", m.Test, m.Name, s.ID))
		}
		sr.Measurements = append(sr.Measurements, m)
	}
	for _, spec := range s.Measurements {
		want := max(spec.Count, 1)
		n := 0
		for _, m := range sr.Measurements {
			if m.Name != spec.Name {
				continue
			}
			n++
			if !m.Within {
				where := spec.Bound
				if m.Start != "" {
					where += "; from " + m.Start
				}
				sr.Violations = append(sr.Violations, fmt.Sprintf("%s: %s = %s %s outside the bound %s %s (%s)",
					m.Test, m.Name, num(m.Value), m.Unit, rangeText(spec), spec.Unit, where))
			}
		}
		if n < want {
			sr.Violations = append(sr.Violations, fmt.Sprintf("measurement %s: %d recorded, want at least %d",
				spec.Name, n, want))
		}
	}
	sr.Passed = len(sr.Violations) == 0
	if sr.Violations == nil {
		sr.Violations = []string{}
	}
	return sr
}

// ownsRecord reports whether rec belongs to scenario s's package: two
// packages may hold tests of the same name.
func ownsRecord(j judgment, s Scenario, rec labtest.Record) bool {
	pr := j.pkgs[s.Package]
	return pr != nil && pr.result != nil && pr.result.Tests[rec.Test] != nil
}

func rangeText(spec MeasureSpec) string {
	if spec.Min != nil {
		return "[" + num(*spec.Min) + ", " + num(spec.Max) + "]"
	}
	return "<= " + num(spec.Max)
}

func num(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// checkIdentity requires the run to identify exactly what it executed:
// the HAProxy binary (every lab used it), the test binaries, the
// manifest and commit, and every lab node's configuration. Request
// counts come with every lab record (package labtest).
func checkIdentity(j judgment) []string {
	var out []string
	if j.identity.HAProxy.SHA256 == "" || j.identity.ManifestSHA256 == "" || j.identity.GitCommit == "" {
		out = append(out, "identity: HAProxy digest, manifest digest, or commit missing")
	}
	for path, b := range j.identity.TestBinaries {
		if b.SHA256 == "" {
			out = append(out, "identity: no digest for test binary "+path)
		}
	}
	labs, configs := 0, 0
	for _, rec := range j.records {
		switch rec.Kind {
		case labtest.KindLab:
			if rec.Lab == nil {
				out = append(out, "identity: malformed lab record from "+rec.Test)
				continue
			}
			labs++
			if rec.Lab.HAProxySHA256 != j.sha256 {
				out = append(out, fmt.Sprintf("identity: %s ran HAProxy %s (sha256 %s), not the binary under test (%s)",
					rec.Test, rec.Lab.HAProxyPath, rec.Lab.HAProxySHA256, j.sha256))
			}
			if rec.Lab.HAProxyVersion != j.version {
				out = append(out, fmt.Sprintf("identity: %s ran HAProxy version %s, want %s", rec.Test,
					rec.Lab.HAProxyVersion, j.version))
			}
			for _, n := range rec.Lab.Nodes {
				if rec.Lab.Configs[n] == "" {
					out = append(out, fmt.Sprintf("identity: %s: node %s's configuration not recorded", rec.Test, n))
				}
			}
			configs += len(rec.Lab.Configs)
		case labtest.KindConfig:
			configs++
		}
	}
	if labs == 0 && hasLive(j) {
		out = append(out, "identity: no lab records at all")
	}
	if configs == 0 && hasLive(j) {
		out = append(out, "identity: no configurations recorded")
	}
	return out
}

func hasLive(j judgment) bool {
	for _, s := range j.manifest.Scenarios {
		if s.Live && s.applies(j.version) && (j.filter == nil || j.filter.MatchString(s.ID)) {
			return true
		}
	}
	return false
}
