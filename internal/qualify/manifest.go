// Package qualify runs the failure-qualification scenarios of
// docs/plans/16-failure-qualification.md against one stock HAProxy
// binary and judges them: it builds each listed test package once, runs
// the manifest's tests through test2json with a fixed seed, reads the
// measurements and lab records the tests write (package labtest), checks
// that every owned process and file is gone afterwards, and writes a
// machine-readable report and a short summary.
//
// A run passes only when every applicable scenario ran and passed with
// no skip anywhere in it, every required measurement was recorded within
// the manifest's bound, every lab used the expected binary, every
// required coverage tag is met, and nothing was left behind. A timeout,
// a crash, a skip, or a missing scenario is a violation, never a pass.
package qualify

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// DefaultManifest is the embedded qualification manifest.
//
//go:embed manifest.json
var DefaultManifest []byte

// DefaultManifestName names DefaultManifest in reports.
const DefaultManifestName = "internal/qualify/manifest.json (embedded)"

// Manifest lists what a qualification run executes and how it is judged.
type Manifest struct {
	// Version is the manifest format, 1.
	Version int `json:"version"`
	// Seed is the random seed the tests receive (HTA_QUALIFY_SEED).
	Seed uint64 `json:"seed"`
	// Race builds the test binaries with the race detector.
	Race bool `json:"race"`
	// Packages are the Go packages to build and run, in run order.
	Packages []Package `json:"packages"`
	// Scenarios are the tests to run and judge.
	Scenarios []Scenario `json:"scenarios"`
	// Coverage lists tags that some passing scenario must cover.
	Coverage []string `json:"coverage"`
	// Acceptance maps the phase's acceptance items to scenarios and
	// runner checks.
	Acceptance []Acceptance `json:"acceptance"`
	// Recipe, when set, is a workload description (a JSON object) the
	// tests receive verbatim, compacted, in labtest.EnvQualifyRecipe:
	// the load qualification freezes its workload here, so the
	// manifest's SHA-256 covers it.
	Recipe json.RawMessage `json:"recipe,omitempty"`
}

// Package is one Go package of the run.
type Package struct {
	// Path is the package pattern relative to the module root, e.g.
	// "./cmd/htad".
	Path string `json:"path"`
	// Timeout bounds the package's test binary (-test.timeout); the
	// runner kills its process group a little after it.
	Timeout Duration `json:"timeout"`
	// Env adds environment variables for the package's test binary.
	Env map[string]string `json:"env,omitempty"`
}

// Scenario is one top-level test and what its run must show.
type Scenario struct {
	// ID is the scenario's stable name in reports.
	ID string `json:"id"`
	// Package is the Package.Path holding Test.
	Package string `json:"package"`
	// Test is a top-level test function name.
	Test string `json:"test"`
	// Subtests are subtest names (as go test prints them, relative to
	// Test, spaces as underscores) that must have run and passed.
	Subtests []string `json:"subtests,omitempty"`
	// Live scenarios run against HAProxy and must leave at least one lab
	// record.
	Live bool `json:"live"`
	// Versions, when set, restricts the scenario to HAProxy versions
	// with one of these prefixes; elsewhere it is not applicable and is
	// not run.
	Versions []string `json:"versions,omitempty"`
	// Covers are the work items and coverage tags the scenario exercises.
	Covers []string `json:"covers"`
	// Measurements must be recorded by the scenario's tests.
	Measurements []MeasureSpec `json:"measurements,omitempty"`
	// Description says what the scenario shows.
	Description string `json:"description"`
}

// MeasureSpec is a measurement a scenario must record, and its bound.
type MeasureSpec struct {
	// Name matches labtest.Measurement.Name.
	Name string `json:"name"`
	// Unit must match the recorded unit (one of Units).
	Unit string `json:"unit"`
	// Max is the bound every recorded value must not exceed.
	Max float64 `json:"max"`
	// Min, when set, is a bound every value must reach.
	Min *float64 `json:"min,omitempty"`
	// Count is how many records are required at least (default 1).
	Count int `json:"count,omitempty"`
	// Bound says where Max comes from (the contract or a regression
	// guard).
	Bound string `json:"bound"`
}

// Acceptance is one acceptance item of the phase.
type Acceptance struct {
	ID   string `json:"id"`
	Text string `json:"text"`
	// Scenarios must all pass for the item to pass.
	Scenarios []string `json:"scenarios"`
	// Checks are runner-level checks the item also needs: "verdicts"
	// (no violation of any kind in the run), "identity" (binary hashes,
	// configurations, seed, and request counts recorded and consistent),
	// and "cleanup" (no owned process or file left after any package).
	Checks []string `json:"checks,omitempty"`
}

// Units are the measurement units a manifest may bound: milliseconds,
// counts, events per second, bytes, and percentages.
var Units = []string{"ms", "count", "per_s", "bytes", "percent"}

// Runner-level checks an Acceptance item may require.
const (
	CheckVerdicts = "verdicts"
	CheckIdentity = "identity"
	CheckCleanup  = "cleanup"
)

// Duration is a JSON duration string such as "10m".
type Duration time.Duration

// UnmarshalJSON parses a quoted Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"10m\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON writes d as a quoted Go duration string.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

var testName = regexp.MustCompile(`^Test[A-Za-z0-9_]*$`)

// ParseManifest decodes and validates a manifest. Unknown fields are
// errors, so a misspelled requirement cannot be silently ignored.
func ParseManifest(b []byte) (*Manifest, error) {
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	if err := m.validate(); err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	return &m, nil
}

func (m *Manifest) validate() error {
	var errs []error
	if m.Version != 1 {
		errs = append(errs, fmt.Errorf("version %d, want 1", m.Version))
	}
	pkgs := map[string]bool{}
	for _, p := range m.Packages {
		if !strings.HasPrefix(p.Path, "./") || pkgs[p.Path] {
			errs = append(errs, fmt.Errorf("package %q: want a unique ./ relative path", p.Path))
		}
		if p.Timeout <= 0 {
			errs = append(errs, fmt.Errorf("package %s: no timeout", p.Path))
		}
		pkgs[p.Path] = true
	}
	ids := map[string]bool{}
	covered := map[string]bool{}
	for _, s := range m.Scenarios {
		switch {
		case s.ID == "" || ids[s.ID]:
			errs = append(errs, fmt.Errorf("scenario %q: empty or duplicate id", s.ID))
		case !pkgs[s.Package]:
			errs = append(errs, fmt.Errorf("scenario %s: package %q not listed", s.ID, s.Package))
		case !testName.MatchString(s.Test):
			errs = append(errs, fmt.Errorf("scenario %s: %q is not a top-level test name", s.ID, s.Test))
		case len(s.Covers) == 0:
			errs = append(errs, fmt.Errorf("scenario %s: covers nothing", s.ID))
		}
		ids[s.ID] = true
		for _, c := range s.Covers {
			covered[c] = true
		}
		for _, ms := range s.Measurements {
			if ms.Name == "" || !slices.Contains(Units, ms.Unit) || ms.Bound == "" {
				errs = append(errs, fmt.Errorf("scenario %s: measurement %+v needs a name, a unit (%s), "+
					"and the bound's source", s.ID, ms, strings.Join(Units, ", ")))
			}
		}
	}
	if len(m.Recipe) > 0 {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(m.Recipe, &obj); err != nil {
			errs = append(errs, fmt.Errorf("recipe: not a JSON object: %w", err))
		}
	}
	for _, c := range m.Coverage {
		if !covered[c] {
			errs = append(errs, fmt.Errorf("coverage tag %q: no scenario covers it", c))
		}
	}
	for _, a := range m.Acceptance {
		for _, id := range a.Scenarios {
			if !ids[id] {
				errs = append(errs, fmt.Errorf("acceptance %s: unknown scenario %q", a.ID, id))
			}
		}
		for _, c := range a.Checks {
			if !slices.Contains([]string{CheckVerdicts, CheckIdentity, CheckCleanup}, c) {
				errs = append(errs, fmt.Errorf("acceptance %s: unknown check %q", a.ID, c))
			}
		}
		if len(a.Scenarios) == 0 && len(a.Checks) == 0 {
			errs = append(errs, fmt.Errorf("acceptance %s: no scenario or check", a.ID))
		}
	}
	return errors.Join(errs...)
}

// applies reports whether s runs against HAProxy version v.
func (s Scenario) applies(version string) bool {
	if len(s.Versions) == 0 {
		return true
	}
	for _, p := range s.Versions {
		if version == p || strings.HasPrefix(version, p+".") || strings.HasPrefix(version, p+"-") {
			return true
		}
	}
	return false
}
