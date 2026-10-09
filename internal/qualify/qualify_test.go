package qualify_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/qualify"
)

// TestDefaultManifest checks that the embedded manifest is valid and that
// every scenario names a test that exists in its package, so a renamed
// test fails here before a qualification run reports it missing.
func TestDefaultManifest(t *testing.T) {
	checkManifestTests(t, qualify.DefaultManifest)
}

// TestCompatManifest checks the upstream compatibility suite's manifest
// (docs/plans/17-compatibility-ci.md, `make compat`) the same way.
func TestCompatManifest(t *testing.T) {
	b, err := os.ReadFile("compat.json")
	if err != nil {
		t.Fatal(err)
	}
	checkManifestTests(t, b)
}

// TestLoadManifests checks the load qualification's manifests
// (docs/plans/18-load-qualification.md, `make load`, `make load-sweep`).
// Their recipes are checked by package load.
func TestLoadManifests(t *testing.T) {
	for _, name := range []string{"load.json", "load-sweep.json"} {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		checkManifestTests(t, b)
		m, err := qualify.ParseManifest(b)
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Recipe) == 0 {
			t.Errorf("%s: no recipe", name)
		}
	}
}

// checkManifestTests parses a manifest and requires every scenario's test
// function to exist in its package.
func checkManifestTests(t *testing.T, manifest []byte) {
	t.Helper()
	m, err := qualify.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	src := map[string]string{}
	for _, p := range m.Packages {
		files, err := filepath.Glob(filepath.Join("..", "..", p.Path, "*_test.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("package %s: no test files (%v)", p.Path, err)
		}
		var b strings.Builder
		for _, f := range files {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			b.Write(data)
		}
		src[p.Path] = b.String()
	}
	for _, s := range m.Scenarios {
		if !regexp.MustCompile(`(?m)^func ` + s.Test + `\(t \*testing\.T\)`).MatchString(src[s.Package]) {
			t.Errorf("scenario %s: no func %s in %s", s.ID, s.Test, s.Package)
		}
	}
}

// TestRunnerSelfTest runs the runner on deliberately broken tests
// (package selftest, testdata/selftest.json) against real HAProxy and
// requires every kind of shortfall to fail the run: a failed test with a
// lab, a skipped subtest, a timeout, a bound exceeded, a missing test
// and a missing measurement, an uncovered tag, and a process and file
// left behind, which the runner must also remove.
func TestRunnerSelfTest(t *testing.T) {
	haproxy := labtest.HAProxy(t)
	manifest, err := os.ReadFile(filepath.Join("testdata", "selftest.json"))
	if err != nil {
		t.Fatal(err)
	}
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	r, err := qualify.Run(context.Background(), qualify.Options{
		Manifest: manifest, ManifestName: "testdata/selftest.json", HAProxy: haproxy, OutDir: t.TempDir(),
		RepoDir: repo, Go: goCommand(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.Passed {
		t.Fatalf("the self-test run passed: %+v", r)
	}
	for _, want := range []string{
		"bound: TestSelftestBound: selftest_value = 50 ms outside the bound",
		"skip: TestSelftestSkip/inner skipped",
		"fail-lab: TestSelftestFailWithLab failed",
		"hang: TestSelftestHang",
		"missing: test TestSelftestMissing never ran",
		"missing-measurement: measurement never_recorded: 0 recorded",
		"missing-measurement: TestSelftestPass: unknown measurement selftest_value",
		"test binary timed out",
		"process left running",
		"selftest-leftover",
		`coverage "selftest-uncovered"`,
	} {
		found := false
		for _, v := range r.Violations {
			found = found || strings.Contains(v, want)
		}
		if !found {
			t.Errorf("no violation containing %q in:\n%s", want, strings.Join(r.Violations, "\n"))
		}
	}
	status := map[string]string{}
	for _, s := range r.Scenarios {
		status[s.ID] = s.Status
	}
	if status["pass"] != qualify.StatusPass || status["other-version"] != qualify.StatusNotApplicable ||
		status["missing"] != qualify.StatusMissing || r.Acceptance[0].Passed {
		t.Errorf("statuses %v, acceptance %+v", status, r.Acceptance)
	}
	// The lab of the failed test was cleaned up by the test itself; only
	// the hung test's lab directory and the planted file remain, and the
	// runner removed them. The planted process is gone.
	for _, p := range r.Packages {
		for _, l := range p.LeakedProcesses {
			m := regexp.MustCompile(`^pid (\d+):`).FindStringSubmatch(l)
			if m == nil {
				t.Fatalf("leaked process %q", l)
			}
			pid, err := strconv.Atoi(m[1])
			if err != nil {
				t.Fatal(err)
			}
			if err := syscall.Kill(pid, 0); err == nil {
				t.Errorf("leaked process %d still runs after the run", pid)
			}
		}
	}
	for _, f := range []string{"report.json", "summary.txt"} {
		if _, err := os.Stat(filepath.Join(r.RunDir, f)); err != nil {
			t.Error(err)
		}
	}
	if _, err := os.Stat(r.Identity.TempRoot); !os.IsNotExist(err) {
		t.Errorf("temporary root %s not removed: %v", r.Identity.TempRoot, err)
	}
	var sb strings.Builder
	if err := r.WriteSummary(&sb); err != nil {
		t.Fatal(err)
	}
	t.Logf("self-test summary:\n%s", sb.String())
}

// goCommand is the go command on PATH, which builds the self-test
// package with the module's pinned toolchain.
func goCommand(t *testing.T) string {
	t.Helper()
	p, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("no go command to build the self-test package: %v", err)
	}
	return p
}

// TestSummaryGuard checks that the summary says whether the binary came
// through the guard, and which kind of build the guard accepted.
func TestSummaryGuard(t *testing.T) {
	for guard, want := range map[string]string{
		"3.4.6 73ef reference build (/work/artifacts/ci/haproxy/3.4.6)": "  guard: 3.4.6 73ef reference build",
		"": "  guard: none (not run through scripts/verify-haproxy.sh",
	} {
		r := &qualify.Report{}
		r.Identity.HAProxy.Guard = guard
		var sb strings.Builder
		if err := r.WriteSummary(&sb); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(sb.String(), want) {
			t.Errorf("guard %q: summary lacks %q:\n%s", guard, want, sb.String())
		}
	}
}
