package qualify

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
)

// EnvRun carries a run's identifier into every process it starts, so
// that processes a test left behind can be found and stopped.
const EnvRun = "HTA_QUALIFY_RUN"

// ErrNoHAProxy is returned when no HAProxy binary is given.
var ErrNoHAProxy = errors.New("no HAProxy binary: set " + labtest.EnvHAProxy +
	" to the absolute path of a stock haproxy (e.g. artifacts/haproxy/3.4.6/haproxy from `make haproxy`)")

// Options configures Run.
type Options struct {
	// Manifest is the manifest's JSON, and ManifestName where it came
	// from.
	Manifest     []byte
	ManifestName string
	// HAProxy is the absolute path of the stock haproxy under test.
	HAProxy string
	// SHA256, when set, is the digest HAProxy must have; Run refuses any
	// other binary (the upstream matrix sets it to the digest
	// scripts/verify-haproxy.sh accepted).
	SHA256 string
	// Guard, when set, is scripts/verify-haproxy.sh's verdict line for
	// HAProxy; it is recorded in the report, and Run refuses it unless
	// its digest is the binary's.
	Guard string
	// OutDir receives one run directory per run.
	OutDir string
	// RepoDir is the module root the package paths are relative to.
	RepoDir string
	// Go is the go command (default "go").
	Go string
	// Seed, when non-nil, overrides the manifest's seed.
	Seed *uint64
	// Filter, when set, selects scenarios by ID; a filtered run is
	// incomplete and never passes.
	Filter *regexp.Regexp
	// KeepBinaries keeps the test binaries in the run directory; by
	// default only their digests are kept.
	KeepBinaries bool
	// Log receives progress lines (default io.Discard).
	Log io.Writer
}

// Run qualifies one HAProxy binary: it runs every applicable scenario,
// judges the run, writes report.json and summary.txt in a new run
// directory, and returns the report. An error means the run could not
// be carried out at all (no usable HAProxy, no output directory); a run
// that executed always returns its report, failed or not.
func Run(ctx context.Context, o Options) (*Report, error) {
	if o.Go == "" {
		o.Go = "go"
	}
	if o.Log == nil {
		o.Log = io.Discard
	}
	m, err := ParseManifest(o.Manifest)
	if err != nil {
		return nil, err
	}
	if err = checkHAProxy(o.HAProxy); err != nil {
		return nil, err
	}
	rec, err := lab.NewRunRecord(ctx, o.HAProxy, lab.DefaultPeriod)
	if err != nil {
		return nil, err
	}
	if built := rec.BuildInfoSHA256(); built != "" && built != rec.HAProxySHA256 {
		return nil, fmt.Errorf("haproxy sha256 %s differs from its build-info.txt %s", rec.HAProxySHA256, built)
	}
	if o.SHA256 != "" && o.SHA256 != rec.HAProxySHA256 {
		return nil, fmt.Errorf("haproxy sha256 %s, want %s", rec.HAProxySHA256, o.SHA256)
	}
	if f := strings.Fields(o.Guard); o.Guard != "" && (len(f) < 3 || f[1] != rec.HAProxySHA256) {
		return nil, fmt.Errorf("guard verdict %q is not for haproxy sha256 %s", o.Guard, rec.HAProxySHA256)
	}
	seed := m.Seed
	if o.Seed != nil {
		seed = *o.Seed
	}
	started := time.Now()
	runDir := filepath.Join(o.OutDir, started.UTC().Format("20060102T150405Z")+"-haproxy-"+rec.HAProxyVersion)
	dirs := map[string]string{}
	for _, d := range []string{"logs", "records", "lab-runs", "bin"} {
		dirs[d] = filepath.Join(runDir, d)
		if err = os.MkdirAll(dirs[d], 0o750); err != nil {
			return nil, fmt.Errorf("run directory: %w", err)
		}
	}
	// Short, with short per-package directories below it: lab socket
	// paths under t.TempDir() must stay within HAProxy's 95 bytes.
	tmpRoot, err := os.MkdirTemp("", "q")
	if err != nil {
		return nil, fmt.Errorf("temporary root: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()
	var idb [8]byte
	if _, err = rand.Read(idb[:]); err != nil {
		return nil, err
	}
	runID := hex.EncodeToString(idb[:])

	r := &Report{Schema: ReportSchema, StartedAt: started.UTC(), RunDir: runDir}
	r.Identity = identity(ctx, o, m, rec, seed)
	r.Identity.HAProxy.Guard = o.Guard
	r.Identity.TempRoot = tmpRoot
	if o.Filter != nil {
		r.Identity.Filter = o.Filter.String()
	}
	logf(o.Log, "qualify: haproxy %s (%s), seed %d, run %s\n", rec.HAProxyVersion, rec.HAProxySHA256, seed,
		runDir)

	j := judgment{
		manifest: m, version: rec.HAProxyVersion, sha256: rec.HAProxySHA256, filter: o.Filter,
		pkgs: map[string]*pkgRun{},
	}
	env := childEnv(o.HAProxy, rec.HAProxyVersion, dirs["lab-runs"], dirs["records"], seed, runID)
	env = append(env, labtest.EnvHAProxySHA256+"="+rec.HAProxySHA256)
	if len(m.Recipe) > 0 {
		var buf bytes.Buffer
		if err = json.Compact(&buf, m.Recipe); err != nil {
			return nil, fmt.Errorf("manifest recipe: %w", err)
		}
		env = append(env, labtest.EnvQualifyRecipe+"="+buf.String())
	}
	for i, p := range m.Packages {
		var tests []string
		for _, s := range m.Scenarios {
			if s.Package == p.Path && s.applies(rec.HAProxyVersion) && (o.Filter == nil || o.Filter.MatchString(s.ID)) &&
				!slices.Contains(tests, s.Test) {
				tests = append(tests, s.Test)
			}
		}
		if len(tests) == 0 {
			continue
		}
		tmp := filepath.Join(tmpRoot, strconv.Itoa(i))
		pr := runPackage(ctx, o, m, p, tests, dirs, tmp, runID, tmpRoot, env, &r.Identity)
		j.pkgs[p.Path] = pr
		logf(o.Log, "qualify: %s: %s in %.1fs (%d tests)\n", p.Path, pr.summary(), pr.report.ElapsedS,
			len(tests))
	}
	if j.records, err = readRecords(dirs["records"]); err != nil {
		r.Violations = append(r.Violations, "records: "+err.Error())
	}
	j.identity = r.Identity
	pre := r.Violations
	r.Violations = nil
	evaluate(j, r)
	r.Violations = append(pre, r.Violations...)
	r.Passed = len(r.Violations) == 0
	if r.Violations == nil {
		r.Violations = []string{}
	}
	if !o.KeepBinaries {
		_ = os.RemoveAll(dirs["bin"])
	}
	r.FinishedAt = time.Now().UTC()
	r.DurationS = time.Since(started).Seconds()
	return r, writeReport(r)
}

// logf writes a progress line; progress output is best effort.
func logf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

func checkHAProxy(path string) error {
	if path == "" {
		return ErrNoHAProxy
	}
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%s=%q must be an absolute path", labtest.EnvHAProxy, path)
	}
	st, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%s: %w", labtest.EnvHAProxy, err)
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("%s=%s is not an executable file", labtest.EnvHAProxy, path)
	}
	return nil
}

func identity(ctx context.Context, o Options, m *Manifest, rec lab.RunRecord, seed uint64) Identity {
	sum := sha256.Sum256(o.Manifest)
	id := Identity{
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, CPUs: runtime.NumCPU(), Race: m.Race, Seed: seed,
		Manifest: o.ManifestName, ManifestSHA256: hex.EncodeToString(sum[:]),
		HAProxy: HAProxyIdentity{
			Path: rec.HAProxyPath, SHA256: rec.HAProxySHA256, Version: rec.HAProxyVersion, VV: rec.HAProxyVV,
			BuildInfo: rec.BuildInfo,
		},
		TestBinaries: map[string]Binary{},
	}
	id.GitCommit = strings.TrimSpace(command(ctx, o.RepoDir, "git", "rev-parse", "HEAD"))
	for l := range strings.Lines(command(ctx, o.RepoDir, "git", "status", "--porcelain")) {
		if l = strings.TrimRight(l, "\n"); l != "" {
			id.GitDirty = append(id.GitDirty, l)
		}
	}
	id.GoVersion = strings.TrimSpace(command(ctx, o.RepoDir, o.Go, "env", "GOVERSION"))
	if b, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		id.Kernel = strings.TrimSpace(string(b))
	}
	return id
}

// command runs name and returns its standard output, or "" on error.
func command(ctx context.Context, dir, name string, args ...string) string {
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // G204: git and the operator's go command
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return string(out)
}

// childEnv is the environment of every test binary: the caller's, less
// any qualification or lab variables, plus the run's.
func childEnv(haproxy, version, labRuns, records string, seed uint64, runID string) []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "HTA_") && !strings.HasPrefix(kv, "TMPDIR=") {
			env = append(env, kv)
		}
	}
	short := version
	if i := strings.IndexByte(short, '-'); i > 0 {
		short = short[:i]
	}
	return append(env,
		labtest.EnvHAProxy+"="+haproxy,
		labtest.EnvHAProxyVersion+"="+short,
		labtest.EnvRecordDir+"="+labRuns,
		labtest.EnvQualifyDir+"="+records,
		labtest.EnvQualifySeed+"="+strconv.FormatUint(seed, 10),
		EnvRun+"="+runID,
	)
}

func (p *pkgRun) summary() string {
	switch {
	case p.buildErr != "":
		return "build failed"
	case p.result == nil:
		return "did not run"
	case p.report.TimedOut || p.report.Killed:
		return "timed out"
	}
	s := p.report.Action
	if s == "" {
		s = "no result"
	}
	if n := len(p.report.LeakedProcesses) + len(p.report.LeakedFiles); n > 0 {
		s += fmt.Sprintf(", %d leftovers", n)
	}
	return s
}

// watchdogGrace is how long past a package's -test.timeout the runner
// waits before killing its process group: the binary's own timeout
// panic prints every goroutine first.
const watchdogGrace = time.Minute

// runPackage builds and runs one package's tests with TMPDIR set to tmp
// (inside tmpRoot), then collects its leftovers.
func runPackage(ctx context.Context, o Options, m *Manifest, p Package, tests []string, dirs map[string]string,
	tmp, runID, tmpRoot string, env []string, id *Identity,
) *pkgRun {
	name := strings.Trim(strings.NewReplacer("/", "_", ".", "").Replace(p.Path), "_")
	pr := &pkgRun{report: PackageReport{
		Path: p.Path, Log: filepath.Join("logs", name+".jsonl"), LeakedProcesses: []string{}, LeakedFiles: []string{},
	}}
	info := strings.Fields(command(ctx, o.RepoDir, o.Go, "list", "-f", "{{.ImportPath}} {{.Dir}}", p.Path))
	if len(info) != 2 {
		pr.buildErr = "go list " + p.Path + " failed"
		return pr
	}
	importPath, pkgDir := info[0], info[1]
	bin := filepath.Join(dirs["bin"], name+".test")
	args := []string{"test", "-c", "-o", bin}
	if m.Race {
		args = append(args, "-race")
	}
	build := exec.CommandContext(ctx, o.Go, append(args, p.Path)...) //nolint:gosec // G204: the operator's go command
	build.Dir = o.RepoDir
	if out, err := build.CombinedOutput(); err != nil {
		pr.buildErr = fmt.Sprintf("%v: %s", err, strings.TrimSpace(string(out)))
		return pr
	}
	sum, size, err := digest(bin)
	if err != nil {
		pr.buildErr = err.Error()
		return pr
	}
	id.TestBinaries[p.Path] = Binary{ImportPath: importPath, SHA256: sum, Size: size}

	if err = os.MkdirAll(tmp, 0o700); err != nil {
		pr.buildErr = err.Error()
		return pr
	}
	run := "^(" + strings.Join(tests, "|") + ")$"
	timeout := time.Duration(p.Timeout)
	//nolint:gosec // G204: the operator's go command and the binary it built
	cmd := exec.CommandContext(ctx, o.Go, "tool", "test2json", "-t", "-p", importPath, bin,
		"-test.v=test2json", "-test.count=1", "-test.shuffle=off", "-test.run="+run,
		"-test.timeout="+timeout.String())
	cmd.Dir = pkgDir
	cmd.Env = append(slices.Clone(env), "TMPDIR="+tmp)
	for _, k := range slices.Sorted(maps.Keys(p.Env)) {
		cmd.Env = append(cmd.Env, k+"="+p.Env[k])
	}
	logPath := filepath.Join(dirs["logs"], name+".jsonl")
	stdout, err := os.Create(logPath) //nolint:gosec // G304: the run directory
	if err != nil {
		pr.buildErr = err.Error()
		return pr
	}
	defer func() { _ = stdout.Close() }()
	stderr, err := os.Create(filepath.Join(dirs["logs"], name+".stderr")) //nolint:gosec // G304: the run directory
	if err != nil {
		pr.buildErr = err.Error()
		return pr
	}
	defer func() { _ = stderr.Close() }()
	cmd.Stdout, cmd.Stderr = stdout, stderr
	ownGroup(cmd)
	start := time.Now()
	if err = cmd.Start(); err != nil {
		pr.buildErr = err.Error()
		return pr
	}
	killed := make(chan struct{})
	watchdog := time.AfterFunc(timeout+watchdogGrace, func() {
		close(killed)
		signalGroup(cmd, true)
	})
	waitErr := cmd.Wait()
	watchdog.Stop()
	pr.report.ElapsedS = time.Since(start).Seconds()
	select {
	case <-killed:
		pr.report.Killed = true
	default:
	}
	if waitErr != nil {
		pr.report.ExitErr = waitErr.Error()
	}
	// Whatever the binary left in its process group goes now; leftovers
	// elsewhere are found below.
	signalGroup(cmd, false)

	f, err := os.Open(logPath) //nolint:gosec // G304: the run directory
	if err == nil {
		pr.result, err = parseEvents(f)
		_ = f.Close()
	}
	if err != nil && pr.result == nil {
		pr.buildErr = "reading test2json output: " + err.Error()
	}
	if pr.result != nil {
		pr.report.Action, pr.report.TimedOut, pr.report.Output = pr.result.Action, pr.result.TimedOut, pr.result.Output
		if pr.report.ElapsedS == 0 {
			pr.report.ElapsedS = pr.result.Elapsed
		}
	}
	pr.report.LeakedProcesses = append(pr.report.LeakedProcesses, reapOwned(runID, tmpRoot)...)
	pr.report.LeakedFiles = append(pr.report.LeakedFiles, leftovers(tmp)...)
	_ = os.RemoveAll(tmp)
	return pr
}

func digest(path string) (string, int64, error) {
	f, err := os.Open(path) //nolint:gosec // G304: a binary the runner built
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// reapOwned finds processes of this run that outlived their package (by
// the run's environment marker or a command line inside its temporary
// root), gives them a moment to exit on their own (a parent-death signal
// is asynchronous), then kills the rest and describes them.
func reapOwned(runID, tmpRoot string) []string {
	var left []ownedProcess
	for deadline := time.Now().Add(3 * time.Second); ; {
		left = findOwned(runID, tmpRoot)
		if len(left) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	var out []string
	for _, p := range left {
		killProcess(p.pid)
		out = append(out, fmt.Sprintf("pid %d: %s", p.pid, p.cmdline))
	}
	return out
}

type ownedProcess struct {
	pid     int
	cmdline string
}

// leftovers lists what remains in a package's temporary directory.
func leftovers(dir string) []string {
	var out []string
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return nil //nolint:nilerr // an unreadable entry is still reported below by its parent
		}
		out = append(out, path)
		if d.IsDir() {
			return fs.SkipDir
		}
		return nil
	})
	return out
}

func readRecords(dir string) ([]labtest.Record, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "records-*.jsonl"))
	if err != nil {
		return nil, err
	}
	slices.Sort(paths)
	var out []labtest.Record
	var errs []error
	for _, p := range paths {
		f, err := os.Open(p) //nolint:gosec // G304: the run directory
		if err != nil {
			errs = append(errs, err)
			continue
		}
		sc := bufio.NewScanner(f)
		// A load detail record (phase 18) carries every monitor reading
		// and sample on one line.
		sc.Buffer(make([]byte, 0, 64<<10), 64<<20)
		for sc.Scan() {
			var rec labtest.Record
			if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", filepath.Base(p), err))
				continue
			}
			out = append(out, rec)
		}
		if err := sc.Err(); err != nil {
			errs = append(errs, err)
		}
		_ = f.Close()
	}
	return out, errors.Join(errs...)
}

func writeReport(r *Report) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(r.RunDir, "report.json"), append(b, '\n'), 0o600); err != nil {
		return err
	}
	var sb strings.Builder
	if err := r.WriteSummary(&sb); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.RunDir, "summary.txt"), []byte(sb.String()), 0o600)
}
