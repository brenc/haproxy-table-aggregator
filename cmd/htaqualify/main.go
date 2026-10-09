// Command htaqualify runs the failure-qualification scenarios (docs/plans/
// 16-failure-qualification.md) against one stock HAProxy binary and
// writes a machine-readable report and a short summary.
//
//	HTA_HAPROXY=/abs/path/to/haproxy htaqualify [-out DIR] [-manifest FILE]
//	       [-seed N] [-run REGEXP] [-keep-binaries] [-go GO]
//
// The binary comes only from $HTA_HAPROXY, as for the lab tests, and must
// be an absolute path; without it htaqualify fails rather than skipping.
// When $HTA_HAPROXY_SHA256 is set, any binary with another digest is
// refused; $HTA_HAPROXY_GUARD, the guard's verdict for the binary, is
// recorded in the report and summary.
// Each run creates DIR/<UTC time>-haproxy-<version>/ holding report.json,
// summary.txt, the test2json logs, the tests' records and configuration
// copies, and the lab run records. -run selects scenarios by ID for
// development; a filtered run is incomplete and never passes.
//
// Exit status: 0 when every applicable scenario passed and every check
// held; 1 when the run found any violation (a failed, skipped,
// incomplete, or missing scenario, a measurement outside its bound, an
// identity mismatch, or a leftover process or file); 2 when the run could
// not be carried out (usage, no HAProxy, no output directory).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"

	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/qualify"
)

// EnvGuard carries scripts/verify-haproxy.sh's verdict line for the binary
// from the Makefile's guarded targets into the report.
const EnvGuard = "HTA_HAPROXY_GUARD"

// errFailed marks a run that executed and found violations.
var errFailed = errors.New("qualification failed")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, errFailed):
		os.Exit(1)
	default:
		fmt.Fprintln(os.Stderr, "htaqualify:", err)
		os.Exit(2)
	}
}

func run(ctx context.Context, args []string, out, log io.Writer) error {
	fs := flag.NewFlagSet("htaqualify", flag.ContinueOnError)
	fs.SetOutput(log)
	outDir := fs.String("out", "artifacts/qualify", "directory receiving one run directory per run")
	manifest := fs.String("manifest", "", "manifest JSON file (default: the embedded "+qualify.DefaultManifestName+")")
	seed := fs.Uint64("seed", 0, "override the manifest's seed (0 keeps it)")
	filter := fs.String("run", "", "only run scenarios whose ID matches this regexp (the run is then incomplete)")
	keep := fs.Bool("keep-binaries", false, "keep the test binaries in the run directory")
	goCmd := fs.String("go", "go", "go command used to build and list the test packages")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %q", fs.Args())
	}
	o := qualify.Options{
		HAProxy: os.Getenv(labtest.EnvHAProxy), SHA256: os.Getenv(labtest.EnvHAProxySHA256),
		Guard: os.Getenv(EnvGuard), Go: *goCmd, KeepBinaries: *keep, Log: log,
		Manifest: qualify.DefaultManifest, ManifestName: qualify.DefaultManifestName,
	}
	if *manifest != "" {
		b, err := os.ReadFile(*manifest)
		if err != nil {
			return err
		}
		o.Manifest, o.ManifestName = b, *manifest
	}
	if *seed != 0 {
		o.Seed = seed
	}
	if *filter != "" {
		re, err := regexp.Compile(*filter)
		if err != nil {
			return fmt.Errorf("-run: %w", err)
		}
		o.Filter = re
	}
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	if o.RepoDir, err = moduleRoot(wd); err != nil {
		return err
	}
	if o.OutDir, err = filepath.Abs(*outDir); err != nil {
		return err
	}
	r, err := qualify.Run(ctx, o)
	if err != nil {
		return err
	}
	if err := r.WriteSummary(out); err != nil {
		return err
	}
	if !r.Passed {
		return errFailed
	}
	return nil
}

// moduleRoot finds the directory holding go.mod at or above dir.
func moduleRoot(dir string) (string, error) {
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, "go.mod")); err == nil {
			return d, nil
		}
		if filepath.Dir(d) == d {
			return "", fmt.Errorf("no go.mod at or above %s", dir)
		}
	}
}
