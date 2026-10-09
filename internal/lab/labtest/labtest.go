// Package labtest adapts the lab harness to Go tests: it finds the HAProxy
// binary from the environment, skips clearly when none is configured, and
// ties lab teardown to test cleanup.
//
// Environment:
//
//	HTA_HAPROXY          absolute path of a stock haproxy executable
//	                     (tests needing HAProxy skip when unset)
//	HTA_HAPROXY_VERSION  optional version prefix the binary must report,
//	                     e.g. "3.4.6"; guards against testing the wrong build
//	HTA_HAPROXY_SHA256   optional SHA-256 the binary must have; the
//	                     upstream matrix sets it to the digest that
//	                     scripts/verify-haproxy.sh accepted, so no other
//	                     binary can run under that build's results
//	HTA_LAB_RECORD_DIR   optional directory receiving one JSON run record
//	                     per started lab
package labtest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
)

// Environment variable names read by this package.
const (
	EnvHAProxy        = "HTA_HAPROXY"
	EnvHAProxyVersion = "HTA_HAPROXY_VERSION"
	EnvHAProxySHA256  = "HTA_HAPROXY_SHA256"
	EnvRecordDir      = "HTA_LAB_RECORD_DIR"
)

// HAProxy returns the configured HAProxy path, or skips the test when
// HTA_HAPROXY is unset.
func HAProxy(tb testing.TB) string {
	tb.Helper()
	path := os.Getenv(EnvHAProxy)
	if path == "" {
		tb.Skipf("%s not set; set it to the absolute path of a stock haproxy "+
			"binary, or run `make haproxy lab-test`", EnvHAProxy)
	}
	return path
}

// Start starts a lab with opts (filling HAProxy from the environment when
// empty), registers its teardown with tb.Cleanup, verifies the expected
// HAProxy version if one is configured, and records the run identity.
func Start(tb testing.TB, opts lab.Options) *lab.Lab {
	tb.Helper()
	if opts.HAProxy == "" {
		opts.HAProxy = HAProxy(tb)
	}
	l, err := lab.Start(context.Background(), opts)
	if err != nil {
		tb.Fatalf("start lab: %v", err)
	}
	recorded := func() {}
	tb.Cleanup(func() {
		if err := l.Close(); err != nil {
			tb.Errorf("close lab: %v", err)
		}
		recorded()
	})
	checkRecord(tb, l.Record)
	recorded = recordLab(tb, l.Dir, l.Record, l.Nodes, l.Traffic)
	return l
}

// StartCustom starts a single HAProxy process with a caller-supplied
// configuration (filling HAProxy from the environment when empty),
// registers its teardown with tb.Cleanup, and applies the same version
// check and run record as Start.
func StartCustom(tb testing.TB, opts lab.CustomOptions) *lab.Custom {
	tb.Helper()
	if opts.HAProxy == "" {
		opts.HAProxy = HAProxy(tb)
	}
	c, err := lab.StartCustom(context.Background(), opts)
	if err != nil {
		tb.Fatalf("start custom haproxy: %v", err)
	}
	recorded := func() {}
	tb.Cleanup(func() {
		if err := c.Close(); err != nil {
			tb.Errorf("close custom haproxy: %v", err)
		}
		recorded()
	})
	checkRecord(tb, c.Record)
	recorded = recordLab(tb, c.Dir, c.Record, []*lab.Node{c.Node}, nil)
	return c
}

func checkRecord(tb testing.TB, rec lab.RunRecord) {
	tb.Helper()
	tb.Logf("lab run: %s", rec.Summary())
	if err := CheckBinary(rec); err != nil {
		tb.Fatal(err)
	}
	if dir := os.Getenv(EnvRecordDir); dir != "" {
		path, err := rec.Write(dir, tb.Name())
		if err != nil {
			tb.Fatalf("write run record: %v", err)
		}
		tb.Logf("run record: %s", path)
	}
}

// CheckBinary applies the binary checks Start and StartCustom make to a
// lab started some other way: the version HTA_HAPROXY_VERSION expects, the
// digest HTA_HAPROXY_SHA256 requires, and agreement with the binary's
// build-info.txt. It returns the first mismatch, so that a caller owning
// the lab's teardown can close it before failing.
func CheckBinary(rec lab.RunRecord) error {
	if want := os.Getenv(EnvHAProxyVersion); want != "" &&
		rec.HAProxyVersion != want && !strings.HasPrefix(rec.HAProxyVersion, want+"-") {
		return fmt.Errorf("haproxy reports version %s, %s wants %s", rec.HAProxyVersion, EnvHAProxyVersion, want)
	}
	if want := os.Getenv(EnvHAProxySHA256); want != "" && rec.HAProxySHA256 != want {
		return fmt.Errorf("haproxy sha256 %s, %s wants %s", rec.HAProxySHA256, EnvHAProxySHA256, want)
	}
	if built := rec.BuildInfoSHA256(); built != "" && built != rec.HAProxySHA256 {
		return fmt.Errorf("haproxy sha256 %s differs from build-info.txt %s", rec.HAProxySHA256, built)
	}
	return nil
}

// PeerTLS returns the lab's mutual TLS configuration for a credential
// set made by peertlstest: each node presents its source certificate and
// trusts the aggregator CA and its own.
func PeerTLS(set *peertlstest.Set) *lab.PeerTLS {
	p := &lab.PeerTLS{AggIdentity: set.AggIdentity, Nodes: map[string]lab.NodeTLS{}}
	for _, name := range set.Sources() {
		p.Nodes[name] = lab.NodeTLS{
			Cert: set.SourceCert(name), CAFile: set.SourceTrust(name), Identity: set.Identities[name],
		}
	}
	return p
}
