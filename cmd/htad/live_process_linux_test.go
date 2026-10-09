//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
)

// startDaemonProcess runs htad (this test binary in its main mode) as a
// child process on cfg, so that it can be killed and stopped by signals
// like a real deployment. The kernel kills it if the test process dies
// first; cleanup kills it otherwise.
func startDaemonProcess(t *testing.T, cfg string) (*exec.Cmd, *syncBuffer) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-config", cfg)
	cmd.Env = append(os.Environ(), envChild+"=1")
	cmd.Stdout = io.Discard
	errOut := &syncBuffer{}
	cmd.Stderr = errOut
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	// The parent-death signal follows the forking thread; keep it alive.
	runtime.LockOSThread()
	err := cmd.Start()
	runtime.UnlockOSThread()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("daemon process %d log:\n%s", cmd.Process.Pid, errOut.String())
		}
	})
	return cmd, errOut
}

// waitNodesLeased waits until every node holds a live lease marker.
func (e *e2e) waitNodesLeased(within time.Duration, what string) time.Time {
	e.t.Helper()
	for deadline := time.Now().Add(within); ; {
		ok := true
		for _, n := range e.nodes {
			ok = ok && liveMarker(e.probe(n, faultClient))
		}
		if ok {
			return time.Now()
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: no authority on every node within %v", what, within)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// checkPublishedRate requires every node to read client's aggregate as
// authoritative with the sum of the nodes' own http_req_rate, within
// one request (the readings are not simultaneous), and records the
// excess: a replayed contribution counted twice would show as a
// published rate above the nodes' sum.
func (e *e2e) checkPublishedRate(client, what string) {
	e.t.Helper()
	k := key(e.t, client)
	var last string
	for deadline := time.Now().Add(5 * time.Second); ; {
		sum := int64(0)
		for _, n := range e.nodes {
			en, ok := tableEntry(e.t, n, lab.LabTable, k)
			if ok {
				sum += en.Data[fmt.Sprintf("http_req_rate(%d)", e.l.Period.Milliseconds())]
			}
		}
		maxExcess := int64(-1 << 62)
		ok := true
		for _, n := range e.nodes {
			p := e.probe(n, client)
			ok = ok && p.Aggregate()
			maxExcess = max(maxExcess, p.Rate-sum)
			last = fmt.Sprintf("node %s %+v, nodes' sum %d", n.Name, p, sum)
		}
		if ok && maxExcess <= 1 && maxExcess >= -1 {
			labtest.Measure(e.t, labtest.Measurement{
				Name: "replay_rate_excess", Value: float64(maxExcess), Unit: "count", Bound: 1,
				Start: what,
				End:   "the published aggregate rate HAProxy read on each node, less the sum of the nodes' own rates",
				Note:  "the readings are taken one after another, so a decaying rate may differ by one request",
			})
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: published rate does not match the nodes' rates: %s", what, last)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestLiveProcessKillPause runs htad as a real process against the
// two-node enforcing lab and kills it (SIGKILL: no revocation is sent)
// and later stops it (SIGSTOP: every TCP session stays established and
// silent). Either way each node must fall back to local protection
// within 2 s of the last publication its lease markers certified,
// measured by HAProxy's decisions. A restarted process must rebuild the
// retained input from full replays without counting it twice, and a
// resumed one must regain authority.
func TestLiveProcessKillPause(t *testing.T) {
	labtest.HAProxy(t)
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()
	l := labtest.Start(t, lab.Options{Aggregator: &lab.Aggregator{Name: "agg", Addr: closedAddr, Limit: limit}})
	e := &e2e{t: t, l: l, a: l.Node("a"), b: l.Node("b"), nodes: l.Nodes, errOut: &syncBuffer{}}
	if e.c, err = lab.NewClient(nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.c.CloseIdle)
	cfg := writeConfig(t, fmt.Sprintf(`{"local_peer": "agg", "insecure_plaintext_loopback_lab": true,
		"sources": [{"name": "a", "address": %q}, {"name": "b", "address": %q}],
		"tables": [{"name": %q, "period": "10s"}],
		"outputs": [{"name": %q, "kind": "aggregate", "input": %q, "expire": "30s"},
		            {"name": %q, "kind": "metadata", "expire": "2s"}],
		"reconnect_min": "50ms", "reconnect_max": "500ms"}`,
		e.a.PeersAddr, e.b.PeersAddr, lab.LabTable, lab.OutputTable, lab.LabTable, lab.MetaTable))
	const client = "2001:db8:f8::1"

	// Kill: the process dies without revoking anything.
	p1, _ := startDaemonProcess(t, cfg)
	e.waitNodesLeased(30*time.Second, "first daemon process")
	e.sendEach(client, 5)
	e.checkPublishedRate(client, "first daemon process, 5 requests on each node")
	w := e.watchNodes()
	time.Sleep(300 * time.Millisecond)
	killed := time.Now()
	if err := p1.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = p1.Wait()
	time.Sleep(output.MaxLease + 500*time.Millisecond)
	obs := w.end()
	for _, n := range e.nodes {
		measureLeaseEnd(t, n.Name, obs[n.Name], time.Now(), "htad SIGKILLed")
	}

	// Restart with empty memory: full replay from both nodes.
	p2, errOut := startDaemonProcess(t, cfg)
	restarted := time.Now()
	e.waitNodesLeased(30*time.Second, "restarted daemon process")
	t.Logf("restarted process: authority on both nodes %v after its start, %v after the kill",
		time.Since(restarted).Round(time.Millisecond), time.Since(killed).Round(time.Millisecond))
	e.checkPublishedRate(client, "daemon process restarted after SIGKILL; full replay")

	// Pause: SIGSTOP freezes the process with its sessions open.
	w = e.watchNodes()
	time.Sleep(300 * time.Millisecond)
	if err := p2.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(output.MaxLease + 500*time.Millisecond)
	obs = w.end()
	for _, n := range e.nodes {
		measureLeaseEnd(t, n.Name, obs[n.Name], time.Now(), "htad SIGSTOPped")
	}
	if err := p2.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	resumed := time.Now()
	back := e.waitNodesLeased(15*time.Second, "resumed daemon process")
	labtest.Measure(t, labtest.Measurement{
		Name: "authority_regained_after_resume", Value: labtest.MS(back.Sub(resumed)), Unit: "ms", Bound: 15000,
		Start: "SIGCONT to the stopped daemon process", End: "every node holding a live lease marker again",
		ResolutionMS: 20,
	})
	e.checkPublishedRate(client, "daemon process resumed after SIGSTOP")

	if err := p2.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := p2.Wait(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 0 {
			t.Fatalf("daemon exit after SIGTERM: %v\n%s", err, errOut.String())
		}
	}
	if strings.Contains(errOut.String(), "revocation not written") {
		t.Errorf("shutdown did not deliver the revocation:\n%s", errOut.String())
	}
}
