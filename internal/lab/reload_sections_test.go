package lab_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
)

// sectionsConfig renders a process with n local-only peers sections
// (p0, p1, ...), each holding one table (t0, t1, ...), and nothing else:
// the smallest configuration whose stick tables a soft reload is meant
// to hand from the old process to the new one. Each section is followed
// by its table, or, with reversed, every section is declared first and
// the tables follow in reverse order (t<n-1> first).
func sectionsConfig(n int, reversed bool) func(lab.CustomParams) ([]byte, error) {
	return func(p lab.CustomParams) ([]byte, error) {
		var b strings.Builder
		fmt.Fprintf(&b, "global\n    localpeer me\n    nbthread 1\n    stats socket %s mode 600 level admin\n\n", p.Socket)
		table := func(i int) {
			fmt.Fprintf(&b, "backend t%d\n    stick-table type ipv6 size 16 expire 60s store http_req_cnt peers p%d\n\n", i, i)
		}
		for i := range n {
			fmt.Fprintf(&b, "peers p%d\n    bind %s/p%d.sock\n    server me\n\n", i, p.Dir, i)
			if !reversed {
				table(i)
			}
		}
		if reversed {
			for i := n - 1; i >= 0; i-- {
				table(i)
			}
		}
		return []byte(b.String()), nil
	}
}

// TestLiveReloadPeersSections reloads a process holding one entry in each
// of several local-only peers sections, and reports which sections' tables
// the new process inherited, in master-worker mode (SIGUSR2) and with
// -sf, with the tables declared in section order and in reverse. It is
// the smallest reproduction of an upstream defect phase 12 found
// (docs/plans/12-reload-continuity.md, U1): the soft-stopping process
// hands over only one peers section. Its stopping logic
// (__process_stopping_peer_sync in src/peers.c, both pinned releases)
// keeps its "a signal was handled" flag in one function-static variable
// shared by every section, so only one section connects to its local
// peer, and the process exits once that section's teach completes. Which
// section that is follows an empirical rule, measured and not derived
// from the source: the section whose table is declared first. The test
// requires exactly that section to survive (and a single section to be
// handed over), so a change of the rule or a fixed upstream release,
// where every section survives, fails it and the phase 12 result is
// revisited.
func TestLiveReloadPeersSections(t *testing.T) {
	for _, mode := range []string{"master-worker", "sf"} {
		for _, tc := range []struct {
			sections int
			reversed bool
		}{{1, false}, {2, false}, {3, false}, {2, true}, {3, true}} {
			sections := tc.sections
			order := "tables in section order"
			if tc.reversed {
				order = "tables reversed"
			}
			t.Run(fmt.Sprintf("%s/%d/%s", mode, sections, order), func(t *testing.T) {
				h := labtest.StartCustom(t, lab.CustomOptions{
					Name: "me", Config: sectionsConfig(sections, tc.reversed),
					Reloadable: true, MasterWorker: mode == "master-worker",
				})
				n := h.Node
				for i := range sections {
					cmd := fmt.Sprintf("set table t%d key 2001:db8::%d data.http_req_cnt %d", i, i+1, 10*(i+1))
					if _, err := n.Runtime(t.Context(), cmd); err != nil {
						t.Fatal(err)
					}
				}
				before := n.WorkerPID()
				if err := n.Reload(t.Context()); err != nil {
					t.Fatal(err)
				}
				// Each section's handover is a local connection: allow it
				// far longer than it takes.
				var kept []int
				deadline := time.Now().Add(3 * time.Second)
				for {
					kept = kept[:0]
					for i := range sections {
						tbl, err := n.ShowTable(t.Context(), fmt.Sprintf("t%d", i))
						if err != nil {
							t.Fatal(err)
						}
						if e, ok := tbl.Entry(fmt.Sprintf("2001:db8::%d", i+1)); ok && e.Data["http_req_cnt"] == int64(10*(i+1)) {
							kept = append(kept, i)
						}
					}
					if len(kept) == sections || time.Now().After(deadline) {
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
				first := 0 // the section whose table is declared first
				if tc.reversed {
					first = sections - 1
				}
				t.Logf("%s reload, %d peers section(s), %s, worker %d -> %d: new process inherited sections %v",
					mode, sections, order, before, n.WorkerPID(), kept)
				switch {
				case sections > 1 && len(kept) == sections:
					t.Errorf("all %d sections handed over: the upstream defect no longer reproduces; revisit phase 12",
						sections)
				case len(kept) != 1 || kept[0] != first:
					t.Errorf("sections %v handed over, want only p%d (its table is declared first)", kept, first)
				}
			})
		}
	}
}
