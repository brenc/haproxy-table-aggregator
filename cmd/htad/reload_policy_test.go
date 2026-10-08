package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/aggregate"
	"github.com/brenc/haproxy-table-aggregator/internal/lab"
)

// TestClassifyReloadAnomalies replays the per-request count patterns seen
// in the phase 12-14 lab runs against the reload-boundary policy: the two
// observed classes are tolerated once per boundary, everything else
// fails hard.
func TestClassifyReloadAnomalies(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(i int) time.Time { return t0.Add(time.Duration(i) * reloadEvery) }
	type read struct {
		count, pid int64
		fail       bool
	}
	run := func(reads []read) []reqResult {
		var rs []reqResult
		for i, r := range reads {
			x := reqResult{at: at(i), r: lab.Response{Lookup: r.count, PID: r.pid}}
			if r.fail {
				x.err, x.r.Lookup = errors.New("reset"), -1
			}
			rs = append(rs, x)
		}
		return rs
	}
	// One reload around reads 2-5, replacing pid 1 by pid 2.
	one := []boundary{{from: at(2), to: at(6), old: 1}}
	for _, tc := range []struct {
		name        string
		reads       []read
		bounds      []boundary
		understated int
		hard        int
		class       string
	}{
		{"continuous", []read{{1, 1, false}, {2, 1, false}, {3, 2, false}, {4, 2, false}}, one, 0, 0, ""},
		{"failed request counted", []read{{1, 1, false}, {0, 0, true}, {3, 2, false}}, one, 0, 0, ""},
		// lab-test-14-r1 ("41 after 41"), p13 lab-b1 ("32 after 32"),
		// lab-test-14-b1 3.2.25 ("9 after 9"): the replaced worker's
		// last read, then the new worker reads the same count.
		{"taught count read again by the new worker", []read{
			{31, 1, false}, {32, 1, false}, {32, 2, false}, {33, 2, false},
		}, one, 1, 0, classTaught},
		// lab-test-14-r2 ("1 after 34", then 35).
		{"new worker before the teach", []read{
			{33, 1, false}, {34, 1, false}, {1, 2, false}, {35, 2, false},
		}, one, 1, 0, classReset},
		// Never observed: both reads on the new worker.
		{"read twice on the new worker", []read{
			{30, 1, false}, {31, 2, false}, {32, 2, false}, {32, 2, false}, {33, 2, false},
		}, one, 0, 1, ""},
		// Never observed: the replaced worker answers below the highest.
		{"replaced worker after its teach", []read{
			{8, 1, false}, {9, 2, false}, {9, 1, false}, {10, 2, false},
		}, one, 0, 1, ""},
		{"skip", []read{{1, 1, false}, {2, 1, false}, {4, 2, false}}, one, 0, 1, ""},
		{"outside a boundary", []read{
			{1, 1, false},
			{2, 1, false},
			{3, 2, false},
			{4, 2, false},
			{5, 2, false},
			{6, 2, false},
			{7, 2, false},
			{7, 2, false},
		}, one, 0, 1, ""},
		{"two at one boundary", []read{
			{1, 1, false}, {2, 1, false}, {2, 2, false}, {1, 2, false},
		}, one, 1, 1, ""},
		// lab-test-12b-b1 3.4.6: a reload 0.4 s after the previous one
		// settled; the read belongs to the later reload.
		{"taught count right after an earlier reload", []read{
			{31, 1, false}, {32, 1, false}, {32, 2, false}, {33, 2, false},
		}, []boundary{{from: t0, to: at(2), old: 0}, {from: at(2), to: at(6), old: 1}}, 1, 0, classTaught},
		{"one at each of two boundaries", []read{
			{1, 1, false}, {2, 1, false}, {2, 2, false}, {3, 2, false}, {3, 3, false},
		}, []boundary{{from: at(1), to: at(3), old: 1}, {from: at(3), old: 2}}, 2, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := classify(run(tc.reads), tc.bounds, t0)
			if v.understated != tc.understated || len(v.hard) != tc.hard {
				t.Fatalf("understated %d, hard %v; want %d understated, %d hard (tolerated %+v)", v.understated,
					v.hard, tc.understated, tc.hard, v.tolerated)
			}
			if tc.class != "" && (len(v.tolerated) != 1 || !strings.Contains(v.tolerated[0].desc, tc.class) ||
				v.tolerated[0].reset != (tc.class == classReset)) {
				t.Fatalf("tolerated %+v, want class %q", v.tolerated, tc.class)
			}
		})
	}
}

// TestJudgeReloadTotals checks the totals side of the reload-boundary
// policy, including the lab-test-14-r2 pattern: node a's key totalled
// from a clean source a, flagged uncertain only because source b had
// lost history, with the daemon's total equal to HAProxy's count.
func TestJudgeReloadTotals(t *testing.T) {
	clean := aggregate.Contribution{Source: "a", Present: true, Counted: true}
	lost := aggregate.Contribution{Source: "b", HistoryLost: true}
	for _, tc := range []struct {
		name        string
		tot         aggregate.Total
		hap         int64
		resp        int
		understated int
		ok          bool
	}{
		{"exact", aggregate.Total{Sum: 40, Complete: true, Sources: []aggregate.Contribution{clean}}, 40, 40, 0, true},
		{"r2: uncertain through another source", aggregate.Total{
			Sum: 234, Complete: true, Uncertain: true,
			Sources: []aggregate.Contribution{clean, lost},
		}, 234, 235, 1, true},
		{"overcount with lost history", aggregate.Total{
			Sum: 235, Complete: true, Uncertain: true,
			Sources: []aggregate.Contribution{clean, lost},
		}, 234, 235, 1, false},
		{
			"undercount",
			aggregate.Total{Sum: 39, Complete: true, Sources: []aggregate.Contribution{clean}},
			40, 40, 0,
			false,
		},
		{"uncertain without lost history", aggregate.Total{
			Sum: 40, Complete: true, Uncertain: true,
			Sources: []aggregate.Contribution{clean},
		}, 40, 40, 0, false},
		{"gap beyond the tolerated", aggregate.Total{
			Sum: 40, Complete: true,
			Sources: []aggregate.Contribution{clean},
		}, 40, 42, 1, false},
		{"HAProxy above the responder", aggregate.Total{
			Sum: 41, Complete: true,
			Sources: []aggregate.Contribution{clean},
		}, 41, 40, 0, false},
		{"incomplete", aggregate.Total{Sum: 40, Sources: []aggregate.Contribution{clean}}, 40, 40, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if why := judgeTotals(tc.tot, tc.hap, tc.resp, tc.understated); (why == "") != tc.ok {
				t.Fatalf("judgeTotals = %q, want ok %v", why, tc.ok)
			}
		})
	}
}
