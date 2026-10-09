//go:build linux

package main

import (
	"testing"
	"time"
)

// TestNodeZero checks the decay observation on synthetic probe readings:
// a retirement rotation's re-send window (an entry under another
// generation, reading local) before the source's zero is not a zero; a
// published 0 or an absent entry is; an uncertified entry counts only
// when it persists past the native zero; a later authoritative nonzero
// reading discards an earlier candidate; and a zero before the native
// one is kept as it is (a negative lag), not clamped.
func TestNodeZero(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }
	nonzero := func(s float64) decayReading {
		return decayReading{at: at(s), live: true, agg: true, rate: 1, present: true}
	}
	gap := func(s float64) decayReading { return decayReading{at: at(s), live: true, present: true} }
	zero := func(s float64) decayReading { return decayReading{at: at(s), live: true, agg: true, present: true} }
	absent := func(s float64) decayReading { return decayReading{at: at(s), live: true} }
	dead := func(s float64) decayReading { return decayReading{at: at(s), present: true} }
	native := at(60)

	for _, tc := range []struct {
		name string
		rs   []decayReading
		want float64 // seconds; -1 for no zero
		kind string
	}{
		{
			"rotation gap before the native zero, then published 0",
			[]decayReading{nonzero(40), gap(41), gap(42), nonzero(43), nonzero(59.9), zero(60.1), zero(61)},
			60.1, "published",
		},
		{
			"rotation gap only, ends before the native zero",
			[]decayReading{nonzero(40), gap(41), gap(42), nonzero(43), nonzero(59.9)},
			-1, "",
		},
		{"gap straddling the native zero, then nonzero again", // a value still published: not a zero
			[]decayReading{nonzero(58), gap(59), gap(61), nonzero(62)}, -1, ""},
		{
			"retired entry left behind past the hold",
			[]decayReading{nonzero(59), gap(60.5), gap(62), gap(64)},
			60.5, "uncertified",
		},
		{
			"uncertified for less than the hold",
			[]decayReading{nonzero(59), gap(60.5), gap(62)},
			-1, "",
		},
		{"absent entry", []decayReading{nonzero(59), absent(60.2)}, 60.2, "absent"},
		{
			"published 0 early: kept, negative lag",
			[]decayReading{nonzero(55), zero(58), zero(61), absent(70)},
			58, "published",
		},
		{
			"readings without a live marker ignored",
			[]decayReading{nonzero(59), dead(60.1), zero(60.3)},
			60.3, "published",
		},
		{
			"definite zero after an uncertified start",
			[]decayReading{nonzero(59), gap(59.5), zero(60.2)},
			60.2, "published",
		},
	} {
		z, kind, ok := nodeZero(tc.rs, native)
		switch {
		case tc.want < 0 && ok:
			t.Errorf("%s: zero at %v (%s), want none", tc.name, z.Sub(t0), kind)
		case tc.want >= 0 && (!ok || !z.Equal(at(tc.want)) || kind != tc.kind):
			t.Errorf("%s: zero %v %q ok %v, want %vs %q", tc.name, z.Sub(t0), kind, ok, tc.want, tc.kind)
		}
	}
	if _, _, ok := nodeZero([]decayReading{nonzero(59), gap(61), gap(70)}, time.Time{}); ok {
		t.Error("an uncertified run counted without a native zero")
	}
}
