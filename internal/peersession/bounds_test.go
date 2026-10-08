package peersession

import (
	"math"
	"testing"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
)

// TestTeachFitsBacklog checks the bound that output.MaxMaxKeys relies on:
// one aggregate update as a session encodes it, at its largest, takes at
// most output.MaxUpdateLen bytes, and a teach of output.MaxMaxKeys such
// updates, queued whole on top of a full soft backlog, stays below
// HardBacklog, so answering a resync request never ends a session that
// is otherwise keeping up.
func TestTeachFitsBacklog(t *testing.T) {
	def := output.Definition("t_out", math.MaxUint32)
	var k peermsg.Key
	for i := range k {
		k[i] = 0xff
	}
	b, err := peermsg.AppendUpdate(nil, def, peermsg.Update{
		ID: math.MaxUint32, ExplicitID: true, Key: k,
		Values: []peermsg.Value{{Type: peermsg.DataGPT, Array: []uint32{
			math.MaxUint32, math.MaxUint32, math.MaxUint32, math.MaxUint32,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(b) > output.MaxUpdateLen {
		t.Fatalf("largest aggregate update is %d bytes, output.MaxUpdateLen %d", len(b), output.MaxUpdateLen)
	}
	d, err := peermsg.AppendDefinition(nil, 1, def)
	if err != nil {
		t.Fatal(err)
	}
	teach := output.MaxMaxKeys*output.MaxUpdateLen + 64*len(d)
	if SoftBacklog+teach >= HardBacklog {
		t.Fatalf("a teach of %d keys (%d bytes) on a %d-byte backlog reaches the %d-byte hard backlog",
			output.MaxMaxKeys, teach, SoftBacklog, HardBacklog)
	}
	t.Logf("largest update %d bytes; teach of %d keys at most %d bytes; hard backlog %d", len(b),
		output.MaxMaxKeys, teach, HardBacklog)
}
