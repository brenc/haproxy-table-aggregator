package sources

import "testing"

// TestPendingPerAddressBound pins the per-address bound: twice the
// sources, at least minPendingPerAddress, never above the total.
func TestPendingPerAddressBound(t *testing.T) {
	for n, want := range map[int]int{1: 8, 4: 8, 5: 10, 10: 20, 32: 64, 64: 64} {
		if got := pendingPerAddress(n); got != want {
			t.Errorf("%d sources: %d per address, want %d", n, got, want)
		}
	}
}
