//go:build !linux

package diag

// process is the process resource use readProcess reports.
type process struct {
	ok                    bool
	cpu, rss, fds, maxFDs float64
}

// readProcess reports nothing outside Linux, the deployment target; the
// Go runtime metrics are still exported.
func readProcess() process { return process{} }
