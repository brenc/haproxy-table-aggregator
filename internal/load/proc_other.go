//go:build !linux

package load

import "errors"

// ProcStat is one reading of a process's CPU time and memory.
type ProcStat struct {
	CPUSeconds         float64
	RSSBytes, HWMBytes uint64
	Threads            int
}

// HostStat is one reading of the host's aggregate CPU time.
type HostStat struct {
	Total, Idle float64
}

var errUnsupported = errors.New("load: process readings need Linux /proc")

// ReadProc is unsupported outside Linux.
func ReadProc(int) (ProcStat, error) { return ProcStat{}, errUnsupported }

// ReadHost is unsupported outside Linux.
func ReadHost() (HostStat, error) { return HostStat{}, errUnsupported }
