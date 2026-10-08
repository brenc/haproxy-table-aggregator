package diag

import (
	"bytes"
	"os"
	"strconv"
	"syscall"
)

// process is the process resource use readProcess reports.
type process struct {
	ok                    bool
	cpu, rss, fds, maxFDs float64
}

// readProcess reads CPU time, resident memory, and file descriptors from
// the kernel. Its cost is bounded by the open descriptors, which the
// configuration bounds (sources and handshake places).
func readProcess() process {
	var p process
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return p
	}
	p.cpu = float64(ru.Utime.Sec+ru.Stime.Sec) + float64(ru.Utime.Usec+ru.Stime.Usec)/1e6
	statm, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return p
	}
	fields := bytes.Fields(statm)
	if len(fields) < 2 {
		return p
	}
	pages, err := strconv.ParseUint(string(fields[1]), 10, 64)
	if err != nil {
		return p
	}
	p.rss = float64(pages) * float64(os.Getpagesize())
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return p
	}
	p.fds = float64(len(fds))
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return p
	}
	p.maxFDs = float64(lim.Cur)
	p.ok = true
	return p
}
