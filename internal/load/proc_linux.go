//go:build linux

package load

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// clockTicks is USER_HZ, the unit of /proc CPU times: 100 on every Linux
// architecture Go supports (the kernel fixes it for userspace ABI).
const clockTicks = 100

// ProcStat is one reading of a process's CPU time and memory.
type ProcStat struct {
	// CPUSeconds is user plus system time since the process started.
	CPUSeconds float64
	// RSSBytes is the resident set now, HWMBytes its peak so far.
	RSSBytes, HWMBytes uint64
	// Threads is the number of threads.
	Threads int
}

// ReadProc reads /proc/<pid>/stat and /proc/<pid>/status (pid 0 means
// this process).
func ReadProc(pid int) (ProcStat, error) {
	dir := "/proc/self"
	if pid != 0 {
		dir = "/proc/" + strconv.Itoa(pid)
	}
	var ps ProcStat
	b, err := os.ReadFile(dir + "/stat")
	if err != nil {
		return ps, err
	}
	// The command name may hold spaces and parentheses; fields resume
	// after the last ')'.
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return ps, errors.New("load: malformed " + dir + "/stat")
	}
	f := strings.Fields(string(b[i+1:]))
	// f[0] is field 3 (state); utime and stime are fields 14 and 15.
	if len(f) < 13 {
		return ps, errors.New("load: short " + dir + "/stat")
	}
	ut, err1 := strconv.ParseUint(f[11], 10, 64)
	st, err2 := strconv.ParseUint(f[12], 10, 64)
	if jerr := errors.Join(err1, err2); jerr != nil {
		return ps, fmt.Errorf("load: %s/stat: %w", dir, jerr)
	}
	ps.CPUSeconds = float64(ut+st) / clockTicks
	b, err = os.ReadFile(dir + "/status")
	if err != nil {
		return ps, err
	}
	for line := range strings.Lines(string(b)) {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		v = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB"))
		switch k {
		case "VmRSS", "VmHWM":
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				return ps, fmt.Errorf("load: %s/status %s: %w", dir, k, err)
			}
			if k == "VmRSS" {
				ps.RSSBytes = n * 1024
			} else {
				ps.HWMBytes = n * 1024
			}
		case "Threads":
			ps.Threads, _ = strconv.Atoi(v)
		}
	}
	return ps, nil
}

// HostStat is one reading of the host's aggregate CPU time from
// /proc/stat, in seconds summed over every CPU.
type HostStat struct {
	Total, Idle float64
}

// ReadHost reads the "cpu" line of /proc/stat. Idle includes iowait.
func ReadHost() (HostStat, error) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return HostStat{}, err
	}
	line, _, _ := strings.Cut(string(b), "\n")
	f := strings.Fields(line)
	if len(f) < 6 || f[0] != "cpu" {
		return HostStat{}, errors.New("load: malformed /proc/stat")
	}
	var hs HostStat
	for i, v := range f[1:] {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return HostStat{}, fmt.Errorf("load: /proc/stat: %w", err)
		}
		// Fields: user nice system idle iowait irq softirq steal guest
		// guest_nice; guest time is already counted in user.
		if i >= 8 {
			continue
		}
		hs.Total += float64(n) / clockTicks
		if i == 3 || i == 4 {
			hs.Idle += float64(n) / clockTicks
		}
	}
	return hs, nil
}
