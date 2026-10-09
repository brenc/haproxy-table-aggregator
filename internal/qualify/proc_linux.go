package qualify

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ownGroup runs cmd in its own process group, so the runner can stop
// everything it started at once; cancelling the run kills the group.
func ownGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
}

// signalGroup stops cmd's process group: with quit, SIGQUIT first (Go
// binaries print every goroutine's stack) and SIGKILL 10 s later;
// otherwise SIGKILL at once. A group already gone is not an error.
func signalGroup(cmd *exec.Cmd, quit bool) {
	if cmd.Process == nil {
		return
	}
	pgid := -cmd.Process.Pid
	if quit {
		_ = syscall.Kill(pgid, syscall.SIGQUIT)
		time.Sleep(10 * time.Second)
	}
	_ = syscall.Kill(pgid, syscall.SIGKILL)
}

func killProcess(pid int) { _ = syscall.Kill(pid, syscall.SIGKILL) }

// findOwned lists live processes carrying the run's environment marker
// or a command line naming its temporary root. Processes of other users
// cannot be read and are not ours.
func findOwned(runID, tmpRoot string) []ownedProcess {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	marker := []byte(EnvRun + "=" + runID)
	self := os.Getpid()
	var out []ownedProcess
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		dir := filepath.Join("/proc", e.Name())
		cmdline, _ := os.ReadFile(filepath.Join(dir, "cmdline")) //nolint:gosec // G304: procfs
		if len(cmdline) == 0 {
			continue // a kernel thread or a zombie
		}
		environ, _ := os.ReadFile(filepath.Join(dir, "environ")) //nolint:gosec // G304: procfs
		if bytes.Contains(environ, marker) || bytes.Contains(cmdline, []byte(tmpRoot)) {
			out = append(out, ownedProcess{pid: pid, cmdline: strings.TrimSpace(string(bytes.ReplaceAll(cmdline,
				[]byte{0}, []byte{' '})))})
		}
	}
	return out
}
