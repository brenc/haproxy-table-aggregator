//go:build !linux

package qualify

import "os/exec"

// The qualification lab is Linux-only (phase 01); elsewhere the runner
// cannot isolate or find leftover processes.

func ownGroup(*exec.Cmd)                      {}
func signalGroup(cmd *exec.Cmd, _ bool)       { _ = cmd.Process.Kill() }
func killProcess(int)                         {}
func findOwned(string, string) []ownedProcess { return nil }
