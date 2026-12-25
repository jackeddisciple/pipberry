//go:build unix

// Package detach starts programs that outlive an interrupt at the terminal,
// which goes to everything in the foreground. Whoever started them stops them.
package detach

import (
	"os/exec"
	"syscall"
)

// Command puts what cmd starts into a process group of its own.
func Command(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
