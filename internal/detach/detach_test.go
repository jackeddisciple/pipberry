//go:build unix

package detach

import (
	"os/exec"
	"syscall"
	"testing"
)

func TestAnInterruptOfOurGroupPassesItBy(t *testing.T) {
	cmd := exec.Command("sleep", "60")
	Command(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	theirs, err := syscall.Getpgid(cmd.Process.Pid)
	if err != nil || theirs != cmd.Process.Pid || theirs == syscall.Getpgrp() {
		t.Fatalf("it is in group %d and we in %d: %v", theirs, syscall.Getpgrp(), err)
	}
}
