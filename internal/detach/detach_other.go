//go:build !unix

package detach

import "os/exec"

func Command(*exec.Cmd) {}
