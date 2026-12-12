// Command pipberry-verify audits a Pipberry bucket or snapshot.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/jackeddisciple/pipberry/verifier"
)

var version = "0.0.4"

func main() {
	os.Exit(int(run(os.Args[1:], os.Stdout, os.Stderr)))
}

func run(args []string, stdout, stderr io.Writer) verifier.ExitCode {
	if len(args) == 1 && args[0] == "version" {
		fmt.Fprintf(stdout, "pipberry-verify %s\n", version)
		return verifier.ExitOK
	}
	fmt.Fprintln(stderr, "pipberry-verify: auditing is not yet implemented")
	return verifier.ExitIncomplete
}
