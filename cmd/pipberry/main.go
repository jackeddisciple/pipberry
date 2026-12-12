// Command pipberry is the Pipberry CLI.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
)

var version = "0.0.3"

var commands = []struct{ name, summary string }{
	{"version", "Print version information"},
	{"server", "Run an agent"},
	{"dev", "Run a local single-agent cluster"},
	{"storage", "Check that a bucket gives Pipberry the guarantees it needs"},
	{"sim", "Run, replay, minimize and inspect simulations"},
	{"verify", "Audit a bucket or snapshot"},
	{"provider", "Run the provider lab"},
	{"bench", "Run benchmarks"},
	{"budget", "Show and manage the request budget"},
	{"gc", "Plan and run garbage collection"},
	{"debug", "Inspect chains, segments and checkpoints"},
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	case "version":
		return runVersion(args[1:], stdout, stderr)
	case "storage":
		return runStorage(args[1:], stdout, stderr)
	}
	for _, c := range commands {
		if c.name == args[0] {
			fmt.Fprintf(stderr, "pipberry %s: not yet implemented\n", c.name)
			return 2
		}
	}
	fmt.Fprintf(stderr, "pipberry: unknown command %q\n\n", args[0])
	usage(stderr)
	return 2
}

type versionInfo struct {
	Version string `json:"version"`
	Go      string `json:"go"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
}

func runVersion(args []string, stdout, stderr io.Writer) int {
	asJSON := false
	for _, a := range args {
		switch a {
		case "--json":
			asJSON = true
		default:
			fmt.Fprintf(stderr, "pipberry version: unknown flag %q\n", a)
			return 2
		}
	}
	info := versionInfo{Version: version, Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH}
	if asJSON {
		enc := json.NewEncoder(stdout)
		if err := enc.Encode(info); err != nil {
			fmt.Fprintf(stderr, "pipberry version: %v\n", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "pipberry %s (%s %s/%s)\n", info.Version, info.Go, info.OS, info.Arch)
	return 0
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: pipberry <command> [flags]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Commands:")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-9s %s\n", c.name, c.summary)
	}
}
