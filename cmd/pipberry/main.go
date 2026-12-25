// Command pipberry is the Pipberry CLI.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/server"
)

var version = "0.1.7"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runContext(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(args []string, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdout, stderr)
}

// usageError exits 2; exitError exits with its code after the command has
// already explained itself.
type usageError struct{ error }

type exitError struct {
	code int
	msg  string
}

func (e exitError) Error() string { return e.msg }

func usagef(format string, args ...any) error { return usageError{fmt.Errorf(format, args...)} }

type cli struct {
	stdout, stderr io.Writer
	json           bool
	server, token  string
	tls            server.TLSFiles
	environ        []string
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	c := &cli{stdout: stdout, stderr: stderr, environ: os.Environ()}
	root := c.root()
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	err := root.ExecuteContext(ctx)
	var usage usageError
	var exit exitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit):
		if exit.msg != "" {
			fmt.Fprintln(stderr, exit.msg)
		}
		return exit.code
	case errors.As(err, &usage), strings.HasPrefix(err.Error(), "unknown command"):
		fmt.Fprintf(stderr, "pipberry: %v\nRun 'pipberry help' for usage.\n", err)
		return 2
	default:
		msg := err.Error()
		if !strings.HasPrefix(msg, "pipberry") {
			msg = "pipberry: " + msg
		}
		fmt.Fprintln(stderr, msg)
		return 1
	}
}

func (c *cli) root() *cobra.Command {
	root := &cobra.Command{
		Use:           "pipberry",
		Short:         "An object storage native distributed log",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cmd.SetOut(c.stderr)
			_ = cmd.Usage()
			return exitError{code: 2}
		},
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	pf := root.PersistentFlags()
	pf.BoolVar(&c.json, "json", false, "print machine-readable JSON")
	pf.StringVar(&c.server, "server", c.getenv("PIPBERRY_SERVER", "http://localhost:9090"), "agent URL; or set PIPBERRY_SERVER")
	pf.StringVar(&c.token, "token", c.getenv("PIPBERRY_TOKEN", ""), "bearer token; or set PIPBERRY_TOKEN")
	pf.StringVar(&c.tls.CA, "ca-file", c.getenv("PIPBERRY_CA_FILE", ""), "CA that signed the agent's certificate; or set PIPBERRY_CA_FILE")
	pf.StringVar(&c.tls.Cert, "cert-file", c.getenv("PIPBERRY_CERT_FILE", ""), "certificate to show the agent; or set PIPBERRY_CERT_FILE")
	pf.StringVar(&c.tls.Key, "key-file", c.getenv("PIPBERRY_KEY_FILE", ""), "key of the certificate to show; or set PIPBERRY_KEY_FILE")

	root.AddGroup(&cobra.Group{ID: "run", Title: "Run:"}, &cobra.Group{ID: "data", Title: "Data:"}, &cobra.Group{ID: "ops", Title: "Operate:"})
	add := func(group string, cmds ...*cobra.Command) {
		for _, cmd := range cmds {
			cmd.GroupID = group
			root.AddCommand(cmd)
		}
	}
	add("run", c.devCmd(), c.serverCmd(), c.versionCmd())
	add("data", c.topicCmd(), c.produceCmd(), c.consumeCmd(), c.groupCmd(), c.partitionCmd(), c.statusCmd())
	add("ops", c.benchCmd(), c.budgetCmd(), c.storageCmd(), c.providerCmd(), c.debugCmd(), c.gcCmd(), c.simCmd(), c.tokenCmd(), c.verifyCmd())
	return root
}

func (c *cli) getenv(name, def string) string {
	for _, kv := range c.environ {
		if k, v, ok := strings.Cut(kv, "="); ok && k == name && v != "" {
			return v
		}
	}
	return def
}

func noArgs(_ *cobra.Command, a []string) error {
	if len(a) > 0 {
		return usagef("unexpected argument %q", a[0])
	}
	return nil
}

// args wraps cobra's validators so a wrong count is a usage error.
func args(v cobra.PositionalArgs) cobra.PositionalArgs {
	return func(cmd *cobra.Command, a []string) error {
		if err := v(cmd, a); err != nil {
			return usageError{err}
		}
		return nil
	}
}

func (c *cli) printJSON(v any) error { return writeJSON(c.stdout, v) }

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

type versionInfo struct {
	Version string `json:"version"`
	Go      string `json:"go"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
}

func (c *cli) versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			info := versionInfo{Version: version, Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH}
			if c.json {
				return c.printJSON(info)
			}
			fmt.Fprintf(c.stdout, "pipberry %s (%s %s/%s)\n", info.Version, info.Go, info.OS, info.Arch)
			return nil
		},
	}
}
