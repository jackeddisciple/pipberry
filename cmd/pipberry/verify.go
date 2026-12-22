package main

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/config"
)

// verifyCmd runs pipberry-verify, which shares no code with this program so
// that a bug here cannot hide itself. Its flags and exit codes are its own.
func (c *cli) verifyCmd() *cobra.Command {
	return &cobra.Command{
		Use:                "verify <target> | --config f [flags]",
		Short:              "Audit a bucket or snapshot from storage alone",
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, a []string) error {
			a, err := c.verifyArgs(a)
			if err != nil {
				return exitError{code: audit.ExitIncomplete, msg: "pipberry verify: " + err.Error()}
			}
			program, err := audit.Find(c.getenv("PIPBERRY_VERIFY", ""))
			if err != nil {
				return exitError{code: audit.ExitIncomplete, msg: "pipberry verify: " + err.Error()}
			}
			v := exec.CommandContext(cmd.Context(), program, a...)
			v.Stdin, v.Stdout, v.Stderr, v.Env = os.Stdin, c.stdout, c.stderr, c.environ
			// It saves how far it got when interrupted.
			v.Cancel, v.WaitDelay = func() error { return v.Process.Signal(os.Interrupt) }, 10*time.Second
			err = v.Run()
			var exit *exec.ExitError
			if errors.As(err, &exit) && exit.Exited() {
				return exitError{code: exit.ExitCode()}
			}
			if err != nil {
				return exitError{code: audit.ExitIncomplete, msg: "pipberry verify: " + err.Error()}
			}
			return nil
		},
	}
}

// verifyArgs replaces --config with the target it names.
func (c *cli) verifyArgs(a []string) ([]string, error) {
	for i, arg := range a {
		path, joined := strings.CutPrefix(arg, "--config=")
		rest := a[i+1:]
		switch {
		case joined:
		case arg != "--config":
			continue
		case len(rest) == 0:
			return nil, errors.New("--config needs a file")
		default:
			path, rest = rest[0], rest[1:]
		}
		cfg, err := config.Load(path, c.environ)
		if err != nil {
			return nil, err
		}
		if cfg.Storage.Provider == "memory" {
			return nil, errors.New("an in-memory store lives inside its agent; name an s3 config or a snapshot")
		}
		s, b := cfg.Storage, cfg.Budget
		if !b.Enabled {
			b.PerRunClassA, b.PerRunClassB = 0, 0
		}
		out := []string{"s3://" + s.Bucket + "/" + s.Prefix, "--endpoint", s.Endpoint, "--region", s.Region, "--gc-grace", cfg.GC.Grace.D().String(),
			"--max-class-a", strconv.FormatInt(b.PerRunClassA, 10), "--max-class-b", strconv.FormatInt(b.PerRunClassB, 10)}
		if s.PathStyle {
			out = append(out, "--path-style")
		}
		return append(append(out, a[:i]...), rest...), nil
	}
	return a, nil
}
