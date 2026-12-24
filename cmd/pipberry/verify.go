package main

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/profiles"
)

// verifyCmd runs pipberry-verify, which shares no code with this program so
// that a bug here cannot hide itself. Its flags and exit codes are its own.
func (c *cli) verifyCmd() *cobra.Command {
	return &cobra.Command{
		Use:                "verify <target> | --config f [flags]",
		Short:              "Audit a bucket or snapshot from storage alone",
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, a []string) error {
			incomplete := func(err error) error {
				return exitError{code: audit.ExitIncomplete, msg: "pipberry verify: " + strings.TrimPrefix(err.Error(), "pipberry: ")}
			}
			a, bill, err := c.verifyArgs(a)
			if err != nil {
				return incomplete(err)
			}
			program, err := audit.Find(c.getenv("PIPBERRY_VERIFY", ""))
			if err != nil {
				return incomplete(err)
			}
			settle := func(error) error { return nil }
			if bill != nil {
				if a, settle, err = c.lendToVerifier(a, bill); err != nil {
					return incomplete(err)
				}
			}
			v := exec.CommandContext(cmd.Context(), program, a...)
			v.Stdin, v.Stdout, v.Stderr, v.Env = os.Stdin, c.stdout, c.stderr, c.environ
			// It saves how far it got when interrupted.
			v.Cancel, v.WaitDelay = func() error { return v.Process.Signal(os.Interrupt) }, 10*time.Second
			err = v.Run()
			if bad := settle(err); bad != nil {
				return incomplete(bad)
			}
			var exit *exec.ExitError
			if errors.As(err, &exit) && exit.Exited() {
				return exitError{code: exit.ExitCode()}
			}
			if err != nil {
				return incomplete(err)
			}
			return nil
		},
	}
}

// lendToVerifier adds the caps to the verifier's arguments and books them.
// Afterwards the report says what it sent.
func (c *cli) lendToVerifier(a []string, e *errand) (_ []string, settle func(error) error, err error) {
	wanted, a, err := takeFlag(a, "report")
	if err != nil {
		return nil, nil, err
	}
	plan, ledger, err := c.agree(*e)
	if err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp("", "pipberry-verify-")
	if err != nil {
		return nil, nil, err
	}
	caps := budget.Spent{ClassA: plan.Caps.ClassA, ClassB: plan.Caps.ClassB}
	book, err := ledger.Lend(budget.Key{Provider: e.profile.Provider, Bucket: e.bucket}, plan.Month, caps)
	if err != nil {
		return nil, nil, errors.Join(err, os.RemoveAll(dir))
	}
	report := filepath.Join(dir, "report.json")
	a = append(a, "--max-class-a", strconv.FormatUint(caps.ClassA, 10), "--max-class-b", strconv.FormatUint(caps.ClassB, 10), "--report", report)
	return a, func(ended error) error {
		defer func() { _ = os.RemoveAll(dir) }()
		r, raw, err := audit.ReadReport(report)
		var exit *exec.ExitError
		switch {
		case err == nil:
			used := budget.Spent{ClassA: r.Requests.ClassA, ClassB: r.Requests.ClassB}
			fmt.Fprintf(c.stderr, "sent to %s: %d class A and %d class B requests\n", e.profile.Provider, used.ClassA, used.ClassB)
			err = book(used)
			if wanted != "" {
				err = errors.Join(err, os.WriteFile(wanted, raw, 0o600))
			}
			return err
		case errors.As(ended, &exit) && exit.Exited():
			// It reports once it has started, so this was refused before.
			return book(budget.Spent{})
		default:
			fmt.Fprintln(c.stderr, "warning: the verifier was cut off, so the ledger counts everything it was allowed (see pipberry budget)")
			return nil
		}
	}, nil
}

// verifyArgs replaces --config with the target it names. The errand is nil
// if nobody bills for the target.
func (c *cli) verifyArgs(a []string) ([]string, *errand, error) {
	path, a, err := takeFlag(a, "config")
	if err != nil {
		return nil, nil, errors.New("--config needs a file")
	}
	cfg, err := config.Load(path, c.environ)
	if err != nil {
		return nil, nil, err
	}
	s := cfg.Storage
	var prof *store.Profile
	switch {
	case path == "":
		s.Bucket = targetBucket(a)
		if s.Endpoint, err = flagValue(a, "endpoint"); err != nil {
			return nil, nil, err
		}
		prof, _ = profiles.At(s.Endpoint)
	case s.Provider == "memory":
		return nil, nil, errors.New("an in-memory store lives inside its agent; name an s3 config or a snapshot")
	default:
		if prof, err = profiles.Load(s.Profile); err != nil {
			return nil, nil, err
		}
		s.Endpoint = cmp.Or(s.Endpoint, prof.Endpoint)
	}
	local := s3.Local(s.Endpoint)
	caps, on := perRun(cfg.Budget, local)
	if path != "" {
		target := []string{"s3://" + s.Bucket + "/" + s.Prefix, "--endpoint", s.Endpoint, "--region", s.Region, "--gc-grace", cfg.GC.Grace.D().String()}
		if local || !on {
			target = append(target, "--max-class-a", strconv.FormatUint(caps.ClassA, 10), "--max-class-b", strconv.FormatUint(caps.ClassB, 10))
		}
		if s.PathStyle {
			target = append(target, "--path-style")
		}
		a = append(target, a...)
	}
	if local || !on || s.Bucket == "" || !boolFlag(a, "allow-spend") {
		return a, nil, nil
	}
	if prof == nil {
		return nil, nil, fmt.Errorf("nobody knows what %s bills: pass a --config that names the provider in storage.profile", s.Endpoint)
	}
	e := &errand{profile: prof, bucket: s.Bucket, limits: cfg.Budget, needs: looking}
	for name, to := range map[string]*int64{"max-class-a": &e.limits.PerRunClassA, "max-class-b": &e.limits.PerRunClassB} {
		var v string
		if v, a, err = takeFlag(a, name); err != nil {
			return nil, nil, err
		}
		if v == "" {
			continue
		}
		if *to, err = strconv.ParseInt(v, 10, 64); err != nil || *to < 0 {
			return nil, nil, fmt.Errorf("--%s %q is not a number of requests", name, v)
		}
	}
	return a, e, nil
}

func targetBucket(a []string) string {
	for _, arg := range a {
		if u, err := url.Parse(arg); err == nil && u.Scheme == "s3" {
			return u.Host
		}
	}
	return ""
}

// isFlag reads an argument the way the verifier does, with one dash or two.
func isFlag(arg, name string) (value string, joined, is bool) {
	rest, dash := strings.CutPrefix(arg, "-")
	rest = strings.TrimPrefix(rest, "-")
	got, value, joined := strings.Cut(rest, "=")
	return value, joined, dash && got == name
}

// takeFlag removes a flag from the arguments and returns its last value.
func takeFlag(a []string, name string) (value string, rest []string, err error) {
	for i := 0; i < len(a); i++ {
		v, joined, is := isFlag(a[i], name)
		switch {
		case !is:
			rest = append(rest, a[i])
			continue
		case !joined && i+1 == len(a):
			return "", nil, fmt.Errorf("--%s needs a value", name)
		case !joined:
			i++
			v = a[i]
		}
		value = v
	}
	return value, rest, nil
}

func flagValue(a []string, name string) (string, error) {
	v, _, err := takeFlag(a, name)
	return v, err
}

func boolFlag(a []string, name string) bool {
	on := false
	for _, arg := range a {
		if v, joined, is := isFlag(arg, name); is {
			b, err := strconv.ParseBool(cmp.Or(v, strconv.FormatBool(!joined)))
			on = err == nil && b
		}
	}
	return on
}
