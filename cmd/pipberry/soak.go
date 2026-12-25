package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/soak"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

type soakFlags struct {
	config, out, logs, where string
	duration                 time.Duration
	seed                     uint64
}

func (c *cli) benchSoakCmd() *cobra.Command {
	var f soakFlags
	cmd := &cobra.Command{
		Use:   "soak",
		Short: "Run a cluster for hours while things go wrong around it",
		Long: `Start three agents and a collector as processes of their own, append and read
all the time, and kill them, restart them and disturb their way to the store
every few minutes. Every record is checked against what its writer was told.
In the end pipberry-verify audits the bucket. It needs a local store, a prefix
nobody used before, pipberry-verify and toxiproxy-server.

The agents take PIPBERRY_S3_ACCESS_KEY and PIPBERRY_S3_SECRET_KEY, and the
collector PIPBERRY_GC_ACCESS_KEY and PIPBERRY_GC_SECRET_KEY if they are set.
Interrupted, it ends early and still says how it went. Exit status is 1 if it
did not keep to everything it has to.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return c.soak(cmd.Context(), f) },
	}
	flags := cmd.Flags()
	flags.StringVar(&f.config, "config", "", "pipberry.yaml with the bucket (default local MinIO)")
	flags.DurationVar(&f.duration, "duration", 24*time.Hour, "append for so long")
	flags.Uint64Var(&f.seed, "seed", 0, "of the load and the troubles (default random)")
	flags.StringVar(&f.out, "out", "", "write the result to this `file` (default bench/results/soak/<store>.json)")
	flags.StringVar(&f.logs, "logs", "", "keep configs and logs of all processes in this `directory`")
	flags.StringVar(&f.where, "where", "", "what else is known about the store, for the report")
	cmd.AddCommand(c.soakReportCmd())
	return cmd
}

func (c *cli) soak(ctx context.Context, f soakFlags) error {
	if f.duration < 20*time.Second {
		return usagef("--duration must be 20s at least, or nothing happens")
	}
	if f.seed == 0 {
		f.seed = 1 + rand.Uint64N(1<<32)
	}
	plan := soak.NewPlan(f.seed, f.duration)
	cfg, err := config.Load(f.config, slices.Concat(plan.Overrides(), c.environ))
	if err != nil {
		return usageError{err}
	}
	if cfg.Storage.Provider == "memory" || !s3.Local(cfg.Storage.Endpoint) {
		return usagef("a soak kills agents and disturbs their requests, which it does on a local S3 store only")
	}
	r := soak.Runner{Config: cfg, Env: withoutSettings(c.environ), Say: func(format string, args ...any) { fmt.Fprintf(c.stderr, format+"\n", args...) }}
	if r.Program, err = os.Executable(); err != nil {
		return err
	}
	if r.Verifier, err = audit.Find(c.getenv("PIPBERRY_VERIFY", "")); err != nil {
		return err
	}
	if r.Proxy, err = faultproxy.Find(c.getenv("PIPBERRY_TOXIPROXY", "")); err != nil {
		return err
	}
	// The agents give up on a request early, but a listing of it all takes time.
	own := cfg
	own.Storage.RequestTimeout = config.Duration(time.Minute)
	b, err := c.openStore(ctx, own, access{needs: looking})
	if err != nil {
		return err
	}
	defer b.close()
	s := b.store.(*s3.Store)
	r.Store, r.Environment = s, bench.Here("pipberry "+version)
	r.Environment.Store, r.Environment.Where = b.provider, f.where
	if r.Environment.RoundTrip, err = latencyTo(ctx, s); err != nil {
		// There may be no bucket yet.
		if err := s.EnsureBucket(ctx); err != nil {
			return err
		}
		if r.Environment.RoundTrip, err = latencyTo(ctx, s); err != nil {
			return err
		}
	}
	if got := s.Get(ctx, store.GetRequest{Key: format.ClusterKey()}); got.Outcome != store.NotFound {
		return usagef("there is a cluster in %s already: set storage.prefix to one that nobody used", cfg.Storage.Prefix)
	}
	r.Bucket = s3.Config{
		Endpoint: cfg.Storage.Endpoint, Region: cfg.Storage.Region, Bucket: cfg.Storage.Bucket, Prefix: cfg.Storage.Prefix, PathStyle: cfg.Storage.PathStyle,
		AccessKey: c.getenv("PIPBERRY_S3_ACCESS_KEY", ""), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", ""),
	}
	if r.Dir = f.logs; r.Dir == "" {
		if r.Dir, err = os.MkdirTemp("", "pipberry-soak-"); err != nil {
			return err
		}
		defer os.RemoveAll(r.Dir)
	}
	if f.out == "" {
		f.out = filepath.Join("bench", "results", "soak", b.provider+".json")
	}
	r.Save = func(res *soak.Result) error { return res.Write(f.out) }
	fmt.Fprintf(c.stderr, "seed %d, %v with trouble every %v, result in %s\n", plan.Seed, plan.Duration, plan.Every, f.out)
	res, err := r.Run(ctx, plan)
	if err != nil {
		return err
	}
	if c.json {
		if err := c.printJSON(res); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(c.stdout, "ran for %v: %d appends, %d records read by the group and %d by others, %d troubles\n\n", res.Ran, res.Sent, res.Read, res.Reread, len(res.Troubles))
		w := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, k := range res.Checks() {
			fmt.Fprintf(w, "%s\t%s\t(%s allowed)\t%s\n", map[bool]string{true: "ok", false: "FAILED"}[k.OK], k.What, k.Allowed, k.Got)
		}
		if err := w.Flush(); err != nil {
			return err
		}
	}
	if !res.OK() {
		return errors.New("the soak found something")
	}
	return nil
}

func (c *cli) soakReportCmd() *cobra.Command {
	var doc string
	var check bool
	cmd := &cobra.Command{
		Use:   "report <result.json>",
		Short: "Turn the result of a soak into a page",
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return usagef("name the result of one soak, such as bench/results/soak/minio.json")
			}
			res, err := soak.Read(args[0])
			if err != nil {
				return err
			}
			text, charts, err := res.Report(filepath.ToSlash(args[0]), strings.TrimSuffix(filepath.Base(doc), filepath.Ext(doc)))
			if err != nil {
				return err
			}
			if doc == "" {
				_, err := fmt.Fprint(c.stdout, text)
				return err
			}
			return publish(doc, text, charts, check, "make soak-report")
		},
	}
	cmd.Flags().StringVar(&doc, "doc", "", "write the report to this `file` and not to stdout, and its charts next to it")
	cmd.Flags().BoolVar(&check, "check", false, "write nothing and fail if --doc is out of date")
	return cmd
}
