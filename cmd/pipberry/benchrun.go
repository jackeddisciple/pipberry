package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

type benchFlags struct {
	config, out, only, where string
	runs                     int
	warmup, measure          time.Duration
	allowSpend, keep         bool
}

func (c *cli) benchRunCmd() *cobra.Command {
	f := benchFlags{out: filepath.Join("bench", "results")}
	cmd := &cobra.Command{
		Use:   "run <plan.yaml>...",
		Short: "Measure the points of a plan",
		Long: `Start agents as processes of their own, append on a schedule that does not
wait for them, and write latency, throughput and every request to a file for
bench report. Each run gets an empty log below bench/ in the prefix of the
config, which is deleted afterwards.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return usagef("name at least one plan, such as bench/plans/b01.yaml")
			}
			return c.benchRun(cmd.Context(), args, f)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&f.config, "config", "", "pipberry.yaml of the agents, with the bucket (default local MinIO)")
	flags.StringVar(&f.out, "out", f.out, "write a file for each plan into this `directory`")
	flags.StringVar(&f.only, "only", "", "measure only the points whose name contains this `text`")
	flags.StringVar(&f.where, "where", "", "what else is known about the store, for the report")
	flags.IntVar(&f.runs, "runs", 0, "measure each point so often (default as planned)")
	flags.DurationVar(&f.warmup, "warmup", 0, "run so long before anything counts (default as planned)")
	flags.DurationVar(&f.measure, "measure", 0, "measure so long (default as planned)")
	flags.BoolVar(&f.keep, "keep", false, "leave the logs in the bucket")
	flags.BoolVar(&f.allowSpend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	return cmd
}

func (f benchFlags) plan(path string) (*bench.Plan, error) {
	p, err := bench.ReadPlan(path)
	if err != nil {
		return nil, err
	}
	if f.runs > 0 {
		p.Runs = f.runs
	}
	if f.warmup > 0 {
		p.Warmup = f.warmup
	}
	if f.measure > 0 {
		p.Measure = f.measure
	}
	p.Points = slices.DeleteFunc(p.Points, func(at bench.Point) bool { return !strings.Contains(at.Name, f.only) })
	if len(p.Points) == 0 {
		return nil, fmt.Errorf("%s has no point with %q in its name", path, f.only)
	}
	return p, nil
}

func (c *cli) benchRun(ctx context.Context, paths []string, f benchFlags) error {
	load := func(overrides []string) (config.Config, error) {
		return config.Load(f.config, slices.Concat(c.environ, overrides))
	}
	cfg, err := load(nil)
	if err != nil {
		return usageError{err}
	}
	if cfg.Storage.Provider == "memory" {
		return usagef("agents are processes of their own and share a bucket, storage.provider memory has none")
	}
	model := func(p *bench.Point) (cost.Load, error) {
		cfg, err := load(p.Overrides())
		if err != nil {
			return cost.Load{}, err
		}
		return p.Load(cfg)
	}
	var plans []*bench.Plan
	var total budget.Spent
	var about []string
	for _, path := range paths {
		p, err := f.plan(path)
		if err != nil {
			return usageError{err}
		}
		for i := range p.Points {
			l, err := model(&p.Points[i])
			if err != nil {
				return usageError{fmt.Errorf("%s, %s: %w", path, p.Points[i].Name, err)}
			}
			need := perPoint(l, p)
			total.ClassA += need.ClassA * uint64(p.Runs)
			total.ClassB += need.ClassB * uint64(p.Runs)
		}
		plans, about = append(plans, p), append(about, p.ID)
	}
	b, err := c.openStore(ctx, cfg, access{allowSpend: f.allowSpend, needs: total, about: strings.Join(about, " and ")})
	if err != nil {
		return err
	}
	defer b.close()
	s, local := b.store.(*s3.Store), s3.Local(cfg.Storage.Endpoint)
	if local {
		if err := s.EnsureBucket(ctx); err != nil {
			return err
		}
	}
	env := bench.Here(version)
	env.Store, env.Where = b.provider, f.where
	if env.RoundTrip, err = latencyTo(ctx, s); err != nil {
		return err
	}
	program, err := os.Executable()
	if err != nil {
		return err
	}
	r := &bench.Runner{
		Agents: bench.Agents{Program: program, Env: withoutSettings(c.environ)},
		Config: load,
		Say:    func(format string, args ...any) { fmt.Fprintf(c.stderr, format+"\n", args...) },
	}
	if !local {
		r.Agents.Args = []string{"--allow-spend"}
	}
	if !f.keep {
		r.Clean = func(ctx context.Context, prefix string) error { return removeAll(ctx, s, prefix) }
	}
	priced, err := pricedProfiles(nil)
	if err != nil {
		return err
	}
	var files []string
	for i, p := range plans {
		res, err := bench.Start(p, env, cfg, model)
		if err != nil {
			return err
		}
		if !local {
			// An agent gone wild stops long before the month is used up.
			r.Config = func(overrides []string) (config.Config, error) {
				cfg, err := load(overrides)
				cfg.Budget.PerRunClassA = min(cfg.Budget.PerRunClassA, int64(2*total.ClassA/uint64(len(p.Points)*p.Runs)+1000))
				return cfg, err
			}
		}
		name := strings.TrimSuffix(filepath.Base(paths[i]), filepath.Ext(paths[i])) + "-" + b.provider + ".json"
		file := filepath.Join(f.out, name)
		if err := r.Measure(ctx, p, func(point, _ int, run *bench.Run) error {
			res.Points[point].Runs = append(res.Points[point].Runs, run)
			return res.Write(file)
		}); err != nil {
			return err
		}
		files = append(files, file)
		if !c.json {
			table, err := res.Table(priced)
			if err != nil {
				return err
			}
			fmt.Fprintf(c.stdout, "%s %s\n\n%s\nwrote %s\n", p.ID, p.Title, table, file)
		}
	}
	if c.json {
		return c.printJSON(struct {
			Results []string `json:"results"`
		}{files})
	}
	return nil
}

// perPoint is what a run sends, give or take: its load, what it takes to
// start and stop, and the listing before it is deleted.
func perPoint(l cost.Load, p *bench.Plan) budget.Spent {
	const setup = 15 * time.Second
	u := l.Over(p.Warmup + p.Measure + setup)
	u.Put += uint64(10*l.Agents + 5*l.Groups)
	u.List += u.Put/1000 + 5
	u.Get += uint64(10*l.Agents + 10*l.Groups)
	up := func(n uint64) uint64 { return uint64(math.Ceil(1.1 * float64(n))) }
	return budget.Spent{ClassA: up(u.ByClass(store.ClassA)), ClassB: up(u.ByClass(store.ClassB))}
}

// withoutSettings leaves an agent only what its config file says.
func withoutSettings(environ []string) []string {
	known := config.EnvKeys()
	return slices.DeleteFunc(slices.Clone(environ), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.Contains(known, k)
	})
}

// latencyTo is the median time to hear that an object does not exist.
func latencyTo(ctx context.Context, s store.Store) (config.Duration, error) {
	var took []time.Duration
	for range 21 {
		start := time.Now()
		if r := s.Get(ctx, store.GetRequest{Key: "bench/none"}); r.Outcome != store.NotFound {
			return 0, fmt.Errorf("the store does not answer: %v", r)
		}
		took = append(took, time.Since(start))
	}
	slices.Sort(took)
	return config.Duration(took[len(took)/2].Round(time.Microsecond)), nil
}

// removeAll deletes what a run wrote below its prefix.
func removeAll(ctx context.Context, s store.Store, prefix string) error {
	if !strings.HasPrefix(prefix, "bench/") || !strings.HasSuffix(prefix, "/") {
		return fmt.Errorf("%s is not the prefix of a benchmark", prefix)
	}
	keys := make(chan string, 1000)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed error
	for range 32 {
		wg.Go(func() {
			for key := range keys {
				if r := s.Delete(ctx, key); r.Outcome != store.OK && r.Outcome != store.NotFound {
					mu.Lock()
					failed = fmt.Errorf("delete %s: %v", key, r)
					mu.Unlock()
				}
			}
		})
	}
	list := func() error {
		defer close(keys)
		for after := ""; ; {
			r := s.List(ctx, store.ListRequest{Prefix: prefix, StartAfter: after})
			if r.Outcome != store.OK {
				return fmt.Errorf("list %s: %v", prefix, r)
			}
			for _, o := range r.Objects {
				keys <- o.Key
				after = o.Key
			}
			if !r.Truncated {
				return nil
			}
		}
	}
	err := list()
	wg.Wait()
	return errors.Join(err, failed)
}

func (c *cli) benchReportCmd() *cobra.Command {
	var doc string
	var check bool
	cmd := &cobra.Command{
		Use:   "report [results.json | dir]...",
		Short: "Turn what bench run measured into tables",
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) == 0 {
				args = []string{filepath.Join("bench", "results")}
			}
			return c.benchReport(args, doc, check)
		},
	}
	cmd.Flags().StringVar(&doc, "doc", "", "write the report to this `file` and not to stdout")
	cmd.Flags().BoolVar(&check, "check", false, "write nothing and fail if --doc is out of date")
	return cmd
}

const benchReportIntro = "Generated from the raw results in `bench/results/` by `make bench-report`. Do not edit by hand."

func (c *cli) benchReport(args []string, doc string, check bool) error {
	results, err := bench.ReadResults(args...)
	if err != nil {
		return err
	}
	if c.json {
		return c.printJSON(results)
	}
	priced, err := pricedProfiles(nil)
	if err != nil {
		return err
	}
	text, err := bench.Report(results, priced, benchReportIntro)
	if err != nil {
		return err
	}
	if doc == "" {
		_, err := fmt.Fprint(c.stdout, text)
		return err
	}
	was, err := os.ReadFile(doc)
	if err == nil && bytes.Equal(was, []byte(text)) {
		return nil
	}
	if check {
		return fmt.Errorf("%s is out of date, run make bench-report", doc)
	}
	return os.WriteFile(doc, []byte(text), 0o644)
}
