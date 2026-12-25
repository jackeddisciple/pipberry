package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	bench.Cut
	config, out, where string
	allowSpend, keep   bool
}

func (c *cli) benchRunCmd() *cobra.Command {
	f := benchFlags{out: filepath.Join("bench", "results")}
	cmd := &cobra.Command{
		Use:   "run <plan.yaml>...",
		Short: "Measure the points of a plan",
		Long: `Start agents as processes of their own, append and fetch on a schedule that
does not wait for them, and write latency, throughput and every request to a
file for bench report. Each run gets an empty log below bench/ in the prefix
of the config, which is deleted afterwards. Points that kill agents or lose
replies of the store run on a local one only.`,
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
	flags.StringVar(&f.Only, "only", "", "measure only the points whose name contains this `text`")
	flags.StringVar(&f.where, "where", "", "what else is known about the store, for the report")
	flags.IntVar(&f.Runs, "runs", 0, "measure each point so often (default as planned)")
	flags.DurationVar(&f.Warmup, "warmup", 0, "run so long before anything counts (default as planned)")
	flags.DurationVar(&f.Measure, "measure", 0, "measure so long (default as planned)")
	flags.BoolVar(&f.keep, "keep", false, "leave the logs in the bucket")
	flags.BoolVar(&f.allowSpend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	return cmd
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
	var onlyLocal error
	for _, path := range paths {
		p, err := bench.ReadPlan(path, f.Cut)
		if err != nil {
			return usageError{err}
		}
		for i := range p.Points {
			l, err := model(&p.Points[i])
			if err != nil {
				return usageError{fmt.Errorf("%s, %s: %w", path, p.Points[i].Name, err)}
			}
			need := p.Needs(&p.Points[i], l)
			total.ClassA += need.ByClass(store.ClassA) * uint64(p.Runs) * 11 / 10
			total.ClassB += need.ByClass(store.ClassB) * uint64(p.Runs) * 11 / 10
			if why := p.Points[i].OnlyLocal(); why != "" {
				onlyLocal = fmt.Errorf("%s, %s runs on a local store only: %s", path, p.Points[i].Name, why)
			}
		}
		plans, about = append(plans, p), append(about, p.ID)
	}
	local := s3.Local(cfg.Storage.Endpoint)
	if !local && onlyLocal != nil {
		return usageError{onlyLocal}
	}
	b, err := c.openStore(ctx, cfg, access{allowSpend: f.allowSpend, needs: total, about: strings.Join(about, " and ")})
	if err != nil {
		return err
	}
	defer b.close()
	s := b.store.(*s3.Store)
	if local {
		if err := s.EnsureBucket(ctx); err != nil {
			return err
		}
	}
	env := bench.Here("pipberry " + version)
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
		Store:  func(prefix string) store.Store { return s.Below(prefix) },
		Keep:   f.keep,
		Late:   20 * env.RoundTrip.D(),
		Say:    func(format string, args ...any) { fmt.Fprintf(c.stderr, format+"\n", args...) },
	}
	if !local {
		r.Agents.Args = []string{"--allow-spend"}
	}
	priced, err := pricedProfiles(nil)
	if err != nil {
		return err
	}
	var files []string
	for _, p := range plans {
		res, err := bench.Start(p, env, cfg.Settings("write", "read", "liveness", "checkpoint", "retention", "gc"), model)
		if err != nil {
			return err
		}
		if !local {
			// An agent gone wild stops long before the month is used up. With less
			// than it needs for an idle hour none starts.
			r.Config = func(overrides []string) (config.Config, error) {
				cfg, err := load(overrides)
				enough := 2*total.ClassA/uint64(len(p.Points)*p.Runs) + idleHour(cfg).ClassA
				cfg.Budget.PerRunClassA = min(cfg.Budget.PerRunClassA, int64(enough))
				return cfg, err
			}
		}
		file := filepath.Join(f.out, p.Name+"-"+b.provider+".json")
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

func (c *cli) benchReportCmd() *cobra.Command {
	var doc, plans string
	var check bool
	cmd := &cobra.Command{
		Use:   "report [results.json | dir]...",
		Short: "Turn what bench run measured into tables",
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) == 0 {
				args = []string{filepath.Join("bench", "results")}
			}
			return c.benchReport(args, plans, doc, check)
		},
	}
	cmd.Flags().StringVar(&plans, "plans", filepath.Join("bench", "plans"), "take titles, columns and charts from the plans in this `directory`, if they are there")
	cmd.Flags().StringVar(&doc, "doc", "", "write the report to this `file` and not to stdout, and its charts next to it")
	cmd.Flags().BoolVar(&check, "check", false, "write nothing and fail if --doc is out of date")
	return cmd
}

const benchReportIntro = "Generated from the raw results in `bench/results/` by `make bench-report`. Do not edit by hand."

func (c *cli) benchReport(args []string, plans, doc string, check bool) error {
	results, err := bench.ReadResults(args...)
	if err != nil {
		return err
	}
	for _, r := range results {
		p, err := bench.ReadPlan(filepath.Join(plans, r.Plan+".yaml"), bench.Cut{})
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if p != nil && slices.Equal(p.Axes, r.Axes) {
			r.Look = p.Look
		}
	}
	if c.json {
		return c.printJSON(results)
	}
	priced, err := pricedProfiles(nil)
	if err != nil {
		return err
	}
	charts := strings.TrimSuffix(doc, filepath.Ext(doc))
	rep, err := bench.NewReport(results, priced, benchReportIntro, filepath.Base(charts))
	if err != nil {
		return err
	}
	if doc == "" {
		_, err := fmt.Fprint(c.stdout, rep.Text)
		return err
	}
	return publish(doc, rep.Text, rep.Charts, check, "make bench-report")
}

// publish writes a page and its charts into the directory next to it, which
// has no others then. With check it only finds out whether that is done.
func publish(doc, text string, charts map[string]string, check bool, remake string) error {
	dir := strings.TrimSuffix(doc, filepath.Ext(doc))
	files := map[string]string{doc: text}
	for name, svg := range charts {
		files[filepath.Join(dir, name)] = svg
	}
	old, err := filepath.Glob(filepath.Join(dir, "*.svg"))
	if err != nil {
		return err
	}
	for _, name := range old {
		if _, ok := files[name]; !ok && check {
			return fmt.Errorf("%s belongs to no result, run %s", name, remake)
		} else if !ok {
			if err := os.Remove(name); err != nil {
				return err
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		was, err := os.ReadFile(name)
		if err == nil && string(was) == files[name] {
			continue
		}
		if check {
			return fmt.Errorf("%s is out of date, run %s", name, remake)
		}
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(name, []byte(files[name]), 0o644); err != nil {
			return err
		}
	}
	return nil
}
