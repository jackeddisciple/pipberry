package main

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	simcheck "github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func (c *cli) simCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sim",
		Short: "Run deterministic simulations",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry sim scenarios | run | campaign | replay | minimize | inspect | diff")
		},
	}
	cmd.AddCommand(c.simScenariosCmd(), c.simRunCmd(), c.simCampaignCmd(), c.simReplayCmd(), c.simMinimizeCmd(), c.simZooCmd(), c.simInspectCmd(), c.simDiffCmd())
	return cmd
}

type scenarioInfo struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	About      string   `json:"about"`
	Invariants []string `json:"invariants"`
}

func (c *cli) simScenariosCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "scenarios",
		Short: "List the scenario catalog",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			var list []scenarioInfo
			for _, sc := range sim.Scenarios() {
				list = append(list, scenarioInfo{ID: sc.ID, Name: sc.Name, About: sc.About, Invariants: sc.Invariants})
			}
			if c.json {
				return c.printJSON(list)
			}
			for _, s := range list {
				fmt.Fprintf(c.stdout, "%s  %-26s %s\n%32s checks %s\n", s.ID, s.Name, s.About, "", strings.Join(s.Invariants, ", "))
			}
			return nil
		},
	}
}

func (c *cli) simRunCmd() *cobra.Command {
	var (
		scenario   string
		file       string
		seed, from uint64
		seeds      int
		parallel   int
		trace      bool
		dump       string
		plant      string
		bundles    string
	)
	cmd := &cobra.Command{
		Use:   "run --scenario <id|name|all> [--seed n | --seeds n [--from n]]",
		Short: "Run one seed and print its summary, or sweep many",
		Long: `Run a scenario on one seed and print what happened, with the trace hash that
names the run: the same seed always gives the same hash. --seeds sweeps that many
seeds from --from across --parallel workers and prints each failing seed. A
failing run is written as a bundle under --bundles, for pipberry sim replay. Exit
status is 1 when any run breaks an invariant or its history could not be checked
within budget.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			sweep := cmd.Flags().Changed("seeds")
			switch {
			case sweep && cmd.Flags().Changed("seed"):
				return usagef("--seed and --seeds cannot be used together")
			case parallel < 1:
				return usagef("--parallel must be at least 1")
			case sweep && seeds < 1:
				return usagef("--seeds must be at least 1")
			}
			list, err := pickScenarios(scenario, file)
			if err != nil {
				return err
			}
			if err := sim.CheckPlant(plant); err != nil {
				return usagef("%v", err)
			}
			keep := func(sc sim.Scenario, seed uint64) (string, error) {
				if bundles == "" {
					return "", nil
				}
				b, _ := bundle.Capture(sc, seed, plant, c.build())
				return bundle.Save(bundles, b)
			}
			switch {
			case !sweep && len(list) > 1:
				return usagef("--scenario all needs --seeds")
			case sweep && (trace || dump != ""):
				return usagef("--trace and --dump need one seed, not --seeds")
			case !sweep:
				cfg := list[0].Build(seed)
				cfg.Keep, cfg.Plant = trace, cmp.Or(plant, cfg.Plant)
				w := sim.NewWorld(cfg)
				r, hist := simcheck.Run(w)
				if trace {
					fmt.Fprint(c.stdout, r.Trace)
				}
				if dump != "" {
					n, err := dumpBucket(dump, w.Config().Cluster, w.Store().Memory().Snapshot())
					if err != nil {
						return err
					}
					fmt.Fprintf(c.stdout, "dumped %d objects to %s\n", n, dump)
				}
				dir := ""
				if !r.OK() {
					if dir, err = keep(list[0], seed); err != nil {
						return err
					}
				}
				return c.printRun(list[0], r, hist.Summary(), dir)
			}
			var out []sweepResult
			left := maxSweepBundles
			for _, sc := range list {
				s, err := runSweep(cmd.Context(), sc, plant, from, seeds, parallel)
				if err != nil {
					return err
				}
				for _, r := range s.Results {
					if r.OK() || left == 0 {
						continue
					}
					left--
					if s.Bundles[r.Seed], err = keep(sc, r.Seed); err != nil {
						return err
					}
				}
				out = append(out, s)
			}
			return c.printSweeps(out)
		},
	}
	f := cmd.Flags()
	f.StringVar(&scenario, "scenario", "", "scenario ID or name, or all with --seeds")
	f.StringVar(&file, "file", "", "a scenario YAML file instead of the catalog")
	f.Uint64Var(&seed, "seed", 1, "the seed to run")
	f.IntVar(&seeds, "seeds", 0, "sweep this many seeds")
	f.Uint64Var(&from, "from", 0, "first seed of a sweep")
	f.IntVar(&parallel, "parallel", runtime.GOMAXPROCS(0), "simulations run at once")
	f.BoolVar(&trace, "trace", false, "print the full trace before the summary")
	f.StringVar(&dump, "dump", "", "write the final bucket to this new directory, for debug --dir")
	f.StringVar(&plant, "plant", "", plantUsage())
	f.StringVar(&bundles, "bundles", defaultBundles, "write a failing run as a bundle under this directory, or none if empty")
	return cmd
}

// maxSweepBundles bounds what one sweep writes; the seeds are all printed.
const maxSweepBundles = 20

// dumpBucket writes objects as a snapshot directory, with the cluster
// record the debug tools read the cluster ID from.
func dumpBucket(root, cluster string, objects map[string][]byte) (int, error) {
	if entries, err := os.ReadDir(root); err == nil && len(entries) > 0 {
		return 0, fmt.Errorf("pipberry sim: %s is not empty", root)
	}
	if _, ok := objects[format.ClusterKey()]; !ok && cluster != "" {
		raw, err := format.EncodeClusterInfo(&format.ClusterInfo{Format: format.ClusterFormat, Cluster: cluster, CreatedMs: env.Epoch.UnixMilli()})
		if err != nil {
			return 0, err
		}
		objects[format.ClusterKey()] = raw
	}
	for _, key := range core.SortedKeys(objects) {
		if !filepath.IsLocal(key) {
			return 0, fmt.Errorf("pipberry sim: refusing to dump key %q", key)
		}
		path := filepath.Join(root, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return 0, err
		}
		if err := os.WriteFile(path, objects[key], 0o644); err != nil {
			return 0, err
		}
	}
	return len(objects), nil
}

type runJSON struct {
	Scenario   string          `json:"scenario"`
	Seed       uint64          `json:"seed"`
	TraceHash  string          `json:"trace_hash"`
	Events     uint64          `json:"events"`
	VirtualMs  int64           `json:"virtual_ms"`
	Batches    int             `json:"batches"`
	Acked      int             `json:"acked"`
	Unknown    int             `json:"unknown"`
	Read       int             `json:"read"`
	StoreOps   uint64          `json:"store_ops"`
	Faults     int             `json:"faults"`
	Takeovers  int             `json:"takeovers"`
	Buggified  map[string]int  `json:"buggified,omitempty"`
	Alerts     []string        `json:"alerts,omitempty"`
	History    linear.Summary  `json:"history"`
	Violations []sim.Violation `json:"violations,omitempty"`
	Bundle     string          `json:"bundle,omitempty"`
	OK         bool            `json:"ok"`
}

func toJSON(sc sim.Scenario, r *sim.Result, hist linear.Summary, dir string) runJSON {
	hist.Slowest = 0 // the one number here that is not the seed's
	j := runJSON{
		Scenario: sc.ID, Seed: r.Seed, TraceHash: r.TraceHash, Events: r.Events, VirtualMs: r.Virtual.Milliseconds(),
		Batches: r.Batches, Acked: r.Acked, Unknown: r.Unknown, Read: r.Read, StoreOps: r.StoreOps, Faults: r.Faults,
		Takeovers: r.Takeovers, Buggified: r.Buggified, History: hist, Violations: r.Violations, Bundle: dir, OK: r.OK() && hist.Inconclusive == 0,
	}
	for _, a := range r.Alerts {
		j.Alerts = append(j.Alerts, fmt.Sprintf("%s %s %s", a.Node, a.Machine, a.Code))
	}
	return j
}

// simVerdict is nil only if every run is clean and was checked in full.
func simVerdict(failed, inconclusive int) error {
	switch {
	case failed > 0:
		return exitError{code: 1, msg: fmt.Sprintf("pipberry sim: %d run(s) broke an invariant", failed)}
	case inconclusive > 0:
		return exitError{code: 1, msg: fmt.Sprintf("pipberry sim: %d history check(s) were inconclusive, which is not a pass", inconclusive)}
	}
	return nil
}

func historyLine(s linear.Summary) string {
	line := fmt.Sprintf("%d operations", s.Ops)
	if s.Inconclusive > 0 {
		line += fmt.Sprintf(", %d partitions INCONCLUSIVE", s.Inconclusive)
	}
	if s.Cached > 0 {
		line += fmt.Sprintf(", %d cached reads, %d stale", s.Cached, s.Stale)
	}
	if s.Stale > 0 {
		line += fmt.Sprintf(" by up to %v", s.Stalest.Round(time.Millisecond))
	}
	return line
}

func (c *cli) printRun(sc sim.Scenario, r *sim.Result, hist linear.Summary, dir string) error {
	if c.json {
		if err := c.printJSON(toJSON(sc, r, hist, dir)); err != nil {
			return err
		}
	} else {
		w := c.stdout
		fmt.Fprintf(w, "scenario    %s %s\n", sc.ID, sc.Name)
		fmt.Fprintf(w, "seed        %d\n", r.Seed)
		fmt.Fprintf(w, "trace       %s\n", r.TraceHash)
		fmt.Fprintf(w, "events      %d over %v virtual\n", r.Events, r.Virtual.Round(time.Millisecond))
		fmt.Fprintf(w, "batches     %d acked, %d unknown of %d\n", r.Acked, r.Unknown, r.Batches)
		fmt.Fprintf(w, "reads       %d records\n", r.Read)
		fmt.Fprintf(w, "history     %s\n", historyLine(hist))
		fmt.Fprintf(w, "store       %d requests, %d faulted\n", r.StoreOps, r.Faults)
		fmt.Fprintf(w, "takeovers   %d\n", r.Takeovers)
		if len(r.Buggified) > 0 {
			var fired []string
			for _, site := range core.SortedKeys(r.Buggified) {
				fired = append(fired, fmt.Sprintf("%s %d", site, r.Buggified[site]))
			}
			fmt.Fprintf(w, "buggify     %s\n", strings.Join(fired, ", "))
		}
		for _, a := range r.Alerts {
			fmt.Fprintf(w, "alert       %s %s %s at %v\n", a.Node, a.Machine, a.Code, a.At)
		}
		for _, v := range r.Violations {
			fmt.Fprintf(w, "violation   %s at %v: %s\n", v.Invariant, v.At, v.Detail)
		}
		if dir != "" {
			fmt.Fprintf(w, "bundle      %s\n", dir)
		}
		switch {
		case !r.OK():
			fmt.Fprintf(w, "result      FAILED, %d violations\n", len(r.Violations))
		case hist.Inconclusive > 0:
			fmt.Fprintln(w, "result      INCONCLUSIVE")
		default:
			fmt.Fprintln(w, "result      ok")
		}
	}
	return simVerdict(min(len(r.Violations), 1), hist.Inconclusive)
}

type sweepResult struct {
	Scenario sim.Scenario
	From     uint64
	Results  []*sim.Result
	History  []linear.Summary
	// Bundles is where each failing seed's bundle is.
	Bundles map[uint64]string
	Elapsed time.Duration
}

// runSweep runs seeds [from, from+n) on parallel workers. Each run is its
// own world on one goroutine, so results do not depend on the schedule.
func runSweep(ctx context.Context, sc sim.Scenario, plant string, from uint64, n, parallel int) (sweepResult, error) {
	start := time.Now()
	out := sweepResult{Scenario: sc, From: from, Results: make([]*sim.Result, n), History: make([]linear.Summary, n), Bundles: map[uint64]string{}}
	next := make(chan int)
	var wg sync.WaitGroup
	for range min(parallel, n) {
		wg.Go(func() {
			for i := range next {
				cfg := sc.Build(from + uint64(i))
				cfg.Plant = cmp.Or(plant, cfg.Plant)
				r, hist := simcheck.Run(sim.NewWorld(cfg))
				r.History = nil
				out.Results[i], out.History[i] = r, hist.Summary()
			}
		})
	}
	var err error
feed:
	for i := range n {
		select {
		case next <- i:
		case <-ctx.Done():
			err = ctx.Err()
			break feed
		}
	}
	close(next)
	wg.Wait()
	out.Elapsed = time.Since(start)
	return out, err
}

type sweepJSON struct {
	Scenario  string         `json:"scenario"`
	History   linear.Summary `json:"history"`
	From      uint64         `json:"from"`
	Seeds     int            `json:"seeds"`
	Failed    []runJSON      `json:"failed"`
	Events    uint64         `json:"events"`
	Takeovers int            `json:"takeovers"`
	Faults    int            `json:"faults"`
	Seconds   float64        `json:"seconds"`
}

func (c *cli) printSweeps(sweeps []sweepResult) error {
	bad, unsure := 0, 0
	var js []sweepJSON
	for _, s := range sweeps {
		j := sweepJSON{Scenario: s.Scenario.ID, From: s.From, Seeds: len(s.Results), Failed: []runJSON{}, Seconds: s.Elapsed.Seconds()}
		for i, r := range s.Results {
			j.History.Add(s.History[i])
			j.Events += r.Events
			j.Takeovers += r.Takeovers
			j.Faults += r.Faults
			if !r.OK() {
				j.Failed = append(j.Failed, toJSON(s.Scenario, r, s.History[i], s.Bundles[r.Seed]))
			}
		}
		bad += len(j.Failed)
		unsure += j.History.Inconclusive
		js = append(js, j)
		if c.json {
			continue
		}
		fmt.Fprintf(c.stdout, "%s %s: %d seeds from %d, %d failed, %d events, %d faults, %d takeovers", s.Scenario.ID, s.Scenario.Name, j.Seeds, j.From, len(j.Failed), j.Events, j.Faults, j.Takeovers)
		if s.Elapsed > 0 {
			fmt.Fprintf(c.stdout, ", %.0f seeds/s", float64(j.Seeds)/s.Elapsed.Seconds())
		}
		if j.History.Inconclusive > 0 {
			fmt.Fprintf(c.stdout, ", %d histories INCONCLUSIVE", j.History.Inconclusive)
		}
		fmt.Fprintln(c.stdout)
		for _, f := range j.Failed {
			v := f.Violations[0]
			fmt.Fprintf(c.stdout, "FAIL %s seed %d: %s %s\n", f.Scenario, f.Seed, v.Invariant, v.Detail)
			if f.Bundle != "" {
				fmt.Fprintf(c.stdout, "     bundle %s\n", f.Bundle)
			}
		}
	}
	if c.json {
		if err := c.printJSON(js); err != nil {
			return err
		}
	}
	return simVerdict(bad, unsure)
}
