package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/campaign"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/profiles"
)

// choice is the scenarios to run, and what to change about them.
type choice struct {
	scenario, file, latency string
	cgSize                  int
}

func (ch *choice) flags(cmd *cobra.Command, scenario string) {
	f := cmd.Flags()
	f.StringVar(&ch.scenario, "scenario", "", scenario)
	f.StringVar(&ch.file, "file", "", "a scenario YAML file instead of the catalog")
	f.StringVar(&ch.latency, "latency", "", "make the store as fast as the provider lab measured one: "+strings.Join(profiles.Calibrations(), ", ")+", or a calibration file")
	f.IntVar(&ch.cgSize, "cg-size", 0, "put this many partitions in every commit group, instead of as many as the scenario says")
}

// changes are the flags that change the scenarios.
func (ch *choice) changes() string {
	var out []string
	if ch.latency != "" {
		out = append(out, "--latency "+ch.latency)
	}
	if ch.cgSize != 0 {
		out = append(out, fmt.Sprintf("--cg-size %d", ch.cgSize))
	}
	return strings.Join(out, " ")
}

func (ch *choice) pick() ([]sim.Scenario, error) {
	switch {
	case ch.file != "" && ch.scenario != "":
		return nil, usagef("--scenario and --file cannot be used together")
	case ch.file != "":
		raw, err := os.ReadFile(ch.file)
		if err != nil {
			return nil, err
		}
		sc, err := sim.LoadScenario(filepath.Base(ch.file), raw)
		if err != nil {
			return nil, usagef("%s: %v", ch.file, err)
		}
		return []sim.Scenario{sc}, nil
	case ch.scenario == "":
		return nil, usagef("--scenario or --file is required; see pipberry sim scenarios")
	case ch.scenario == "all":
		return sim.Scenarios(), nil
	}
	if sc, ok := sim.Lookup(ch.scenario); ok {
		return []sim.Scenario{sc}, nil
	}
	return nil, usagef("unknown scenario %q; see pipberry sim scenarios", ch.scenario)
}

func (ch *choice) scenarios() ([]sim.Scenario, error) {
	list, err := ch.pick()
	if err != nil {
		return nil, err
	}
	change := func(to func(sim.Scenario) (sim.Scenario, error)) error {
		for i, sc := range list {
			if list[i], err = to(sc); err != nil {
				return usageError{err}
			}
		}
		return nil
	}
	if ch.latency != "" {
		raw, err := profiles.Calibration(ch.latency)
		if err != nil {
			return nil, usageError{err}
		}
		cal, err := sim.ParseCalibration(raw)
		if err != nil {
			return nil, usageError{err}
		}
		if err := change(func(sc sim.Scenario) (sim.Scenario, error) { return sc.Calibrated(cal) }); err != nil {
			return nil, err
		}
	}
	if ch.cgSize != 0 {
		if err := change(func(sc sim.Scenario) (sim.Scenario, error) { return sc.Grouped(ch.cgSize) }); err != nil {
			return nil, err
		}
	}
	return list, nil
}

func parseShard(s string) (int, int, error) {
	i, n, ok := strings.Cut(s, "/")
	a, err1 := strconv.Atoi(i)
	b, err2 := strconv.Atoi(n)
	if !ok || err1 != nil || err2 != nil || b < 1 || a < 1 || a > b {
		return 0, 0, usagef("--shard %q: want i/n with 1 <= i <= n", s)
	}
	return a - 1, b, nil
}

// defaultBundles is where failures go unless --bundles says otherwise.
var defaultBundles = filepath.Join("sim-out", "bundles")

func plantUsage() string {
	return "plant a known bug the run should catch: " + strings.Join(sim.Plants(), ", ")
}

func (c *cli) build() bundle.Build { return bundle.CurrentBuild(version) }

func (c *cli) simCampaignCmd() *cobra.Command {
	var (
		which                               choice
		shard, plant, bundles, report       string
		seeds, parallel, maxBundles, verify int
		from                                uint64
		double                              bool
		expectDigest                        string
	)
	cmd := &cobra.Command{
		Use:   "campaign --scenario <id|name|all> --seeds n [--shard i/n]",
		Short: "Run many seeds across scenarios, shards and cores, and bundle failures",
		Long: `Run a campaign: --seeds seeds spread round robin over the scenarios, from
--from, on --parallel workers. --shard i/n runs every n-th seed, so n machines
running shards 1/n to n/n cover the campaign once. Failures are written as
bundles under --bundles for pipberry sim replay; --report writes the report as
JSON, with the machine, throughput, a digest of every trace and the fault mixes
that failed. --verify n has pipberry-verify audit the bucket that every n-th
seed of each scenario leaves behind. Exit status is 1 when any run breaks an
invariant or has findings, or its history could not be checked within budget.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			list, err := which.scenarios()
			if err != nil {
				return err
			}
			si, sn, err := parseShard(shard)
			if err != nil {
				return err
			}
			p := campaign.Plan{Scenarios: list, Seeds: seeds, From: from, Shard: si, Shards: sn, Parallel: parallel, Plant: plant, File: which.file, Changes: which.changes(), Bundles: bundles, MaxBundles: maxBundles, Build: c.build()}
			if verify != 0 {
				if double {
					return usagef("--double compares traces and audits nothing, so it does not go with --verify")
				}
				program, err := audit.Find(c.getenv("PIPBERRY_VERIFY", ""))
				if err != nil {
					return err
				}
				p.Verify, p.Audit = verify, func(ctx context.Context, w *sim.World) ([]audit.Finding, error) {
					return audit.World(ctx, program, w)
				}
			}
			if err := p.Validate(); err != nil {
				return usagef("%v", err)
			}
			if double {
				a, b, err := campaign.Double(cmd.Context(), p)
				if err != nil {
					return err
				}
				fmt.Fprintf(c.stdout, "double run  %d seeds agree under GOMAXPROCS 1 (%.1fs) and %d (%.1fs)\ndigest      %s\n", a.Seeds, a.Seconds, b.Machine.GOMAXPROCS, b.Seconds, a.Digest)
				return simVerdict(a.Failed, a.History.Inconclusive)
			}
			rep, err := campaign.Execute(cmd.Context(), p, nil)
			if err != nil {
				return err
			}
			if report != "" {
				if err := writeJSONFile(report, rep); err != nil {
					return err
				}
			}
			if c.json {
				if err := c.printJSON(rep); err != nil {
					return err
				}
			} else {
				printCampaign(c.stdout, rep)
			}
			if err := simVerdict(rep.Failed, rep.History.Inconclusive); err != nil {
				return err
			}
			if expectDigest != "" && rep.Digest != expectDigest {
				return exitError{code: 1, msg: fmt.Sprintf("pipberry sim: digest %s, expected %s: the same campaign traced differently", rep.Digest, expectDigest)}
			}
			return nil
		},
	}
	f := cmd.Flags()
	which.flags(cmd, "scenario ID or name, or all")
	f.IntVar(&seeds, "seeds", 0, "seeds in the whole campaign, across scenarios and shards")
	f.Uint64Var(&from, "from", 0, "first seed")
	f.StringVar(&shard, "shard", "1/1", "the part of the campaign to run, i/n")
	f.IntVar(&parallel, "parallel", runtime.GOMAXPROCS(0), "simulations run at once")
	f.StringVar(&plant, "plant", "", plantUsage())
	f.StringVar(&bundles, "bundles", defaultBundles, "write a bundle per failure under this directory, or none if empty")
	f.IntVar(&maxBundles, "max-bundles", 20, "most bundles written, 0 for all")
	f.StringVar(&report, "report", "", "write the report as JSON to this file")
	f.BoolVar(&double, "double", false, "run twice, under GOMAXPROCS 1 and every core, and fail if any trace differs")
	f.IntVar(&verify, "verify", 0, "audit the bucket of every n-th seed of each scenario with pipberry-verify, 0 for none")
	f.StringVar(&expectDigest, "expect-digest", "", "fail unless the campaign's digest is this one, as from another process or machine")
	return cmd
}

func writeJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := writeJSON(f, v); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func printCampaign(w io.Writer, r *campaign.Report) {
	for _, s := range r.Scenarios {
		if s.Seeds > 0 {
			fmt.Fprintf(w, "%s %-26s %6d seeds, %d failed, %d events, %d faults, %d takeovers\n", s.ID, s.Name, s.Seeds, s.Failed, s.Events, s.Faults, s.Takeovers)
		}
	}
	fmt.Fprintf(w, "campaign    %d seeds, shard %s, %d failed in %.1fs on %s/%s with %d workers\n", r.Seeds, r.Plan.Shard, r.Failed, r.Seconds, r.Machine.OS, r.Machine.Arch, r.Plan.Parallel)
	if r.Plan.Changes != "" {
		fmt.Fprintf(w, "changes     %s\n", r.Plan.Changes)
	}
	fmt.Fprintf(w, "throughput  %.0f seeds/min/core, %.0f events/s/core\n", r.SeedsPerMinCore, r.EventsPerSecond)
	fmt.Fprintf(w, "history     %s, largest partition %d, slowest check %v\n", historyLine(r.History), r.History.Largest, r.History.Slowest.Round(10*time.Microsecond))
	if r.Plan.Verify > 0 {
		fmt.Fprintf(w, "verified    %d histories, %d with findings\n", r.Verified, r.Damaged)
	}
	fmt.Fprintf(w, "digest      %s\n", r.Digest)
	for _, c := range r.Combos {
		fmt.Fprintf(w, "combo       %d of %d failed with %s\n", c.Failed, c.Seeds, strings.Join(c.Features, " "))
	}
	for _, f := range r.Failures {
		fmt.Fprintf(w, "FAIL %s seed %d: %s %s\n", f.Scenario, f.Seed, f.Invariant, f.Detail)
		if f.Bundle != "" {
			fmt.Fprintf(w, "     bundle %s\n", f.Bundle)
		}
		if f.Reproduce != "" {
			fmt.Fprintf(w, "     %s\n", f.Reproduce)
		} else if len(f.Verifier) > 0 {
			fmt.Fprintf(w, "     the verifier reports %s too\n", strings.Join(f.Verifier, ", "))
		}
	}
}

func (c *cli) simReplayCmd() *cobra.Command {
	var (
		dir, corpus, mode string
		allow, trace      bool
	)
	cmd := &cobra.Command{
		Use:   "replay --bundle <dir> | --corpus <dir>",
		Short: "Replay a failure bundle, or every bundle in a corpus",
		Long: `Replay a bundle by its seed or by its decision log (--mode, default the
bundle's) and check it: the same violation, or a clean run for a fixed bug, and
on the same build the same trace hash. A bundle from another build is refused
unless --allow-build-mismatch. --corpus replays every bundle under a directory
by its decisions, and by its seed too where the build matches.`,
		Args: noArgs,
		RunE: func(*cobra.Command, []string) error {
			switch {
			case (dir == "") == (corpus == ""):
				return usagef("pass one of --bundle or --corpus")
			case corpus != "" && (mode != "" || trace):
				return usagef("--mode and --trace replay one --bundle")
			case mode != "" && mode != bundle.ReplaySeed && mode != bundle.ReplayDecisions:
				return usagef("--mode is seed or decisions")
			case corpus != "":
				return c.replayCorpus(corpus)
			}
			b, err := bundle.Read(dir)
			if err != nil {
				return err
			}
			o, err := bundle.Replay(b, mode, c.build(), allow)
			if err != nil {
				return err
			}
			if trace {
				cfg, err := b.Config(mode)
				if err != nil {
					return err
				}
				cfg.Keep = true
				fmt.Fprint(c.stdout, sim.NewWorld(cfg).Run().Trace)
			}
			check := o.Check(b.Manifest)
			if c.json {
				if err := c.printJSON(replayJSON(b, o, check)); err != nil {
					return err
				}
			} else {
				printReplay(c.stdout, b, o, check)
			}
			if check != nil {
				return exitError{code: 1, msg: "pipberry sim: " + check.Error()}
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&dir, "bundle", "", "the bundle directory")
	f.StringVar(&corpus, "corpus", "", "replay every bundle under this directory")
	f.StringVar(&mode, "mode", "", "seed or decisions; default the bundle's")
	f.BoolVar(&allow, "allow-build-mismatch", false, "replay a bundle recorded by another build")
	f.BoolVar(&trace, "trace", false, "print the replay's trace")
	return cmd
}

type replayResult struct {
	Bundle    string          `json:"bundle"`
	Mode      string          `json:"mode"`
	SameBuild bool            `json:"same_build"`
	TraceHash string          `json:"trace_hash"`
	HashMatch bool            `json:"hash_match"`
	Expect    string          `json:"expect"`
	Found     []sim.Violation `json:"violations"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
}

func replayJSON(b *bundle.Bundle, o *bundle.Outcome, check error) replayResult {
	r := replayResult{Bundle: b.Manifest.ID, Mode: o.Mode, SameBuild: o.SameBuild, TraceHash: o.Result.TraceHash, HashMatch: o.HashMatch, Expect: b.Manifest.Expect, Found: o.Result.Violations, OK: check == nil}
	if r.Found == nil {
		r.Found = []sim.Violation{}
	}
	if check != nil {
		r.Error = check.Error()
	}
	return r
}

func printReplay(w io.Writer, b *bundle.Bundle, o *bundle.Outcome, check error) {
	m := b.Manifest
	fmt.Fprintf(w, "bundle      %s %s %s seed %s", m.ID, m.Scenario.ID, m.Scenario.Name, m.Seed)
	if m.Plant != "" {
		fmt.Fprintf(w, ", plant %s", m.Plant)
	}
	fmt.Fprintln(w)
	same := "same build"
	if !o.SameBuild {
		same = fmt.Sprintf("recorded by %s, sim %s", short(m.Build.Commit), m.Build.Sim)
	}
	fmt.Fprintf(w, "replay      by %s, %s, %d events in %v\n", o.Mode, same, o.Result.Events, o.Took.Round(time.Millisecond))
	if m.Violation != nil && m.Expect == bundle.ExpectViolation {
		fmt.Fprintf(w, "expect      %s\n", m.Violation.Invariant)
	} else {
		fmt.Fprintln(w, "expect      a clean run")
	}
	for _, v := range o.Result.Violations {
		fmt.Fprintf(w, "found       %s at event %d: %s\n", v.Invariant, v.Event, v.Detail)
	}
	fmt.Fprintf(w, "history     %s\n", historyLine(o.History))
	match := "matches the bundle"
	if !o.HashMatch {
		match = "differs from the bundle's " + short(m.TraceSHA256)
	}
	fmt.Fprintf(w, "trace       %s %s\n", o.Result.TraceHash, match)
	if check != nil {
		fmt.Fprintf(w, "result      FAILED: %v\n", check)
	} else {
		fmt.Fprintln(w, "result      ok")
	}
}

func short(s string) string { return s[:min(len(s), 12)] }

func (c *cli) replayCorpus(root string) error {
	dirs, err := bundle.Corpus(root)
	if err != nil {
		return err
	}
	if len(dirs) == 0 {
		return fmt.Errorf("pipberry sim: no bundles under %s", root)
	}
	build, bad := c.build(), 0
	for _, dir := range dirs {
		outs, err := bundle.ReplayCorpus(dir, build)
		modes := make([]string, 0, len(outs))
		for _, o := range outs {
			modes = append(modes, o.Mode)
		}
		if err != nil {
			bad++
			fmt.Fprintf(c.stdout, "FAIL %s: %v\n", filepath.Base(dir), err)
			continue
		}
		fmt.Fprintf(c.stdout, "ok   %s by %s\n", filepath.Base(dir), strings.Join(modes, " and "))
	}
	fmt.Fprintf(c.stdout, "corpus      %d bundles, %d failed\n", len(dirs), bad)
	if bad > 0 {
		return exitError{code: 1, msg: fmt.Sprintf("pipberry sim: %d corpus bundle(s) did not replay", bad)}
	}
	return nil
}
