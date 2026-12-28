// Package campaign runs many simulation seeds across workers and shards,
// and bundles what fails.
package campaign

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// Plan is what a campaign runs. Seeds are spread over the scenarios round
// robin: unit k runs scenario k mod len(Scenarios) on seed From + k div
// len(Scenarios). Shard i of n runs the units with k mod n = i, so the
// shards of a plan together run it once.
type Plan struct {
	Scenarios     []sim.Scenario
	Seeds         int
	From          uint64
	Shard, Shards int
	Parallel      int
	Plant         string
	// File is where the scenario is from if not from the catalog, and Changes
	// are the flags of sim run that change scenarios as these were.
	File, Changes string
	// Bundles, if set, is where failures are written, at most MaxBundles.
	Bundles    string
	MaxBundles int
	Build      bundle.Build
	// Verify, if not 0, hands every Verify-th seed of each scenario to
	// Audit, which returns what is wrong with the bucket it left behind.
	Verify int
	Audit  func(ctx context.Context, w *sim.World) ([]audit.Finding, error)
}

type Unit struct {
	Scenario int
	Seed     uint64
}

func (p Plan) Validate() error {
	switch {
	case len(p.Scenarios) == 0:
		return fmt.Errorf("campaign: no scenarios")
	case p.Seeds < 1:
		return fmt.Errorf("campaign: seeds must be at least 1")
	case p.Shards < 1 || p.Shard < 0 || p.Shard >= p.Shards:
		return fmt.Errorf("campaign: shard %d of %d", p.Shard+1, p.Shards)
	case p.Parallel < 1:
		return fmt.Errorf("campaign: parallel must be at least 1")
	case p.Verify < 0:
		return fmt.Errorf("campaign: cannot verify every %d-th seed", p.Verify)
	case p.Verify > 0 && p.Audit == nil:
		return fmt.Errorf("campaign: nothing to verify with")
	}
	if err := sim.CheckPlant(p.Plant); err != nil {
		return fmt.Errorf("campaign: %w", err)
	}
	return nil
}

// Units are this shard's runs, in order.
func (p Plan) Units() []Unit {
	n := len(p.Scenarios)
	var out []Unit
	for k := p.Shard; k < p.Seeds; k += p.Shards {
		out = append(out, Unit{Scenario: k % n, Seed: p.From + uint64(k/n)})
	}
	return out
}

// verifies picks the sample. It is staggered over the scenarios, and the
// same whatever the shards.
func (p Plan) verifies(u Unit) bool {
	return p.Verify > 0 && (u.Seed-p.From+uint64(u.Scenario))%uint64(p.Verify) == 0
}

// Run is one seed's outcome.
type Run struct {
	Scenario   string          `json:"scenario"`
	Seed       uint64          `json:"seed"`
	TraceHash  string          `json:"trace_hash"`
	Events     uint64          `json:"events"`
	Faults     int             `json:"faults"`
	Takeovers  int             `json:"takeovers"`
	Features   []string        `json:"features"`
	Struck     []int           `json:"struck"` // how often each of Features did something
	Violations []sim.Violation `json:"violations,omitempty"`
	History    linear.Summary  `json:"history"`
	Verified   bool            `json:"verified,omitempty"`
	Findings   []audit.Finding `json:"findings,omitempty"`
}

type Machine struct {
	OS         string `json:"os"`
	Arch       string `json:"arch"`
	CPUs       int    `json:"cpus"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	Go         string `json:"go"`
	CI         bool   `json:"ci"`
}

func ThisMachine() Machine {
	return Machine{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Go: runtime.Version(), CI: os.Getenv("CI") == "true"}
}

type ScenarioSummary struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Seeds     int    `json:"seeds"`
	Failed    int    `json:"failed"`
	Events    uint64 `json:"events"`
	Faults    int    `json:"faults"`
	Takeovers int    `json:"takeovers"`
	// History sums the linearizability checks. An inconclusive one ran out
	// of budget, and is neither a failure nor a pass.
	History linear.Summary `json:"history"`
}

// Coverage is how many seeds had a fault, chaos or workload on, and how often
// it did something to them if that can be counted.
type Coverage struct {
	Feature string `json:"feature"`
	Seeds   int    `json:"seeds"`
	Times   int    `json:"times,omitempty"`
}

// Combo counts failures by the faults and workloads a seed had on.
type Combo struct {
	Features []string `json:"features"`
	Seeds    int      `json:"seeds"`
	Failed   int      `json:"failed"`
}

type Failure struct {
	Scenario  string   `json:"scenario"`
	Seed      uint64   `json:"seed"`
	Invariant string   `json:"invariant"`
	Detail    string   `json:"detail"`
	Features  []string `json:"features"`
	Bundle    string   `json:"bundle,omitempty"`
	// Verifier has the codes the verifier reported. If it alone found
	// something, Invariant is the first and Reproduce stands in for a
	// bundle, since replays run without the verifier.
	Verifier  []string `json:"verifier,omitempty"`
	Reproduce string   `json:"reproduce,omitempty"`
}

type Report struct {
	Build   bundle.Build `json:"build"`
	Machine Machine      `json:"machine"`
	Plan    struct {
		Scenarios []string `json:"scenarios"`
		Seeds     int      `json:"seeds"`
		From      uint64   `json:"from"`
		Shard     string   `json:"shard"`
		Parallel  int      `json:"parallel"`
		Plant     string   `json:"plant,omitempty"`
		Changes   string   `json:"changes,omitempty"`
		Verify    int      `json:"verify,omitempty"`
	} `json:"plan"`
	Seeds  int `json:"seeds"`
	Failed int `json:"failed"`
	// Verified is how many histories went to the verifier, and Damaged how
	// many of those it had findings on.
	Verified  int            `json:"verified"`
	Damaged   int            `json:"damaged"`
	Events    uint64         `json:"events"`
	Faults    int            `json:"faults"`
	Takeovers int            `json:"takeovers"`
	History   linear.Summary `json:"history"`
	Seconds   float64        `json:"seconds"`
	// SeedsPerMinCore and EventsPerSecond are throughput per worker.
	SeedsPerMinCore float64 `json:"seeds_per_min_core"`
	EventsPerSecond float64 `json:"events_per_second"`
	// Digest is the SHA-256 over every run's scenario, seed and trace hash,
	// sorted: equal digests mean equal campaigns, whatever the parallelism.
	Digest    string            `json:"digest"`
	Scenarios []ScenarioSummary `json:"scenario_summaries"`
	Coverage  []Coverage        `json:"coverage,omitempty"`
	Combos    []Combo           `json:"failing_combos"`
	Failures  []Failure         `json:"failures"`
	Runs      []Run             `json:"-"`
}

// Execute runs the plan's units on Parallel workers. Each run is a world
// on one goroutine, so results do not depend on the schedule. progress, if
// set, sees each finished run, from one goroutine at a time.
func Execute(ctx context.Context, p Plan, progress func(done, total int)) (*Report, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	units := p.Units()
	runs := make([]Run, len(units))
	start := time.Now()
	next := make(chan int)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		done int
	)
	for range min(p.Parallel, max(len(units), 1)) {
		wg.Go(func() {
			for i := range next {
				u := units[i]
				sc := p.Scenarios[u.Scenario]
				cfg := sc.Build(u.Seed)
				if p.Plant != "" {
					cfg.Plant = p.Plant
				}
				w := sim.NewWorld(cfg)
				r, hist := check.Run(w)
				struck := make([]int, len(r.Features))
				for k, f := range r.Features {
					struck[k] = r.Struck[f]
				}
				runs[i] = Run{Scenario: sc.ID, Seed: u.Seed, TraceHash: r.TraceHash, Events: r.Events, Faults: r.Faults, Takeovers: r.Takeovers, Features: r.Features, Struck: struck, Violations: r.Violations, History: hist.Summary()}
				if p.verifies(u) {
					found, err := p.Audit(ctx, w)
					if err != nil {
						stop(fmt.Errorf("campaign: verifying %s seed %d: %w", sc.ID, u.Seed, err))
						continue
					}
					// Such a record is what the verifier warns of, and no damage.
					found = slices.DeleteFunc(found, func(f audit.Finding) bool { return f.Code == zombie && w.LeftBehind(f.CG, f.Gen) })
					runs[i].Verified, runs[i].Findings = true, found
				}
				if progress != nil {
					mu.Lock()
					done++
					progress(done, len(units))
					mu.Unlock()
				}
			}
		})
	}
feed:
	for i := range units {
		select {
		case next <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(next)
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	rep := summarize(p, runs, time.Since(start))
	if p.Bundles != "" {
		if err := bundleFailures(p, rep); err != nil {
			return rep, err
		}
	}
	return rep, nil
}

func summarize(p Plan, runs []Run, took time.Duration) *Report {
	rep := &Report{Build: p.Build, Machine: ThisMachine(), Runs: runs, Seeds: len(runs), Seconds: took.Seconds(), Failures: []Failure{}, Combos: []Combo{}}
	for _, sc := range p.Scenarios {
		rep.Plan.Scenarios = append(rep.Plan.Scenarios, sc.ID)
		rep.Scenarios = append(rep.Scenarios, ScenarioSummary{ID: sc.ID, Name: sc.Name})
	}
	rep.Plan.Seeds, rep.Plan.From, rep.Plan.Shard, rep.Plan.Parallel, rep.Plan.Plant = p.Seeds, p.From, fmt.Sprintf("%d/%d", p.Shard+1, p.Shards), p.Parallel, p.Plant
	rep.Plan.Changes, rep.Plan.Verify = p.Changes, p.Verify
	index := map[string]int{}
	for i, sc := range p.Scenarios {
		index[sc.ID] = i
	}
	combos, covered := map[string]*Combo{}, map[string]*Coverage{}
	lines := make([]string, 0, len(runs))
	for _, r := range runs {
		s := &rep.Scenarios[index[r.Scenario]]
		s.Seeds++
		s.Events += r.Events
		s.Faults += r.Faults
		s.Takeovers += r.Takeovers
		s.History.Add(r.History)
		rep.History.Add(r.History)
		rep.Events += r.Events
		rep.Faults += r.Faults
		rep.Takeovers += r.Takeovers
		lines = append(lines, fmt.Sprintf("%s %d %s", r.Scenario, r.Seed, r.TraceHash))
		for k, f := range r.Features {
			c := covered[f]
			if c == nil {
				c = &Coverage{Feature: f}
				covered[f] = c
			}
			c.Seeds++
			c.Times += r.Struck[k]
		}
		key := strings.Join(r.Features, " ")
		c := combos[key]
		if c == nil {
			c = &Combo{Features: r.Features}
			combos[key] = c
		}
		c.Seeds++
		if r.Verified {
			rep.Verified++
		}
		if len(r.Findings) > 0 {
			rep.Damaged++
		}
		if len(r.Violations) > 0 || len(r.Findings) > 0 {
			s.Failed++
			rep.Failed++
			c.Failed++
			rep.Failures = append(rep.Failures, failure(p, r))
		}
	}
	slices.Sort(lines)
	h := sha256.New()
	for _, l := range lines {
		h.Write([]byte(l + "\n"))
	}
	rep.Digest = hex.EncodeToString(h.Sum(nil))
	keys := make([]string, 0, len(combos))
	for k, c := range combos {
		if c.Failed > 0 {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		rep.Combos = append(rep.Combos, *combos[k])
	}
	slices.SortStableFunc(rep.Combos, func(a, b Combo) int { return b.Failed - a.Failed })
	for _, f := range slices.Sorted(maps.Keys(covered)) {
		rep.Coverage = append(rep.Coverage, *covered[f])
	}
	if workers := min(p.Parallel, runtime.NumCPU(), max(len(runs), 1)); took > 0 {
		rep.SeedsPerMinCore = float64(len(runs)) / took.Minutes() / float64(workers)
		rep.EventsPerSecond = float64(rep.Events) / took.Seconds() / float64(workers)
	}
	return rep
}

// zombie is the verifier's finding of a record in a slot that was pruned.
const zombie = "V-18"

func failure(p Plan, r Run) Failure {
	f := Failure{Scenario: r.Scenario, Seed: r.Seed, Features: r.Features}
	for _, x := range r.Findings {
		if !slices.Contains(f.Verifier, x.Code) {
			f.Verifier = append(f.Verifier, x.Code)
		}
	}
	if len(r.Violations) > 0 {
		f.Invariant, f.Detail = r.Violations[0].Invariant, r.Violations[0].Detail
		return f
	}
	f.Invariant, f.Detail = r.Findings[0].Code, r.Findings[0].String()
	run := "pipberry sim run --scenario " + r.Scenario
	if p.File != "" {
		run = "pipberry sim run --file " + p.File
	}
	if p.Changes != "" {
		run += " " + p.Changes
	}
	run += fmt.Sprintf(" --seed %d", r.Seed)
	if p.Plant != "" {
		run += " --plant " + p.Plant
	}
	f.Reproduce = run + " --dump snap && pipberry verify snap --deep"
	return f
}

// bundleFailures captures each failure again with its trace and decisions,
// checks it fails the same way, and writes it.
func bundleFailures(p Plan, rep *Report) error {
	limit := p.MaxBundles
	if limit <= 0 {
		limit = len(rep.Failures)
	}
	byID := map[string]sim.Scenario{}
	for _, sc := range p.Scenarios {
		byID[sc.ID] = sc
	}
	hashes := map[string]string{}
	for _, r := range rep.Runs {
		hashes[fmt.Sprintf("%s %d", r.Scenario, r.Seed)] = r.TraceHash
	}
	for i := range rep.Failures {
		f := &rep.Failures[i]
		if f.Reproduce != "" {
			continue
		}
		if limit--; limit < 0 {
			break
		}
		b, res := bundle.Capture(byID[f.Scenario], f.Seed, p.Plant, p.Build)
		if want := hashes[fmt.Sprintf("%s %d", f.Scenario, f.Seed)]; res.TraceHash != want {
			return fmt.Errorf("campaign: %s seed %d hashed %s in the campaign and %s when captured: nondeterminism", f.Scenario, f.Seed, want, res.TraceHash)
		}
		dir, err := bundle.Save(p.Bundles, b)
		if err != nil {
			return err
		}
		f.Bundle = dir
	}
	return nil
}

// Double runs the plan twice, first on one worker with GOMAXPROCS 1, then
// on every core, and reports the first run whose trace differs. Each world
// is meant to be a function of its seed alone; this is where scheduling,
// map order or a stray clock would show.
func Double(ctx context.Context, p Plan) (a, b *Report, err error) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	one := p
	one.Parallel, one.Bundles = 1, ""
	if a, err = Execute(ctx, one, nil); err != nil {
		return nil, nil, err
	}
	runtime.GOMAXPROCS(runtime.NumCPU())
	many := p
	many.Parallel, many.Bundles = runtime.NumCPU(), ""
	if b, err = Execute(ctx, many, nil); err != nil {
		return nil, nil, err
	}
	if a.Digest != b.Digest {
		for i := range a.Runs {
			if x, y := a.Runs[i], b.Runs[i]; x.TraceHash != y.TraceHash {
				return a, b, fmt.Errorf("campaign: %s seed %d traced %s under GOMAXPROCS 1 and %s under %d: nondeterminism", x.Scenario, x.Seed, x.TraceHash, y.TraceHash, runtime.NumCPU())
			}
		}
		return a, b, fmt.Errorf("campaign: digests differ")
	}
	return a, b, nil
}
