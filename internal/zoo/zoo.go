// Package zoo measures the simulator against bugs it is known to have: how
// many seeds each planted bug takes to find, and how small its
// counterexample gets.
package zoo

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/campaign"
	"github.com/jackeddisciple/pipberry/internal/minimize"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// DefaultLimit is how many seeds a bug may take to find, by the median.
const DefaultLimit = 10_000

// chunk is how many seeds run between looks at the count. It changes how
// many run for nothing, never a result.
const chunk = 48

type Options struct {
	Bugs []sim.Plant
	// Trials is how many times each bug is to be found. A trial starts at
	// the seed after the last find and is given up after Limit seeds.
	Trials, Limit int
	From          uint64
	Parallel      int
	// Out, if set, is where the minimized counterexamples are written, each
	// under the name of its bug.
	Out   string
	Build bundle.Build
}

type Result struct {
	Bug sim.Plant
	// Seeds ran in all trials, and Failed of them broke something.
	Seeds, Failed int
	// Found and Missed count trials. Median and Worst are seeds per trial.
	Found, Missed int
	Median, Worst int
	OK            bool
	// First is the seed of the first find, which was minimized.
	First         uint64
	Before, After minimize.Size
	Reruns        int
	Bundle        string
}

type Report struct {
	Trials, Limit int
	From          uint64
	Results       []Result
}

func (r *Report) OK() bool {
	return !slices.ContainsFunc(r.Results, func(x Result) bool { return !x.OK })
}

// Bugs are the twelve of the zoo, in order.
func Bugs() []sim.Plant {
	out := slices.DeleteFunc(sim.AllPlants(), func(p sim.Plant) bool { return p.Zoo == "" })
	slices.SortFunc(out, func(a, b sim.Plant) int { return strings.Compare(a.Zoo, b.Zoo) })
	return out
}

// Others are the planted bugs outside the zoo, by the invariant they break.
func Others() []sim.Plant {
	out := slices.DeleteFunc(sim.AllPlants(), func(p sim.Plant) bool { return p.Zoo != "" })
	slices.SortStableFunc(out, func(a, b sim.Plant) int { return strings.Compare(a.Invariant, b.Invariant) })
	return out
}

func (o Options) Validate() error {
	if len(o.Bugs) == 0 {
		return fmt.Errorf("zoo: no bugs")
	}
	if o.Trials < 1 || o.Limit < 1 || o.Parallel < 1 {
		return fmt.Errorf("zoo: trials, limit and parallel must be at least 1")
	}
	for _, p := range o.Bugs {
		if err := sim.CheckPlant(p.Name); err != nil {
			return fmt.Errorf("zoo: %w", err)
		}
		if _, ok := sim.Lookup(p.Scenario); !ok {
			return fmt.Errorf("zoo: %s has no scenario %q", p.Name, p.Scenario)
		}
	}
	return nil
}

// Run measures each bug in turn. progress, if set, sees each result.
func Run(ctx context.Context, o Options, progress func(Result)) (*Report, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	rep := &Report{Trials: o.Trials, Limit: o.Limit, From: o.From}
	for _, p := range o.Bugs {
		r, err := measure(ctx, o, p)
		if err != nil {
			return nil, fmt.Errorf("zoo: %s: %w", p.Name, err)
		}
		rep.Results = append(rep.Results, r)
		if progress != nil {
			progress(r)
		}
	}
	return rep, nil
}

func measure(ctx context.Context, o Options, p sim.Plant) (Result, error) {
	sc, _ := sim.Lookup(p.Scenario)
	c := counter{trials: o.Trials, limit: o.Limit}
	for from := o.From; !c.done(); from += chunk {
		rep, err := campaign.Execute(ctx, campaign.Plan{Scenarios: []sim.Scenario{sc}, Seeds: chunk, From: from, Shards: 1, Parallel: o.Parallel, Plant: p.Name}, nil)
		if err != nil {
			return Result{}, err
		}
		for _, r := range rep.Runs {
			if c.done() {
				break
			}
			c.add(r.Seed, len(r.Violations) > 0, len(r.Violations) > 0 && r.Violations[0].Invariant == p.Invariant)
		}
	}
	res := Result{Bug: p, Seeds: c.seeds, Failed: c.failed, Found: len(c.gaps) - c.missed, Missed: c.missed, Worst: slices.Max(c.gaps), First: c.first}
	res.Median, res.OK = median(c.gaps, c.missed)
	if res.Found == 0 {
		return res, nil
	}
	b, _ := bundle.Capture(sc, c.first, p.Name, o.Build)
	small, err := minimize.Bundle(ctx, b, minimize.Options{Parallel: o.Parallel, Build: o.Build})
	if err != nil {
		return res, err
	}
	res.Before, res.After, res.Reruns = small.Before, small.After, small.Runs
	if o.Out != "" {
		small.Bundle.Manifest.Note = strings.TrimSpace(p.Zoo + " " + p.About)
		res.Bundle = filepath.Join(o.Out, p.Name)
		if err := bundle.Replace(res.Bundle, small.Bundle); err != nil {
			return res, err
		}
	}
	return res, nil
}

// counter splits a run of seeds into trials.
type counter struct {
	trials, limit int
	gaps          []int
	missed        int
	seeds, failed int
	since         int
	first         uint64
}

func (c *counter) done() bool { return len(c.gaps) >= c.trials }

func (c *counter) add(seed uint64, failed, found bool) {
	c.seeds++
	c.since++
	if failed {
		c.failed++
	}
	switch {
	case found:
		if len(c.gaps) == c.missed {
			c.first = seed
		}
	case c.since < c.limit:
		return
	default:
		c.missed++
	}
	c.gaps = append(c.gaps, c.since)
	c.since = 0
}

// median is the middle gap, where a missed trial is worse than any found
// one. It is false if the middle one was missed.
func median(gaps []int, missed int) (int, bool) {
	if len(gaps) == 0 {
		return 0, false
	}
	s := slices.Sorted(slices.Values(gaps))
	mid := len(s) / 2
	return s[mid], mid < len(s)-missed
}
