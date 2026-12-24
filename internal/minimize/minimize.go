// Package minimize shrinks a failing run to a smaller one that breaks the
// same invariant: fewer faults, shorter delays, a smaller scenario, and
// nothing after the violation. It is delta debugging, after Zeller and
// Hildebrandt, over the decision log and the scenario's parameters.
package minimize

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// DefaultRuns is how many times a run may be rerun to shrink it.
const DefaultRuns = 2000

// width is how many reductions are tried at once. It is fixed, so that the
// result does not depend on how many workers there are.
const width = 16

type Options struct {
	// Runs caps the reruns, DefaultRuns if 0.
	Runs     int
	Parallel int
	Build    bundle.Build
}

// Size is what a reader of a run has to follow.
type Size struct {
	Events  uint64
	Faults  int
	Nodes   int
	Virtual time.Duration
}

type Report struct {
	Bundle        *bundle.Bundle
	Before, After Size
	Runs          int
	// Exhausted means the reruns ran out before the ideas did.
	Exhausted bool
}

// ErrGone means the run no longer breaks its invariant under this build.
var ErrGone = errors.New("the violation is gone")

// Bundle shrinks the run b holds.
func Bundle(ctx context.Context, b *bundle.Bundle, o Options) (*Report, error) {
	man := b.Manifest
	if man.Expect != bundle.ExpectViolation {
		return nil, fmt.Errorf("bundle %s records no violation to minimize", man.ID)
	}
	cfg, err := b.Config(bundle.ReplayDecisions)
	if err != nil {
		return nil, err
	}
	sc, seed, err := b.Load()
	if err != nil {
		return nil, err
	}
	s := &search{ctx: ctx, seed: seed, plant: man.Plant, inv: man.Violation.Invariant, left: cmp.Or(o.Runs, DefaultRuns), workers: cmp.Or(o.Parallel, runtime.GOMAXPROCS(0))}
	s.budget, s.random = s.left, sim.NewEntropy(seed).Stream("minimize")
	first := s.run(&input{spec: sc.Spec.Fix(seed), faults: units(b.Decisions), cut: cfg.StopAfter})
	s.left--
	if !first.broke {
		return nil, fmt.Errorf("bundle %s: %w: this build runs it without breaking %s", man.ID, ErrGone, s.inv)
	}
	before := first.size
	s.cur = s.tighten(first)
	if err := s.shrink(); err != nil {
		return nil, err
	}
	// Without clients only the probes at the end are left to show it, and a
	// search that got stuck there does better if it keeps one of each kind.
	if short := s.cur; short.size.Events*10 > before.Events {
		s.cur, s.clients = s.tighten(first), 1
		if err := s.shrink(); err != nil {
			return nil, err
		}
		if s.cur.size.Events >= short.size.Events {
			s.cur = short
		}
	}

	small, err := sim.LoadScenario(bundle.ScenarioFile, s.cur.spec.YAML())
	if err != nil {
		return nil, err
	}
	from := before.Events
	if man.Minimized != nil {
		from = man.Minimized.FromEvents
	}
	out, err := bundle.CaptureMinimized(small, seed, man.Plant, log(s.cur.faults), s.inv, bundle.Minimized{Events: s.cur.size.Events, Faults: uint64(s.cur.size.Faults), FromEvents: from}, o.Build)
	if err != nil {
		return nil, err
	}
	out.Manifest.Note = man.Note
	return &Report{Bundle: out, Before: before, After: s.cur.size, Runs: s.budget - s.left, Exhausted: s.left <= 0}, nil
}

// input is all a run depends on besides its seed and plant.
type input struct {
	spec   *sim.Spec
	faults []fault
	cut    uint64
}

// clone relies on the scenario being fixed: fixing it again only copies it.
func (in *input) clone() *input {
	return &input{spec: in.spec.Fix(0), faults: slices.Clone(in.faults), cut: in.cut}
}

// result is an input and what its run did.
type result struct {
	*input
	size  Size
	broke bool
	// at is when the invariant first broke, and event after how many events.
	at    time.Duration
	event uint64
}

type search struct {
	ctx          context.Context
	seed         uint64
	plant, inv   string
	budget, left int
	workers      int
	cur          *result
	random       *sim.Stream
	// clients is how many of each kind have to stay.
	clients int
}

func (s *search) run(in *input) *result {
	cfg := in.spec.Build(s.seed)
	cfg.Plant, cfg.StopAfter, cfg.Record = s.plant, in.cut, true
	cfg.Driven, cfg.Decisions = true, log(in.faults)
	w := sim.NewWorld(cfg)
	var res *sim.Result
	if check.NeedsHistory(s.inv) {
		res, _ = check.Run(w)
	} else {
		res = w.Run()
	}
	out := &result{input: &input{spec: in.spec, cut: in.cut, faults: units(w.Entropy().Decisions())}}
	out.size = Size{Events: res.Events, Faults: count(in.spec, out.faults), Nodes: res.Nodes, Virtual: res.Virtual}
	if i := slices.IndexFunc(res.Violations, func(v sim.Violation) bool { return v.Invariant == s.inv }); i >= 0 {
		out.broke, out.at, out.event = true, res.Violations[i].At, res.Violations[i].Event
	}
	return out
}

// tighten cuts r off right after its violation, if it still shows then.
func (s *search) tighten(r *result) *result {
	if r.event >= r.size.Events || s.left <= 0 {
		return r
	}
	s.left--
	in := *r.input
	in.cut = r.event
	if short := s.run(&in); short.broke {
		return short
	}
	return r
}

// keeps reports whether r may replace the current run: it breaks the same
// invariant, and no later.
func (s *search) keeps(r *result) bool {
	return r != nil && r.broke && r.event <= s.cur.size.Events
}

// edit makes one reduction, and reports false if there was nothing to do.
type edit func(*input) bool

// together makes several edits as one.
func together(edits []edit) edit {
	return func(in *input) bool {
		did := false
		for _, e := range edits {
			if e(in) {
				did = true
			}
		}
		return did
	}
}

// apply is the current input with edits made in order, or nil if none had
// anything to do or the scenario they leave is not valid.
func (s *search) apply(edits []edit) *input {
	in := s.cur.clone()
	if !together(edits)(in) || in.spec.Validate() != nil {
		return nil
	}
	in.cut = s.cur.size.Events
	return in
}

// reduce tries every edit by itself, some at a time, and keeps what works:
// all the good ones of a round together if they still work together, else
// the one that left the least. It reports whether any did.
func (s *search) reduce(edits []edit) bool {
	helped := false
	for round := range slices.Chunk(edits, width) {
		if s.left <= 0 || s.ctx.Err() != nil {
			break
		}
		results := s.runAll(round)
		var good []edit
		var best *result
		for i, r := range results {
			if s.keeps(r) {
				good = append(good, round[i])
				if best == nil || r.event < best.event {
					best = r
				}
			}
		}
		if len(good) > 1 && s.left > 0 {
			if in := s.apply(good); in != nil {
				s.left--
				if r := s.run(in); s.keeps(r) && r.event <= best.event {
					best = r
				}
			}
		}
		if best != nil {
			s.cur = s.tighten(best)
			helped = true
		}
	}
	return helped
}

// runAll runs the current input with each edit made to it. The budget goes
// to the first edits when there is not enough for all.
func (s *search) runAll(edits []edit) []*result {
	out := make([]*result, len(edits))
	var wg sync.WaitGroup
	slots := make(chan struct{}, s.workers)
	for i, e := range edits {
		in := s.apply([]edit{e})
		if in == nil || s.left <= 0 {
			continue
		}
		s.left--
		slots <- struct{}{}
		wg.Go(func() {
			out[i] = s.run(in)
			<-slots
		})
	}
	wg.Wait()
	return out
}

// shaken is how many rounds of random combinations may fail in a row
// before the search gives up.
const shaken = 12

// shake tries a few edits at once, picked at random, for when no edit helps
// by itself. It stops at the first round that does help.
func (s *search) shake() bool {
	for range shaken {
		var pool []edit
		for _, ideas := range []func(*result) []edit{endings, sections, s.amounts, delays, earlier} {
			pool = append(pool, ideas(s.cur)...)
		}
		for _, f := range s.cur.faults {
			pool = append(pool, without([]fault{f}))
		}
		round := make([]edit, width)
		for i := range round {
			several := make([]edit, 2+s.random.IntN(3))
			for j := range several {
				several[j] = pool[s.random.IntN(len(pool))]
			}
			round[i] = together(several)
		}
		if s.reduce(round) {
			return true
		}
		if s.left <= 0 || s.ctx.Err() != nil {
			return false
		}
	}
	return false
}

// shrink repeats every kind of reduction until none helps.
func (s *search) shrink() error {
	for s.left > 0 {
		helped := s.reduce(endings(s.cur))
		if s.removeFaults() {
			helped = true
		}
		for _, ideas := range []func(*result) []edit{sections, s.amounts, delays, earlier} {
			for s.reduce(ideas(s.cur)) {
				helped = true
			}
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if !helped && !s.shake() {
			break
		}
	}
	return s.ctx.Err()
}

// removeFaults takes faults out in chunks, halving the chunks down to one.
func (s *search) removeFaults() bool {
	helped := false
	for size := len(s.cur.faults); size > 0; size /= 2 {
		var edits []edit
		for chunk := range slices.Chunk(slices.Clone(s.cur.faults), size) {
			edits = append(edits, without(chunk))
		}
		if s.reduce(edits) {
			helped = true
		}
	}
	return helped
}
