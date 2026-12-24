package minimize

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

var build = bundle.Build{Commit: "test", Go: "test", Sim: "test"}

// failing captures the first seed of p's scenario that p breaks its
// invariant on first.
func failing(t *testing.T, p sim.Plant, scenario string) *bundle.Bundle {
	t.Helper()
	sc, ok := sim.Lookup(scenario)
	if !ok {
		t.Fatalf("no scenario %s", scenario)
	}
	for seed := uint64(1); seed < 200; seed++ {
		cfg := sc.Build(seed)
		cfg.Plant = p.Name
		if r, _ := check.Run(sim.NewWorld(cfg)); !r.OK() && r.Violations[0].Invariant == p.Invariant {
			b, _ := bundle.Capture(sc, seed, p.Name, build)
			return b
		}
	}
	t.Fatalf("%s never broke %s", p.Name, p.Invariant)
	return nil
}

func plant(t *testing.T, name string) sim.Plant {
	t.Helper()
	all := sim.AllPlants()
	i := slices.IndexFunc(all, func(p sim.Plant) bool { return p.Name == name })
	if i < 0 {
		t.Fatalf("no plant %s", name)
	}
	return all[i]
}

func shrink(t *testing.T, b *bundle.Bundle, o Options) *Report {
	t.Helper()
	o.Build = build
	rep, err := Bundle(context.Background(), b, o)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// holds checks a minimized bundle survives the disk and replays to the same
// violation and the same trace.
func holds(t *testing.T, b *bundle.Bundle, inv string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "b")
	if err := bundle.Write(dir, b); err != nil {
		t.Fatal(err)
	}
	back, err := bundle.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	o, err := bundle.Replay(back, "", build, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Check(back.Manifest); err != nil {
		t.Fatal(err)
	}
	if back.Manifest.Violation.Invariant != inv || !o.HashMatch {
		t.Fatalf("breaks %s, hash match %v", back.Manifest.Violation.Invariant, o.HashMatch)
	}
}

// Every bug this build can plant shrinks by nine tenths or more and still
// breaks the same invariant.
func TestPlantedBugsShrinkByNinetyPercent(t *testing.T) {
	for _, p := range sim.AllPlants() {
		if sim.CheckPlant(p.Name) != nil {
			continue
		}
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			b := failing(t, p, p.Scenario)
			rep := shrink(t, b, Options{Parallel: 2})
			before, after := rep.Before, rep.After
			t.Logf("%s seed %s: %+v to %+v in %d runs", p.Scenario, b.Manifest.Seed, before, after, rep.Runs)
			if before.Events != b.Manifest.Events {
				t.Errorf("started from %d events, the bundle ran %d", before.Events, b.Manifest.Events)
			}
			if after.Events*10 > before.Events {
				t.Errorf("only shrank from %d events to %d", before.Events, after.Events)
			}
			if after.Faults > before.Faults || after.Nodes > before.Nodes || after.Virtual > before.Virtual || rep.Runs > DefaultRuns || rep.Exhausted {
				t.Errorf("grew, or took too long: %+v", rep)
			}
			m := rep.Bundle.Manifest
			if *m.Minimized != (bundle.Minimized{Events: after.Events, Faults: uint64(after.Faults), FromEvents: before.Events}) || m.Events != after.Events {
				t.Errorf("manifest %+v of %d events", m.Minimized, m.Events)
			}
			holds(t, rep.Bundle, p.Invariant)
		})
	}
}

// A swarm seed has every kind of fault on at once.
func TestASwarmFailureShrinksToAFewFaults(t *testing.T) {
	t.Parallel()
	b := failing(t, plant(t, sim.PlantGCSkipsSlotCheck), "SC-14")
	rep := shrink(t, b, Options{})
	if rep.After.Events*10 > rep.Before.Events || rep.After.Faults > 5 {
		t.Fatalf("%+v to %+v in %d runs\n%s", rep.Before, rep.After, rep.Runs, rep.Bundle.Scenario)
	}
	holds(t, rep.Bundle, "INV-10")
}

func TestTheResultDoesNotDependOnTheWorkers(t *testing.T) {
	t.Parallel()
	b := failing(t, plant(t, sim.PlantGCSkipsSlotCheck), "SC-11")
	var want []byte
	for _, workers := range []int{1, 8} {
		rep := shrink(t, b, Options{Parallel: workers, Runs: 200})
		got, err := json.Marshal(struct {
			M    bundle.Manifest
			S    string
			Runs int
		}{rep.Bundle.Manifest, string(rep.Bundle.Scenario), rep.Runs})
		if err != nil {
			t.Fatal(err)
		}
		if want == nil {
			want = got
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%d workers:\n%s\none:\n%s", workers, got, want)
		}
	}
}

func TestASmallBudgetStillGivesAFailingBundle(t *testing.T) {
	t.Parallel()
	b := failing(t, plant(t, sim.PlantGCSkipsSlotCheck), "SC-11")
	last := ^uint64(0)
	for _, runs := range []int{1, 2, 20, 60} {
		rep := shrink(t, b, Options{Runs: runs})
		if rep.Runs > runs || !rep.Exhausted || rep.After.Events > last {
			t.Fatalf("%d runs allowed: took %d, exhausted %v, %d events after %d", runs, rep.Runs, rep.Exhausted, rep.After.Events, last)
		}
		last = rep.After.Events
		holds(t, rep.Bundle, "INV-10")
	}
}

func TestMinimizingTwiceRemembersWhereItStarted(t *testing.T) {
	t.Parallel()
	b := failing(t, plant(t, sim.PlantOffsetsPastLog), "SC-13")
	once := shrink(t, b, Options{Runs: 25})
	twice := shrink(t, once.Bundle, Options{})
	if m := twice.Bundle.Manifest.Minimized; m.FromEvents != b.Manifest.Events || m.Events > once.After.Events || twice.Before.Events != once.After.Events {
		t.Fatalf("%+v after %+v of %d", m, once.After, b.Manifest.Events)
	}
	holds(t, twice.Bundle, "INV-14")
}

func TestMinimizeRefusesWhatDoesNotFail(t *testing.T) {
	t.Parallel()
	b := failing(t, plant(t, sim.PlantGCSkipsSlotCheck), "SC-11")
	fixed := *b
	fixed.Manifest.Plant = ""
	if _, err := Bundle(context.Background(), &fixed, Options{}); !errors.Is(err, ErrGone) {
		t.Errorf("a bug since fixed: %v", err)
	}
	clean := *b
	clean.Manifest.Expect = bundle.ExpectClean
	if _, err := Bundle(context.Background(), &clean, Options{}); err == nil {
		t.Error("a clean bundle was minimized")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Bundle(ctx, b, Options{}); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: %v", err)
	}
}

// The search starts from the scenario fixed at its seed and driven by the
// log, which must be the run the bundle recorded, event for event.
func TestTheStartingPointIsTheRecordedRun(t *testing.T) {
	t.Parallel()
	for _, sc := range sim.Scenarios() {
		for seed := uint64(40); seed < 42; seed++ {
			b, res := bundle.Capture(sc, seed, "", build)
			cfg := sc.Spec.Fix(seed).Build(seed)
			cfg.Driven, cfg.Decisions = true, log(units(b.Decisions))
			if got := sim.NewWorld(cfg).Run(); got.TraceHash != res.TraceHash {
				t.Errorf("%s seed %d: the run changed", sc.ID, seed)
			}
		}
	}
}

func TestTakingAFaultOutMovesLaterChoicesUp(t *testing.T) {
	d := func(site string, n, v uint64) sim.Decision {
		return sim.Decision{Stream: "store/faults", Site: site, N: n, Value: v}
	}
	all := []sim.Decision{
		d("store.delayed_apply", 3, 1), d("store.apply_delay", 0, 500), d("store.lost_reply", 5, 1),
		d("store.delayed_apply", 7, 1), d("store.apply_delay", 1, 0), d("store.delayed_apply", 9, 1), d("store.apply_delay", 2, 900),
	}
	in := &input{faults: units(all)}
	if len(in.faults) != 4 {
		t.Fatalf("%+v", in.faults)
	}
	if !without(in.faults[:1])(in) || without(units(all)[:1])(in) {
		t.Fatal("a fault goes once")
	}
	want := []sim.Decision{d("store.lost_reply", 5, 1), d("store.delayed_apply", 7, 1), d("store.delayed_apply", 9, 1), d("store.apply_delay", 1, 900)}
	for i := range want {
		want[i].Seq = uint64(i) + 1
	}
	if got := log(in.faults); !slices.Equal(got, want) {
		t.Fatalf("got %+v", got)
	}
}

// Every edit takes something away, so applying them over and over ends,
// whatever the order, and never leaves a scenario that cannot be written.
func TestEditsAlwaysEnd(t *testing.T) {
	t.Parallel()
	for _, sc := range sim.Scenarios() {
		for seed := range uint64(3) {
			b, _ := bundle.Capture(sc, seed, "", build)
			random := sim.NewEntropy(seed).Stream("order")
			in := &input{spec: sc.Spec.Fix(seed), faults: units(b.Decisions)}
			rounds := 0
			for changed := true; changed; rounds++ {
				if rounds > 400 {
					t.Fatalf("%s seed %d: still changing:\n%s", sc.ID, seed, in.spec.YAML())
				}
				changed = false
				now := &result{input: in}
				edits := slices.Concat(endings(now), sections(now), amounts(now, 0), delays(now), earlier(now))
				for i := len(edits) - 1; i > 0; i-- {
					j := random.IntN(i + 1)
					edits[i], edits[j] = edits[j], edits[i]
				}
				for _, e := range edits {
					next := in.clone()
					if e(next) && next.spec.Validate() == nil {
						in, changed = next, true
					}
				}
			}
			if _, err := sim.ParseSpec(in.spec.YAML()); err != nil {
				t.Errorf("%s seed %d: %v in\n%s", sc.ID, seed, err, in.spec.YAML())
			}
			if in.spec.Cluster.Agents[1] != 1 || in.spec.Workload.Producers[1] != 0 || in.spec.Chaos != (sim.ChaosSpec{}) || len(in.spec.Store.Faults) != 0 {
				t.Errorf("%s seed %d: more could go:\n%s", sc.ID, seed, in.spec.YAML())
			}
		}
	}
}

// Edits work in place on a clone, which must share nothing they can reach.
func TestACloneSharesNothing(t *testing.T) {
	t.Parallel()
	for _, sc := range sim.Scenarios() {
		for seed := range uint64(5) {
			in := &input{spec: sc.Spec.Fix(seed)}
			before := in.spec.YAML()
			now := &result{input: in}
			for _, e := range slices.Concat(endings(now), sections(now), amounts(now, 0), delays(now)) {
				e(in.clone())
			}
			if after := in.spec.YAML(); !bytes.Equal(after, before) {
				t.Fatalf("%s seed %d: an edit of a clone reached the original:\n%s\nwas\n%s", sc.ID, seed, after, before)
			}
		}
	}
}
