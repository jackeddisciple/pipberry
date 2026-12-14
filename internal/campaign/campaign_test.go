package campaign

import (
	"context"
	"slices"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func TestShardsCoverThePlanOnce(t *testing.T) {
	scs := sim.Scenarios()
	whole := Plan{Scenarios: scs, Seeds: 101, From: 7, Shards: 1, Parallel: 1}
	want := whole.Units()
	if len(want) != 101 || want[0] != (Unit{0, 7}) || want[len(scs)] != (Unit{0, 8}) {
		t.Fatalf("%v", want[:len(scs)+1])
	}
	var got []Unit
	for i := range 4 {
		p := whole
		p.Shard, p.Shards = i, 4
		got = append(got, p.Units()...)
	}
	key := func(u Unit) uint64 { return u.Seed*100 + uint64(u.Scenario) }
	slices.SortFunc(got, func(a, b Unit) int { return int(key(a)) - int(key(b)) })
	slices.SortFunc(want, func(a, b Unit) int { return int(key(a)) - int(key(b)) })
	if !slices.Equal(got, want) {
		t.Fatal("four shards did not cover the plan exactly once")
	}
}

func TestShardedCampaignsAddUpToTheWhole(t *testing.T) {
	ctx := context.Background()
	p := Plan{Scenarios: sim.Scenarios(), Seeds: 30, Shards: 1, Parallel: 4}
	whole, err := Execute(ctx, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var runs []Run
	for i := range 3 {
		q := p
		q.Shard, q.Shards = i, 3
		r, err := Execute(ctx, q, nil)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, r.Runs...)
	}
	if got := summarize(p, runs, 0); got.Digest != whole.Digest || got.Seeds != 30 {
		t.Fatalf("shards digest %s, whole %s", got.Digest, whole.Digest)
	}
}

func TestFailuresAreCountedByMixAndBundled(t *testing.T) {
	sc, _ := sim.Lookup("SC-11")
	dir := t.TempDir()
	p := Plan{Scenarios: []sim.Scenario{sc}, Seeds: 8, Shards: 1, Parallel: 4, Plant: sim.PlantGCSkipsSlotCheck, Bundles: dir, MaxBundles: 3, Build: bundle.Build{Commit: "c", Go: "g", Sim: "s"}}
	rep, err := Execute(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	failed := 0
	for _, c := range rep.Combos {
		failed += c.Failed
		if !slices.Contains(c.Features, "plant."+sim.PlantGCSkipsSlotCheck) {
			t.Fatalf("combo without the plant: %v", c.Features)
		}
	}
	if rep.Failed == 0 || failed != rep.Failed || len(rep.Failures) != rep.Failed {
		t.Fatalf("%d failed, combos count %d", rep.Failed, failed)
	}
	dirs, err := bundle.Corpus(dir)
	if err != nil || len(dirs) != min(3, rep.Failed) {
		t.Fatalf("%v %v", dirs, err)
	}
	for _, d := range dirs {
		if _, err := bundle.ReplayCorpus(d, p.Build); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPlansAreValidated(t *testing.T) {
	ok := Plan{Scenarios: sim.Scenarios(), Seeds: 1, Shards: 1, Parallel: 1}
	for name, edit := range map[string]func(*Plan){
		"no scenarios": func(p *Plan) { p.Scenarios = nil },
		"no seeds":     func(p *Plan) { p.Seeds = 0 },
		"shard":        func(p *Plan) { p.Shard = 1 },
		"workers":      func(p *Plan) { p.Parallel = 0 },
		"plant":        func(p *Plan) { p.Plant = "gremlin" },
	} {
		p := ok
		edit(&p)
		if p.Validate() == nil {
			t.Errorf("%s: valid", name)
		}
	}
	if ok.Validate() != nil {
		t.Fatal(ok.Validate())
	}
}

func TestDoubleRunsAgreeUnderDifferentGOMAXPROCS(t *testing.T) {
	a, b, err := Double(context.Background(), Plan{Scenarios: sim.Scenarios(), Seeds: 56, Shards: 1, Parallel: 4})
	if err != nil {
		t.Fatal(err)
	}
	if a.Digest != b.Digest || a.Seeds != 56 || a.Machine.GOMAXPROCS != 1 {
		t.Fatalf("%s %s %d %d", a.Digest, b.Digest, a.Seeds, a.Machine.GOMAXPROCS)
	}
}
