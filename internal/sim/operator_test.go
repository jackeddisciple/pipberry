package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func operatorWorld(seed uint64, plant string) Config {
	return Config{
		Seed: seed, Agents: agentNames(3), Writer: SimWriter(), Producers: 4, Consumers: 1, Plant: plant,
		Operator: OperatorConfig{Rolling: [2]time.Duration{2 * time.Second, 5 * time.Second}, Joins: 1, Leaves: 1,
			GC: GCConfig{Every: [2]time.Duration{500 * time.Millisecond, 2 * time.Second}}},
		Store: StoreConfig{Faults: StoreFaults{MaxApplyDelay: 30 * time.Second, Rules: []StoreRule{
			{Kind: DelayedApply, P: Percent(10), Op: store.OpPut, Match: "/log/"},
			{Kind: LostReply, P: Percent(5), Op: store.OpPut, Match: "/log/"},
		}}},
		Chaos: Disruption{Crash: 50, Takeover: 40, Handoff: 10, Every: [2]time.Duration{time.Second, 4 * time.Second}, Down: [2]time.Duration{100 * time.Millisecond, 2 * time.Second}}.schedule,
		Keep:  true,
	}
}

// Rolling restarts hand groups off and bounce each agent in turn, agents
// join late and leave early, and the GC deletes orphans of failed commits
// while delayed creates land: nothing live is ever deleted.
func TestOperatorRollsJoinsLeavesAndCollects(t *testing.T) {
	counts := map[string]int{}
	for seed := range seeds(t, 60) {
		r := NewWorld(operatorWorld(seed, "")).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		counts["deleted"] += r.Deleted
		for _, k := range []string{"operator roll", "operator join", "operator leave", "gc gc.pass", "code=OK owner="} {
			counts[k] += strings.Count(r.Trace, k)
		}
	}
	for k, n := range counts {
		if n == 0 {
			t.Fatalf("nothing for %q: %v", k, counts)
		}
	}
}

// Collections overlap, die partway and take what trims let go of.
func TestCollectionsOverlapDieAndTakeTrimmedSegments(t *testing.T) {
	var trimmed, overlapped, died int
	for seed := range seeds(t, 40) {
		cfg := operatorWorld(seed, "")
		cfg.Operator.GC.Every = [2]time.Duration{50 * time.Millisecond, 500 * time.Millisecond}
		cfg.Operator.Trim = TrimConfig{Every: [2]time.Duration{300 * time.Millisecond, time.Second}, Keep: 3}
		w := NewWorld(cfg)
		if r := w.Run(); !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		trimmed += w.gc.trimmed
		overlapped += w.gc.overlapped
		died += w.gc.died
	}
	if trimmed == 0 || overlapped == 0 || died == 0 {
		t.Fatalf("%d trimmed segments deleted, %d passes overlapped, %d died", trimmed, overlapped, died)
	}
}

// A GC that skips the slot-filled rule deletes segments a late commit
// still lands on: the delete check and the end-of-run replay catch it.
func TestAPlantedGCBugIsCaught(t *testing.T) {
	caughtBy := map[string]int{}
	for seed := range seeds(t, 60) {
		r := NewWorld(operatorWorld(seed, PlantGCSkipsSlotCheck)).Run()
		for _, v := range r.Violations {
			caughtBy[v.Invariant]++
		}
	}
	if caughtBy["INV-10"] == 0 || caughtBy["INV-09"] == 0 {
		t.Fatalf("caught by %v", caughtBy)
	}
}

func TestDeletingALiveSegmentIsCaughtWhenItLands(t *testing.T) {
	w, b := checked(t)
	var live string
	for _, k := range keys(b, ".seg") {
		if w.Store().Has(k) {
			live = k
			break
		}
	}
	w.violations = nil
	landed := false
	w.Store().Do("gc", core.StoreDelete{Key: live}, func(store.Result) { landed = true })
	w.Scheduler().Run(func() bool { return landed }, Limits{Time: w.Scheduler().Now() + time.Minute})
	caught(t, w.violations, "INV-10")
	if _, ok := w.Store().Memory().Snapshot()[live]; ok {
		t.Fatal("the delete did not land")
	}
	caught(t, w.check(coretest.Bucket(w.Store().Memory().Snapshot())), "INV-09")
}

func TestEagerGCPassesRunWithNoGrace(t *testing.T) {
	eager := 0
	for seed := range seeds(t, 30) {
		cfg := operatorWorld(seed, "")
		cfg.Operator.GC.Grace = time.Hour
		cfg.Buggify = Buggify{env.SiteGCEager: Percent(50)}
		r := NewWorld(cfg).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		eager += r.Buggified[env.SiteGCEager]
		if r.Buggified[env.SiteGCEager] == 0 && r.Deleted > 0 {
			t.Fatalf("seed %d: an hour of grace and no eager pass, yet %d deleted", seed, r.Deleted)
		}
	}
	if eager == 0 {
		t.Fatal("gc.eager never fired")
	}
}

func TestSpecTurnsTheOperatorAndPlantsOn(t *testing.T) {
	sp := mustSpec(t, minimal+`
operator:
  rolling: [2s, 4s]
  joins: [0, 1]
  leaves: 1
  gc: {every: [1s, 2s], grace: [0s, 3s]}
  trim: {every: [1s, 2s], keep: [5, 9], on: 100}
plant: gc-skips-slot-check
`)
	cfg := sp.Build(3)
	if cfg.Operator.Rolling != [2]time.Duration{2 * time.Second, 4 * time.Second} || cfg.Operator.Leaves != 1 || !cfg.Operator.GC.On() || !cfg.Operator.Trim.On() || cfg.Operator.Trim.Keep < 5 || cfg.Plant != PlantGCSkipsSlotCheck {
		t.Fatalf("%+v %q", cfg.Operator, cfg.Plant)
	}
	for src, want := range map[string]string{
		minimal + "plant: gremlins\n":                          `unknown plant "gremlins"`,
		minimal + "operator:\n  gc: {every: 0s}\n":             "gc every must be positive",
		minimal + "operator:\n  trim: {every: 0s}\n":           "trim every must be positive",
		minimal + "operator:\n  joins: 9\n":                    "operator joins",
		minimal + "strict: true\nplant: gc-skips-slot-check\n": "strict scenario has no faults",
	} {
		if _, err := ParseSpec([]byte(src)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", want, err)
		}
	}
}

// What an owner says it trimmed is held against the chain.
func TestAFalseTrimAnswerIsCaught(t *testing.T) {
	ref := format.PartitionRef{Topic: "orders", Partition: 0}
	for name, tc := range map[string]struct {
		res writer.TrimResult
		ok  bool
	}{
		"true":             {writer.TrimResult{Code: core.OK, LogStart: 3}, true},
		"not that far":     {writer.TrimResult{Code: core.OK, LogStart: 2}, false},
		"further than was": {writer.TrimResult{Code: core.OK, LogStart: 4}, false},
		"refused":          {writer.TrimResult{Code: core.NotOwner}, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := NewWorld(Config{Seed: 1, Agents: agentNames(1), Writer: SimWriter(), Topics: []Topic{{Name: "orders", Partitions: 1, CGSize: 1}}})
			w.watch.l.logs[ref], w.watch.l.starts[ref] = make([]format.Record, 5), 3
			w.operator.Trim("agent-a", ref, 3)
			for call, reply := range w.replies {
				reply(call, "agent-a", tc.res)
			}
			if tc.ok != (len(w.violations) == 0) {
				t.Fatal(w.violations)
			}
			if !tc.ok {
				caught(t, w.violations, "INV-02")
			}
		})
	}
}
