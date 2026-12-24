package sim

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// exhausted runs one agent into its budget while one in four of its writes fails,
// having landed or not, and counts what became of the appends it accepted.
func exhausted(t *testing.T, seed uint64, overcommit bool) (settled, unknown, refused int) {
	t.Helper()
	cfg := Config{
		Seed: seed, Active: 2 * time.Minute, Agents: agentNames(1), Topics: []Topic{{Name: "orders", Partitions: 4, CGSize: 2}},
		Writer: SimWriter(), Producers: 6, Batches: [2]int{20, 30}, Records: [2]int{1, 3}, ValueBytes: [2]int{8, 32},
		Budget: store.Budget{ClassA: 90, ClassB: 400, Reserve: 16}, Overcommit: overcommit,
	}
	cfg.Store.Faults.Rules = []StoreRule{{Kind: LostReply, P: Percent(5), Op: store.OpPut}, {Kind: ErrorBefore, P: Percent(10), Op: store.OpPut}, {Kind: ErrorAfter, P: Percent(10), Op: store.OpPut}}
	w := NewWorld(cfg)
	if r := w.Run(); !r.OK() {
		t.Fatalf("seed %d: %v", seed, r.Violations)
	}
	return w.answers[core.Committed] + w.answers[core.Duplicate], w.answers[core.UnknownResult], w.declined
}

// A budget that runs out leaves no commit in flight undecided, and without
// the rule that makes it so it does.
func TestExhaustionSettlesEveryCommitInFlight(t *testing.T) {
	const seeds = 40
	var settled, refused, undecided int
	for seed := range uint64(seeds) {
		s, u, r := exhausted(t, seed, false)
		if u > 0 {
			t.Fatalf("seed %d: %d appends were accepted and never settled", seed, u)
		}
		settled, refused = settled+s, refused+min(r, 1)
		_, u, _ = exhausted(t, seed, true)
		undecided += u
	}
	if refused < seeds*9/10 || settled < seeds*10 || undecided == 0 {
		t.Fatalf("%d of %d runs reached their budget after %d appends, and overcommitting left %d undecided", refused, seeds, settled, undecided)
	}
	t.Logf("%d appends settled in %d runs, %d of which ran out; overcommitting left %d undecided", settled, seeds, refused, undecided)
}

// Agents keep to the budget as the server does unless a scenario says
// otherwise, and a seed's choice survives being written down.
func TestSettleIsAChoiceOfTheScenario(t *testing.T) {
	const budget = "store:\n  budget: {class_a: 10, class_b: 30, reserve: 2%s}\n"
	never, some := 0, 0
	for seed := range uint64(40) {
		if mustSpec(t, minimal+fmt.Sprintf(budget, ", settle: 0")).Build(seed).Overcommit {
			never++
		}
		sp := mustSpec(t, minimal+fmt.Sprintf(budget, ", settle: 50"))
		cfg, fixed := sp.Build(seed), sp.Fix(seed)
		if cfg.Overcommit {
			some++
		}
		if again := fixed.Build(seed); again.Overcommit != cfg.Overcommit || slices.Contains(cfg.Features(), "store.overcommit") != cfg.Overcommit {
			t.Fatalf("seed %d: overcommit %v, written down %v, features %v", seed, cfg.Overcommit, again.Overcommit, cfg.Features())
		}
	}
	if never != 40 || some < 10 || some > 30 {
		t.Fatalf("settle 0 overcommits in %d of 40 runs, settle 50 in %d", never, some)
	}
}
