package check

import (
	"fmt"
	"slices"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// Every scenario's histories are linearizable, and checked in full within
// the budget: nothing is left inconclusive.
func TestScenarioHistoriesAreLinearizableWithinBudget(t *testing.T) {
	// Campaigns judge a thousand seeds of each the same way.
	n := uint64(12)
	if testing.Short() {
		n = 4
	}
	for _, sc := range sim.Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			ops := 0
			for seed := range n {
				r, rep := Run(sim.NewWorld(sc.Build(seed)))
				if !r.OK() || rep.Inconclusive() != 0 {
					t.Fatalf("seed %d: %v, %d inconclusive", seed, r.Violations, rep.Inconclusive())
				}
				for _, p := range rep.Partitions {
					if p.Verdict != linear.Linearizable || p.Checked != p.Ops {
						t.Fatalf("seed %d: %+v", seed, p)
					}
					ops += p.Ops
				}
			}
			if ops == 0 {
				t.Fatal("no operations to check")
			}
		})
	}
}

// Every invariant has a planted bug that trips it.
func TestEveryInvariantHasAPlantedBug(t *testing.T) {
	var have []string
	for _, p := range sim.AllPlants() {
		have = append(have, p.Invariant)
	}
	for i := 1; i <= 16; i++ {
		if inv := fmt.Sprintf("INV-%02d", i); !slices.Contains(have, inv) {
			t.Errorf("no planted bug breaks %s", inv)
		}
	}
}

// Bugs only a history shows. The simulator's tests hold the rest.
func TestPlantedBugsBreakTheirHistories(t *testing.T) {
	for _, p := range sim.AllPlants() {
		if p.Invariant != "INV-03" || !slices.Contains(sim.Plants(), p.Name) {
			continue
		}
		t.Run(p.Name, func(t *testing.T) {
			sc, _ := sim.Lookup(p.Scenario)
			for seed := range uint64(60) {
				cfg := sc.Build(seed)
				cfg.Plant = p.Name
				if r, _ := Run(sim.NewWorld(cfg)); !r.OK() {
					if v := r.Violations[0]; v.Invariant != p.Invariant || v.Event >= r.Events || v.Event == 0 {
						t.Fatalf("seed %d: %+v", seed, v)
					}
					return
				}
			}
			t.Fatalf("60 seeds of %s and no %s", p.Scenario, p.Invariant)
		})
	}
}
