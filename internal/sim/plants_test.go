package sim

import (
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func TestPlantsNameTheirInvariantAndScenario(t *testing.T) {
	seen := map[string]bool{}
	for _, p := range AllPlants() {
		if _, ok := Lookup(p.Scenario); !ok || !invariantRE.MatchString(p.Invariant) || p.About == "" || seen[p.Name] {
			t.Errorf("%+v", p)
		}
		seen[p.Name] = true
		if err := CheckPlant(p.Name); (err == nil) != (!p.Core || env.PlantsBuilt) {
			t.Errorf("%s: %v in a build with plants %v", p.Name, err, env.PlantsBuilt)
		} else if err != nil && !strings.Contains(err.Error(), "-tags planted") {
			t.Errorf("%s: %v", p.Name, err)
		}
	}
	if CheckPlant("") != nil || CheckPlant("gremlin") == nil {
		t.Error("no plant is fine and an unknown one is not")
	}
}

// atEnd are the invariants only a finished run can judge.
var atEnd = []string{"INV-15"}

// Each planted bug trips the invariant it breaks, before anything else and
// while the run goes on. The core's need a build tagged planted: make
// test-planted.
func TestPlantedBugsTripTheirInvariants(t *testing.T) {
	for _, p := range AllPlants() {
		// Only a history shows INV-03: internal/check tests its plant.
		if !slices.Contains(Plants(), p.Name) || p.Invariant == "INV-03" {
			continue
		}
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			sc, _ := Lookup(p.Scenario)
			for seed := range uint64(60) {
				cfg := sc.Build(seed)
				cfg.Plant = p.Name
				r := NewWorld(cfg).Run()
				if len(r.Violations) == 0 || r.Violations[0].Invariant != p.Invariant {
					continue
				}
				if v := r.Violations[0]; v.Event >= r.Events && !slices.Contains(atEnd, p.Invariant) {
					t.Fatalf("seed %d: %s found only when the run ended, at event %d", seed, v.Invariant, v.Event)
				}
				return
			}
			t.Fatalf("60 seeds of %s and no %s", p.Scenario, p.Invariant)
		})
	}
}
