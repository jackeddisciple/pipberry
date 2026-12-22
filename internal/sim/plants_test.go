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

// Each planted bug trips the invariant it breaks. The core's need a build
// tagged planted: make test-planted.
func TestPlantedBugsTripTheirInvariants(t *testing.T) {
	for _, p := range AllPlants() {
		if !slices.Contains(Plants(), p.Name) {
			continue
		}
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			sc, _ := Lookup(p.Scenario)
			for seed := range uint64(60) {
				cfg := sc.Build(seed)
				cfg.Plant = p.Name
				r := NewWorld(cfg).Run()
				if slices.ContainsFunc(r.Violations, func(v Violation) bool { return v.Invariant == p.Invariant }) {
					return
				}
			}
			t.Fatalf("60 seeds of %s and no %s", p.Scenario, p.Invariant)
		})
	}
}
