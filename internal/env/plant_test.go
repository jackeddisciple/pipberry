package env

import "testing"

type plantedEnv struct {
	Env
	plant Plant
}

func (e plantedEnv) Planted(p Plant) bool { return p == e.plant }

// An ordinary build must not be able to turn a planted bug on at all.
func TestPlantedNeedsATaggedBuildAndASimulatedEnv(t *testing.T) {
	e := plantedEnv{Env: NewManual(1), plant: PlantAckOnTimeout}
	if got := Planted(e, PlantAckOnTimeout); got != PlantsBuilt {
		t.Fatalf("planted %v in a build with plants %v", got, PlantsBuilt)
	}
	if Planted(e, PlantSkipsDedup) || Planted(NewManual(1), PlantAckOnTimeout) {
		t.Fatal("a plant is on that nobody turned on")
	}
}
