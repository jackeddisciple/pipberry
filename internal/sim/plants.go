package sim

import (
	"fmt"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/env"
)

// Plant is a bug a run can turn on, so a campaign can show it finds it and
// a bundle that it replays it.
type Plant struct {
	Name string
	// Zoo is its number in the bug zoo, the twelve protocol mistakes that
	// every campaign tool is measured against. Empty for the others.
	Zoo string
	// Invariant is what the bug breaks first, Scenario one that provokes it.
	Invariant, Scenario string
	About               string
	// Core bugs live in the core and need a build tagged planted.
	Core bool
}

// Bugs planted in the simulator's own parts, which every build has.
const (
	// PlantGCSkipsSlotCheck makes the GC treat an empty intent slot as
	// filled, so it deletes segments a late commit may still reference.
	PlantGCSkipsSlotCheck = "gc-skips-slot-check"
	// PlantOffsetsPastLog has group members commit one offset too many, and
	// agents that take it.
	PlantOffsetsPastLog = "offsets-past-log"
	// PlantAdmitsAnyStore runs on a store with stale reads, and agents that
	// start on it although nobody allowed unsafe.
	PlantAdmitsAnyStore = "admits-any-store"
	// PlantSkipsFailover has agents see others die and leave it at that.
	PlantSkipsFailover = "skips-failover"
)

var plants = []Plant{
	{Name: PlantGCSkipsSlotCheck, Zoo: "BZ-07", Invariant: "INV-10", Scenario: "SC-11", About: "the gc deletes segments whose intent slots are still open"},
	{Name: PlantOffsetsPastLog, Invariant: "INV-14", Scenario: "SC-13", About: "agents take an offset past the end of the log"},
	{Name: PlantAdmitsAnyStore, Invariant: "INV-16", Scenario: "SC-01", About: "agents start on a store whose profile is unsupported"},
	{Name: PlantSkipsFailover, Invariant: "INV-15", Scenario: "SC-05", About: "agents do not take over the groups of a dead agent"},
	corePlant(env.PlantAckOnTimeout, "BZ-01", "INV-01", "SC-03", "a commit that timed out is acknowledged"),
	corePlant(env.PlantRecommitsOnTimeout, "BZ-02", "INV-06", "SC-03", "a commit that timed out is committed again in the next slot"),
	corePlant(env.PlantReusesOffsets, "BZ-03", "INV-02", "SC-04", "a batch that lost its slot keeps the offsets it had there"),
	corePlant(env.PlantWritesBeforeEpoch, "BZ-04", "INV-07", "SC-04", "writes that wait for a takeover are committed ahead of the epoch change"),
	corePlant(env.PlantIgnoresFence, "BZ-05", "INV-07", "SC-04", "a fenced writer moves on to the next slot at its old epoch"),
	corePlant(env.PlantRecoverySkipsProducers, "BZ-06", "INV-11", "SC-12", "recovery drops the checkpoint's producer table"),
	corePlant(env.PlantReadsFromListing, "BZ-08", "INV-04", "SC-03", "a fetch at the head is answered from the newest segment in seg/"),
	corePlant(env.PlantCheckpointSkipsProducers, "BZ-09", "INV-12", "SC-12", "checkpoints leave the producer table out"),
	corePlant(env.PlantTrimsPastEnd, "BZ-10", "INV-02", "SC-11", "a trim may put the log start past the end of the log"),
	corePlant(env.PlantEpochFromMemory, "BZ-11", "INV-13", "SC-04", "a takeover counts on from the last epoch the writer had itself"),
	corePlant(env.PlantSkipsHeadProbe, "BZ-12", "INV-03", "SC-04", "a fresh fetch is answered from a cached head"),
	corePlant(env.PlantOffsetsAtSeal, "", "INV-02", "SC-02", "offsets are assigned before the commit ahead lands"),
	corePlant(env.PlantCacheByOffset, "", "INV-04", "SC-01", "the block cache forgets which segment a block came from"),
	corePlant(env.PlantPartialFetch, "", "INV-05", "SC-01", "a fetch answers before all its blocks arrived"),
	corePlant(env.PlantSkipsDedup, "", "INV-06", "SC-04", "a retried batch is committed again"),
	corePlant(env.PlantLinkAtSeal, "", "INV-08", "SC-02", "a commit links to a head that has moved"),
	corePlant(env.PlantCommitBeforeUpload, "", "INV-09", "SC-02", "a commit does not wait for its segment"),
	corePlant(env.PlantServesUnclaimed, "", "INV-13", "SC-11", "a writer serves at another agent's epoch"),
	corePlant(env.PlantCollectsForOne, "", "INV-10", "SC-11", "the gc deletes a shared segment once its first group is done with it"),
	corePlant(env.PlantPrunesTakeovers, "", "INV-08", "SC-15", "pruning deletes epoch changes like any other record"),
	corePlant(env.PlantPrunesInline, "", "INV-10", "SC-15", "pruning deletes records that hold live data inline"),
	corePlant(env.PlantTrustsMissing, "", "INV-11", "SC-15", "a pruned record is taken for the end of the chain"),
	corePlant(env.PlantTrustsSlot, "", "INV-12", "SC-15", "a takeover that landed in a pruned slot is believed"),
	corePlant(env.PlantForgetsRetry, "", "INV-15", "SC-03", "a commit that timed out is never looked at again"),
}

func corePlant(p env.Plant, zoo, inv, sc, about string) Plant {
	return Plant{Name: string(p), Zoo: zoo, Invariant: inv, Scenario: sc, About: about, Core: true}
}

// AllPlants lists every planted bug, in this build or not.
func AllPlants() []Plant { return slices.Clone(plants) }

// Plants names the planted bugs this build can turn on.
func Plants() []string {
	var out []string
	for _, p := range plants {
		if !p.Core || env.PlantsBuilt {
			out = append(out, p.Name)
		}
	}
	return out
}

// CheckPlant says why a run cannot turn name on. Empty means no plant.
func CheckPlant(name string) error {
	if name == "" || slices.Contains(Plants(), name) {
		return nil
	}
	if slices.ContainsFunc(plants, func(p Plant) bool { return p.Name == name }) {
		return fmt.Errorf("plant %s is a core bug: build with -tags planted", name)
	}
	return fmt.Errorf("unknown plant %q, want one of %s", name, strings.Join(Plants(), ", "))
}
