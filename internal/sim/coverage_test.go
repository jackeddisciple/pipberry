package sim

import (
	"slices"
	"strings"
	"testing"
)

func TestWhatStruckARunWasOnInIt(t *testing.T) {
	sc, _ := Lookup("swarm")
	total := map[string]int{}
	for seed := range uint64(120) {
		r := sc.Run(seed)
		faults := 0
		for feature, n := range r.Struck {
			if !slices.Contains(r.Features, feature) {
				t.Errorf("seed %d: %s struck %d times and was not on", seed, feature, n)
			}
			if strings.HasPrefix(feature, "store.") {
				faults += n
			}
			total[feature] += n
		}
		if faults != r.Faults {
			t.Errorf("seed %d: %d store faults, %d by kind", seed, r.Faults, faults)
		}
	}
	for _, feature := range []string{
		"store.lost_reply", "store.delayed_apply", "store.error_before", "store.error_after", "store.conflict_before", "store.conflict_after",
		"store.hang", "store.corrupt", "store.outage_fail", "store.outage_hang", "store.burst", "net.drop", "net.dup", "net.reorder",
		"chaos.disrupt", "chaos.split_brain", "chaos.pause", "chaos.clocks", "chaos.slow", "chaos.deaths", "workload.groups", "workload.rate_change",
	} {
		if total[feature] == 0 {
			t.Errorf("%s never struck", feature)
		}
	}
}
