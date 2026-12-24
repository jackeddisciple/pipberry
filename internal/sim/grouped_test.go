package sim

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
)

var groupSizes = []int{1, 4, 16}

func grouped(t *testing.T, sc Scenario, n int) Scenario {
	t.Helper()
	out, err := sc.Grouped(n)
	if err != nil {
		t.Fatalf("%s in groups of %d: %v", sc.ID, n, err)
	}
	return out
}

func groupsOf(t Topic) uint32 { return (t.Partitions + t.CGSize - 1) / t.CGSize }

// A seed means the same at every group size: as many groups, and the same
// clients, faults and chaos.
func TestGroupedChangesNothingButTheGroups(t *testing.T) {
	for _, sc := range Scenarios() {
		for _, n := range groupSizes {
			g := grouped(t, sc, n)
			if again := grouped(t, g, n); !bytes.Equal(again.Source, g.Source) {
				t.Errorf("%s: grouping twice changes it", sc.ID)
			}
			for seed := range uint64(30) {
				was, got := sc.Build(seed), g.Build(seed)
				for i, at := range got.Topics {
					if want := min(groupsOf(was.Topics[i]), uint32(64/n)); at.CGSize != uint32(n) || at.Partitions != want*uint32(n) {
						t.Fatalf("%s seed %d: %+v became %+v", sc.ID, seed, was.Topics[i], at)
					}
				}
				if was.Admin.On() && got.Admin.CGSize != n {
					t.Fatalf("%s seed %d: the admin makes groups of %d", sc.ID, seed, got.Admin.CGSize)
				}
				got.Topics, got.Admin.CGSize = was.Topics, was.Admin.CGSize
				if !reflect.DeepEqual(got, was) {
					t.Fatalf("%s seed %d: more than the groups changed\n%+v\n%+v", sc.ID, seed, got, was)
				}
				if fixed := reparse(t, g.Spec.Fix(seed)); !reflect.DeepEqual(fixed.Build(seed).Topics, g.Build(seed).Topics) {
					t.Fatalf("%s seed %d: fixing it changes the topics\n%s", sc.ID, seed, fixed.YAML())
				}
			}
		}
	}
	sc, _ := Lookup("SC-01")
	for _, n := range []int{-1, 0, 17} {
		if _, err := sc.Grouped(n); err == nil {
			t.Errorf("groups of %d are fine", n)
		}
	}
}

// Every scenario is clean at every group size, and the groups are used:
// commits carry several partitions wherever there are several.
func TestScenariosAreCleanAtEveryGroupSize(t *testing.T) {
	for _, n := range groupSizes {
		widest := 0
		for _, sc := range Scenarios() {
			g := grouped(t, sc, n)
			for seed := range seeds(t, 40) {
				w := NewWorld(g.Build(seed))
				res := w.Run()
				if !res.OK() {
					t.Errorf("%s seed %d in groups of %d: %v", sc.ID, seed, n, res.Violations)
				}
				for _, log := range w.watch.l.groups {
					for _, rec := range log.recs {
						if rec.Kind == format.KindAppend {
							widest = max(widest, len(rec.Entries))
						}
					}
				}
			}
		}
		if want := map[int]int{1: 1, 4: 4, 16: 8}[n]; widest < want || widest > n {
			t.Errorf("the widest commit of groups of %d holds %d partitions, want at least %d", n, widest, want)
		}
	}
}
