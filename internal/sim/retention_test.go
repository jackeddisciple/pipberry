package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func retentionWorld(seed uint64, r RetentionConfig) Config {
	cfg := operatorWorld(seed, "")
	cfg.Retention = r
	cfg.Admin = AdminConfig{Every: [2]time.Duration{time.Second, 3 * time.Second}, Topics: 1, Partitions: [2]int{1, 2}, Grow: [2]int{1, 1}, Batches: [2]int{5, 15}, Retention: [2]time.Duration{time.Second, 10 * time.Second}}
	return cfg
}

// Owners trim by age and by size while agents crash, groups move and the
// GC runs: only what the policy lets go of is ever trimmed.
func TestOwnersEnforceRetention(t *testing.T) {
	for name, r := range map[string]RetentionConfig{
		"age":  {Every: 500 * time.Millisecond, Age: 2 * time.Second},
		"size": {Every: 500 * time.Millisecond, Bytes: 2000},
		"both": {Every: 500 * time.Millisecond, Age: 5 * time.Second, Bytes: 5000},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			counts := map[string]int{" kind=trim ": 0, " retention ": 0, " part=orders/": 0, " part=events-0/": 0, " client.skip ": 0}
			for seed := range seeds(t, 40) {
				res := NewWorld(retentionWorld(seed, r)).Run()
				if !res.OK() {
					t.Fatalf("seed %d: %v", seed, res.Violations)
				}
				for _, line := range strings.Split(res.Trace, "\n") {
					for k := range counts {
						if strings.Contains(line, k) && (!strings.Contains(k, "part=") || strings.Contains(line, " retention ")) {
							counts[k]++
						}
					}
				}
			}
			for k, n := range counts {
				if n == 0 && (name != "size" || k != " part=events-0/") {
					t.Errorf("no %q in any run: %v", k, counts)
				}
			}
		})
	}
}

func TestTrimsNobodyAskedForAreCaught(t *testing.T) {
	w, _ := checked(t)
	cg := busiest(w)
	g := w.watch.l.groups[cg]
	var ref format.PartitionRef
	var ends []uint64
	for _, c := range g.recs {
		for _, e := range c.Entries {
			if ref == (format.PartitionRef{}) {
				ref = e.Ref()
			}
			if e.Ref() == ref {
				ends = append(ends, e.Offsets.Last+1)
			}
		}
	}
	if len(ends) < 3 {
		t.Fatalf("only %d commits", len(ends))
	}
	trim := func(at uint64) []format.Trim {
		return []format.Trim{{Topic: ref.Topic, Partition: ref.Partition, LogStart: at}}
	}
	wall := g.recs[len(g.recs)-1].CreatedMs + 1000
	for name, tc := range map[string]struct {
		p     reader.Retain
		trims []format.Trim
		ok    bool
	}{
		"all of it is old":         {reader.Retain{Ms: 999}, trim(ends[len(ends)-1]), true},
		"some of it is young":      {reader.Retain{Ms: 1001}, trim(ends[len(ends)-1]), false},
		"too much for the size":    {reader.Retain{Bytes: 1}, trim(ends[len(ends)-2]), true},
		"the newest goes for size": {reader.Retain{Bytes: 1}, trim(ends[len(ends)-1]), false},
		"it fits":                  {reader.Retain{Bytes: 1 << 40}, trim(ends[0]), false},
		"within a commit":          {reader.Retain{Ms: 999}, trim(ends[0] - 1), false},
		"no policy":                {reader.Retain{}, trim(ends[0]), false},
	} {
		w.violations = nil
		w.watch.retained("agent-a", wall, tc.p, tc.trims)
		if got := len(w.violations) == 0; got != tc.ok {
			t.Errorf("%s: %v", name, w.violations)
		}
	}
	w.violations = nil
	w.watch.allowed[ref] = ends[0]
	w.watch.trimmed(&format.Commit{CG: cg, Gen: 9, Trims: trim(ends[0])})
	if len(w.violations) != 0 {
		t.Fatalf("a trim that was asked for: %v", w.violations)
	}
	w.watch.trimmed(&format.Commit{CG: cg, Gen: 9, Trims: trim(ends[1])})
	caught(t, w.violations, "INV-02")
}
