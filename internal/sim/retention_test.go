package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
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
			missing := func() string {
				for _, k := range core.SortedKeys(counts) {
					if counts[k] == 0 && (name != "size" || k != " part=events-0/") {
						return k
					}
				}
				return ""
			}
			for seed := range uint64(40) {
				if seed >= seeds(t, 40) && missing() == "" {
					break
				}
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
			if k := missing(); k != "" {
				t.Errorf("no %q in any run: %v", k, counts)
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
	// The clock jumped back before the newest commits, so these are the old
	// ones, and only size lets go of what came before.
	size := func(from int) (n int64) {
		for _, c := range g.recs {
			for _, e := range c.Entries {
				for _, b := range e.Blocks {
					if e.Ref() == ref && e.Offsets.First >= ends[from] {
						n += int64(b.Range.Length)
					}
				}
			}
		}
		return n
	}
	newest := len(ends) - 1
	for _, c := range g.recs {
		for _, e := range c.Entries {
			if e.Ref() == ref {
				c.CreatedMs = wall - 100
			}
			if e.Ref() == ref && e.Offsets.Last+1 >= ends[newest-1] {
				c.CreatedMs = wall - 5000
			}
		}
	}
	for name, tc := range map[string]struct {
		p  reader.Retain
		at int
		ok bool
	}{
		"size, then age":         {reader.Retain{Ms: 4000, Bytes: size(newest - 2)}, newest, true},
		"a young one in between": {reader.Retain{Ms: 4000, Bytes: size(newest-2) + 1<<30}, newest, false},
		"young, and age alone":   {reader.Retain{Ms: 4000}, newest, false},
	} {
		w.violations = nil
		w.watch.retained("agent-a", wall, tc.p, trim(ends[tc.at]))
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

func TestOldRecordsThatStayAreCaught(t *testing.T) {
	w, _ := checked(t)
	cg := busiest(w)
	g := w.watch.l.groups[cg]
	wall := g.recs[len(g.recs)-1].CreatedMs + 60_000
	w.s.now += time.Minute
	for name, tc := range map[string]struct {
		p    reader.Retain
		goes bool
	}{
		"old":            {reader.Retain{Ms: 20_000}, true},
		"young":          {reader.Retain{Ms: 3_600_000}, false},
		"too big":        {reader.Retain{Bytes: 1}, true},
		"small":          {reader.Retain{Bytes: 1 << 40}, false},
		"nobody minds":   {reader.Retain{}, false},
		"big but young":  {reader.Retain{Ms: 3_600_000, Bytes: 1}, true},
		"old and little": {reader.Retain{Ms: 20_000, Bytes: 1 << 40}, true},
	} {
		w.violations = nil
		due := w.watch.due(cg, wall, tc.p)
		w.watch.kept("agent-a", tc.p, due, due)
		if len(w.violations) != 0 || (len(due) > 0) != tc.goes {
			t.Fatalf("%s: %+v is due, %v", name, due, w.violations)
		}
		w.watch.kept("agent-a", tc.p, due, nil)
		if tc.goes {
			caught(t, w.violations, "INV-02")
		}
	}
	// What landed only now may be stamped long before.
	at := w.watch.at[cg]
	for i := range at {
		at[i] = w.s.now
	}
	if due := w.watch.due(cg, wall, reader.Retain{Ms: 20_000}); len(due) != 0 {
		t.Fatalf("%+v", due)
	}
}
