package zoo

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

var build = bundle.Build{Commit: "test", Go: "test", Sim: "test"}

func pick(t *testing.T, names ...string) []sim.Plant {
	t.Helper()
	var out []sim.Plant
	for _, p := range sim.AllPlants() {
		if slices.Contains(names, p.Name) {
			out = append(out, p)
		}
	}
	if len(out) != len(names) {
		t.Fatalf("found %d of %v", len(out), names)
	}
	return out
}

func run(t *testing.T, o Options) *Report {
	t.Helper()
	o.Build = build
	rep, err := Run(context.Background(), o, nil)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func TestTheZooHoldsTwelveBugs(t *testing.T) {
	var ids []string
	for _, p := range Bugs() {
		ids = append(ids, p.Zoo)
	}
	want := []string{"BZ-01", "BZ-02", "BZ-03", "BZ-04", "BZ-05", "BZ-06", "BZ-07", "BZ-08", "BZ-09", "BZ-10", "BZ-11", "BZ-12"}
	if !slices.Equal(ids, want) {
		t.Fatalf("%v", ids)
	}
	if n := len(Bugs()) + len(Others()); n != len(sim.AllPlants()) {
		t.Fatalf("%d of %d planted bugs", n, len(sim.AllPlants()))
	}
}

func TestCountTurnsRunsIntoTrials(t *testing.T) {
	for name, tc := range map[string]struct {
		runs   string // x the bug's invariant, o another, . clean
		trials int
		limit  int
		gaps   []int
		missed int
		seeds  int
		failed int
		done   bool
	}{
		"every seed":            {"xxxxx", 3, 10, []int{1, 1, 1}, 0, 3, 3, true},
		"gaps":                  {"..x.x...x..", 3, 10, []int{3, 2, 4}, 0, 9, 3, true},
		"another one first":     {"oox.x", 2, 10, []int{3, 2}, 0, 5, 4, true},
		"past the limit":        {".....x..", 2, 4, []int{4, 2}, 1, 6, 1, true},
		"more seeds are needed": {"..x..", 2, 10, []int{3}, 0, 5, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := counter{trials: tc.trials, limit: tc.limit}
			for i, r := range tc.runs {
				if c.done() {
					break
				}
				c.add(uint64(i+1), r != '.', r == 'x')
			}
			if !slices.Equal(c.gaps, tc.gaps) || c.missed != tc.missed || c.seeds != tc.seeds || c.failed != tc.failed || c.done() != tc.done {
				t.Fatalf("%+v", c)
			}
		})
	}
}

func TestMedianCountsAMissAsWorseThanAnything(t *testing.T) {
	for _, tc := range []struct {
		gaps   []int
		missed int
		median int
		ok     bool
	}{
		{[]int{5, 1, 3}, 0, 3, true},
		{[]int{5, 1, 10}, 1, 5, true},
		{[]int{10, 1, 10}, 2, 10, false},
		{nil, 0, 0, false},
	} {
		if m, ok := median(tc.gaps, tc.missed); m != tc.median || ok != tc.ok {
			t.Errorf("%v with %d missed: %d %v", tc.gaps, tc.missed, m, ok)
		}
	}
}

func TestResultsDoNotDependOnParallelism(t *testing.T) {
	bugs := pick(t, sim.PlantGCSkipsSlotCheck, sim.PlantOffsetsPastLog)
	one := run(t, Options{Bugs: bugs, Trials: 5, Limit: 100, From: 1, Parallel: 1})
	many := run(t, Options{Bugs: bugs, Trials: 5, Limit: 100, From: 1, Parallel: 6})
	var a, b bytes.Buffer
	one.WriteDoc(&a)
	many.WriteDoc(&b)
	if a.String() != b.String() {
		t.Fatalf("%s\n%s", a.String(), b.String())
	}
	if len(one.Results) != 2 || !one.OK() {
		t.Fatalf("%+v", one)
	}
}

func TestACounterexampleIsSavedAndReplays(t *testing.T) {
	dir := t.TempDir()
	rep := run(t, Options{Bugs: pick(t, sim.PlantOffsetsPastLog), Trials: 1, Limit: 100, From: 1, Parallel: 4, Out: dir})
	r := rep.Results[0]
	if r.Bundle != filepath.Join(dir, sim.PlantOffsetsPastLog) || r.After.Events*10 > r.Before.Events {
		t.Fatalf("%+v", r)
	}
	b, err := bundle.Read(r.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	o, err := bundle.Replay(b, "", build, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Check(b.Manifest); err != nil {
		t.Fatal(err)
	}
	var doc bytes.Buffer
	rep.WriteDoc(&doc)
	for _, page := range []string{"offsets-past-log", "offsets-past-log-side-by-side"} {
		if !strings.Contains(doc.String(), "](https://jackeddisciple.github.io/pipberry/counterexamples/"+page+".html)") {
			t.Errorf("the page does not lead to %s:\n%s", page, &doc)
		}
	}
	// Measuring again replaces it.
	run(t, Options{Bugs: pick(t, sim.PlantOffsetsPastLog), Trials: 1, Limit: 100, From: 1, Parallel: 4, Out: dir})
}

// What the page leads to is in the repository, and still breaks what it is
// there to break, event by event as it was recorded. All but a few need a
// build tagged planted.
func TestPlantedCounterexamplesStillFail(t *testing.T) {
	root := filepath.Join("..", "..", "testdata", "zoo")
	for _, p := range sim.AllPlants() {
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			b, err := bundle.Read(filepath.Join(root, p.Name))
			if err != nil {
				t.Fatalf("%v: run make zoo", err)
			}
			if m := b.Manifest; m.Plant != p.Name || m.Violation.Invariant != p.Invariant || m.Minimized == nil {
				t.Fatalf("a bundle of %q that breaks %s", m.Plant, m.Violation.Invariant)
			}
			o, err := bundle.Replay(b, "", build, true)
			if sim.CheckPlant(p.Name) != nil {
				if err == nil || !strings.Contains(err.Error(), "-tags planted") {
					t.Errorf("replayed by a build that does not have the bug: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := o.Check(b.Manifest); err != nil {
				t.Errorf("%v: run make zoo", err)
			} else if !o.HashMatch {
				t.Errorf("another run than the one recorded, trace %s: run make zoo", o.Result.TraceHash)
			}
		})
	}
	dirs, err := os.ReadDir(root)
	if err != nil || len(dirs) != len(sim.AllPlants()) {
		t.Errorf("%d counterexamples of %d bugs, %v", len(dirs), len(sim.AllPlants()), err)
	}
}

// A bug nothing catches is a result, not an error.
func TestABugThatIsNeverCaughtFails(t *testing.T) {
	p := pick(t, sim.PlantOffsetsPastLog)[0]
	p.Scenario = "SC-01" // nobody commits offsets there
	rep := run(t, Options{Bugs: []sim.Plant{p}, Trials: 2, Limit: 6, From: 1, Parallel: 4})
	if r := rep.Results[0]; rep.OK() || r.OK || r.Missed != 2 || r.Seeds != 12 || r.First != 0 {
		t.Fatalf("%+v", r)
	}
	var doc bytes.Buffer
	rep.WriteDoc(&doc)
	if !strings.Contains(doc.String(), "not caught") {
		t.Fatal(doc.String())
	}
}

func TestOptionsAreChecked(t *testing.T) {
	bugs := pick(t, sim.PlantOffsetsPastLog)
	for name, o := range map[string]Options{
		"no bugs":     {Trials: 1, Limit: 1, Parallel: 1},
		"no trials":   {Bugs: bugs, Limit: 1, Parallel: 1},
		"no limit":    {Bugs: bugs, Trials: 1, Parallel: 1},
		"no workers":  {Bugs: bugs, Trials: 1, Limit: 1},
		"no scenario": {Bugs: []sim.Plant{{Name: sim.PlantOffsetsPastLog, Scenario: "SC-99"}}, Trials: 1, Limit: 1, Parallel: 1},
		"no plant":    {Bugs: []sim.Plant{{Name: "gremlin", Scenario: "SC-01"}}, Trials: 1, Limit: 1, Parallel: 1},
	} {
		if _, err := Run(context.Background(), o, nil); err == nil {
			t.Errorf("%s was fine", name)
		}
	}
}

// The published page has a row for every bug there is, on the scenario and
// invariant it is aimed at now.
func TestThePublishedPageCoversEveryBug(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "evidence", "bug-zoo.md"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(raw), "\n")
	for _, p := range sim.AllPlants() {
		if !slices.ContainsFunc(lines, func(l string) bool {
			return strings.HasPrefix(l, "| "+p.Zoo) && strings.Contains(l, "`"+p.Name+"`") && strings.Contains(l, "| "+p.Invariant+" | "+p.Scenario+" |")
		}) {
			t.Errorf("%s %s has no row: run make zoo", p.Zoo, p.Name)
		}
		for _, page := range []string{p.Name, p.Name + "-side-by-side"} {
			if !strings.Contains(string(raw), "/counterexamples/"+page+".html)") {
				t.Errorf("no link to the page %s: run make zoo", page)
			}
		}
	}
	if strings.Contains(string(raw), "not caught") {
		t.Error("the page says a bug was not caught")
	}
}

func TestPick(t *testing.T) {
	got, err := Pick([]string{"BZ-07", sim.PlantOffsetsPastLog})
	if err != nil || len(got) != 2 || got[0].Name != sim.PlantGCSkipsSlotCheck || got[1].Name != sim.PlantOffsetsPastLog {
		t.Fatalf("%+v %v", got, err)
	}
	if all, err := Pick([]string{"all"}); err != nil || len(all) != len(sim.AllPlants()) {
		t.Fatalf("%d %v", len(all), err)
	}
	for _, bad := range []string{"", "BZ-13", "gremlin"} {
		if _, err := Pick([]string{bad}); err == nil {
			t.Errorf("%q was picked", bad)
		}
	}
}
