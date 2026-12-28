package campaign

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func TestCoverageCountsSeedsAndStrikes(t *testing.T) {
	sc, _ := sim.Lookup("swarm")
	rep, err := Execute(context.Background(), Plan{Scenarios: []sim.Scenario{sc}, Seeds: 40, Shards: 1, Parallel: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Coverage{}
	for seed := range uint64(40) {
		r := sc.Run(seed)
		for _, f := range r.Features {
			c := want[f]
			want[f] = Coverage{Feature: f, Seeds: c.Seeds + 1, Times: c.Times + r.Struck[f]}
		}
	}
	if len(rep.Coverage) != len(want) || !slices.IsSortedFunc(rep.Coverage, func(a, b Coverage) int { return strings.Compare(a.Feature, b.Feature) }) {
		t.Fatalf("%d of %d features, or out of order", len(rep.Coverage), len(want))
	}
	for _, c := range rep.Coverage {
		if c != want[c.Feature] {
			t.Errorf("%+v, not %+v", c, want[c.Feature])
		}
	}
}

// release writes the reports of a small campaign in two shards, and of one
// with bigger groups, as those of version.
func release(t *testing.T, dir, version string, change func(name string, r *Report)) {
	t.Helper()
	swarm, _ := sim.Lookup("swarm")
	grouped, err := swarm.Grouped(4)
	if err != nil {
		t.Fatal(err)
	}
	build := bundle.Build{Commit: "0123456789abcdef0123456789abcdef01234567", Go: "go1.27.5", Sim: version}
	for name, p := range map[string]Plan{
		"swarm-1": {Scenarios: []sim.Scenario{swarm}, Seeds: 40, Shards: 2, Shard: 0},
		"swarm-2": {Scenarios: []sim.Scenario{swarm}, Seeds: 40, Shards: 2, Shard: 1},
		"groups":  {Scenarios: []sim.Scenario{grouped}, Seeds: 10, Shards: 1, Changes: "--cg-size 4"},
	} {
		p.Parallel, p.Build = 4, build
		r, err := Execute(context.Background(), p, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Machine, r.Seconds = Machine{OS: "linux", Arch: "amd64", CPUs: 4, GOMAXPROCS: 4, Go: "go1.27.5", CI: true}, 1800
		if change != nil {
			change(name, r)
		}
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		at := filepath.Join(dir, version, name+".json")
		if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(at, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func page(t *testing.T, dir string) (string, error) {
	t.Helper()
	rs, err := ReadReleases(dir)
	if err != nil {
		return "", err
	}
	return Doc(rs), nil
}

func TestThePageAddsUpEveryShard(t *testing.T) {
	dir := t.TempDir()
	release(t, dir, "0.1.9", nil)
	release(t, dir, "0.1.10", nil)
	got, err := page(t, dir)
	if err != nil {
		t.Fatal(err)
	}
	newest, before, ok := strings.Cut(got, "\n## Earlier releases\n")
	if !ok || !strings.Contains(newest, "\n## 0.1.10\n") || strings.Contains(newest, "0.1.9") || !strings.Contains(before, "| 0.1.9 |") {
		t.Errorf("0.1.10 is newer than 0.1.9:\n%s", got)
	}
	for _, want := range []string{
		"**No seed of 50 broke an invariant**",
		"| SC-14 swarm | 40 | 0 |",
		"| SC-14 swarm, `--cg-size 4` | 10 | 0 |",
		"| `net.drop` |",
		"[`0123456`](https://github.com/jackeddisciple/pipberry/commit/0123456789abcdef0123456789abcdef01234567)",
		"pipberry sim campaign --scenario SC-14 --seeds 40 --shard 2/2 --expect-digest ",
		"pipberry sim campaign --scenario SC-14 --seeds 10 --cg-size 4 --expect-digest ",
	} {
		if !strings.Contains(newest, want) {
			t.Errorf("no %q in\n%s", want, newest)
		}
	}
}

func TestThePageSaysWhatFailedAndWhatIsMissing(t *testing.T) {
	dir := t.TempDir()
	release(t, dir, "0.1.9", func(name string, r *Report) {
		if name == "swarm-2" {
			r.Failed, r.Scenarios[0].Failed = 1, 1
			r.Failures = []Failure{{Scenario: "SC-14", Seed: 77, Invariant: "INV-08", Detail: "a gap"}}
		}
	})
	if err := os.Remove(filepath.Join(dir, "0.1.9", "swarm-1.json")); err != nil {
		t.Fatal(err)
	}
	got, err := page(t, dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"**1 seed of 30 failed**", "| SC-14 swarm | 20 of 40 | 1 |", "- SC-14 seed 77: INV-08 a gap"} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, "No seed") {
		t.Errorf("claims too much:\n%s", got)
	}
}

func TestReportsThatDoNotBelongTogetherAreRefused(t *testing.T) {
	for name, change := range map[string]func(string, *Report){
		"another commit":       func(n string, r *Report) { r.Build.Commit = "f" + n + r.Build.Commit[8:] },
		"uncommitted changes":  func(_ string, r *Report) { r.Build.Dirty = true },
		"a planted bug":        func(_ string, r *Report) { r.Plan.Plant = "ack-on-timeout" },
		"the same shard twice": func(_ string, r *Report) { r.Plan.Shard, r.Plan.Seeds, r.Plan.Changes = "1/2", 40, "" },
	} {
		dir := t.TempDir()
		release(t, dir, "0.1.9", change)
		if _, err := page(t, dir); err == nil {
			t.Errorf("%s: a page was made of it", name)
		}
	}
	if _, err := ReadReleases(t.TempDir()); err == nil {
		t.Error("a page was made of nothing")
	}
}
