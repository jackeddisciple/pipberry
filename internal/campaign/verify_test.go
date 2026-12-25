package campaign

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func sampled(p Plan) map[string]int {
	out := map[string]int{}
	for i := range p.Shards {
		q := p
		q.Shard = i
		for _, u := range q.Units() {
			if q.verifies(u) {
				out[p.Scenarios[u.Scenario].ID]++
			}
		}
	}
	return out
}

// A sample that shares a factor with the number of scenarios would miss
// most of them if it just took every n-th unit.
func TestEveryScenarioIsSampled(t *testing.T) {
	scs := sim.Scenarios()
	for _, every := range []int{1, 2, 7, 10, 14, 28} {
		for _, shards := range []int{1, 4} {
			p := Plan{Scenarios: scs, Seeds: 56 * len(scs), From: 20261222_00000, Shards: shards, Parallel: 1, Verify: every}
			got := sampled(p)
			for _, sc := range scs {
				if n := got[sc.ID]; n < 56/every || n > (55+every)/every {
					t.Errorf("every %d in %d shards: %s is sampled %d times", every, shards, sc.ID, n)
				}
			}
		}
	}
	if got := sampled(Plan{Scenarios: scs, Seeds: 100, Shards: 1}); len(got) != 0 {
		t.Errorf("sampled without being asked: %v", got)
	}
}

// The verifier warns of what pruning left behind, such as a create that came
// after its slot was emptied. The simulator knows what that is, and nothing
// else is expected.
func TestWhatPruningLeftBehindIsNoDamage(t *testing.T) {
	sc, _ := sim.Lookup("SC-15")
	var mu sync.Mutex
	left, seeds := 0, 24
	for _, extra := range []uint64{0, 1} {
		p := Plan{Scenarios: []sim.Scenario{sc}, Seeds: seeds, Shards: 1, Parallel: 4, Verify: 1, Audit: func(_ context.Context, w *sim.World) (out []audit.Finding, _ error) {
			mu.Lock()
			defer mu.Unlock()
			for gen := range uint64(500) {
				if w.LeftBehind("orders.g0", gen) {
					left++
					out = append(out, audit.Finding{Code: "V-18", Severity: "warning", CG: "orders.g0", Gen: gen + extra*1000})
				}
			}
			return out, nil
		}}
		rep, err := Execute(context.Background(), p, nil)
		if err != nil {
			t.Fatal(err)
		}
		if left == 0 || rep.Verified != seeds || (rep.Failed != 0) != (extra != 0) {
			t.Fatalf("%d left behind, %+v", left, rep)
		}
	}
}

func TestWhatOnlyTheVerifierSeesFailsTheCampaign(t *testing.T) {
	sc, _ := sim.Lookup("SC-03")
	dir := t.TempDir()
	plain := Plan{Scenarios: []sim.Scenario{sc}, Seeds: 6, Shards: 1, Parallel: 3, Bundles: dir}
	want, err := Execute(context.Background(), plain, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := plain
	p.Changes = "--latency minio --cg-size 4"
	var mu sync.Mutex
	seen := 0
	p.Verify, p.Audit = 2, func(_ context.Context, w *sim.World) ([]audit.Finding, error) {
		mu.Lock()
		defer mu.Unlock()
		seen++
		if w.Config().Seed != 4 {
			return nil, nil
		}
		return []audit.Finding{{Code: "V-08", Severity: "error", CG: "orders.g0", Gen: 7, Message: "a hole"}, {Code: "V-13", Severity: "error"}}, nil
	}
	rep, err := Execute(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if seen != 3 || rep.Verified != 3 || rep.Failed != 1 || len(rep.Failures) != 1 || rep.Scenarios[0].Failed != 1 {
		t.Fatalf("%d audits, %+v", seen, rep)
	}
	f := rep.Failures[0]
	if f.Seed != 4 || f.Invariant != "V-08" || !strings.Contains(f.Detail, "a hole") || len(f.Verifier) != 2 || f.Bundle != "" {
		t.Errorf("%+v", f)
	}
	if f.Reproduce != "pipberry sim run --scenario SC-03 --latency minio --cg-size 4 --seed 4 --dump snap && pipberry verify snap --deep" || rep.Plan.Changes != p.Changes {
		t.Errorf("%q in %+v", f.Reproduce, rep.Plan)
	}
	p.File = "mine.yaml"
	if f := failure(p, Run{Scenario: "SC-90", Seed: 1, Findings: []audit.Finding{{Code: "V-20"}}}); !strings.HasPrefix(f.Reproduce, "pipberry sim run --file mine.yaml --latency") {
		t.Errorf("%q", f.Reproduce)
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Error("bundled a run whose replay would pass")
	}
	if rep.Digest != want.Digest {
		t.Error("auditing changed the digest")
	}
}

// Seeds 2 and 3 both run into the planted bug.
func TestInvariantAndVerifierFailuresAreOneFailure(t *testing.T) {
	sc, _ := sim.Lookup("SC-11")
	p := Plan{Scenarios: []sim.Scenario{sc}, From: 2, Seeds: 2, Shards: 1, Parallel: 2, Plant: sim.PlantGCSkipsSlotCheck, Bundles: t.TempDir(), Build: bundle.Build{Commit: "c", Go: "g", Sim: "s"}, Verify: 1,
		Audit: func(context.Context, *sim.World) ([]audit.Finding, error) {
			return []audit.Finding{{Code: "V-20", Severity: "error"}}, nil
		}}
	rep, err := Execute(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Failed != 2 || rep.Damaged != 2 || len(rep.Failures) != 2 {
		t.Fatalf("%+v", rep)
	}
	for _, f := range rep.Failures {
		if !strings.HasPrefix(f.Invariant, "INV") || len(f.Verifier) != 1 || f.Bundle == "" || f.Reproduce != "" {
			t.Errorf("%+v", f)
		}
	}
	f := failure(p, Run{Scenario: "SC-11", Seed: 3, Findings: []audit.Finding{{Code: "V-20"}}})
	if !strings.Contains(f.Reproduce, "--seed 3 --plant "+sim.PlantGCSkipsSlotCheck+" --dump") {
		t.Errorf("%+v", f)
	}
}

// An audit that cannot be made is not a pass.
func TestAnAuditThatBreaksStopsTheCampaign(t *testing.T) {
	sc, _ := sim.Lookup("SC-03")
	broken := errors.New("no disk")
	p := Plan{Scenarios: []sim.Scenario{sc}, Seeds: 6, Shards: 1, Parallel: 2, Verify: 3, Audit: func(context.Context, *sim.World) ([]audit.Finding, error) { return nil, broken }}
	if _, err := Execute(context.Background(), p, nil); !errors.Is(err, broken) || !strings.Contains(fmt.Sprint(err), "SC-03 seed") {
		t.Errorf("%v", err)
	}
	p.Audit = nil
	if err := p.Validate(); err == nil {
		t.Error("a sample with nothing to audit it is valid")
	}
	p.Verify = -1
	if err := p.Validate(); err == nil {
		t.Error("a negative sample is valid")
	}
}
