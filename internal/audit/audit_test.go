package audit_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func finished(sc sim.Scenario, seed uint64, plant string) *sim.World {
	cfg := sc.Build(seed)
	if plant != "" {
		cfg.Plant = plant
	}
	w := sim.NewWorld(cfg)
	w.Run()
	return w
}

func bucket(t *testing.T, w *sim.World) map[string][]byte {
	t.Helper()
	objects, err := audit.Bucket(w)
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

// Two implementations of one format document have to agree on every history
// the simulator can produce.
func TestSimulatedHistoriesAuditClean(t *testing.T) {
	seeds := uint64(3)
	if testing.Short() {
		seeds = 1
	}
	program := audittest.Program(t)
	for _, sc := range sim.Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			for seed := range seeds {
				w := finished(sc, 700+seed, "")
				r, err := audit.Snapshot(t.Context(), program, bucket(t, w), "--deep")
				if err != nil {
					t.Fatal(err)
				}
				// What pruning left behind is no damage.
				bad := slices.DeleteFunc(r.Bad(), func(f audit.Finding) bool { return f.Code == "V-18" && w.LeftBehind(f.CG, f.Gen) })
				if len(bad) > 0 || !r.Complete || r.Summary.Records == 0 {
					t.Errorf("seed %d: %d records, %q %s", 700+seed, r.Summary.Records, bad, r.Reason)
				}
			}
		})
	}
}

// A collector that stops, or whose deletes get lost, leaves records behind
// where others are gone. The verifier warns of each, and the simulator knows
// which those are.
func TestRecordsThatOutliveTheirDeleteAreNoDamage(t *testing.T) {
	t.Parallel()
	program := audittest.Program(t)
	sc, _ := sim.Lookup("SC-15")
	warned := 0
	for seed := range uint64(24) {
		cfg := sc.Build(seed)
		cfg.Store.Faults.Rules = []sim.StoreRule{{Kind: sim.Hang, P: sim.Percent(15), Op: store.OpDelete, Match: "/log/"}}
		// Nor does anything come late.
		cfg.Disrupt, cfg.Pause = sim.Disruption{}, sim.PauseOwner{}
		w := sim.NewWorld(cfg)
		if r := w.Run(); !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		r, err := audit.Snapshot(t.Context(), program, bucket(t, w), "--deep")
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range r.Bad() {
			if warned++; f.Code != "V-18" || !w.LeftBehind(f.CG, f.Gen) {
				t.Errorf("seed %d: %s", seed, f)
			}
		}
	}
	if warned == 0 {
		t.Fatal("every delete landed")
	}
}

// Bugs that reach the bucket are visible in it, without a trace or an agent.
// The first seed of each list shows its bug today, the others are spares for
// when schedules change.
func TestTheVerifierSeesBugsFromStorageAlone(t *testing.T) {
	program := audittest.Program(t)
	for _, c := range []struct {
		plant, scenario, want string
		seeds                 []uint64
	}{
		{sim.PlantOffsetsPastLog, "SC-14", "V-15", []uint64{2, 4, 6, 1, 3, 5, 7, 8}},
		{sim.PlantGCSkipsSlotCheck, "SC-11", "V-20", []uint64{5, 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12}},
	} {
		t.Run(c.plant, func(t *testing.T) {
			t.Parallel()
			sc, _ := sim.Lookup(c.scenario)
			for _, seed := range c.seeds {
				r, err := audit.Snapshot(t.Context(), program, bucket(t, finished(sc, seed, c.plant)), "--deep")
				if err != nil {
					t.Fatal(err)
				}
				if slices.ContainsFunc(r.Findings, func(f audit.Finding) bool { return f.Code == c.want }) {
					return
				}
			}
			t.Errorf("no seed of %s shows %s", c.scenario, c.want)
		})
	}
}

func TestDamageIsReported(t *testing.T) {
	sc, _ := sim.Lookup("SC-01")
	objects := bucket(t, finished(sc, 1, ""))
	key := "cg/orders.g0/log/00000000000000000003.json"
	objects[key] = append(slices.Clone(objects[key]), ' ')
	r, err := audit.Snapshot(t.Context(), audittest.Program(t), objects)
	if err != nil {
		t.Fatal(err)
	}
	if bad := r.Bad(); len(bad) == 0 || bad[0].Code != "V-05" || !strings.HasPrefix(bad[0].String(), "V-05 orders.g0 @3: ") {
		t.Errorf("%q", bad)
	}
}

func TestFind(t *testing.T) {
	program := audittest.Program(t)
	if got, err := audit.Find(program); err != nil || got != program {
		t.Errorf("a named program: %q %v", got, err)
	}
	t.Setenv("PATH", filepath.Dir(program))
	if got, err := audit.Find(""); err != nil || got != program {
		t.Errorf("on PATH: %q %v", got, err)
	}
	t.Setenv("PATH", t.TempDir())
	if _, err := audit.Find(""); err == nil || !strings.Contains(err.Error(), "make build") {
		t.Errorf("nowhere: %v", err)
	}
	if _, err := audit.Run(t.Context(), program, "/nowhere"); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Errorf("no report: %v", err)
	}
}

func TestWriteDirRefusesToMix(t *testing.T) {
	dir := t.TempDir()
	if err := audit.WriteDir(dir, map[string][]byte{"../x": nil}); err == nil {
		t.Error("a key outside the directory was written")
	}
	if err := os.WriteFile(filepath.Join(dir, "a"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := audit.WriteDir(dir, map[string][]byte{"b": nil}); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("into a directory with files: %v", err)
	}
}

func TestOnlyLocalEndpointsAreAuditedUnasked(t *testing.T) {
	remote := s3.Config{Endpoint: "https://store.example.com", Bucket: "b"}
	for _, c := range []s3.Config{remote, {Bucket: "b"}} {
		if _, err := audit.Local(t.Context(), "/bin/false", c); err == nil || !strings.Contains(err.Error(), "is not on this machine") {
			t.Errorf("%q: %v", c.Endpoint, err)
		}
	}
}
