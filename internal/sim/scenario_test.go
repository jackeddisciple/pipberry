package sim

import (
	"os"
	"strconv"
	"testing"
)

// seeds is how many seeds a sweep runs: n, a tenth of it under the race
// detector or -short, or PIPBERRY_SEEDS when set.
func seeds(t *testing.T, n int) uint64 {
	t.Helper()
	if s := os.Getenv("PIPBERRY_SEEDS"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 1 {
			t.Fatalf("PIPBERRY_SEEDS=%q", s)
		}
		return uint64(v)
	}
	if raceOn || testing.Short() {
		n /= 10
	}
	return uint64(max(n, 1))
}

func TestScenarioCatalog(t *testing.T) {
	ids := map[string]bool{}
	for _, sc := range Scenarios() {
		if sc.ID == "" || sc.Name == "" || sc.About == "" || len(sc.Invariants) == 0 || sc.Build == nil || ids[sc.ID] {
			t.Fatalf("bad scenario %+v", sc)
		}
		ids[sc.ID] = true
		for _, key := range []string{sc.ID, sc.Name} {
			if got, ok := Lookup(key); !ok || got.ID != sc.ID {
				t.Fatalf("lookup %q: %v %v", key, got.ID, ok)
			}
		}
	}
	for _, id := range []string{"SC-01", "SC-03"} {
		if !ids[id] {
			t.Fatalf("%s missing", id)
		}
	}
	if _, ok := Lookup("SC-99"); ok {
		t.Fatal("found a scenario that does not exist")
	}
}

// Every scenario is clean on every seed, and one seed always gives one
// trace.
func TestScenariosAreCleanAndReplayExactly(t *testing.T) {
	for _, sc := range Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			hashes := map[string]uint64{}
			for seed := range seeds(t, 1000) {
				a := sc.Run(seed)
				if !a.OK() {
					t.Fatalf("seed %d: %v", seed, a.Violations)
				}
				if b := sc.Run(seed); b.TraceHash != a.TraceHash || b.Events != a.Events {
					t.Fatalf("seed %d: two runs, two traces", seed)
				}
				if prev, dup := hashes[a.TraceHash]; dup {
					t.Fatalf("seeds %d and %d share a trace", prev, seed)
				}
				hashes[a.TraceHash] = seed
			}
		})
	}
}

func TestHappyPathAcksEveryBatchWithNoAlerts(t *testing.T) {
	sc, _ := Lookup("SC-01")
	for seed := range seeds(t, 100) {
		r := sc.Run(seed)
		if r.Acked != r.Batches || r.Unknown != 0 || len(r.Alerts) != 0 || r.Read == 0 {
			t.Fatalf("seed %d: %d of %d acked, %d unknown, %d alerts, %d read", seed, r.Acked, r.Batches, r.Unknown, len(r.Alerts), r.Read)
		}
	}
}

func TestAmbiguousCommitsAreInjectedAndResolved(t *testing.T) {
	sc, _ := Lookup("SC-03")
	faults := 0
	for seed := range seeds(t, 100) {
		r := sc.Run(seed)
		faults += r.Faults
		if r.Acked == 0 {
			t.Fatalf("seed %d acked nothing", seed)
		}
	}
	if faults == 0 {
		t.Fatal("no store fault fired")
	}
}

func TestStrictRunsFailOnAnythingLeftUndecided(t *testing.T) {
	sc, _ := Lookup("SC-01")
	cfg := sc.Build(1)
	cfg.RetryTimeout = 1
	cfg.Chaos = func(w *World) { w.During(0, w.Agent(w.cfg.Agents[0]).Process().Crash) }
	if r := NewWorld(cfg).Run(); r.OK() {
		t.Fatal("a strict run with nothing acked passed")
	}
}
