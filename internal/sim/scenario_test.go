package sim

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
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
	for i := 1; i <= 15; i++ {
		if id := fmt.Sprintf("SC-%02d", i); !ids[id] {
			t.Fatalf("%s missing", id)
		}
	}
	if _, ok := Lookup("SC-99"); ok {
		t.Fatal("found a scenario that does not exist")
	}
}

// Every scenario is clean on every seed, and one seed always gives one
// trace.
// The thousand seed gate per scenario runs as a campaign in CI; here each
// scenario gets enough seeds to keep the suite near a minute.
func TestScenariosAreCleanAndReplayExactly(t *testing.T) {
	for _, sc := range Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			hashes := map[string]uint64{}
			for seed := range seeds(t, 300) {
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

func TestDelayedAppliesLandLongAfterTheirCallersGaveUp(t *testing.T) {
	sc, _ := Lookup("SC-04")
	late := 0
	for seed := range seeds(t, 50) {
		cfg := sc.Build(seed)
		cfg.Keep = true
		r := NewWorld(cfg).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		late += lateApplies(r.Trace)
	}
	if late == 0 {
		t.Fatal("no write landed after its caller timed out")
	}
}

// lateApplies counts requests the store applied after their caller's
// timeout.
func lateApplies(trace string) int {
	timedOut := map[string]bool{}
	n := 0
	for _, l := range strings.Split(trace, "\n") {
		f := strings.Fields(l)
		if len(f) < 4 {
			continue
		}
		switch {
		case f[2] == "store.timeout":
			timedOut[f[3]] = true
		case f[1] == "store" && f[2] == "apply" && timedOut[f[len(f)-2]]:
			n++
		}
	}
	return n
}

func TestTakeoverStormMovesOwnershipOften(t *testing.T) {
	sc, _ := Lookup("SC-05")
	takeovers, crashes := 0, 0
	for seed := range seeds(t, 50) {
		cfg := sc.Build(seed)
		cfg.Keep = true
		r := NewWorld(cfg).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		takeovers += r.Takeovers
		crashes += strings.Count(r.Trace, " crash inc=")
	}
	if n := int(seeds(t, 50)); takeovers < 2*n || crashes < 2*n {
		t.Fatalf("%d seeds: %d takeovers, %d crashes", n, takeovers, crashes)
	}
}

func TestLivenessFailsABatchDecidedLongAfterTheQuiet(t *testing.T) {
	cfg := Config{Seed: 1, Writer: SimWriter(), Producers: 2, LiveWithin: 1,
		Chaos: func(w *World) { w.During(0, w.Agent("agent-a").Process().Crash) }}
	r := NewWorld(cfg).Run()
	for _, v := range r.Violations {
		if v.Invariant == "INV-15" {
			return
		}
	}
	t.Fatalf("no liveness violation: %v", r.Violations)
}

// scenarioRun is one seed of a scenario with its trace and final bucket.
type scenarioRun struct {
	*Result
	w *World
}

func runKept(sc Scenario, seed uint64) scenarioRun {
	cfg := sc.Build(seed)
	cfg.Keep = true
	w := NewWorld(cfg)
	return scenarioRun{Result: w.Run(), w: w}
}

func (r scenarioRun) count(s string) int { return strings.Count(r.Trace, s) }

// Each scenario does what its file says: over a few seeds, the faults,
// chaos and workloads it names show up in its traces. Features switched on
// for a share of seeds need the whole sample, race detector or not.
func TestEveryScenarioDoesWhatItSays(t *testing.T) {
	const sample = 40
	type tally map[string]int
	checks := map[string]func(scenarioRun, tally){
		"SC-02": func(r scenarioRun, n tally) {
			n["producers per commit"] = max(n["producers per commit"], mostProducersInOneCommit(r.w))
			n["rate changes"] += r.count(" producer.rate ")
		},
		"SC-05": func(r scenarioRun, n tally) {
			n["deaths"] += r.count(" death\n")
			n["failovers"] += r.count(" order action=take ")
			n["handoffs"] += r.count(" order action=hand ")
			n["rolling restarts"] += r.count(" operator roll ")
		},
		"SC-06": func(r scenarioRun, n tally) {
			n["failovers"] += r.count(" order action=take ")
			n["splits"] += r.count(" net split ")
			n["refused"] += r.count("reason=partition")
			n["takeovers"] += r.Takeovers
		},
		"SC-07": func(r scenarioRun, n tally) {
			n["pauses"] += r.count(" pause\n")
			n["failovers"] += r.count(" order action=take ")
			n["takeovers"] += r.Takeovers
		},
		"SC-08": func(r scenarioRun, n tally) {
			n["jumps"] += r.count(" jump by=")
			n["drifts"] += r.count(" drift ppm=")
		},
		"SC-09": func(r scenarioRun, n tally) {
			n["bursts"] += r.count("kind=burst")
			n["slow agents"] += r.count(" slow factor=")
			n["acked"] += r.Acked
		},
		"SC-10": func(r scenarioRun, n tally) {
			n["outages"] += r.count("kind=outage_fail") + r.count("kind=outage_hang")
			n["budget refusals"] += r.count(" store.refused ")
			n["declined appends"] += r.w.declined
			n["acked"] += r.Acked
		},
		"SC-11": func(r scenarioRun, n tally) {
			n["deleted"] += r.Deleted
			n["eager"] += r.Buggified["gc.eager"]
			n["admin"] += r.count(" admin.reply ")
			n["trims"] += r.count(" kind=trim ")
			n["trims past the end"] += r.count(" operator trim ") - r.count(" kind=trim ")
			n["retention"] += r.count(" retention ")
			n["skips"] += r.count(" client.skip ")
		},
		"SC-12": func(r scenarioRun, n tally) {
			n["checkpoints"] += r.count("/ckpt/")
			n["corrupt reads"] += r.count("kind=corrupt")
			n["takeovers"] += r.Takeovers
		},
		"SC-13": func(r scenarioRun, n tally) {
			n["commits"] += r.count(" offsets.commit ")
			n["races"] += r.count(" offsets.raced ")
			n["member crashes"] += r.count(" member.crash ")
		},
		"SC-14": func(r scenarioRun, n tally) {
			n["mix "+strings.Join(r.Features, ",")]++
		},
		"SC-15": func(r scenarioRun, n tally) {
			n["pruned"] += int(r.w.gc.pruned)
			n["late creates"] += r.count(" store late ")
			n["slow takeovers"] += r.Buggified["writer.slow_takeover"]
			n["yields"] += r.count(`kept="another run is pruning it"`)
			n["corrupt reads"] += r.count("kind=corrupt")
		},
	}
	for _, id := range core.SortedKeys(checks) {
		sc, _ := Lookup(id)
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			n := tally{}
			for seed := range uint64(sample) {
				r := runKept(sc, seed)
				if !r.OK() {
					t.Fatalf("seed %d: %v", seed, r.Violations)
				}
				checks[id](r, n)
			}
			if id == "SC-14" {
				if len(n) < sample*3/4 {
					t.Fatalf("%d seeds drew only %d distinct mixes", sample, len(n))
				}
				return
			}
			for k, v := range n {
				if v == 0 {
					t.Fatalf("no %s in %d seeds: %v", k, sample, n)
				}
			}
			if id == "SC-02" && n["producers per commit"] < 3 {
				t.Fatalf("at most %d producers shared a commit", n["producers per commit"])
			}
		})
	}
}

func mostProducersInOneCommit(w *World) int {
	most := 0
	for key, raw := range w.Store().Memory().Snapshot() {
		if !strings.Contains(key, "/log/") {
			continue
		}
		c, err := format.DecodeCommit(raw)
		if err != nil {
			continue
		}
		ids := map[format.UUID]bool{}
		for _, e := range c.Entries {
			for _, b := range e.Blocks {
				ids[b.Producer.ID] = true
			}
		}
		most = max(most, len(ids))
	}
	return most
}

// A group whose owner never comes back fails liveness, traffic or not.
func TestQuietProbesFindAGroupNobodyOwns(t *testing.T) {
	cfg := Config{Seed: 1, Agents: agentNames(1), Writer: SimWriter(), Topics: []Topic{{Name: "orders", Partitions: 2, CGSize: 1}}}
	w := NewWorld(cfg)
	if r := w.Run(); !r.OK() || len(w.probes) != 2 || r.Acked != 0 || len(w.acks) != 2 {
		t.Fatalf("%d probes, %d acks, %v", len(w.probes), len(w.acks), r.Violations)
	}
	cfg.Chaos = func(w *World) {
		w.s.At(w.cfg.Active+1, w.Agent("agent-a").Process().Crash)
	}
	r := NewWorld(cfg).Run()
	caught(t, r.Violations, "INV-15")
	if !strings.Contains(fmt.Sprint(r.Violations), "got no owner") {
		t.Fatal(r.Violations)
	}
}

// deaf takes requests and answers none.
type deaf struct{}

func (deaf) Handle(core.Event, env.Env) []core.Effect { return nil }

func TestARunDoesNotSettleWhileAMachineOwesAnAnswer(t *testing.T) {
	cfg := Config{Seed: 1, Writer: SimWriter(), Producers: 1, Chaos: func(w *World) {
		w.s.At(w.cfg.Active+1, func() { w.Agent("agent-a").Process().Host("deaf", deaf{}).Call("anyone?", func(any) {}) })
	}}
	r := NewWorld(cfg).Run()
	caught(t, r.Violations, "INV-15")
	if !strings.Contains(r.Violations[0].Detail, "deaf on agent-a owes 1 answers") {
		t.Fatal(r.Violations)
	}
}
