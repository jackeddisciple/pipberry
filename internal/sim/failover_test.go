package sim

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
)

func simLiveness() liveness.Config {
	return liveness.Config{Heartbeat: 500 * time.Millisecond, Listing: time.Second, Lease: 2 * time.Second, MinDwell: 3 * time.Second}
}

// idleCluster has no clients at all, so whatever moves a group is the
// agents' own doing.
func idleCluster(seed uint64, deaths int) Config {
	return Config{
		Seed: seed, Agents: agentNames(5), Writer: SimWriter(), Topics: []Topic{{Name: "orders", Partitions: 6, CGSize: 1}},
		Liveness: simLiveness(), Deaths: Deaths(deaths), Keep: true,
	}
}

func (r scenarioRun) owners() map[string]string {
	out := map[string]string{}
	for _, cg := range r.w.groups() {
		out[cg] = ""
		if a := r.w.Owner(cg); a != nil {
			out[cg] = a.Name()
		}
	}
	return out
}

func runWorld(cfg Config) scenarioRun {
	w := NewWorld(cfg)
	return scenarioRun{Result: w.Run(), w: w}
}

func TestSurvivorsTakeOverWithNobodyAsking(t *testing.T) {
	died, taken := 0, 0
	for seed := range seeds(t, 40) {
		r := runWorld(idleCluster(seed, 4))
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		died += r.count(" death\n")
		taken += r.count("action=take")
		for cg, owner := range r.owners() {
			if owner == "" || !r.w.Agent(owner).Process().Up() {
				t.Fatalf("seed %d: %s is served by %q", seed, cg, owner)
			}
		}
	}
	if died == 0 || taken == 0 {
		t.Fatalf("%d deaths, %d groups taken over", died, taken)
	}
}

// The check that groups find an owner by themselves is real: agents that
// ignore the order to take over fail it, before any probe is sent.
func TestFailoverThatNeverComesIsCaught(t *testing.T) {
	missed := 0
	for seed := range seeds(t, 20) {
		cfg := idleCluster(seed, 3)
		cfg.Plant = PlantSkipsFailover
		r := runWorld(cfg)
		if len(r.Violations) == 0 {
			continue
		}
		caught(t, r.Violations, "INV-15")
		if strings.Contains(r.Violations[0].Detail, "nobody took") {
			missed++
		}
	}
	if missed == 0 {
		t.Fatal("no seed noticed that nobody takes over")
	}
}

func TestTheDeadStayDeadAndOneAgentSurvives(t *testing.T) {
	for seed := range seeds(t, 20) {
		cfg := idleCluster(seed, 9)
		cfg.Operator.Rolling = [2]time.Duration{time.Second, 2 * time.Second}
		cfg.Disrupt = Disruption{Crash: 100, Every: [2]time.Duration{time.Second, 2 * time.Second}, Down: [2]time.Duration{100 * time.Millisecond, time.Second}}
		r := runWorld(cfg)
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		up := 0
		for _, a := range r.w.Agents() {
			if a.Process().Up() {
				up++
			}
		}
		if want := 5 - r.count(" death\n"); up != want || up != 1 {
			t.Fatalf("seed %d: %d agents up, %d expected", seed, up, want)
		}
	}
}

// A rolling restart hands every group over before the agent stops, so no
// group waits for a lease to run out and no batch is lost.
func TestRollingRestartsHandOverFirst(t *testing.T) {
	handed, crashed := 0, 0
	for seed := range seeds(t, 30) {
		cfg := idleCluster(seed, 0)
		cfg.Producers, cfg.Batches, cfg.Think = 4, [2]int{40, 60}, 200*time.Millisecond
		cfg.Operator.Rolling = [2]time.Duration{2 * time.Second, 3 * time.Second}
		cfg.Active = 20 * time.Second
		r := runWorld(cfg)
		if !r.OK() || r.Acked != r.Batches {
			t.Fatalf("seed %d: %d of %d acked, %v", seed, r.Acked, r.Batches, r.Violations)
		}
		if orders, seals := r.count(" order action=hand "), r.count(" kind=seal "); orders != seals {
			t.Fatalf("seed %d: %d orders to hand a group over, %d seals", seed, orders, seals)
		}
		for key, raw := range r.w.Store().Memory().Snapshot() {
			if !strings.Contains(key, "/log/") {
				continue
			}
			c, err := format.DecodeCommit(raw)
			if err != nil || c.Change == nil {
				continue
			}
			switch c.Change.Reason {
			case format.ReasonHandoff:
				handed++
			case format.ReasonTakeover:
				crashed++
			case format.ReasonBootstrap:
			}
		}
	}
	if handed < 10*crashed || handed == 0 {
		t.Fatalf("%d groups handed over, %d taken over", handed, crashed)
	}
}

func TestSpecTurnsLivenessAndDeathsOn(t *testing.T) {
	sp := mustSpec(t, minimal+`
liveness: {heartbeat: [200ms, 400ms], listing: 1s, lease: [1s, 3s], min_dwell: 5s}
chaos:
  deaths: {count: [1, 2]}
`)
	cfg := sp.Build(3)
	l := cfg.Liveness
	if l.Heartbeat < 200*time.Millisecond || l.Heartbeat > 400*time.Millisecond || l.Listing != time.Second || l.Lease < time.Second || l.MinDwell != 5*time.Second || cfg.Deaths < 1 || cfg.Deaths > 2 {
		t.Fatalf("%+v, %d deaths", l, cfg.Deaths)
	}
	if f := cfg.Features(); !slices.Contains(f, "liveness") || !slices.Contains(f, "chaos.deaths") {
		t.Fatal(f)
	}
	for src, want := range map[string]string{
		minimal + "liveness: {heartbeat: 1s, listing: 1s, lease: 1500ms}\n": "lease",
		minimal + "liveness: {heartbeat: 0s, listing: 1s, lease: 5s}\n":     "heartbeat",
		minimal + "chaos:\n  deaths: {count: 9}\n":                          "deaths",
		minimal + "chaos:\n  deaths: {count: 1}\n":                          "deaths need liveness",
	} {
		if _, err := ParseSpec([]byte(src)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", want, err)
		}
	}
	if sp := mustSpec(t, minimal); sp.Build(1).LivenessOn() || fmt.Sprint(sp.Build(1).Features()) != "[]" {
		t.Fatal("liveness is on by default")
	}
}
