package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestSpikesStretchLatencyWithoutCompounding(t *testing.T) {
	r := faulty(1, StoreFaults{Windows: []Window{
		{Kind: Spike, From: 0, Until: time.Hour, Factor: 10},
		{Kind: Spike, From: 0, Until: time.Hour, Factor: 20},
	}})
	r.st.cfg.Timeout = time.Hour
	start := r.s.Now()
	if res := r.do(core.StoreGet{Key: "k"}); res.Outcome != store.NotFound {
		t.Fatal(res.Outcome)
	}
	took, most := r.s.Now()-start, 20*DefaultStoreConfig().Get.Max
	if took <= 10*DefaultStoreConfig().Get.Min || took > most {
		t.Fatalf("took %v, want within (%v, %v]", took, 10*DefaultStoreConfig().Get.Min, most)
	}
}

func TestBurstWindowsThrottleEachPrefix(t *testing.T) {
	r := faulty(1, StoreFaults{Windows: []Window{{Kind: Burst, From: 0, Until: time.Hour, Rate: 2}}})
	var out []store.Outcome
	for i := range 5 {
		r.st.Do("agent-a", create("cg/a/log/"+string(rune('0'+i)), "v"), func(res store.Result) { out = append(out, res.Outcome) })
	}
	r.st.Do("agent-a", create("cg/b/log/0", "v"), func(res store.Result) { out = append(out, res.Outcome) })
	r.s.Run(func() bool { return len(out) == 6 }, Limits{Time: time.Minute})
	throttled := 0
	for _, o := range out {
		if o == store.Throttled {
			throttled++
		}
	}
	if throttled != 3 {
		t.Fatalf("%d throttled of %v", throttled, out)
	}
	r.traced(t, "store fault kind=burst")
}

// An agent the budget stopped is restarted with no cap once the world goes
// quiet, so every batch is still decided.
func TestQuietLiftsTheBudgetAndRestartsWhatItStopped(t *testing.T) {
	refused := 0
	for seed := range seeds(t, 20) {
		cfg := Config{Seed: seed, Writer: SimWriter(), Producers: 4, Batches: [2]int{20, 30}, Budget: store.Budget{ClassA: 40, ClassB: 80, Reserve: 4}, Overcommit: true, Keep: true}
		r := NewWorld(cfg).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		refused += strings.Count(r.Trace, " store.refused ")
	}
	if refused == 0 {
		t.Fatal("the budget never refused anything")
	}
}

func TestSplitBrainCutsClientsAndAgentsButNotTheStore(t *testing.T) {
	cfg := Config{Seed: 4, Agents: agentNames(3), Writer: SimWriter(), Producers: 3, Batches: [2]int{40, 60}, Think: 300 * time.Millisecond, Active: 15 * time.Second,
		Split: SplitBrain{Every: [2]time.Duration{time.Second, 2 * time.Second}, Last: [2]time.Duration{3 * time.Second, 5 * time.Second}}, Keep: true}
	r := NewWorld(cfg).Run()
	if !r.OK() || !strings.Contains(r.Trace, " net split ") || !strings.Contains(r.Trace, "reason=partition") || !strings.Contains(r.Trace, " net heal") {
		t.Fatalf("%v", r.Violations)
	}
}

func TestPausedOwnersStallWithACommitOnTheWire(t *testing.T) {
	stalled := 0
	for seed := range seeds(t, 20) {
		cfg := Config{Seed: seed, Agents: agentNames(2), Writer: SimWriter(), Producers: 3, Batches: [2]int{40, 60}, Think: 300 * time.Millisecond, Active: 20 * time.Second,
			Pause: PauseOwner{Every: [2]time.Duration{2 * time.Second, 5 * time.Second}, For: [2]time.Duration{5 * time.Second, 10 * time.Second}, Takeover: Percent(100)}, Keep: true}
		r := NewWorld(cfg).Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		lines := strings.Split(r.Trace, "\n")
		for i, l := range lines {
			if strings.HasSuffix(l, " pause") && i > 0 && strings.Contains(lines[i-1], "store.send op=put key=cg/") && strings.Contains(lines[i-1], "/log/") {
				stalled++
			}
		}
	}
	if stalled == 0 {
		t.Fatal("no owner paused right after sending a commit create")
	}
}

func TestFeaturesNameWhatARunHasOn(t *testing.T) {
	cfg := Config{Buggify: Buggify{"ckpt.now": Percent(5), "hint.fail": 0}, Disrupt: Disruption{Every: [2]time.Duration{1, 2}}, Groups: 1,
		Store: StoreConfig{Faults: StoreFaults{Rules: []StoreRule{{Kind: Hang, P: 1}, {Kind: Hang, P: 2}}, Windows: []Window{{Kind: Spike}}}}}
	got := strings.Join(cfg.Features(), " ")
	if got != "buggify.ckpt.now chaos.disrupt store.hang store.spike workload.groups" {
		t.Fatal(got)
	}
}
