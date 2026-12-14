package sim

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func agentWriter() writer.Config {
	return writer.Config{MaxBatchDelay: 5 * time.Millisecond, IdleProbe: 2 * time.Second, HintEvery: 16, HintInterval: 5 * time.Second, CheckpointEvery: 20}
}

func settledClean(t *testing.T, r *Result) {
	t.Helper()
	if !r.OK() || r.Stop != Done {
		t.Fatalf("seed %d stopped %v with %v", r.Seed, r.Stop, r.Violations)
	}
	if len(r.Alerts) != 0 {
		t.Fatalf("seed %d alerts %+v", r.Seed, r.Alerts[0])
	}
}

func TestOneAgentCommitsEveryBatchAndConsumersReadThem(t *testing.T) {
	for seed := range uint64(10) {
		r := NewWorld(Config{Seed: seed, Writer: agentWriter(), Producers: 4, Consumers: 2}).Run()
		settledClean(t, r)
		if r.Acked != r.Batches || r.Unknown != 0 || r.Read == 0 {
			t.Fatalf("seed %d: %d of %d acked, %d unknown, %d read", seed, r.Acked, r.Batches, r.Unknown, r.Read)
		}
	}
}

func TestAgentsRedirectProducersToTheOwner(t *testing.T) {
	for seed := range uint64(10) {
		w := NewWorld(Config{Seed: seed, Agents: []string{"agent-a", "agent-b", "agent-c"}, Writer: agentWriter(), Producers: 6, Consumers: 3})
		r := w.Run()
		settledClean(t, r)
		if r.Acked != r.Batches {
			t.Fatalf("seed %d: %d of %d acked", seed, r.Acked, r.Batches)
		}
		// Genesis is a race decided by create-if-absent; with no faults the
		// winner then owns its group for the whole run.
		owner := map[string]string{}
		for _, a := range w.acks {
			cg := w.cfg.Topics[0].group(a.Ref.Partition)
			if o, ok := owner[cg]; ok && o != a.Agent {
				t.Fatalf("seed %d: %s and %s both acked batches of %s", seed, o, a.Agent, cg)
			}
			owner[cg] = a.Agent
		}
	}
}

func TestOwnerCrashAndRestartMidRun(t *testing.T) {
	for seed := range uint64(10) {
		w := NewWorld(Config{Seed: seed, Agents: []string{"agent-a", "agent-b"}, Writer: agentWriter(), Producers: 4, Consumers: 2,
			Chaos: func(w *World) {
				a := w.Agent("agent-a").Process()
				w.During(200*time.Millisecond, a.Crash)
				w.During(time.Second, a.Restart)
			}})
		r := w.Run()
		if !r.OK() || r.Stop != Done || r.Acked+r.Unknown != r.Batches {
			t.Fatalf("seed %d: stop %v, %d acked and %d unknown of %d, %v", seed, r.Stop, r.Acked, r.Unknown, r.Batches, r.Violations)
		}
	}
}

func TestWorldReplaysExactly(t *testing.T) {
	cfg := Config{Seed: 9, Agents: []string{"agent-a", "agent-b"}, Writer: agentWriter(), Producers: 3, Consumers: 2,
		Chaos: func(w *World) { w.During(300*time.Millisecond, w.Agent("agent-a").Process().Crash) }}
	a, b := NewWorld(cfg).Run(), NewWorld(cfg).Run()
	if a.TraceHash != b.TraceHash || a.Events != b.Events {
		t.Fatalf("one seed, two runs: %s/%d and %s/%d", a.TraceHash, a.Events, b.TraceHash, b.Events)
	}
	cfg.Seed = 10
	if NewWorld(cfg).Run().TraceHash == a.TraceHash {
		t.Fatal("two seeds, one trace")
	}
}

// Hung requests leave the store's in flight count, so a run must also wait
// for every group's genesis, traffic or not.
func TestTheRunWaitsForEveryGroupsGenesis(t *testing.T) {
	cfg := Config{Seed: 3, Writer: SimWriter(), Topics: []Topic{{Name: "orders", Partitions: 3, CGSize: 1}}, Active: 2 * time.Second,
		Store: StoreConfig{Faults: StoreFaults{Rules: []StoreRule{{Kind: Hang, P: Certain, Op: store.OpPut, Match: "/log/"}}}}}
	if r := NewWorld(cfg).Run(); !r.OK() || r.Stop != Done {
		t.Fatalf("stop %v: %v", r.Stop, r.Violations)
	}
}
