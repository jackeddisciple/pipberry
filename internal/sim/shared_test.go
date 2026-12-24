package sim

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// sharedSegments counts the segments made for several groups.
func sharedSegments(t *testing.T, w *World) (shared int) {
	t.Helper()
	for key, body := range w.st.Memory().Snapshot() {
		if !strings.HasPrefix(key, "seg/") {
			continue
		}
		h, _, err := format.DecodeSegmentHeader(body)
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if slices.ContainsFunc(h.Intents, func(in format.Intent) bool { return in.CG != h.Intents[0].CG }) {
			shared++
		}
	}
	return shared
}

func TestGroupsShareSegmentsThroughCrashes(t *testing.T) {
	shared := 0
	for seed := range seeds(t, 60) {
		wc := SimWriter()
		wc.Shared = true
		w := NewWorld(Config{Seed: seed, Agents: agentNames(2), Topics: []Topic{{Name: "orders", Partitions: 4}, {Name: "clicks", Partitions: 2}}, Writer: wc, Linger: 10 * time.Millisecond,
			Producers: 8, Batches: [2]int{10, 30}, Think: 20 * time.Millisecond, Active: 8 * time.Second, Consumers: 2,
			Disrupt: Disruption{Every: [2]time.Duration{500 * time.Millisecond, 2 * time.Second}, Down: [2]time.Duration{100 * time.Millisecond, time.Second}, Crash: 60}})
		r := w.Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		shared += sharedSegments(t, w)
	}
	if shared < 100 {
		t.Fatalf("%d shared segments in all: the runs hardly test them", shared)
	}
}

func TestAScenarioSharesSegmentsForSomeSeeds(t *testing.T) {
	sp := mustSpec(t, `id: SC-90
name: shared
about: segments shared now and then
invariants: [INV-09]
cluster:
  agents: [1, 1]
  topics:
    - {name: orders, partitions: [2, 2], cg_size: [1, 1]}
workload:
  producers: [1, 1]
  batches: {min: 1, max: [1, 1]}
  records: {min: 1, max: [1, 1]}
  value_bytes: {min: 8, max: [8, 8]}
active: [1s, 1s]
writer:
  shared: {linger: [2ms, 30ms], on: 50}
`)
	on := 0
	for seed := range uint64(100) {
		cfg := sp.Build(seed)
		if has := slices.Contains(cfg.Features(), "writer.shared"); has != cfg.Writer.Shared {
			t.Fatalf("seed %d: shared %v, features %v", seed, cfg.Writer.Shared, cfg.Features())
		}
		if !cfg.Writer.Shared {
			continue
		}
		on++
		if cfg.Linger < 2*time.Millisecond || cfg.Linger > 30*time.Millisecond {
			t.Fatalf("seed %d: linger %v", seed, cfg.Linger)
		}
		if again := sp.Fix(seed).Build(seed + 1); again.Linger != cfg.Linger || !again.Writer.Shared {
			t.Fatalf("seed %d written down: %+v", seed, again.Writer)
		}
	}
	if on < 30 || on > 70 {
		t.Fatalf("on in %d of 100 seeds, asked for half", on)
	}
}
