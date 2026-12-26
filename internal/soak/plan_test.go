package soak

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/config"
)

func TestInADayAgentsHaveTheirDefaults(t *testing.T) {
	cfg, err := config.Load("", NewPlan(1, 24*time.Hour).Overrides())
	if err != nil {
		t.Fatal(err)
	}
	want := config.Defaults()
	if d := cmp.Diff([]any{want.Liveness, want.Checkpoint, want.Retention, want.Storage}, []any{cfg.Liveness, cfg.Checkpoint, cfg.Retention, cfg.Storage}); d != "" {
		t.Error(d)
	}
}

func TestTroubles(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		d := time.Duration(rapid.Int64Range(int64(20*time.Second), int64(72*time.Hour)).Draw(t, "duration"))
		p := NewPlan(rapid.Uint64().Draw(t, "seed"), d)
		if _, err := config.Load("", p.Overrides()); err != nil {
			t.Fatal(err)
		}
		all := p.Troubles()
		if diff := cmp.Diff(all, p.Troubles()); diff != "" {
			t.Fatal(diff)
		}
		if len(all) == 0 {
			t.Fatalf("nothing happens in %v", d)
		}
		times := map[string]int{}
		for i, x := range all {
			times[x.Kind]++
			if end := x.At + x.For; end.D() > d-2*p.Lease.D() || i+1 < len(all) && end >= all[i+1].At {
				t.Fatalf("%v goes on for too long, of %v", x, d)
			}
			if x.Who == agentName(witness) && (x.Kind == Kill || x.Kind == Rolling) {
				t.Fatalf("%v ends the agent whose memory counts", x)
			}
		}
		for _, k := range round {
			if rounds := len(all) / len(round); times[k] < rounds {
				t.Fatalf("%s came %d times in %d rounds", k, times[k], rounds)
			}
		}
	})
}

// The last trouble is over in time however long the soak is, to the second.
func TestNoTroubleIsCutShort(t *testing.T) {
	for d := 24 * time.Hour; d < 24*time.Hour+5*time.Minute; d += time.Second {
		for seed := range uint64(20) {
			p := NewPlan(seed, d)
			all := p.Troubles()
			if x := all[len(all)-1]; (x.At + x.For).D() > d-2*p.Lease.D() {
				t.Fatalf("seed %d: %v goes on for too long, of %v", seed, x, d)
			}
		}
	}
}

func TestEachKindOfTroubleIsExplained(t *testing.T) {
	known := map[string]bool{}
	for _, k := range NewPlan(1, time.Hour).kinds() {
		known[k[0]] = true
	}
	for _, k := range round {
		if !known[k] {
			t.Errorf("the report leaves out %s", k)
		}
	}
}
