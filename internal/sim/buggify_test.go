package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func allSites(p Prob) Buggify {
	b := Buggify{}
	for _, s := range env.Sites() {
		b[s] = p
	}
	return b
}

func buggyConfig(seed uint64) Config {
	return Config{Seed: seed, Agents: []string{"agent-a", "agent-b"}, Writer: agentWriter(), Producers: 6, Consumers: 2,
		Records: [2]int{1, 4}, ValueBytes: [2]int{64, 2048}, Buggify: allSites(Percent(30)), Keep: true,
		Chaos: func(w *World) {
			a := w.Agent("agent-a").Process()
			w.During(2*time.Second, a.Crash)
			w.During(3*time.Second, a.Restart)
		}}
}

func TestBuggifyIsOffUnlessARunTurnsItOn(t *testing.T) {
	r := NewWorld(Config{Seed: 1, Writer: agentWriter(), Producers: 2, Keep: true}).Run()
	if len(r.Buggified) != 0 || strings.Contains(r.Trace, " buggify ") {
		t.Fatalf("buggify fired with no sites on: %v", r.Buggified)
	}
}

func TestEveryWiredSiteFiresAndTheRunStaysClean(t *testing.T) {
	fired := map[string]int{}
	for seed := range uint64(5) {
		r := NewWorld(buggyConfig(seed)).Run()
		if !r.OK() || r.Stop != Done || r.Acked+r.Unknown != r.Batches {
			t.Fatalf("seed %d: stop %v, %d acked and %d unknown of %d, %v", seed, r.Stop, r.Acked, r.Unknown, r.Batches, r.Violations)
		}
		for s, n := range r.Buggified {
			fired[s] += n
		}
	}
	for _, s := range env.Sites() {
		if s != env.SiteGCEager && fired[s] == 0 {
			t.Errorf("%s never fired: %v", s, fired)
		}
	}
	if fired[env.SiteGCEager] != 0 {
		t.Fatalf("reserved site fired: %v", fired)
	}
}

func TestBuggifyFiringsAreTracedDecidedAndReplayed(t *testing.T) {
	cfg := buggyConfig(3)
	w := NewWorld(cfg)
	w.Entropy().RecordDecisions(true)
	a := w.Run()
	b := NewWorld(cfg).Run()
	if a.TraceHash != b.TraceHash {
		t.Fatal("buggify broke replay")
	}
	traced, decided := 0, 0
	for _, l := range strings.Split(a.Trace, "\n") {
		if strings.Contains(l, " buggify site=") {
			traced++
		}
	}
	for _, d := range w.Entropy().Decisions() {
		if strings.HasPrefix(d.Site, "buggify.") && d.Value == 1 {
			decided++
		}
	}
	total := 0
	for _, n := range a.Buggified {
		total += n
	}
	if total == 0 || traced != total || decided != total {
		t.Fatalf("%d firings, %d traced, %d decided", total, traced, decided)
	}
}

func TestBuggifyStopsForTheQuietPeriod(t *testing.T) {
	r := NewWorld(buggyConfig(4)).Run()
	_, after, ok := strings.Cut(r.Trace, " world quiet\n")
	if !ok {
		t.Fatal("no quiet period in the trace")
	}
	if strings.Contains(after, " buggify site=") {
		t.Fatal("buggify fired after the world went quiet")
	}
}

func TestDrawBuggifyPicksASubsetAtRandomRates(t *testing.T) {
	seen := map[int]bool{}
	for seed := range uint64(200) {
		b := DrawBuggify(NewEntropy(seed).Stream("scenario/buggify"))
		again := DrawBuggify(NewEntropy(seed).Stream("scenario/buggify"))
		if len(b) != len(again) {
			t.Fatal("draw is not deterministic")
		}
		for s, p := range b {
			if again[s] != p || p < Percent(1) || p > Certain {
				t.Fatalf("seed %d: %s at %d", seed, s, p)
			}
		}
		seen[len(b)] = true
	}
	if !seen[0] || !seen[len(env.Sites())] && !seen[len(env.Sites())-1] {
		t.Fatalf("subset sizes seen %v", seen)
	}
}
