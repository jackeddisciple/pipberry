package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// checked runs a clean world with checkpoints and returns it with the
// store's final contents.
func checked(t *testing.T) (*World, coretest.Bucket) {
	t.Helper()
	wc := agentWriter()
	wc.CheckpointEvery = 3
	w := NewWorld(Config{Seed: 7, Agents: []string{"agent-a", "agent-b"}, Writer: wc, Producers: 4, Consumers: 2})
	if r := w.Run(); !r.OK() || r.Acked == 0 || r.Read == 0 {
		t.Fatalf("clean run: %v, %d acked, %d read", r.Violations, r.Acked, r.Read)
	}
	b := coretest.Bucket(w.Store().Memory().Snapshot())
	if v := w.check(b); len(v) != 0 {
		t.Fatalf("clean bucket: %v", v)
	}
	return w, b
}

func caught(t *testing.T, v []Violation, inv string) {
	t.Helper()
	for _, x := range v {
		if x.Invariant == inv {
			return
		}
	}
	t.Fatalf("want %s, got %v", inv, v)
}

func keys(b coretest.Bucket, part string) []string {
	var out []string
	for _, k := range core.SortedKeys(b) {
		if strings.Contains(k, part) {
			out = append(out, k)
		}
	}
	return out
}

func busiest(w *World) string {
	n := map[string]int{}
	for _, a := range w.acks {
		n[w.cfg.Topics[0].group(a.Ref.Partition)]++
	}
	best := ""
	for _, cg := range core.SortedKeys(n) {
		if best == "" || n[cg] > n[best] {
			best = cg
		}
	}
	return best
}

func TestCheckCatchesAGapInTheChain(t *testing.T) {
	w, b := checked(t)
	delete(b, format.LogKey(busiest(w), 2))
	caught(t, w.check(b), "INV-08")
}

func TestCheckCatchesABlockThatNoLongerMatchesItsHash(t *testing.T) {
	w, b := checked(t)
	seg := keys(b, ".seg")[0]
	raw := append([]byte(nil), b[seg]...)
	h, n, err := format.DecodeSegmentHeader(raw)
	if err != nil || len(h.Intents) == 0 {
		t.Fatal(err)
	}
	raw[n+20] ^= 1
	b[seg] = raw
	caught(t, w.check(b), "INV-09")
}

func TestCheckCatchesAnAckTheLogDoesNotHold(t *testing.T) {
	w, b := checked(t)
	w.acks[len(w.acks)/2].Records[0].Value = []byte("not what was committed")
	caught(t, w.check(b), "INV-01")
}

func TestCheckCatchesAReadTheLogDoesNotHold(t *testing.T) {
	w, b := checked(t)
	w.obs[0].Value = []byte("never committed")
	caught(t, w.check(b), "INV-04")
}

func TestCheckCatchesAWriterAheadOfTheChain(t *testing.T) {
	w, b := checked(t)
	cg := ""
	for _, a := range w.Agents() {
		for _, g := range a.Groups() {
			if wr := a.Writer(g); wr != nil && wr.State().Head() > 1 {
				cg = g
			}
		}
	}
	if cg == "" {
		t.Fatal("no live writer past genesis")
	}
	logs := keys(b, "cg/"+cg+"/log/")
	delete(b, logs[len(logs)-1])
	caught(t, w.check(b), "INV-11")
}

func TestCheckCatchesACheckpointThatDisagreesWithReplay(t *testing.T) {
	w, b := checked(t)
	cks := keys(b, "/ckpt/")
	if len(cks) == 0 {
		t.Fatal("no checkpoints written")
	}
	ck, err := format.DecodeCheckpoint(b[cks[0]])
	if err != nil {
		t.Fatal(err)
	}
	ck.Partitions[0].Next++
	if b[cks[0]], err = format.EncodeCheckpoint(ck); err != nil {
		t.Fatal(err)
	}
	caught(t, w.check(b), "INV-12")
}

func TestCheckTurnsBugAlertsIntoViolations(t *testing.T) {
	w, b := checked(t)
	w.alert("agent-a", "writer/x", core.Alert{Code: core.AlertUncertain})
	if v := w.check(b); len(v) != 0 {
		t.Fatalf("an expected alert failed the run: %v", v)
	}
	w.alert("agent-a", "writer/x", core.Alert{Code: core.AlertImpossible, Reason: "planted"})
	caught(t, w.check(b), "ALERT")
}

// A store without atomic creates lets two writers both win one slot. The
// checks must notice what that loses.
func TestCheckCatchesWhatABrokenStoreLoses(t *testing.T) {
	for seed := range uint64(40) {
		cfg := Config{Seed: seed, Agents: []string{"agent-a", "agent-b", "agent-c"}, Writer: agentWriter(), Producers: 8, Consumers: 2,
			Buggify: Buggify{env.SiteTinyBatches: Percent(50)}, Store: StoreConfig{Profile: memory.NonatomicCreate}, AllowUnsafe: true,
			Chaos: func(w *World) {
				for i, at := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second} {
					a := w.Agent(w.cfg.Agents[i%2]).Process()
					w.During(at, a.Crash)
					w.During(at+100*time.Millisecond, a.Restart)
				}
			}}
		if !NewWorld(cfg).Run().OK() {
			return
		}
	}
	t.Fatal("40 seeds on a store without atomic creates and nothing caught")
}

// On a store whose profile is unsupported no agent starts: nothing is
// written, nothing acknowledged, and nobody owns anything.
func TestAgentsRefuseAnUnsupportedStore(t *testing.T) {
	for _, p := range memory.Profiles() {
		cfg := Config{Seed: 5, Agents: agentNames(2), Writer: SimWriter(), Producers: 2, Consumers: 1, Store: StoreConfig{Profile: p}, Keep: true}
		w := NewWorld(cfg)
		r := w.Run()
		if !p.Broken() {
			if !r.OK() || r.Acked == 0 {
				t.Fatalf("%s: %d acked, %v", p, r.Acked, r.Violations)
			}
			continue
		}
		if r.Acked != 0 || r.StoreOps != 0 || !strings.Contains(r.Trace, " store.unsupported ") || r.Violations[0].Invariant != "INV-15" {
			t.Fatalf("%s: %d acked, %d requests, %v", p, r.Acked, r.StoreOps, r.Violations)
		}
		cfg.AllowUnsafe = true
		if r := NewWorld(cfg).Run(); r.Acked == 0 {
			t.Fatalf("%s: allowed, and nothing acked", p)
		}
	}
}

// A write acknowledged on such a store breaks INV-16, whoever let it in.
func TestAnAckOnAnUnsupportedStoreIsAViolation(t *testing.T) {
	r := NewWorld(Config{Seed: 5, Writer: SimWriter(), Producers: 2, Plant: PlantAdmitsAnyStore}).Run()
	n := 0
	for _, v := range r.Violations {
		if v.Invariant == "INV-16" {
			n++
		}
	}
	if n != 1 || r.Violations[0].Invariant != "INV-16" {
		t.Fatalf("%v", r.Violations)
	}
}
