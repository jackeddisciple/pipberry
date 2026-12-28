package evidence

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

// finish is two agents that create the same record, and the times in ns after
// the first of them sent it.
type finish struct {
	Scenario string `json:"scenario"`
	Seed     uint64 `json:"seed"`
	Slot     string `json:"slot"`
	// Writers are in the order in which the store got to them.
	Writers [2]run `json:"writers"`
}

type run struct {
	Agent    string `json:"agent"`
	Sent     int64  `json:"sent"`
	Landed   int64  `json:"landed"`
	Answered int64  `json:"answered"`
	Outcome  string `json:"outcome"`
}

func (f *finish) gap() time.Duration { return time.Duration(f.Writers[1].Landed - f.Writers[0].Landed) }

// The simulator still runs the finish in the picture. When it no longer does,
// make evidence looks for the next seed with one as close.
func TestTheFinishInThePictureHappens(t *testing.T) {
	const file, close = "web/site/pictures/finish.json", 500 * time.Microsecond
	was := finish{Scenario: "SC-05"}
	if raw, err := os.ReadFile(filepath.Join(root, file)); err == nil {
		if err := json.Unmarshal(raw, &was); err != nil {
			t.Fatal(err)
		}
	}
	for seed := was.Seed; ; seed++ {
		f := closest(t, was.Scenario, seed)
		if f != nil && f.gap() < close {
			current(t, file, indented(t, f))
			return
		}
		if !*update {
			t.Fatalf("%s seed %d has no finish within %v: run make evidence", was.Scenario, seed, close)
		}
	}
}

// closest runs a seed and returns the two agents that were closest to each
// other at the same slot, or nil.
func closest(t *testing.T, scenario string, seed uint64) *finish {
	t.Helper()
	sc, ok := sim.Lookup(scenario)
	if !ok {
		t.Fatalf("no scenario %s", scenario)
	}
	cfg := sc.Build(seed)
	cfg.Keep = true
	w := sim.NewWorld(cfg)
	if r, _ := check.Run(w); !r.OK() {
		t.Fatalf("%s seed %d: %v", scenario, seed, r.Violations)
	}
	events, err := trace.Parse(w.Trace().JSONL())
	if err != nil {
		t.Fatal(err)
	}
	sent, landed, answered := map[int64]*trace.Event{}, map[int64]*trace.Event{}, map[int64]int64{}
	puts := map[string][]int64{}
	for i := range events {
		e := &events[i]
		n, key := e.Int("n"), e.Str("key")
		switch create := e.Str("op") == "put" && strings.Contains(key, "/log/"); {
		case e.Ev == "store.reply":
			answered[n] = e.NS
		case create && e.Ev == "store.send":
			sent[n] = e
		case create && e.Ev == "apply":
			landed[n] = e
			puts[key] = append(puts[key], n)
		}
	}
	var best *finish
	for _, slot := range core.SortedKeys(puts) {
		for i, second := range puts[slot][1:] {
			first := puts[slot][i]
			if landed[first].Str("outcome") != "ok" || landed[second].Str("outcome") != "precondition_failed" ||
				sent[first].Lane == sent[second].Lane || answered[first] == 0 || answered[second] == 0 {
				continue
			}
			f := &finish{Scenario: scenario, Seed: seed, Slot: slot}
			start := min(sent[first].NS, sent[second].NS)
			for i, n := range []int64{first, second} {
				f.Writers[i] = run{sent[n].Lane, sent[n].NS - start, landed[n].NS - start, answered[n] - start, landed[n].Str("outcome")}
			}
			if best == nil || f.gap() < best.gap() {
				best = f
			}
		}
	}
	return best
}

func indented(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(b) + "\n"
}
