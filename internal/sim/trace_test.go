package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

type fixedClock time.Duration

func (c fixedClock) Now() time.Duration { return time.Duration(c) }

func TestTraceLinesAreJSONAndTheHashIsTheirSum(t *testing.T) {
	tr := NewTrace(fixedClock(1500), true)
	tr.Line("agent-a", "store.send").S("op", "put").S("key", `cg/a"b\c`).U("n", 7).End()
	tr.Line("check", "violation").S("inv", "INV-01").Q("detail", "two acks\tone offset").D("at", -time.Second).End()
	tr.Line("net", "heal").End()

	want := `{"ns":1500,"lane":"agent-a","ev":"store.send","f":{"op":"put","key":"cg/a\"b\\c","n":7}}
{"ns":1500,"lane":"check","ev":"violation","f":{"inv":"INV-01","detail":"two acks\u0009one offset","at":-1000000000}}
{"ns":1500,"lane":"net","ev":"heal","f":{}}
`
	if got := string(tr.JSONL()); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	sum := sha256.Sum256(tr.JSONL())
	if tr.Sum() != hex.EncodeToString(sum[:]) || tr.Lines() != 3 {
		t.Fatal("the hash is not the sum of the lines")
	}
	if !strings.Contains(tr.Text(), "1500 agent-a store.send op=put key=cg/a\"b\\c n=7\n") || !strings.Contains(tr.Text(), `detail="two acks\tone offset"`) {
		t.Fatalf("text view:\n%s", tr.Text())
	}
	for _, l := range bytes.Split(bytes.TrimSpace(tr.JSONL()), []byte("\n")) {
		var ev struct {
			NS   int64          `json:"ns"`
			Lane string         `json:"lane"`
			Ev   string         `json:"ev"`
			F    map[string]any `json:"f"`
		}
		if err := json.Unmarshal(l, &ev); err != nil || ev.NS != 1500 || ev.Lane == "" {
			t.Fatalf("%s: %v", l, err)
		}
	}
}

func TestAKeptTraceHashesLikeAnUnkeptOne(t *testing.T) {
	sc, _ := Lookup("SC-14")
	cfg := sc.Build(3)
	plain := NewWorld(cfg).Run()
	cfg.Keep = true
	w := NewWorld(cfg)
	kept := w.Run()
	sum := sha256.Sum256(w.Trace().JSONL())
	if plain.TraceHash != kept.TraceHash || kept.TraceHash != hex.EncodeToString(sum[:]) {
		t.Fatal("keeping the trace changed its hash")
	}
}

// A run driven by its own decision log replays the seed exactly; driven by
// an empty log it injects nothing beyond the windows its parameters place.
func TestDecisionDrivenRunsReplayTheSeed(t *testing.T) {
	for _, id := range []string{"SC-03", "SC-05", "SC-09", "SC-14"} {
		sc, _ := Lookup(id)
		for seed := range seeds(t, 20) {
			cfg := sc.Build(seed)
			cfg.Record = true
			w := NewWorld(cfg)
			a := w.Run()
			cfg.Record, cfg.Driven, cfg.Decisions = false, true, w.Entropy().Decisions()
			if b := NewWorld(cfg).Run(); b.TraceHash != a.TraceHash || b.Events != a.Events {
				t.Fatalf("%s seed %d: the decision log replayed differently", id, seed)
			}
			cfg.Decisions = nil
			calm := NewWorld(cfg).Run()
			windows := len(cfg.Store.Faults.Windows) > 0 || cfg.Store.Faults.ThrottleRate > 0
			if !calm.OK() || calm.Decisions != 0 || calm.Faults != 0 && !windows {
				t.Fatalf("%s seed %d: an empty log still ran %d faults, %d decisions: %v", id, seed, calm.Faults, calm.Decisions, calm.Violations)
			}
		}
	}
}
