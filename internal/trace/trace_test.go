package trace_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

var update = flag.Bool("update", false, "rewrite docs/schemas/trace.schema.json")

var schemaFile = filepath.Join("..", "..", "docs", "schemas", "trace.schema.json")

func run(cfg sim.Config) *sim.World {
	cfg.Keep = true
	w := sim.NewWorld(cfg)
	w.Run()
	return w
}

// Every line every scenario writes follows the schema, and every event the
// schema names is really written, so neither can drift from the other.
func TestTracesFollowTheSchema(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]bool{}
	check := func(t *testing.T, w *sim.World) {
		t.Helper()
		events, err := trace.Parse(w.Trace().JSONL())
		if err != nil || uint64(len(events)) != w.Trace().Lines() {
			t.Fatalf("%d of %d lines: %v", len(events), w.Trace().Lines(), err)
		}
		mu.Lock()
		defer mu.Unlock()
		for i := range events {
			if err := trace.Check(&events[i]); err != nil {
				t.Fatalf("line %d: %v: %s", i+1, err, events[i].String())
			}
			seen[events[i].Ev] = true
		}
	}
	t.Run("scenarios", func(t *testing.T) {
		for _, sc := range sim.Scenarios() {
			t.Run(sc.ID, func(t *testing.T) {
				t.Parallel()
				for seed := range uint64(12) {
					check(t, run(sc.Build(seed)))
				}
			})
		}
	})
	pruned, _ := sim.Lookup("SC-15")
	check(t, run(pruned.Build(14)))
	sc, _ := sim.Lookup("SC-01")
	odd := sc.Build(1)
	odd.Strict = false
	odd.Chaos = func(w *sim.World) {
		w.During(time.Second, func() { w.Network().HalfOpen("producer-0", "agent-a") })
	}
	check(t, run(odd))
	odd.Chaos, odd.Budget = nil, store.Budget{ClassA: 40, ClassB: 80, Reserve: 4}
	check(t, run(odd))
	odd.Budget, odd.Store.Profile = store.Budget{}, memory.StaleGet
	check(t, run(odd))
	odd.Store.Profile, odd.AllowUnsafe = memory.QuorumSkip, true
	odd.Store.Faults.Windows = []sim.Window{{Kind: sim.QuorumLoss, From: time.Second, Until: 2 * time.Second}}
	check(t, run(odd))
	for _, k := range trace.Kinds {
		if !seen[k.Ev] {
			t.Errorf("no run wrote %q", k.Ev)
		}
	}
}

func TestParsedEventsPrintAsTheTextTrace(t *testing.T) {
	sc, _ := sim.Lookup("SC-11")
	cfg := sc.Build(0x35)
	cfg.Plant = sim.PlantGCSkipsSlotCheck
	w := run(cfg)
	events, err := trace.Parse(w.Trace().JSONL())
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(w.Trace().Text(), "\n"), "\n")
	if len(lines) != len(events) {
		t.Fatalf("%d lines, %d events", len(lines), len(events))
	}
	for i, l := range lines {
		if got := events[i].String(); got != l {
			t.Fatalf("line %d:\n%s\n%s", i+1, got, l)
		}
	}
}

func TestParseIsStrict(t *testing.T) {
	ok := `{"ns":5,"lane":"net","ev":"heal","f":{}}` + "\n"
	if got, err := trace.Parse([]byte(ok + ok)); err != nil || len(got) != 2 || got[0].At() != 5 {
		t.Fatalf("%v %v", got, err)
	}
	for name, line := range map[string]string{
		"not json":      `nope`,
		"unknown key":   `{"ns":5,"lane":"net","ev":"heal","f":{},"x":1}`,
		"no fields":     `{"ns":5,"lane":"net","ev":"heal"}`,
		"no time":       `{"lane":"net","ev":"heal","f":{}}`,
		"negative time": `{"ns":-1,"lane":"net","ev":"heal","f":{}}`,
		"nested field":  `{"ns":5,"lane":"net","ev":"heal","f":{"a":{}}}`,
		"a bool":        `{"ns":5,"lane":"net","ev":"heal","f":{"a":true}}`,
		"a fraction":    `{"ns":5,"lane":"net","ev":"heal","f":{"a":1.5}}`,
		"fields a list": `{"ns":5,"lane":"net","ev":"heal","f":[]}`,
		"two objects":   `{"ns":5,"lane":"net","ev":"heal","f":{}} {}`,
		"back in time":  `{"ns":4,"lane":"net","ev":"heal","f":{}}`,
	} {
		if _, err := trace.Parse([]byte(ok + line + "\n")); err == nil || !strings.Contains(err.Error(), "line 2") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCheckNamesWhatIsWrong(t *testing.T) {
	for name, tt := range map[string]struct{ line, want string }{
		"unknown event": {`{"ns":5,"lane":"net","ev":"boom","f":{}}`, `no event "boom"`},
		"wrong lane":    {`{"ns":5,"lane":"agent-a","ev":"heal","f":{}}`, "want net"},
		"unknown field": {`{"ns":5,"lane":"net","ev":"heal","f":{"x":1}}`, `no field "x"`},
		"missing field": {`{"ns":5,"lane":"gc","ev":"gc.delete","f":{}}`, "needs key"},
		"wrong type":    {`{"ns":5,"lane":"gc","ev":"gc.delete","f":{"key":1}}`, "wrong type"},
	} {
		ev, err := trace.Parse([]byte(tt.line))
		if err != nil {
			t.Fatal(err)
		}
		if err := trace.Check(&ev[0]); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSchemaIsCurrent(t *testing.T) {
	if !slices.IsSortedFunc(trace.Kinds, func(a, b trace.Kind) int { return strings.Compare(a.Ev, b.Ev) }) {
		t.Fatal("Kinds must be sorted by name")
	}
	got := trace.Schema()
	if !json.Valid(got) {
		t.Fatal("the schema is not JSON")
	}
	if *update {
		if err := os.MkdirAll(filepath.Dir(schemaFile), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(schemaFile, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s is stale: run make golden", schemaFile)
	}
}
