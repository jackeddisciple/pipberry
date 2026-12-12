package storetest

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestCasesAreUniqueAndCoverEveryCapability(t *testing.T) {
	cases := Cases()
	if len(cases) < 25 {
		t.Fatalf("%d cases, want at least 25", len(cases))
	}
	seen := map[string]bool{}
	perCap := map[Capability]int{}
	for _, c := range cases {
		if seen[c.Name] || c.Doc == "" || c.run == nil {
			t.Errorf("case %q: duplicate, undocumented or empty", c.Name)
		}
		seen[c.Name] = true
		if want := strings.ToLower(string(c.Cap)) + "/"; !strings.HasPrefix(c.Name, want) {
			t.Errorf("case %q filed under %s", c.Name, c.Cap)
		}
		perCap[c.Cap]++
	}
	for _, c := range Capabilities() {
		if perCap[c] == 0 {
			t.Errorf("no case covers %s", c)
		}
	}
}

func TestCheckRecordsPassFailSkipAndPanic(t *testing.T) {
	synthetic := []Case{
		{Name: "pass", run: func(T, Fixture, options) {}},
		{Name: "error", run: func(t T, _ Fixture, _ options) { t.Errorf("first"); t.Errorf("second") }},
		{Name: "fatal", run: func(t T, _ Fixture, _ options) { t.Fatalf("stop"); t.Errorf("unreachable") }},
		{Name: "skip", run: func(t T, _ Fixture, _ options) { t.Skipf("cannot"); t.Errorf("unreachable") }},
		{Name: "panic", run: func(T, Fixture, options) { panic("boom") }},
		{Name: "context", run: func(t T, _ Fixture, _ options) {
			if t.Context().Value(ctxKey{}) != "v" {
				t.Errorf("context not passed through")
			}
		}},
	}
	s := Suite{New: MemoryFactory(memory.S3Strong, 1)}
	rep := s.check(context.WithValue(context.Background(), ctxKey{}, "v"), synthetic)
	want := map[string]Status{"pass": Pass, "error": Fail, "fatal": Fail, "skip": Skip, "panic": Fail, "context": Pass}
	for _, r := range rep.Results {
		if r.Status != want[r.Name] {
			t.Errorf("%s: %s %v", r.Name, r.Status, r.Messages)
		}
	}
	if got := rep.Results[1].Messages; !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("messages %v", got)
	}
	if got := rep.Results[2].Messages; !slices.Equal(got, []string{"stop"}) {
		t.Errorf("fatal kept running: %v", got)
	}
	if !strings.Contains(rep.Results[4].Messages[0], "boom") {
		t.Errorf("panic message %v", rep.Results[4].Messages)
	}
	if !slices.Equal(rep.Failed(), []string{"error", "fatal", "panic"}) || rep.Count(Pass) != 2 || rep.Count(Skip) != 1 || rep.OK() {
		t.Errorf("report %v pass=%d skip=%d", rep.Failed(), rep.Count(Pass), rep.Count(Skip))
	}
}

type ctxKey struct{}

func TestOptionsDefaults(t *testing.T) {
	if o := (Suite{}).options(); o.writers != 8 || o.trials != 10 {
		t.Fatalf("defaults %+v", o)
	}
	if o := (Suite{Writers: 3, Trials: 2}).options(); o.writers != 3 || o.trials != 2 {
		t.Fatalf("overrides %+v", o)
	}
}
