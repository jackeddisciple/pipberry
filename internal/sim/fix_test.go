package sim

import (
	"bytes"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func reparse(t *testing.T, sp *Spec) *Spec {
	t.Helper()
	out, err := ParseSpec(sp.YAML())
	if err != nil {
		t.Fatalf("%v in\n%s", err, sp.YAML())
	}
	return out
}

// A scenario fixed at a seed writes down all that the seed drew: it builds
// the same run, from any seed, and reads back from its own file.
func TestFixWritesDownWhatASeedDrew(t *testing.T) {
	for _, sc := range Scenarios() {
		for seed := range uint64(100) {
			want := sc.Build(seed)
			fixed := reparse(t, sc.Spec.Fix(seed))
			got := fixed.Build(seed + 1)
			got.Seed = seed
			if len(got.Buggify) == 0 && len(want.Buggify) == 0 {
				got.Buggify = want.Buggify
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s seed %d:\n got %+v\nwant %+v\n%s", sc.ID, seed, got, want, fixed.YAML())
			}
			if again := fixed.Fix(seed + 2); !bytes.Equal(again.YAML(), fixed.YAML()) {
				t.Fatalf("%s seed %d: fixing a fixed scenario changed it:\n%s\n%s", sc.ID, seed, fixed.YAML(), again.YAML())
			}
		}
	}
}

func TestYAMLKeepsEveryRange(t *testing.T) {
	for _, sc := range Scenarios() {
		if got := reparse(t, sc.Spec); !reflect.DeepEqual(got, sc.Spec) {
			t.Errorf("%s:\n got %+v\nwant %+v\n%s", sc.ID, got, sc.Spec, sc.Spec.YAML())
		}
	}
}

func TestAWindowCanStartAtAFixedTime(t *testing.T) {
	sp := mustSpec(t, minimal+`
store:
  windows:
    - {kind: outage_fail, count: 1, for: 2s, at: 0s}
    - {kind: spike, count: 1, for: [1s, 2s], factor: 4, at: 1500ms}
`)
	for seed := range uint64(20) {
		ws := sp.Build(seed).Store.Faults.Windows
		if len(ws) != 2 || ws[0].From != 0 || ws[0].Until != 2*time.Second || ws[1].From != 1500*time.Millisecond {
			t.Fatalf("%+v", ws)
		}
	}
	if got := reparse(t, sp); !reflect.DeepEqual(got, sp) {
		t.Fatalf("%s", sp.YAML())
	}
	if _, err := ParseSpec([]byte(minimal + "store:\n  windows:\n    - {kind: outage_fail, count: 1, for: 2s, at: 11m}\n")); err == nil {
		t.Fatal("a window may start after any run is over")
	}
}

// Cut short, a run is a prefix of the whole one, and what only holds at
// rest is not asked of it.
func TestStopAfterCutsARunShort(t *testing.T) {
	sc, _ := Lookup("SC-11")
	cfg := sc.Build(53)
	cfg.Plant, cfg.Keep = PlantGCSkipsSlotCheck, true
	whole := NewWorld(cfg).Run()
	first := whole.Violations[0]
	if first.Invariant != "INV-10" {
		t.Fatalf("%+v", first)
	}
	cfg.StopAfter = first.Event
	cut := NewWorld(cfg).Run()
	if cut.Stop != Cut || cut.Events != first.Event || cut.Violations[0] != first {
		t.Fatalf("stopped %v after %d events with %+v", cut.Stop, cut.Events, cut.Violations)
	}
	if len(cut.Trace) >= len(whole.Trace) || whole.Trace[:len(cut.Trace)] != cut.Trace {
		t.Fatal("the cut run is not a prefix of the whole one")
	}
	cfg.StopAfter--
	if early := NewWorld(cfg).Run(); !early.OK() {
		t.Fatalf("an event earlier: %+v", early.Violations)
	}
	// A cut at or past the end changes nothing.
	for _, n := range []uint64{whole.Events, whole.Events + 5} {
		cfg.StopAfter = n
		if r := NewWorld(cfg).Run(); r.Stop != Done || r.TraceHash != whole.TraceHash {
			t.Fatalf("cut at %d of %d: stopped %v", n, whole.Events, r.Stop)
		}
	}
}

// A cut must not hide a run that never settles.
func TestACutDoesNotHideARunThatDoesNotSettle(t *testing.T) {
	cfg := Config{Seed: 1, Active: time.Second, Quiet: time.Second, Store: StoreConfig{Profile: memory.S3Strong}, Chaos: func(w *World) {
		var tick func()
		tick = func() { w.s.After(10*time.Millisecond, tick) }
		tick()
		w.probes = append(w.probes, &Producer{})
	}}
	whole := NewWorld(cfg).Run()
	if whole.Stop != TimeLimit || whole.Violations[0].Invariant != "INV-15" {
		t.Fatalf("%v %+v", whole.Stop, whole.Violations)
	}
	cfg.StopAfter = whole.Events
	if r := NewWorld(cfg).Run(); r.Stop != TimeLimit || r.OK() {
		t.Fatalf("%v %+v", r.Stop, r.Violations)
	}
}

// Every choice follows the decision it belongs to, on the same stream, so
// a minimizer can take the two out together.
func TestAChoiceFollowsItsDecision(t *testing.T) {
	seen := map[string]bool{}
	for _, sc := range Scenarios() {
		for seed := range uint64(12) {
			cfg := sc.Build(seed)
			cfg.Record = true
			w := NewWorld(cfg)
			w.Run()
			ds := w.Entropy().Decisions()
			for i, d := range ds {
				if !d.Choice() {
					if d.Value != 1 {
						t.Fatalf("%+v is not a choice, and not a plain yes", d)
					}
					continue
				}
				seen[d.Site] = true
				if i == 0 || ds[i-1].Choice() || ds[i-1].Stream != d.Stream {
					t.Fatalf("%s seed %d: %+v follows no decision", sc.ID, seed, d)
				}
			}
		}
	}
	var got []string
	for site := range seen {
		got = append(got, site)
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"producer.rate_mode", "store.apply_delay"}) {
		t.Fatalf("choices seen: %v", got)
	}
}
