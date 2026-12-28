package inspect

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

var update = flag.Bool("update", false, "rewrite the golden files in testdata")

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s differs, run make golden if that is meant; got:\n%s", name, got)
	}
}

// sample is a bundle around a hand-written trace.
func sample(t *testing.T) *bundle.Bundle {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "trace.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return &bundle.Bundle{Trace: raw, Manifest: bundle.Manifest{
		ID: "0123456789ab", Scenario: bundle.Scenario{ID: "SC-11", Name: "retention-and-gc"}, Seed: "0x2a", Plant: "gc-skips-slot-check",
		Violation: &bundle.Violation{Invariant: "INV-10", AtEvent: 31, VirtualMs: 505, Detail: "a segment was deleted while orders.g0 record 2 references it"},
		Events:    44, VirtualMs: 5200, Minimized: &bundle.Minimized{Events: 44, Faults: 3, FromEvents: 7311},
		Note: "BZ-07 the gc deletes segments whose intent slots are still open",
	}}
}

func timeline(t *testing.T) *Timeline {
	t.Helper()
	tl, err := OfBundle(sample(t))
	if err != nil {
		t.Fatal(err)
	}
	return tl
}

func text(t *testing.T, tl *Timeline) string {
	t.Helper()
	var b bytes.Buffer
	if err := tl.Text(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestSampleFollowsTheSchema(t *testing.T) {
	events, err := trace.Parse(sample(t).Trace)
	if err != nil {
		t.Fatal(err)
	}
	for i := range events {
		if err := trace.Check(&events[i]); err != nil {
			t.Errorf("line %d: %v", i+1, err)
		}
	}
}

func TestGoldenText(t *testing.T) {
	golden(t, "timeline.txt", []byte(text(t, timeline(t).View(Filter{}))))
	golden(t, "timeline_all.txt", []byte(text(t, timeline(t).View(Filter{All: true}))))
}

func html(t *testing.T, tl *Timeline, all bool) string {
	t.Helper()
	var b bytes.Buffer
	if err := tl.HTML(&b, all); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// The page stands alone: every entry is in it, escaped, and it loads and
// runs nothing.
func TestGoldenHTML(t *testing.T) {
	tl := timeline(t)
	page := html(t, tl, false)
	golden(t, "timeline.html", []byte(page))
	if n := strings.Count(page, "<tr"); n != len(tl.Entries)+1 {
		t.Errorf("%d rows for %d entries", n, len(tl.Entries))
	}
	if strings.Count(page, `id="violation"`) != 1 {
		t.Error("want one anchor at the violation")
	}
	for _, bad := range []string{"<script", "src=", "http:", "https:", "@import", "url(", "ZgotmplZ"} {
		if strings.Contains(page, bad) {
			t.Errorf("the page holds %q", bad)
		}
	}
	tl.Entries[0].Text = `<script>alert(1)</script>`
	if page := html(t, tl, true); strings.Contains(page, "<script") || !strings.Contains(page, `id="routine" checked`) {
		t.Error("a trace can inject markup, or all is not honored")
	}
}

func TestALongPageLeavesRoutineOut(t *testing.T) {
	tl := timeline(t)
	for range most {
		tl.Entries = append(tl.Entries, Entry{Lane: "store", Text: "nothing new", Detail: true})
	}
	routine := 0
	for _, e := range tl.Entries {
		if e.Detail {
			routine++
		}
	}
	page := html(t, tl, false)
	if n := strings.Count(page, "<tr"); n != len(tl.Entries)-routine+1 || !strings.Contains(page, strconv.Itoa(routine)+" routine entries") || strings.Contains(page, `id="routine"`) {
		t.Errorf("%d rows for %d entries, %d of them routine", n, len(tl.Entries), routine)
	}
	if n := strings.Count(html(t, tl, true), "<tr"); n != len(tl.Entries)+1 {
		t.Errorf("%d rows for %d entries with all of them", n, len(tl.Entries))
	}
}

// Every event the schema knows reads as words, not as its trace line.
func TestEveryEventIsWorded(t *testing.T) {
	for _, k := range trace.Kinds {
		e := trace.Event{Lane: "agent-a", Ev: k.Ev}
		for _, f := range k.Fields {
			e.F = append(e.F, trace.Field{Key: f.Name, Str: "x", Int: 7, IsInt: f.Type != trace.Str})
		}
		if k.Ev == "store.send" {
			e.F[0].Str = "put"
		}
		tl := OfTrace([]trace.Event{e})
		if got := tl.Entries[0].Text; got == "" || got == k.Ev || strings.Contains(got, "=") {
			t.Errorf("%s reads %q", k.Ev, got)
		}
	}
	odd := trace.Event{Lane: "agent-a", Ev: "teleport", F: []trace.Field{{Key: "to", Str: "mars"}}}
	if e := OfTrace([]trace.Event{odd}).Entries[0]; e.Text != "teleport to=mars" || !e.Detail {
		t.Errorf("an unknown event reads %+v", e)
	}
}

func TestFilters(t *testing.T) {
	tl := timeline(t)
	v := tl.View(Filter{Lanes: []string{"agent-b"}, All: true})
	for _, e := range v.Entries {
		if e.Lane != "agent-b" && e.Class != Violation {
			t.Fatalf("%+v", e)
		}
	}
	if len(v.Lanes) != 2 || v.Lanes[0] != "agent-b" || v.Lanes[1] != trace.LaneCheck {
		t.Fatalf("lanes %v", v.Lanes)
	}
	v = tl.View(Filter{From: 200 * time.Millisecond, Until: 300 * time.Millisecond})
	for _, e := range v.Entries {
		if (e.At < 200*time.Millisecond || e.At > 300*time.Millisecond) && e.Class != Violation {
			t.Fatalf("%+v", e)
		}
	}
	if len(v.Entries) != 4 || len(tl.Entries) < 40 {
		t.Fatalf("%d entries of %d", len(v.Entries), len(tl.Entries))
	}
}

// A violation only the run's history shows is not in the trace: the
// manifest's goes on the timeline where it happened.
func TestAViolationMissingFromTheTraceIsMarked(t *testing.T) {
	b := sample(t)
	b.Manifest.Violation = &bundle.Violation{Invariant: "INV-03", AtEvent: 28, VirtualMs: 420, Detail: "a fresh read missed an ack"}
	tl, err := OfBundle(b)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range tl.Entries {
		if e.Class == Violation && strings.HasPrefix(e.Text, "INV-03") {
			if prev := tl.Entries[i-1]; prev.Class != Fetch || prev.At != e.At {
				t.Fatalf("marked after %+v", prev)
			}
			return
		}
	}
	t.Fatal("not marked")
}

func TestKeysHoldNoTimeOrRandomPart(t *testing.T) {
	tl := timeline(t)
	for i := range tl.Entries {
		if strings.Contains(tl.Entries[i].Key(), "N8KVFN") {
			t.Fatal(tl.Entries[i].Key())
		}
	}
	if !strings.Contains(text(t, tl), "agent-a-1…N8KVFN") {
		t.Fatal("the segment is not named")
	}
}

func TestABrokenTraceIsAnError(t *testing.T) {
	if _, err := OfBundle(&bundle.Bundle{Trace: []byte("nope\n")}); err == nil {
		t.Fatal("no error")
	}
}
