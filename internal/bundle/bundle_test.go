package bundle

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/sim"
)

var here = Build{Commit: "abc123", Go: "go1.27.5", Sim: "test"}

// planted finds a seed of SC-11 that the planted gc bug breaks.
func planted(t *testing.T) (*Bundle, *sim.Result) {
	t.Helper()
	sc, _ := sim.Lookup("SC-11")
	for seed := range uint64(40) {
		if b, res := Capture(sc, seed, sim.PlantGCSkipsSlotCheck, here); !res.OK() {
			return b, res
		}
	}
	t.Fatal("the planted gc bug broke none of 40 seeds")
	return nil, nil
}

func clean(t *testing.T) *Bundle {
	t.Helper()
	sc, _ := sim.Lookup("SC-03")
	b, res := Capture(sc, 7, "", here)
	if !res.OK() {
		t.Fatal(res.Violations)
	}
	return b
}

func TestAPlantedFailureRoundTripsThroughABundle(t *testing.T) {
	b, res := planted(t)
	m := b.Manifest
	if m.Expect != ExpectViolation || m.Violation == nil || m.Violation.Invariant != res.Violations[0].Invariant || m.Plant != sim.PlantGCSkipsSlotCheck {
		t.Fatalf("manifest %+v", m)
	}
	if m.Violation.AtEvent == 0 || m.Violation.AtEvent > m.Events || m.TraceSHA256 != res.TraceHash || m.DecisionCount == 0 {
		t.Fatalf("manifest %+v", m)
	}
	dir := filepath.Join(t.TempDir(), b.Dir())
	if err := Write(dir, b); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, b); err == nil {
		t.Fatal("overwrote a bundle")
	}
	got, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Manifest, m) || !slices.Equal(got.Decisions, b.Decisions) || string(got.Trace) != string(b.Trace) || string(got.Scenario) != string(b.Scenario) {
		t.Fatal("the bundle changed on the way through disk")
	}
	for _, f := range []string{ManifestFile, ScenarioFile, DecisionsFile, TraceFile} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.HasPrefix(b.Dir(), "sc11-"+m.Seed+"-") {
		t.Fatal(b.Dir())
	}
}

func TestBothReplaysReproduceTheRunOnTheSameBuild(t *testing.T) {
	for name, b := range map[string]*Bundle{"planted": first(planted(t)), "clean": clean(t)} {
		for _, mode := range []string{ReplaySeed, ReplayDecisions} {
			o, err := Replay(b, mode, here, false)
			if err != nil {
				t.Fatal(err)
			}
			if !o.SameBuild || !o.HashMatch || o.Check(b.Manifest) != nil {
				t.Fatalf("%s by %s: same %v, hash %v, %v", name, mode, o.SameBuild, o.HashMatch, o.Check(b.Manifest))
			}
		}
	}
}

func first(b *Bundle, _ *sim.Result) *Bundle { return b }

func TestSaveReplacesTheSameRunsBundle(t *testing.T) {
	b := clean(t)
	root := t.TempDir()
	for _, commit := range []string{"old", "new"} {
		b.Manifest.Build.Commit = commit
		dir, err := Save(root, b)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := Read(dir); err != nil || got.Manifest.Build.Commit != commit {
			t.Fatalf("%s: %+v %v", commit, got, err)
		}
	}
}

func TestReplayRefusesAnotherBuildUnlessAllowed(t *testing.T) {
	b := clean(t)
	other := here
	other.Commit = "def456"
	if _, err := Replay(b, "", other, false); err == nil || !strings.Contains(err.Error(), "--allow-build-mismatch") {
		t.Fatalf("got %v", err)
	}
	o, err := Replay(b, ReplayDecisions, other, true)
	if err != nil || o.SameBuild || o.Check(b.Manifest) != nil {
		t.Fatalf("%v %+v", err, o)
	}
}

// On the same build a replay whose trace differs is a failure in itself:
// something nondeterministic leaked in.
func TestADifferentTraceOnTheSameBuildFailsTheCheck(t *testing.T) {
	b := clean(t)
	b.Manifest.TraceSHA256 = strings.Repeat("0", 64)
	o, err := Replay(b, "", here, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Check(b.Manifest); err == nil || !strings.Contains(err.Error(), "nondeterminism") {
		t.Fatalf("got %v", err)
	}
}

// A bundle that expects its violation fails the check once the bug is gone,
// and one that expects a clean run fails if the bug comes back.
func TestTheCheckFollowsWhatTheBundleExpects(t *testing.T) {
	b, _ := planted(t)
	b.Manifest.Plant = ""
	o, err := Replay(b, ReplayDecisions, here, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Check(b.Manifest); err == nil || !strings.Contains(err.Error(), "expected INV-") {
		t.Fatalf("got %v", err)
	}
	b.Manifest.Expect, b.Manifest.Plant = ExpectClean, sim.PlantGCSkipsSlotCheck
	if o, err = Replay(b, ReplayDecisions, here, false); err != nil {
		t.Fatal(err)
	}
	if err := o.Check(b.Manifest); err == nil || !strings.Contains(err.Error(), "expected a clean run") {
		t.Fatalf("got %v", err)
	}
}

// A bundle of a fixed bug keeps its violation and the trace from before the
// fix, and must now replay clean; its hash is not compared.
func TestAFixedBugReplaysCleanWhateverItsOldTrace(t *testing.T) {
	b := clean(t)
	b.Manifest.Violation = &Violation{Invariant: "ALERT", Detail: "the old bug", AtEvent: 1}
	b.Manifest.TraceSHA256 = strings.Repeat("0", 64)
	if !b.Manifest.Fixed() || b.Manifest.Validate() != nil {
		t.Fatal(b.Manifest.Validate())
	}
	o, err := Replay(b, ReplayDecisions, here, false)
	if err != nil || o.HashMatch || o.Check(b.Manifest) != nil {
		t.Fatalf("%v %v", err, o.Check(b.Manifest))
	}
}

func TestReplayRefusesAScenarioThatNowDrawsDifferently(t *testing.T) {
	b := clean(t)
	b.Manifest.Scenario.Params["producers"] = 99.0
	if _, err := Replay(b, "", here, false); err == nil || !strings.Contains(err.Error(), "draws") {
		t.Fatalf("got %v", err)
	}
}

func TestManifestSchema(t *testing.T) {
	b := clean(t)
	raw, err := json.Marshal(b.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseManifest(raw); err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		edit func(m *Manifest)
		want string
	}{
		"version":           {func(m *Manifest) { m.Bundle = 2 }, "bundle version 2"},
		"id":                {func(m *Manifest) { m.ID = "XYZ" }, "12 hex digits"},
		"build":             {func(m *Manifest) { m.Build.Commit = "" }, "build needs"},
		"scenario id":       {func(m *Manifest) { m.Scenario.ID = "SC-1" }, "SC-NN"},
		"scenario file":     {func(m *Manifest) { m.Scenario.File = "../x.yaml" }, "file scenario.yaml"},
		"seed":              {func(m *Manifest) { m.Seed = "12" }, "want 0x"},
		"upper seed":        {func(m *Manifest) { m.Seed = "0xAB" }, "lower case"},
		"plant":             {func(m *Manifest) { m.Plant = "gremlin" }, "unknown plant"},
		"replay":            {func(m *Manifest) { m.Replay = "vibes" }, "replay \"vibes\""},
		"minimized by seed": {func(m *Manifest) { m.Minimized = &Minimized{Events: 3} }, "minimized"},
		"expect":            {func(m *Manifest) { m.Expect = "maybe" }, "expect \"maybe\""},
		"no violation":      {func(m *Manifest) { m.Expect = ExpectViolation }, "records none"},
		"late violation": {func(m *Manifest) {
			m.Violation = &Violation{Invariant: "INV-01", Detail: "x", AtEvent: m.Events + 1}
		}, "within the run"},
		"files": {func(m *Manifest) { m.Trace = "trace.txt" }, "files must be"},
		"hash":  {func(m *Manifest) { m.TraceSHA256 = "beef" }, "trace_sha256"},
		"time":  {func(m *Manifest) { m.VirtualMs = sim.MaxVirtual.Milliseconds() + 1 }, "counts"},
	}
	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			m := b.Manifest
			m.Scenario.Params = b.Manifest.Scenario.Params
			tt.edit(&m)
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ParseManifest(raw); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
	for name, raw := range map[string]string{
		"unknown field": strings.Replace(string(raw), `"bundle":1`, `"bundle":1,"extra":true`, 1),
		"trailing":      string(raw) + "{}",
	} {
		if _, err := ParseManifest([]byte(raw)); err == nil {
			t.Fatalf("%s: parsed", name)
		}
	}
}

func TestReadCatchesTampering(t *testing.T) {
	b := clean(t)
	cases := map[string]struct {
		edit func(dir string)
		want string
	}{
		"trace": {func(dir string) {
			mustWrite(t, filepath.Join(dir, TraceFile), compress([]byte(`{"ns":0,"lane":"x","ev":"y","f":{}}`+"\n")))
		}, "trace_sha256"},
		"scenario": {func(dir string) {
			mustWrite(t, filepath.Join(dir, ScenarioFile), append(slices.Clone(b.Scenario), '\n'))
		}, "sha256"},
		"repeated decision": {func(dir string) {
			d := b.Decisions[0]
			d2 := d
			d2.Seq += 1_000_000
			raw, _ := encodeDecisions([]sim.Decision{d, d2})
			mustWrite(t, filepath.Join(dir, DecisionsFile), compress(raw))
		}, "repeated"},
		"decision count": {func(dir string) {
			raw, _ := encodeDecisions(b.Decisions[:1])
			mustWrite(t, filepath.Join(dir, DecisionsFile), compress(raw))
		}, "the manifest says"},
		"not zstd": {func(dir string) {
			mustWrite(t, filepath.Join(dir, DecisionsFile), []byte("plain"))
		}, DecisionsFile},
		"id": {func(dir string) {
			m := b.Manifest
			m.ID = "000000000000"
			raw, _ := json.Marshal(m)
			mustWrite(t, filepath.Join(dir, ManifestFile), raw)
		}, "id does not match"},
	}
	if len(b.Decisions) < 2 {
		t.Fatalf("%d decisions", len(b.Decisions))
	}
	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "b")
			if err := Write(dir, b); err != nil {
				t.Fatal(err)
			}
			tt.edit(dir)
			if _, err := Read(dir); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func mustWrite(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSeedsPrintAndParse(t *testing.T) {
	for _, s := range []uint64{0, 1, 0xa91f72, 1<<64 - 1} {
		if got, err := ParseSeed(FormatSeed(s)); err != nil || got != s {
			t.Fatalf("%d: %d %v", s, got, err)
		}
	}
}

func TestCurrentBuildNamesTheToolchain(t *testing.T) {
	b := CurrentBuild("9.9.9")
	if b.Go == "" || b.Sim != "9.9.9" || b.Commit == "" {
		t.Fatalf("%+v", b)
	}
}
