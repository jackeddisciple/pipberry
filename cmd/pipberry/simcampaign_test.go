package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
)

func runCode(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

type campaignReport struct {
	Seeds    int    `json:"seeds"`
	Failed   int    `json:"failed"`
	Digest   string `json:"digest"`
	Machine  struct{ OS, Arch string }
	Failures []struct {
		Scenario, Invariant, Bundle string
		Seed                        uint64
	} `json:"failures"`
	Combos []struct {
		Features []string `json:"features"`
		Failed   int      `json:"failed"`
	} `json:"failing_combos"`
	SeedsPerMinCore float64 `json:"seeds_per_min_core"`
}

func report(t *testing.T, path string) campaignReport {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r campaignReport
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestSimCampaignIsTheSameWhateverTheWorkers(t *testing.T) {
	dir := t.TempDir()
	one, four := filepath.Join(dir, "one.json"), filepath.Join(dir, "four.json")
	out := runOK(t, "sim", "campaign", "--scenario", "all", "--seeds", "42", "--parallel", "1", "--report", one)
	runOK(t, "sim", "campaign", "--scenario", "all", "--seeds", "42", "--parallel", "4", "--report", four)
	a, b := report(t, one), report(t, four)
	if a.Seeds != 42 || a.Failed != 0 || a.Digest == "" || a.Digest != b.Digest || a.Machine.OS == "" || a.SeedsPerMinCore <= 0 {
		t.Fatalf("%+v\n%+v", a, b)
	}
	if !strings.Contains(out, "SC-14 swarm") || !strings.Contains(out, "seeds/min/core") || !strings.Contains(out, a.Digest) {
		t.Fatalf("summary:\n%s", out)
	}
}

func TestSimCampaignRunsACustomScenarioFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "mine.yaml")
	src := `id: SC-90
name: mine
about: a tiny custom scenario
invariants: [INV-01]
cluster:
  agents: 1
  topics:
    - {name: orders, partitions: 1, cg_size: 1}
workload:
  producers: 2
  consumers: 1
  batches: {min: 2, max: 3}
  records: {min: 1, max: 2}
  value_bytes: {min: 8, max: 16}
  think: [0s, 10ms]
`
	if err := os.WriteFile(file, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	if out := runOK(t, "sim", "campaign", "--file", file, "--seeds", "5"); !strings.Contains(out, "SC-90 mine") {
		t.Fatal(out)
	}
	if out := runOK(t, "sim", "run", "--file", file, "--seed", "2"); !strings.Contains(out, "result      ok") {
		t.Fatal(out)
	}
	if err := os.WriteFile(file, []byte(src+"flavor: x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runCode("sim", "campaign", "--file", file, "--seeds", "5"); code != 2 || !strings.Contains(stderr, "flavor") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}

// A planted bug goes from a campaign to a bundle to a replay that still
// finds it, by seed and by decisions, and a corpus replay of the bundles.
func TestSimPlantedFailureGoesFromCampaignToBundleToReplay(t *testing.T) {
	dir := t.TempDir()
	bundles, rep := filepath.Join(dir, "bundles"), filepath.Join(dir, "r.json")
	code, out, _ := runCode("sim", "campaign", "--scenario", "SC-11", "--seeds", "6", "--plant", "gc-skips-slot-check", "--bundles", bundles, "--max-bundles", "2", "--report", rep)
	r := report(t, rep)
	if code != 1 || r.Failed == 0 || len(r.Combos) == 0 || !strings.Contains(out, "bundle "+bundles) {
		t.Fatalf("exit %d, %+v\n%s", code, r, out)
	}
	written := 0
	for _, f := range r.Failures {
		if f.Bundle == "" {
			continue
		}
		written++
		for _, mode := range []string{"seed", "decisions"} {
			if out := runOK(t, "sim", "replay", "--bundle", f.Bundle, "--mode", mode); !strings.Contains(out, "expect      "+f.Invariant) || !strings.Contains(out, "matches the bundle") {
				t.Fatalf("%s replay:\n%s", mode, out)
			}
		}
	}
	if written != min(2, r.Failed) {
		t.Fatalf("%d bundles for %d failures", written, r.Failed)
	}
	if out := runOK(t, "sim", "replay", "--corpus", bundles); !strings.Contains(out, "0 failed") || !strings.Contains(out, "by decisions and seed") {
		t.Fatal(out)
	}
	trace := runOK(t, "sim", "replay", "--bundle", r.Failures[0].Bundle, "--trace")
	if !strings.Contains(trace, " check violation inv=INV-") {
		t.Fatalf("no violation in the trace:\n%.300s", trace)
	}
	var j struct {
		OK        bool `json:"ok"`
		HashMatch bool `json:"hash_match"`
	}
	if err := json.Unmarshal([]byte(runOK(t, "--json", "sim", "replay", "--bundle", r.Failures[0].Bundle)), &j); err != nil || !j.OK || !j.HashMatch {
		t.Fatalf("%+v %v", j, err)
	}
}

func TestSimReplayRefusesAnotherBuildUnlessAllowed(t *testing.T) {
	bundles := filepath.Join(t.TempDir(), "b")
	runCode("sim", "campaign", "--scenario", "SC-11", "--seeds", "3", "--plant", "gc-skips-slot-check", "--bundles", bundles, "--max-bundles", "1")
	dirs, _ := filepath.Glob(filepath.Join(bundles, "*"))
	if len(dirs) != 1 {
		t.Fatalf("%v", dirs)
	}
	manifest := filepath.Join(dirs[0], "bundle.json")
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m["build"].(map[string]any)["sim"] = "0.0.1"
	raw, _ = json.Marshal(m)
	if err := os.WriteFile(manifest, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runCode("sim", "replay", "--bundle", dirs[0]); code == 0 || !strings.Contains(stderr, "--allow-build-mismatch") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	out := runOK(t, "sim", "replay", "--bundle", dirs[0], "--allow-build-mismatch", "--mode", "decisions")
	if !strings.Contains(out, "recorded by") || !strings.Contains(out, "result      ok") {
		t.Fatal(out)
	}
	if out := runOK(t, "sim", "replay", "--corpus", bundles); !strings.Contains(out, "by decisions\n") {
		t.Fatal(out)
	}
}

func TestSimCampaignDoubleRunAndExpectedDigest(t *testing.T) {
	out := runOK(t, "sim", "campaign", "--scenario", "all", "--seeds", "28", "--double")
	if !strings.Contains(out, "28 seeds agree under GOMAXPROCS 1") {
		t.Fatal(out)
	}
	_, rest, ok := strings.Cut(out, "digest")
	if !ok {
		t.Fatal(out)
	}
	digest := strings.Fields(rest)[0]
	runOK(t, "sim", "campaign", "--scenario", "all", "--seeds", "28", "--expect-digest", digest)
	code, _, stderr := runCode("sim", "campaign", "--scenario", "all", "--seeds", "28", "--expect-digest", strings.Repeat("0", 64))
	if code != 1 || !strings.Contains(stderr, "traced differently") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if code, out, _ := runCode("sim", "campaign", "--scenario", "SC-11", "--seeds", "6", "--plant", "gc-skips-slot-check", "--double"); code != 1 || !strings.Contains(out, "agree") {
		t.Fatalf("a double run with failing seeds exited %d: %s", code, out)
	}
}

// Any run that fails leaves a bundle behind, and running it again replaces
// the bundle rather than failing on it.
func TestSimRunBundlesWhatFails(t *testing.T) {
	bundles := filepath.Join(t.TempDir(), "bundles")
	args := []string{"sim", "run", "--scenario", "SC-11", "--plant", "gc-skips-slot-check", "--bundles", bundles}
	code, out, _ := runCode(append(args, "--seeds", "4", "--json")...)
	var sweeps []struct {
		Failed []struct {
			Seed   uint64 `json:"seed"`
			Bundle string `json:"bundle"`
		} `json:"failed"`
	}
	if err := json.Unmarshal([]byte(out), &sweeps); err != nil || code != 1 || len(sweeps) != 1 || len(sweeps[0].Failed) == 0 {
		t.Fatalf("exit %d, %v:\n%s", code, err, out)
	}
	f := sweeps[0].Failed[0]
	runOK(t, "sim", "replay", "--bundle", f.Bundle)
	for range 2 {
		code, out, stderr := runCode(append(args, "--seed", strconv.FormatUint(f.Seed, 10))...)
		if code != 1 || !strings.Contains(out, "bundle      "+f.Bundle) {
			t.Fatalf("exit %d:\n%s%s", code, out, stderr)
		}
	}
	args[len(args)-1] = ""
	if code, out, _ := runCode(append(args, "--seed", strconv.FormatUint(f.Seed, 10))...); code != 1 || strings.Contains(out, "bundle ") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}

func TestSimCampaignSendsHistoriesToTheVerifier(t *testing.T) {
	t.Setenv("PIPBERRY_VERIFY", audittest.Program(t))
	rep := filepath.Join(t.TempDir(), "r.json")
	if out := runOK(t, "sim", "campaign", "--scenario", "all", "--seeds", "56", "--verify", "2", "--bundles", "", "--report", rep); !strings.Contains(out, "verified    28 histories, 0 with findings\n") {
		t.Error(out)
	}
	code, out, _ := runCode("sim", "campaign", "--scenario", "SC-14", "--seeds", "6", "--verify", "1", "--plant", "offsets-past-log", "--bundles", "")
	if code != 1 || !strings.Contains(out, "V-15") {
		t.Errorf("exit %d\n%s", code, out)
	}
	if code, _, errOut := runCode("sim", "campaign", "--scenario", "SC-14", "--seeds", "6", "--verify", "1", "--double"); code != 2 || !strings.Contains(errOut, "--verify") {
		t.Errorf("exit %d, %s", code, errOut)
	}
	t.Setenv("PIPBERRY_VERIFY", "/nowhere/pipberry-verify")
	if code, _, errOut := runCode("sim", "campaign", "--scenario", "SC-14", "--seeds", "6", "--verify", "1"); code == 0 || !strings.Contains(errOut, "nowhere") {
		t.Errorf("exit %d, %s", code, errOut)
	}
}
