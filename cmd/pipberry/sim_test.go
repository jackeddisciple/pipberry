package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func runOK(t *testing.T, args ...string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("%v: exit %d: %s", args, code, stderr.String())
	}
	return stdout.String()
}

func TestSimScenariosListsTheCatalog(t *testing.T) {
	out := runOK(t, "sim", "scenarios")
	for _, sc := range sim.Scenarios() {
		if !strings.Contains(out, sc.ID) || !strings.Contains(out, sc.Name) {
			t.Fatalf("%s missing from:\n%s", sc.ID, out)
		}
	}
	var list []struct{ ID, Name string }
	if err := json.Unmarshal([]byte(runOK(t, "sim", "scenarios", "--json")), &list); err != nil || len(list) != len(sim.Scenarios()) {
		t.Fatalf("json: %v %v", list, err)
	}
}

func TestSimRunOneSeedIsReproducible(t *testing.T) {
	a := runOK(t, "sim", "run", "--scenario", "SC-05", "--seed", "3")
	if b := runOK(t, "sim", "run", "--scenario", "takeover-storm", "--seed", "3"); a != b {
		t.Fatalf("one seed, two outputs:\n%s\n%s", a, b)
	}
	if !regexp.MustCompile(`trace\s+[0-9a-f]{64}\n`).MatchString(a) || !strings.Contains(a, "result      ok") {
		t.Fatalf("summary:\n%s", a)
	}
	if c := runOK(t, "sim", "run", "--scenario", "SC-05", "--seed", "4"); c == a {
		t.Fatal("two seeds, one output")
	}
}

func TestSimRunPrintsTheTraceAndJSON(t *testing.T) {
	out := runOK(t, "sim", "run", "--scenario", "SC-01", "--seed", "2", "--trace")
	if !strings.Contains(out, " world quiet\n") || !strings.Contains(out, " store.send ") {
		t.Fatalf("no trace in:\n%.400s", out)
	}
	var r struct {
		Scenario  string `json:"scenario"`
		Seed      uint64 `json:"seed"`
		TraceHash string `json:"trace_hash"`
		OK        bool   `json:"ok"`
	}
	if err := json.Unmarshal([]byte(runOK(t, "sim", "run", "--scenario", "SC-01", "--seed", "2", "--json")), &r); err != nil || !r.OK || r.Seed != 2 || len(r.TraceHash) != 64 || r.Scenario != "SC-01" {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestSimRunSweepsSeedsInParallel(t *testing.T) {
	out := runOK(t, "sim", "run", "--scenario", "SC-03", "--seeds", "12", "--from", "100", "--parallel", "3")
	if !strings.Contains(out, "SC-03 ambiguous-commit: 12 seeds from 100, 0 failed") {
		t.Fatalf("summary:\n%s", out)
	}
	all := runOK(t, "sim", "run", "--scenario", "all", "--seeds", "2")
	for _, sc := range sim.Scenarios() {
		if !strings.Contains(all, sc.ID+" "+sc.Name+": 2 seeds from 0, 0 failed") {
			t.Fatalf("%s missing from:\n%s", sc.ID, all)
		}
	}
}

func TestSimRunUsage(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want string
	}{
		{[]string{"sim", "run", "--scenario", "SC-99"}, `unknown scenario "SC-99"`},
		{[]string{"sim", "run"}, "--scenario or --file is required"},
		{[]string{"sim", "run", "--scenario", "SC-01", "--file", "x.yaml"}, "--scenario and --file"},
		{[]string{"sim", "run", "--scenario", "SC-01", "--seed", "1", "--seeds", "2"}, "--seed and --seeds"},
		{[]string{"sim", "run", "--scenario", "all", "--seed", "1"}, "all needs --seeds"},
		{[]string{"sim", "run", "--scenario", "SC-01", "--seeds", "2", "--trace"}, "--trace and --dump need one seed"},
		{[]string{"sim", "run", "--scenario", "SC-01", "--parallel", "0", "--seeds", "2"}, "--parallel"},
		{[]string{"sim", "run", "--scenario", "SC-01", "--plant", "gremlin"}, "unknown plant"},
		{[]string{"sim", "replay"}, "pass one of --bundle or --corpus"},
		{[]string{"sim", "replay", "--bundle", "a", "--corpus", "b"}, "pass one of --bundle or --corpus"},
		{[]string{"sim", "replay", "--bundle", "a", "--mode", "vibes"}, "--mode is seed or decisions"},
		{[]string{"sim", "replay", "--corpus", "a", "--trace"}, "replay one --bundle"},
		{[]string{"sim", "campaign", "--scenario", "all"}, "seeds must be at least 1"},
		{[]string{"sim", "campaign", "--scenario", "all", "--seeds", "4", "--shard", "3/2"}, "want i/n"},
		{[]string{"sim", "campaign", "--scenario", "all", "--seeds", "4", "--shard", "x"}, "want i/n"},
		{[]string{"sim", "campaign", "--scenario", "all", "--seeds", "4", "--plant", "gremlin"}, "unknown plant"},
		{[]string{"sim", "report"}, "name the directory of the reports"},
		{[]string{"sim", "frobnicate"}, `unexpected argument "frobnicate"`},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tt.args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), tt.want) {
			t.Errorf("%v: exit %d, stderr %q, want %q", tt.args, code, stderr.String(), tt.want)
		}
	}
}

func TestSimFailuresExitOne(t *testing.T) {
	var stdout bytes.Buffer
	c := &cli{stdout: &stdout}
	sc, _ := sim.Lookup("SC-01")
	bad := &sim.Result{Seed: 9, Violations: []sim.Violation{{Invariant: "INV-01", Detail: "planted"}}}
	var exit exitError
	if err := c.printRun(sc, bad, linear.Summary{}, ""); !errors.As(err, &exit) || exit.code != 1 || !strings.Contains(stdout.String(), "INV-01") {
		t.Fatalf("single: %v\n%s", err, stdout.String())
	}
	stdout.Reset()
	sweep := sweepResult{Scenario: sc, From: 9, Results: []*sim.Result{bad, {Seed: 10}}, History: make([]linear.Summary, 2)}
	if err := c.printSweeps([]sweepResult{sweep}); !errors.As(err, &exit) || exit.code != 1 || !strings.Contains(stdout.String(), "FAIL SC-01 seed 9: INV-01") {
		t.Fatalf("sweep: %v\n%s", err, stdout.String())
	}
}

func TestSimDumpIsASnapshotTheDebugToolsRead(t *testing.T) {
	snap := filepath.Join(t.TempDir(), "snap")
	out := runOK(t, "sim", "run", "--scenario", "delayed-apply", "--seed", "42", "--dump", snap)
	if !strings.Contains(out, "dumped ") {
		t.Fatalf("summary:\n%s", out)
	}
	chain := runOK(t, "debug", "chain", "orders.g0", "--dir", snap)
	if !strings.Contains(chain, "genesis") {
		t.Fatalf("chain:\n%s", chain)
	}
	if rec := runOK(t, "debug", "recover", "orders.g0", "--dir", snap); !strings.Contains(rec, "group       orders.g0") {
		t.Fatalf("recover:\n%s", rec)
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"sim", "run", "--scenario", "SC-01", "--dump", snap}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "not empty") {
		t.Fatalf("dump over a dump: exit %d, %s", code, stderr.String())
	}
	if code := run([]string{"sim", "run", "--scenario", "SC-01", "--seeds", "2", "--dump", snap}, &stdout, &stderr); code != 2 {
		t.Fatalf("dump of a sweep: exit %d", code)
	}
}

// A history nobody had the budget to check is not a pass.
func TestSimInconclusiveHistoriesAreNotAPass(t *testing.T) {
	var stdout bytes.Buffer
	c := &cli{stdout: &stdout}
	sc, _ := sim.Lookup("SC-01")
	unsure := linear.Summary{Ops: 9, Inconclusive: 1}
	var exit exitError
	if err := c.printRun(sc, &sim.Result{Seed: 9}, unsure, ""); !errors.As(err, &exit) || exit.code != 1 || !strings.Contains(stdout.String(), "result      INCONCLUSIVE") {
		t.Fatalf("single: %v\n%s", err, stdout.String())
	}
	stdout.Reset()
	sweep := sweepResult{Scenario: sc, Results: []*sim.Result{{Seed: 9}}, History: []linear.Summary{unsure}}
	if err := c.printSweeps([]sweepResult{sweep}); !errors.As(err, &exit) || exit.code != 1 || !strings.Contains(stdout.String(), "1 histories INCONCLUSIVE") {
		t.Fatalf("sweep: %v\n%s", err, stdout.String())
	}
	if simVerdict(0, 0) != nil {
		t.Fatal("a clean run is not a pass")
	}
}
