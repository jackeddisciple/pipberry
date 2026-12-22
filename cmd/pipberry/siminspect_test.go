package main

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
)

// brokenBundle runs a planted bug until it leaves a bundle.
func brokenBundle(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if code, out, stderr := runCode("sim", "run", "--scenario", "SC-11", "--seed", "53", "--plant", "gc-skips-slot-check", "--bundles", root); code != 1 {
		t.Fatalf("exit %d:\n%s%s", code, out, stderr)
	}
	dirs, err := bundle.Corpus(root)
	if err != nil || len(dirs) != 1 {
		t.Fatalf("%v %v", dirs, err)
	}
	return dirs[0]
}

func TestSimInspectShowsABundlesTimeline(t *testing.T) {
	dir := brokenBundle(t)
	out := runOK(t, "sim", "inspect", dir)
	for _, want := range []string{"SC-11 retention-and-gc seed 0x35, plant gc-skips-slot-check", "✗  check", "INV-10 ", "■", "✓", "deletes segment"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in:\n%.3000s", want, out)
		}
	}
	if all := runOK(t, "sim", "inspect", "--all", dir); strings.Count(all, "\n") < 5*strings.Count(out, "\n") {
		t.Error("--all shows little more")
	}
	if page := runOK(t, "sim", "inspect", "--html", dir); !strings.HasPrefix(page, "<!doctype html>") || !strings.Contains(page, `id="violation"`) || !strings.HasSuffix(page, "</html>\n") {
		t.Errorf("--html:\n%.500s", page)
	}
	if one := runOK(t, "sim", "inspect", "--lane", "gc", "--until", "2s", dir); strings.Contains(one, "agent-a  ") || !strings.Contains(one, "INV-10 ") {
		t.Errorf("--lane gc:\n%s", one)
	}
}

func TestSimInspectUsage(t *testing.T) {
	for _, tt := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"sim", "inspect"}, 2, "accepts 1 arg"},
		{[]string{"sim", "inspect", "--from", "2s", "--until", "1s", "x"}, 2, "must not be negative or cross"},
		{[]string{"sim", "inspect", filepath.Join(t.TempDir(), "none")}, 1, "no such file"},
	} {
		if code, _, stderr := runCode(tt.args...); code != tt.code || !strings.Contains(stderr, tt.want) {
			t.Errorf("%v: exit %d, stderr %q", tt.args, code, stderr)
		}
	}
}

func TestSimDiffAlignsRuns(t *testing.T) {
	dir := brokenBundle(t)
	if out := runOK(t, "sim", "diff", dir); !strings.Contains(out, "the same run") {
		t.Errorf("a bundle differs from its own replay:\n%.2000s", out)
	}
	raw, err := bundle.ReadTrace(filepath.Join(dir, bundle.TraceFile))
	if err != nil {
		t.Fatal(err)
	}
	// The same run, had the GC not deleted anything.
	var kept []string
	dropped := 0
	for _, l := range strings.SplitAfter(string(raw), "\n") {
		if strings.Contains(l, `"ev":"gc.delete"`) {
			dropped++
			continue
		}
		kept = append(kept, l)
	}
	file := writeFile(t, "after.jsonl", strings.Join(kept, ""))
	out := runOK(t, "sim", "diff", dir, file)
	if want := strconv.Itoa(dropped) + " only in a, 0 only in b"; dropped == 0 || !strings.Contains(out, want) || !strings.Contains(out, " - ") {
		t.Errorf("want %q in:\n%.2000s", want, out)
	}
	for _, tt := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"sim", "diff"}, 2, "arg(s)"},
		{[]string{"sim", "diff", file}, 2, "needs a second run"},
		{[]string{"sim", "diff", dir, "nowhere"}, 1, "no such file"},
		{[]string{"sim", "diff", dir, writeFile(t, "bad.jsonl", "nope\n")}, 1, "trace line 1"},
	} {
		if code, _, stderr := runCode(tt.args...); code != tt.code || !strings.Contains(stderr, tt.want) {
			t.Errorf("%v: exit %d, stderr %q", tt.args, code, stderr)
		}
	}
}
