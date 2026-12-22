package main

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
)

func TestSimMinimizeWritesASmallBundleThatStillFails(t *testing.T) {
	dir, root := brokenBundle(t), t.TempDir()
	raw := runOK(t, "sim", "minimize", dir, "--out", root, "--note", "small", "--json")
	var got struct {
		From          string
		Before, After runSize
		Reruns        int
		Exhausted     bool
		Violation     bundle.Violation
		Bundle        string
	}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got.After.Events*10 > got.Before.Events || got.After.Nodes >= got.Before.Nodes || got.Violation.Invariant != "INV-10" || got.Exhausted {
		t.Fatalf("%s", raw)
	}
	b, err := bundle.Read(got.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	if m := b.Manifest; m.Note != "small" || m.Minimized == nil || m.Minimized.FromEvents != got.Before.Events || m.ID == got.From {
		t.Fatalf("%+v", m)
	}

	// The small bundle works everywhere a bundle does.
	if out := runOK(t, "sim", "replay", "--bundle", got.Bundle); !strings.Contains(out, "INV-10") {
		t.Errorf("replay:\n%s", out)
	}
	if out := runOK(t, "sim", "inspect", got.Bundle); !strings.Contains(out, "minimized from") || !strings.Contains(out, "✗") {
		t.Errorf("inspect:\n%s", out)
	}
	if out := runOK(t, "sim", "diff", got.Bundle); !strings.Contains(out, "the same run") {
		t.Errorf("diff:\n%s", out)
	}
	if code, _, stderr := runCode("sim", "replay", "--bundle", got.Bundle, "--mode", "seed"); code == 0 || !strings.Contains(stderr, "minimized") {
		t.Errorf("a minimized bundle replayed from its seed: exit %d %q", code, stderr)
	}

	text := runOK(t, "sim", "minimize", dir, "--out", root, "--runs", "5")
	for _, want := range []string{"before", "after", "reruns      5 of 5", "more --runs", "INV-10", filepath.Join(root, "sc11-0x35-")} {
		if !strings.Contains(text, want) {
			t.Errorf("no %q in:\n%s", want, text)
		}
	}
}

func TestSimMinimizeRefusals(t *testing.T) {
	for _, tt := range []struct {
		args []string
		code int
		want string
	}{
		{nil, 2, "arg(s)"},
		{[]string{"nowhere"}, 1, "no such file"},
		{[]string{"nowhere", "--runs", "0"}, 2, "at least 1"},
		{[]string{filepath.Join("..", "..", "testdata", "corpus", "sc14-0x1f14-1849102568a3")}, 1, "no violation to minimize"},
	} {
		if code, _, stderr := runCode(append([]string{"sim", "minimize", "--out", t.TempDir()}, tt.args...)...); code != tt.code || !strings.Contains(stderr, tt.want) {
			t.Errorf("%v: exit %d, stderr %q", tt.args, code, stderr)
		}
	}
}
