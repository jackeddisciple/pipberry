package campaign

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/sim"
)

var update = flag.Bool("update", false, "rewrite testdata/sim/hashes.txt")

var hashesFile = filepath.Join("..", "..", "testdata", "sim", "hashes.txt")

// A hundred runs across every scenario must hash the same on every machine:
// the file is written on one and checked on the others, CI's Linux runners
// included. Regenerate it with make golden when a change means to alter
// traces.
func TestTraceHashesMatchTheGoldens(t *testing.T) {
	rep, err := Execute(context.Background(), Plan{Scenarios: sim.Scenarios(), Seeds: 100, From: 1000, Shards: 1, Parallel: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("# scenario seed trace_sha256; make golden rewrites this file\n")
	for _, r := range rep.Runs {
		fmt.Fprintf(&b, "%s %d %s\n", r.Scenario, r.Seed, r.TraceHash)
	}
	if *update {
		if err := os.MkdirAll(filepath.Dir(hashesFile), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(hashesFile, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(hashesFile)
	if err != nil {
		t.Fatal(err)
	}
	want, got := strings.Split(string(raw), "\n"), strings.Split(b.String(), "\n")
	matched := 0
	for i := range max(len(want), len(got)) {
		w, g := line(want, i), line(got, i)
		if w != g {
			t.Errorf("line %d: want %q, got %q", i+1, w, g)
			continue
		}
		if w != "" && !strings.HasPrefix(w, "#") {
			matched++
		}
	}
	if matched != 100 {
		t.Fatalf("%d of 100 runs hash as recorded; if traces changed on purpose, run make golden", matched)
	}
}

func line(lines []string, i int) string {
	if i < len(lines) {
		return lines[i]
	}
	return ""
}
