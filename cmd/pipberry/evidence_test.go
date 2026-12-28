package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/providerlab"
)

// The published matrix, the profiles, the measured latency, the benchmark
// report and the campaigns say what the raw results do, and nothing else.
func TestTheEvidenceIsUpToDate(t *testing.T) {
	t.Chdir("../..")
	for _, args := range []string{
		"provider report docs/evidence/providers --doc docs/evidence/providers.md --profiles profiles --check",
		"bench report bench/results --doc docs/evidence/benchmarks.md --check",
		"bench soak report bench/results/soak/minio.json --doc docs/evidence/b15-soak.md --check",
		"sim report docs/evidence/campaigns --doc docs/evidence/campaigns.md --check",
	} {
		var stdout, stderr bytes.Buffer
		if code := run(strings.Fields(args), &stdout, &stderr); code != 0 {
			t.Error(stderr.String())
		}
	}
}

func TestPublishedRunsStayedWithinTheirProjection(t *testing.T) {
	files, err := filepath.Glob("../../docs/evidence/providers/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("%v, %v", files, err)
	}
	for _, f := range files {
		r, err := providerlab.ReadRecord(f)
		if err != nil {
			t.Fatal(err)
		}
		if over := r.Overspent(); len(over) > 0 {
			t.Errorf("%s sent more than projected: %v", filepath.Base(f), over)
		}
	}
}

func TestCostDocIsCurrent(t *testing.T) {
	// A page may leave out what comes before the line that starts with from.
	for _, tc := range []struct{ doc, args, from string }{
		{"cost.md", "--table --partitions 64 --layout shared --provider aws-s3", ""},
		{"cost.md", "--kafka --agents 3 --partitions 64 --cg-size 16 --layout shared --flush 250ms --rate 10MiB --retention 24h --readers 1", "a month in 3 zones"},
		{"cli.md", "--partitions 64 --cg-size 16 --flush 250ms --layout shared --rate 1MiB --retention 24h", ""},
	} {
		page, err := os.ReadFile("../../docs/" + tc.doc)
		if err != nil {
			t.Fatal(err)
		}
		var out, errs bytes.Buffer
		if code := run(strings.Fields("bench cost "+tc.args), &out, &errs); code != 0 {
			t.Fatalf("exit %d: %s", code, &errs)
		}
		text, skipped := out.String(), ""
		if tc.from != "" {
			text, skipped = text[max(0, strings.Index(text, tc.from)):], "...\n"
		}
		if want := "$ pipberry bench cost " + tc.args + "\n" + skipped + text; !strings.Contains(string(page), want) {
			t.Errorf("%s does not hold this:\n%s", tc.doc, want)
		}
	}
}
