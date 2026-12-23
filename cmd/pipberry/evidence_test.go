package main

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/providerlab"
)

// The published matrix, the profiles and the measured latency say what the
// raw results do, and nothing else.
func TestTheEvidenceIsUpToDate(t *testing.T) {
	t.Chdir("../..")
	const evidence = "docs/evidence/"
	var stdout, stderr bytes.Buffer
	if code := run([]string{"provider", "report", evidence + "providers", "--doc", evidence + "providers.md", "--profiles", "profiles", "--check"}, &stdout, &stderr); code != 0 {
		t.Fatal(stderr.String())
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
