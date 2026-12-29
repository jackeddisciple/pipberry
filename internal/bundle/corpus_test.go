package bundle

import (
	"path/filepath"
	"testing"
)

// Every bundle in testdata/corpus replays on every build: planted bugs are
// still caught, also once minimized, and fixed ones stay fixed.
func TestCorpusReplays(t *testing.T) {
	dirs, err := Corpus(filepath.Join("..", "..", "testdata", "corpus"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dirs) < 3 {
		t.Fatalf("%d bundles in the corpus", len(dirs))
	}
	fixed, planted, small := 0, 0, 0
	for _, dir := range dirs {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			outs, err := ReplayCorpus(dir, CurrentBuild("test"))
			if err != nil {
				t.Fatal(err)
			}
			b, _ := Read(dir)
			if b.Manifest.Fixed() {
				fixed++
			}
			if b.Manifest.Plant != "" {
				planted++
			}
			if m := b.Manifest.Minimized; m != nil {
				small++
				if m.Events > 100 || m.Events*10 > m.FromEvents {
					t.Errorf("minimized, yet %d events of %d", m.Events, m.FromEvents)
				}
			}
			if len(outs) == 0 {
				t.Fatal("not replayed")
			}
		})
	}
	if fixed == 0 || planted == 0 || small == 0 {
		t.Fatalf("%d fixed, %d planted and %d minimized bundles; the corpus needs each", fixed, planted, small)
	}
}

// The site shows every planted bug beside the same run without it, in which
// nothing may break. Nor may it in a run that showed a real bug since fixed.
func TestWithoutItsBugARunBreaksNothing(t *testing.T) {
	dirs, err := filepath.Glob("../../testdata/*/*/bundle.json")
	if err != nil || len(dirs) < 35 {
		t.Fatalf("%d bundles, %v", len(dirs), err)
	}
	for _, path := range dirs {
		t.Run(filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			t.Parallel()
			b, err := Read(filepath.Dir(path))
			if err != nil {
				t.Fatal(err)
			}
			run, err := Rerun(b, b.Manifest.Plant != "", CurrentBuild("test"))
			if err != nil {
				t.Fatal(err)
			}
			if run.Manifest.Violation != nil || run.Manifest.Plant != "" {
				t.Errorf("%+v", run.Manifest)
			}
		})
	}
}
