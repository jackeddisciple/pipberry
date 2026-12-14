package bundle

import (
	"path/filepath"
	"testing"
)

// Every bundle in testdata/corpus replays on every build: planted bugs are
// still caught, fixed ones stay fixed.
func TestCorpusReplays(t *testing.T) {
	dirs, err := Corpus(filepath.Join("..", "..", "testdata", "corpus"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dirs) < 3 {
		t.Fatalf("%d bundles in the corpus", len(dirs))
	}
	fixed, planted := 0, 0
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
			if len(outs) == 0 {
				t.Fatal("not replayed")
			}
		})
	}
	if fixed == 0 || planted == 0 {
		t.Fatalf("%d fixed and %d planted bundles; the corpus needs both", fixed, planted)
	}
}
