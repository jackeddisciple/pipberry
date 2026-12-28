package evidence

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/zoo"
)

// The page on real bugs has a row for each fixed one in the corpus, and none
// that the corpus does not back.
func TestFoundBugsAreThoseOfTheCorpus(t *testing.T) {
	const page = "docs/evidence/found-bugs.md"
	rows := map[string][]string{}
	for _, r := range table(t, page, "| Scenario | Seed | Broke | What happened | Fixed in | Counterexample |") {
		link := r[5][strings.LastIndex(r[5], "(")+1:]
		rows[strings.TrimSuffix(strings.TrimPrefix(link, zoo.Pages), ".html)")] = r
	}
	changes, err := os.ReadFile(filepath.Join(root, "CHANGELOG.md"))
	if err != nil {
		t.Fatal(err)
	}
	dirs, err := bundle.Corpus(filepath.Join(root, "testdata/corpus"))
	if err != nil {
		t.Fatal(err)
	}
	fixed := 0
	for _, dir := range dirs {
		b, err := bundle.Read(dir)
		if err != nil {
			t.Fatal(err)
		}
		m := b.Manifest
		if !m.Fixed() {
			continue
		}
		fixed++
		r := rows[filepath.Base(dir)]
		if r == nil {
			t.Errorf("%s has no row for %s", page, dir)
			continue
		}
		_, seed, _ := b.Load()
		want := []string{m.Scenario.ID, strconv.FormatUint(seed, 10), m.Violation.Invariant}
		if got := []string{r[0], r[1], strings.ToUpper(r[2])}; strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("%s: the row says %v, its bundle %v", dir, got, want)
		}
		if n := strings.ReplaceAll(r[5], ",", ""); !strings.HasPrefix(n, "["+strconv.FormatUint(m.Events, 10)+" events]") {
			t.Errorf("%s: %s of %d events", dir, r[5], m.Events)
		}
		version, _, _ := strings.Cut(r[4], " ")
		if !strings.Contains(string(changes), "\n## ["+version+"] - ") {
			t.Errorf("%s: fixed in %q, which the changelog does not know", dir, version)
		}
	}
	if fixed != len(rows) || fixed == 0 {
		t.Errorf("%d rows for %d fixed bugs", len(rows), fixed)
	}
}
