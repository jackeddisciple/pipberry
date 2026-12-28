package evidence

import (
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// What the front page shows, and the file that holds it.
var recordings = map[string]string{"https://jackeddisciple.github.io/pipberry/#demo": "web/site/public/demo.cast"}

var (
	fence  = regexp.MustCompile("(?ms)^```.*?^```[^\n]*$")
	aside  = regexp.MustCompile("`[^`]*`|<[^>]*>|\\b\\d{1,2} [A-Z][a-z]+ \\d{4}\\b|\\bv?\\d+\\.\\d+\\.\\d+\\b")
	link   = regexp.MustCompile(`\]\(([^)\s]+)\)`)
	figure = regexp.MustCompile(`(?:^|[^\w.,:/-])(\d[\d,]*(?:\.\d+)?)(?:( million)|m(\d[\d.]*)s)?`)
	number = regexp.MustCompile(`\d[\d,]*(?:\.\d+)?`)
)

// Whoever reads a number in one of these pages finds it again behind a link of
// the same paragraph, item or table.
func TestNumbersLeadToWhatShowsThem(t *testing.T) {
	pages := []string{"README.md", "docs/limitations.md"}
	posts, err := filepath.Glob(filepath.Join(root, "docs/blog/*.md"))
	if err != nil || len(posts) == 0 {
		t.Fatalf("no posts: %v", err)
	}
	for _, p := range posts {
		pages = append(pages, "docs/blog/"+filepath.Base(p))
	}
	const zoo, matrix = "docs/evidence/bug-zoo.md", "docs/evidence/detection-matrix.md"
	bug := "| Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |"
	rows := map[string]int{
		zoo:    len(table(t, zoo, "| ID "+bug)) + len(table(t, zoo, bug)),
		matrix: len(table(t, matrix, "| Damage | What happens | Reports | May add | Quick | Standard | Deep |")),
	}

	found := 0
	for _, page := range pages {
		for _, block := range blocks(t, page) {
			var shown []float64
			for _, l := range link.FindAllStringSubmatch(block, -1) {
				file, figures := behind(page, l[1])
				shown = append(append(shown, figures...), float64(rows[file]))
			}
			text := aside.ReplaceAllString(link.ReplaceAllString(block, "]"), " ")
			for _, m := range figure.FindAllStringSubmatch(text, -1) {
				found++
				if !slices.ContainsFunc(shown, func(v float64) bool { return says(m[1], m[2] != "", v) }) {
					t.Errorf("%s: no link leads to %q of\n  %s", page, strings.TrimSpace(m[0]), strings.ReplaceAll(block, "\n", "\n  "))
				}
			}
		}
	}
	if found < 30 {
		t.Errorf("only %d numbers were looked at", found)
	}
}

// says reports whether a number in a sentence is one that was measured, exactly
// or rounded, as 33 ms is for 32.8 ms, 10.7 s for 10,732 ms and 7.9 million for
// 7,856,531.
func says(text string, millions bool, measured float64) bool {
	text = strings.ReplaceAll(text, ",", "")
	want, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return false
	}
	_, decimals, _ := strings.Cut(text, ".")
	near := func(v float64) bool {
		unit := math.Pow10(len(decimals))
		return math.Round(v*unit) == math.Round(want*unit)
	}
	switch {
	case millions:
		return near(measured / 1e6)
	case decimals != "":
		return measured == want || near(measured/1e3)
	}
	return measured == want || measured > 10 && measured != math.Trunc(measured) && near(measured)
}

// blocks returns the paragraphs and items of a page, a table together with the
// paragraph above it.
func blocks(t *testing.T, page string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, page))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for part := range strings.SplitSeq(fence.ReplaceAllString(string(b), ""), "\n\n") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "#") {
			continue
		}
		if strings.HasPrefix(part, "|") && len(out) > 0 {
			out[len(out)-1] += "\n" + part
			continue
		}
		out = append(out, strings.Split(part, "\n- ")...)
	}
	return out
}

// behind returns the file that a link on a page leads to, and all numbers in it.
// What is not there is for the link checker of the site to find.
func behind(page, to string) (file string, figures []float64) {
	file, known := recordings[to]
	if !known {
		to, _, _ = strings.Cut(to, "#")
		file = path.Join(path.Dir(page), to)
	}
	b, err := os.ReadFile(filepath.Join(root, file))
	if err != nil {
		return "", nil
	}
	for _, n := range number.FindAllString(string(b), -1) {
		if v, err := strconv.ParseFloat(strings.ReplaceAll(n, ",", ""), 64); err == nil {
			figures = append(figures, v)
		}
	}
	return file, figures
}

// What nobody has shown is not claimed anywhere that people read.
func TestNothingIsClaimedThatNobodyHasShown(t *testing.T) {
	claims := []struct {
		never, unless string
	}{
		{`first (diskless|object[ -]stor)`, ``},
		{`exactly-once|exactly once (delivery|semantics|processing)`, `at[ -]least[ -]once|exactly-once means|what-exactly-once-means`},
		{`formal(ly)? (verif|prove|proof)`, `\bnot\b|\bno\b`},
		{`(every|any|all) S3[ -]compatible`, `\bnot\b|\bno\b`},
		{`(works|runs|tested|supported) (with|on) [^.|]*AWS S3`, `\bnot\b|\bno\b|never`},
		{`no coordination`, ``},
		{`(zero|no) data loss|never loses`, ``},
		{`(production|enterprise)[ -](ready|grade)`, `\bnot\b|nothing`},
	}
	files := []string{"README.md", "CONTRIBUTING.md", "SECURITY.md", ".goreleaser.yaml", "scripts/formula.sh"}
	for _, dir := range []string{"docs", "web/site/src"} {
		err := fs.WalkDir(os.DirFS(root), dir, func(p string, _ fs.DirEntry, err error) error {
			if err == nil && slices.Contains([]string{".md", ".astro", ".ts", ".tsx"}, path.Ext(p)) {
				files = append(files, p)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range files {
		b, err := os.ReadFile(filepath.Join(root, file))
		if err != nil {
			t.Fatal(err)
		}
		for part := range strings.SplitSeq(string(b), "\n\n") {
			line := strings.Join(strings.Fields(part), " ")
			for _, c := range claims {
				at := regexp.MustCompile(`(?i)` + c.never).FindString(line)
				if at != "" && (c.unless == "" || !regexp.MustCompile(`(?i)`+c.unless).MatchString(line)) {
					t.Errorf("%s says %q in\n  %.300s", file, at, line)
				}
			}
		}
	}
}
