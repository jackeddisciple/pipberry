package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A tag that does not say what the programs and the changelog say never
// becomes a release.
func TestAReleaseIsCalledTheSameEverywhere(t *testing.T) {
	check := func(v string) ([]byte, error) {
		return exec.Command("bash", "../../scripts/release-check.sh", v).CombinedOutput()
	}
	for _, v := range []string{version, "--any"} {
		if out, err := check(v); err != nil {
			t.Errorf("%s: %v\n%s", v, err, out)
		}
	}
	if out, err := check("9.9.9"); err == nil {
		t.Errorf("a tag nobody knows is fine:\n%s", out)
	}
}

// GitHub shows the notes of the site, one level further down, and never a
// comment of a shell script as a heading.
func TestGitHubGetsTheNotesOfTheSite(t *testing.T) {
	notes := func(v string) (string, error) {
		out, err := exec.Command("bash", "../../scripts/release-notes.sh", v).Output()
		return string(out), err
	}
	files, err := filepath.Glob("../../docs/releases/v*.md")
	if err != nil || len(files) == 0 {
		t.Fatalf("no notes: %v", err)
	}
	for _, file := range files {
		text, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		v := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(file), "v"), ".md")
		got, err := notes(v)
		if err != nil {
			t.Fatalf("%s: %v", v, err)
		}
		_, body, _ := strings.Cut(string(text), "\n\n")
		_, shown, found := strings.Cut(got, "# What's New\n\n")
		if back := strings.ReplaceAll("\n"+shown, "\n###", "\n##"); !found || back != "\n"+body {
			t.Errorf("%s says something else on GitHub:\n%s", v, got)
		}
		if strings.Contains(shown, "\n## ") || !strings.HasSuffix(got, "\n@jackeddisciple\n") {
			t.Errorf("%s: headings as large as the title, or nobody who signs", v)
		}
	}
	if out, err := notes("9.9.9"); err == nil || out != "" {
		t.Errorf("a version without notes has %q", out)
	}
}

// The formula has the archive of each platform, and there is none without all.
func TestTheFormulaTakesEveryArchive(t *testing.T) {
	archives := []string{
		"pipberry_1.2.3_darwin_arm64.tar.gz", "pipberry_1.2.3_darwin_amd64.tar.gz",
		"pipberry_1.2.3_linux_arm64.tar.gz", "pipberry_1.2.3_linux_amd64.tar.gz",
		"pipberry-1.2.3.arm64_sonoma.bottle.tar.gz", "pipberry-1.2.3.sonoma.bottle.tar.gz",
		"pipberry-1.2.3.arm64_linux.bottle.tar.gz", "pipberry-1.2.3.x86_64_linux.bottle.tar.gz",
	}
	formula := func(without string) (string, error) {
		var sums strings.Builder
		for i, a := range archives {
			if a != without {
				fmt.Fprintf(&sums, "%064d  %s\n%064d  %s.sbom.json\n", i+1, a, 99, a)
			}
		}
		file := filepath.Join(t.TempDir(), "checksums.txt")
		if err := os.WriteFile(file, []byte(sums.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("bash", "../../scripts/formula.sh", "1.2.3", file).Output()
		return string(out), err
	}
	got, err := formula("")
	if err != nil {
		t.Fatal(err)
	}
	const from = "https://github.com/jackeddisciple/pipberry/releases/download/v1.2.3"
	for i, a := range archives {
		want := fmt.Sprintf("url \"%s/%s\"\n      sha256 \"%064d\"\n", from, a, i+1)
		if system, ok := strings.CutSuffix(a, ".bottle.tar.gz"); ok {
			want = fmt.Sprintf("%-13s \"%064d\"\n", strings.TrimPrefix(system, "pipberry-1.2.3.")+":", i+1)
		}
		if !strings.Contains(got, want) {
			t.Errorf("no %s in\n%s", want, got)
		}
		if out, err := formula(a); err == nil || out != "" {
			t.Errorf("there is a formula without %s: %d bytes, %v", a, len(out), err)
		}
	}
	if !strings.Contains(got, "root_url \""+from+"\"\n") {
		t.Errorf("bottles from elsewhere:\n%s", got)
	}
}
