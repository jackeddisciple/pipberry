package corpus

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

// histories are the snapshots the corpus starts from.
func histories(t testing.TB) map[string]verifier.Files {
	t.Helper()
	paths, err := filepath.Glob("../../testdata/histories/*.tar.gz")
	if err != nil || len(paths) < 3 {
		t.Fatalf("%d histories, %v", len(paths), err)
	}
	out := map[string]verifier.Files{}
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		files, err := verifier.ReadArchive(f)
		_ = f.Close()
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		out[strings.TrimSuffix(filepath.Base(path), ".tar.gz")] = files
	}
	return out
}

func TestTheHistoriesAreClean(t *testing.T) {
	all := histories(t)
	for name, files := range histories(t) {
		if less, ok := Prune(files); ok {
			all[name+" pruned"] = less
		}
	}
	if len(all) < 7 {
		t.Errorf("only %d histories, pruned ones included", len(all))
	}
	for name, files := range all {
		for _, mode := range []verifier.Mode{verifier.Quick, verifier.Standard, verifier.Deep} {
			if r := verifier.Run(t.Context(), files, verifier.Options{Mode: mode}); len(Found(r)) > 0 || !r.Complete {
				t.Errorf("%s, %s: %+v", name, mode, r.Findings)
			}
		}
	}
}

// Every class is reported by the codes it says and no other, wherever in
// whichever history it lands.
func TestEveryClassIsDetected(t *testing.T) {
	const seeds = 3 // make verify-fixtures tries more
	all := histories(t)
	for _, c := range Classes() {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			tried := 0
			for name, files := range all {
				for seed := range uint64(seeds) {
					bad, ok := c.Apply(files, seed)
					if !ok {
						continue
					}
					tried++
					if r := verifier.Run(t.Context(), bad, verifier.Options{Mode: verifier.Deep}); !c.Explains(r) {
						t.Errorf("%s seed %d: want %v and maybe %v, got %v", name, seed, c.Codes, c.Also, Found(r))
						for _, f := range r.Findings {
							t.Logf("  %s %s @%d %s", f.Code, f.CG, f.Gen, f.Message)
						}
						return
					}
				}
			}
			if tried == 0 {
				t.Error("no history can be damaged this way")
			}
		})
	}
}

func TestTheClassesCoverTheChecks(t *testing.T) {
	covered, names := map[verifier.Code]bool{}, map[string]bool{}
	for _, c := range Classes() {
		if names[c.Name] {
			t.Errorf("two classes are called %s", c.Name)
		}
		names[c.Name] = true
		for _, code := range c.Codes {
			covered[code] = true
		}
	}
	for _, c := range verifier.Checks() {
		// Info is not damage. Orphans and clocks have tests of their own.
		if c.Severity != verifier.Info && !covered[c.Code] {
			t.Errorf("no class shows %s", c.Code)
		}
	}
	if len(names) < 25 {
		t.Errorf("%d classes", len(names))
	}
}

// Rewriting an undamaged object must give its exact bytes, or a class would
// test the corpus and not the verifier.
func TestTheCorpusWritesCanonically(t *testing.T) {
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files)}
		for _, key := range slices.Sorted(maps.Keys(files)) {
			if !strings.HasSuffix(key, ".json") {
				continue
			}
			if got := canonical(nil, b.load(key)); !bytes.Equal(got, files[key]) {
				t.Errorf("%s: %s becomes %s", name, key, got)
			}
		}
		for _, cg := range b.groups() {
			b.relink(cg, 1)
		}
		if !maps.EqualFunc(b.Files, files, bytes.Equal) {
			t.Errorf("%s: relinking an undamaged bucket changed it", name)
		}
	}
}

func TestApplyLeavesTheOriginalAlone(t *testing.T) {
	for _, files := range histories(t) {
		before := maps.Clone(files)
		for key, v := range before {
			before[key] = bytes.Clone(v)
		}
		for _, c := range Classes() {
			c.Apply(files, 1)
		}
		if !maps.EqualFunc(before, files, bytes.Equal) {
			t.Fatal("a class changed the history it was given")
		}
	}
}
