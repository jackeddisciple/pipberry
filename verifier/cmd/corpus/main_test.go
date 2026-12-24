package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTheMatrix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "matrix.md")
	histories := []string{"../../testdata/histories/sc-11-3.tar.gz", "../../testdata/histories/sc-12-4.tar.gz", "../../testdata/histories/sc-12-12.tar.gz", "../../testdata/histories/sc-13-3.tar.gz", "../../testdata/histories/sc-14-6.tar.gz"}
	var out strings.Builder
	for _, flag := range []string{"-write", "-check"} {
		if err := run(t.Context(), append([]string{"-seeds", "1", flag, path}, histories...), &out); err != nil {
			t.Fatalf("%s: %v\n%s", flag, err, out.String())
		}
	}
	doc, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(doc), "| `flip-block-byte` | one bit of a committed block flips | V-10 |  |  |  | always |") {
		t.Errorf("%v\n%s", err, doc)
	}
	if err := os.WriteFile(path, append(doc, 'x'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), append([]string{"-seeds", "1", "-check", path}, histories...), &out); err == nil {
		t.Error("an old matrix passed")
	}
}

func TestDamagedInputIsRefused(t *testing.T) {
	var out strings.Builder
	if err := run(t.Context(), nil, &out); err == nil {
		t.Error("ran on nothing")
	}
	path := filepath.Join(t.TempDir(), "x.tar.gz")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{path}, &out); err == nil {
		t.Error("ran on junk")
	}
}
