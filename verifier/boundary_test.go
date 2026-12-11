package verifier

import (
	"bufio"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	engineModule   = "github.com/jackeddisciple/pipberry"
	verifierModule = engineModule + "/verifier"
)

var allowedExternal = []string{
	verifierModule,
	"github.com/aws/",
}

func TestImportBoundary(t *testing.T) {
	fset := token.NewFileSet()
	files := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".")) && path != "." {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		files++
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			if reason := forbidden(p); reason != "" {
				t.Errorf("%s imports %q: %s", path, p, reason)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Fatal("no Go files scanned; the boundary check is vacuous")
	}
}

func forbidden(importPath string) string {
	if importPath == verifierModule || strings.HasPrefix(importPath, verifierModule+"/") {
		return ""
	}
	if importPath == engineModule || strings.HasPrefix(importPath, engineModule+"/") {
		return "the verifier must not import engine packages"
	}
	first, _, _ := strings.Cut(importPath, "/")
	if !strings.Contains(first, ".") {
		return ""
	}
	for _, prefix := range allowedExternal {
		if strings.HasPrefix(importPath, prefix) {
			return ""
		}
	}
	return "only the standard library and the AWS SDK are allowed"
}

func TestForbidden(t *testing.T) {
	tests := map[string]bool{
		"fmt":                     false,
		"crypto/sha256":           false,
		verifierModule + "/check": false,
		"github.com/aws/aws-sdk-go-v2/service/s3": false,
		engineModule + "/internal/format":         true,
		engineModule + "/sdk/go":                  true,
		engineModule:                              true,
		engineModule + "verifier-lookalike":       true,
		"github.com/google/go-cmp/cmp":            true,
		"github.com/aws-lookalike/evil":           true,
	}
	for p, want := range tests {
		if got := forbidden(p) != ""; got != want {
			t.Errorf("forbidden(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestGoModDoesNotRequireEngine(t *testing.T) {
	f, err := os.Open("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(sc.Text()), "require"))
		if len(fields) > 0 && fields[0] == engineModule {
			t.Errorf("go.mod requires %s; the verifier must stay independent", engineModule)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
}
