// Package audittest builds the verifier for tests.
package audittest

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit"
)

var build = sync.OnceValues(func() (string, error) {
	_, self, _, _ := runtime.Caller(0)
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(cache, "pipberry-test")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	// Other test binaries may be doing the same right now.
	fresh := filepath.Join(dir, fmt.Sprintf("%s.%d", audit.Program, os.Getpid()))
	cmd := exec.Command("go", "build", "-o", fresh, "./cmd/pipberry-verify")
	cmd.Dir = filepath.Join(filepath.Dir(self), "..", "..", "..", "verifier")
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("building the verifier: %w\n%s", err, out)
	}
	path := filepath.Join(dir, audit.Program)
	return path, os.Rename(fresh, path)
})

// Program is the path of a verifier built from this tree.
func Program(t testing.TB) string {
	t.Helper()
	path, err := build()
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// Clean fails the test unless a bucket passes a deep audit without an error
// or a warning.
func Clean(t testing.TB, target string, args ...string) *audit.Report {
	t.Helper()
	r, err := audit.Run(t.Context(), Program(t), target, append([]string{"--deep"}, args...)...)
	if err != nil {
		t.Fatal(err)
	}
	if bad := r.Bad(); len(bad) > 0 || !r.Complete {
		t.Errorf("%s: the verifier says %q, complete %v %s", target, bad, r.Complete, r.Reason)
	}
	return r
}
