// Package audittest builds the verifier for tests.
package audittest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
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

// Clean fails the test unless a target passes a deep audit without an error
// or a warning.
func Clean(t testing.TB, target string, args ...string) *audit.Report {
	t.Helper()
	r, err := audit.Run(t.Context(), Program(t), target, append([]string{"--deep"}, args...)...)
	return expect(t, r, err)
}

// Store deep audits what is in a store and fails the test unless exactly
// the wanted codes come up. Tests that start no whole agent name the topics
// it would have created.
func Store(t testing.TB, s store.Store, cluster string, topics []sim.Topic, want ...string) {
	t.Helper()
	objects := map[string][]byte{}
	list := retry(t, func() store.Result { return store.ListAll(context.Background(), s, store.ListRequest{}) })
	for _, o := range list.Objects {
		objects[o.Key] = retry(t, func() store.Result { return s.Get(context.Background(), store.GetRequest{Key: o.Key}) }).Body
	}
	if err := audit.Complete(objects, cluster, producer.Config{}, topics...); err != nil {
		t.Fatal(err)
	}
	r, err := audit.Snapshot(context.Background(), Program(t), objects, "--deep")
	expect(t, r, err, want...)
}

// Bucket deep audits a prefix of a local S3 endpoint through the
// verifier's own client.
func Bucket(t testing.TB, c s3.Config, want ...string) *audit.Report {
	t.Helper()
	r, err := audit.Local(context.Background(), Program(t), c, "--deep")
	return expect(t, r, err, want...)
}

func expect(t testing.TB, r *audit.Report, err error, want ...string) *audit.Report {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range r.Bad() {
		got = append(got, f.Code)
	}
	slices.Sort(got)
	if got = slices.Compact(got); !slices.Equal(got, want) || !r.Complete {
		t.Errorf("the verifier reports %q and not %q, complete %v %s: %v", got, want, r.Complete, r.Reason, r.Bad())
	}
	return r
}

// retry sees through the faults some test stores inject.
func retry(t testing.TB, call func() store.Result) store.Result {
	t.Helper()
	var r store.Result
	for range 50 {
		if r = call(); r.Outcome == store.OK {
			return r
		}
	}
	t.Fatalf("the store keeps failing: %v", r)
	return r
}
