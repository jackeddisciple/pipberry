package providerlab

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func TestDegraderTellsTheProgramWhatToDo(t *testing.T) {
	dir := t.TempDir()
	program := filepath.Join(dir, "replicas")
	script := "#!/bin/sh\necho \"$1\" >> " + dir + "/calls\n[ \"$1\" = on ] || { echo no such node >&2; exit 1; }\n"
	if err := os.WriteFile(program, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	degrade := Degrader(program)
	if err := degrade(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if err := degrade(t.Context(), false); err == nil || !strings.Contains(err.Error(), "no such node") {
		t.Fatalf("a failure to bring replicas back was not reported: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "calls")); err != nil || string(got) != "on\noff\n" {
		t.Fatalf("%q %v", got, err)
	}
}

func TestABucketIsNamedByWhatSetsItApart(t *testing.T) {
	for _, c := range []struct {
		versioned     bool
		variant, want string
	}{{false, "", ""}, {true, "", "versioned"}, {true, "four nodes", "four nodes"}} {
		if got := Bucket(BucketConfig{S3: s3.Config{Endpoint: "http://127.0.0.1:1"}, Versioned: c.versioned, Variant: c.variant}).Variant; got != c.want {
			t.Errorf("%+v: %q", c, got)
		}
	}
}

// sticky refuses the first deletes, as a store does that is still coming back.
type sticky struct {
	store.Store
	refuse atomic.Int64
}

func (s *sticky) Delete(ctx context.Context, key string) store.Result {
	if s.refuse.Add(-1) >= 0 {
		return store.Result{Outcome: store.Transient, Status: 503}
	}
	return s.Store.Delete(ctx, key)
}

func TestCleaningUpTriesAgain(t *testing.T) {
	t.Parallel()
	mem := memory.New(memory.Config{})
	for i := range 20 {
		if r := mem.Put(t.Context(), store.PutRequest{Key: fmt.Sprint("k", i), Body: []byte("x")}); r.Outcome != store.OK {
			t.Fatal(r)
		}
	}
	s := &sticky{Store: mem}
	s.refuse.Store(3)
	if left, err := clean(t.Context(), s); left != 0 || err != nil {
		t.Fatalf("%d left, %v", left, err)
	}
	if r := mem.List(t.Context(), store.ListRequest{}); len(r.Objects) != 0 {
		t.Fatalf("still there: %q", r.Keys())
	}
}
