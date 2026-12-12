package dir

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const snapshot = "../../../testdata/formats/snapshot"

func TestReadsTheGoldenSnapshot(t *testing.T) {
	s, err := New(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	r := s.Get(ctx, store.GetRequest{Key: format.LogKey("orders.g0", 1)})
	if r.Outcome != store.OK || r.Size != int64(len(r.Body)) {
		t.Fatalf("get %v", r)
	}
	if _, err := format.DecodeCommit(r.Body); err != nil {
		t.Fatal(err)
	}
	part := s.Get(ctx, store.GetRequest{Key: format.LogKey("orders.g0", 1), Range: &store.ByteRange{Off: 2, Len: 4}})
	if string(part.Body) != string(r.Body[2:6]) || part.Size != r.Size {
		t.Fatalf("range %q", part.Body)
	}
	if got := s.Get(ctx, store.GetRequest{Key: format.LogKey("orders.g0", 1), Range: &store.ByteRange{Off: 1 << 20, Len: 1}}); got.Outcome != store.Fatal {
		t.Fatalf("range past the end: %v", got)
	}
	if got := s.Get(ctx, store.GetRequest{Key: format.LogKey("orders.g0", 99)}); got.Outcome != store.NotFound {
		t.Fatalf("missing: %v", got)
	}
	if got := s.Head(ctx, "cg/orders.g0"); got.Outcome != store.NotFound {
		t.Fatalf("head of a directory: %v", got)
	}
	if got := s.Head(ctx, format.LogKey("orders.g0", 2)); got.Outcome != store.OK || got.Size == 0 {
		t.Fatalf("head %v", got)
	}
	all := s.List(ctx, store.ListRequest{Prefix: "cg/orders.g0/log/"})
	if all.Outcome != store.OK || len(all.Objects) != 6 || all.Objects[0].Key != format.LogKey("orders.g0", 1) {
		t.Fatalf("list %v", all)
	}
	page := s.List(ctx, store.ListRequest{Prefix: "cg/", StartAfter: format.LogKey("orders.g0", 2), Max: 2})
	if len(page.Objects) != 2 || !page.Truncated || page.Objects[0].Key != format.LogKey("orders.g0", 3) {
		t.Fatalf("page %v", page)
	}
}

func TestIsReadOnlyAndStaysInsideTheRoot(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(filepath.Dir(root), "outside"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if r := s.Put(ctx, store.PutRequest{Key: "a", Body: []byte("x")}); r.Outcome != store.Fatal {
		t.Fatalf("put %v", r)
	}
	if r := s.Delete(ctx, "a"); r.Outcome != store.Fatal {
		t.Fatalf("delete %v", r)
	}
	for _, key := range []string{"../outside", "/etc/passwd", ""} {
		if r := s.Get(ctx, store.GetRequest{Key: key}); r.Outcome != store.Fatal {
			t.Errorf("get %q: %v", key, r)
		}
		if r := s.Head(ctx, key); r.Outcome != store.Fatal {
			t.Errorf("head %q: %v", key, r)
		}
	}
	if _, err := New(filepath.Join(root, "missing")); err == nil {
		t.Fatal("opened a missing root")
	}
	if _, err := New(filepath.Join(filepath.Dir(root), "outside")); err == nil {
		t.Fatal("opened a file as a root")
	}
}

func TestDirectoriesAreNotObjects(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cg", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	s, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	if r := s.Get(context.Background(), store.GetRequest{Key: "cg/x"}); r.Outcome != store.NotFound {
		t.Fatalf("get of a directory: %+v", r)
	}
}
