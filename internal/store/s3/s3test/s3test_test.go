package s3test_test

import (
	"context"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/store/s3/s3test"
	"github.com/jackeddisciple/pipberry/internal/storetest"
)

func open(t testing.TB, srv *s3test.Server, meter *store.Meter) *s3.Store {
	t.Helper()
	s, err := s3.New(context.Background(), s3.Config{Endpoint: srv.URL, Bucket: "b", Prefix: "p", PathStyle: true, AccessKey: "k", SecretKey: "s", Meter: meter})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The stand in passes what a real bucket has to pass, and the adapter makes up
// for one that lists objects twice.
func TestTheServerKeepsTheContract(t *testing.T) {
	for name, twice := range map[string]bool{"once": false, "twice": true} {
		t.Run(name, func(t *testing.T) {
			storetest.Suite{New: func(storetest.T) storetest.Fixture {
				srv := s3test.New()
				srv.Twice = twice
				t.Cleanup(srv.Close)
				return storetest.Fixture{Store: open(t, srv, nil)}
			}}.Run(t)
		})
	}
}

func TestWhatArrivesIsWhatTheMeterCounts(t *testing.T) {
	srv := s3test.New()
	defer srv.Close()
	m := store.NewMeter(store.Budget{ClassA: 3, ClassB: 5})
	s, ctx := open(t, srv, m), context.Background()
	srv.Store.Inject(memory.Rule{Op: store.OpGet, Times: 2, Fault: memory.Fault{Reject: store.Transient}})
	if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != store.OK {
		t.Fatal(r)
	}
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK || string(r.Body) != "v" {
		t.Fatal(r)
	}
	for range 5 {
		s.List(ctx, store.ListRequest{})
		s.Head(ctx, "k")
	}
	if got, want := srv.Usage(), m.Usage(); got != want || got.ByClass(store.ClassA) != 3 || got.ByClass(store.ClassB) != 5 {
		t.Fatalf("%v arrived, %v counted", got, want)
	}
}
