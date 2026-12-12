package storetest

import (
	"bytes"
	"slices"
	"sync"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func settle(fx Fixture) {
	if fx.Settle != nil {
		fx.Settle()
	}
}

func needDegrade(t T, fx Fixture) {
	if fx.Degrade == nil {
		t.Skipf("store cannot simulate quorum loss")
	}
}

// data is a deterministic, non-repeating byte pattern.
func data(n int, seed byte) []byte {
	b := make([]byte, n)
	x := uint32(seed)*2654435761 + 1
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

func mustPut(t T, s store.Store, key string, body []byte, cond store.Condition) store.Result {
	t.Helper()
	r := s.Put(t.Context(), store.PutRequest{Key: key, Body: body, Cond: cond})
	if r.Outcome != store.OK {
		t.Fatalf("put %s (%v): %v", key, cond, r)
	}
	if r.ETag == "" {
		t.Fatalf("put %s: no etag", key)
	}
	return r
}

func expect(t T, what string, r store.Result, want ...store.Outcome) {
	t.Helper()
	if !slices.Contains(want, r.Outcome) {
		t.Fatalf("%s: got %v, want %v", what, r, want)
	}
}

func expectNot(t T, what string, r store.Result, bad ...store.Outcome) {
	t.Helper()
	if slices.Contains(bad, r.Outcome) {
		t.Fatalf("%s: got %v", what, r)
	}
}

// expectBody reads key back and checks bytes, size and (if given) the etag.
func expectBody(t T, s store.Store, key string, want []byte, etag string) {
	t.Helper()
	r := s.Get(t.Context(), store.GetRequest{Key: key})
	if r.Outcome != store.OK {
		t.Fatalf("get %s: %v", key, r)
	}
	if !bytes.Equal(r.Body, want) {
		t.Fatalf("get %s: %d bytes that differ from the %d written", key, len(r.Body), len(want))
	}
	if r.Size != int64(len(want)) {
		t.Fatalf("get %s: size %d, want %d", key, r.Size, len(want))
	}
	if etag != "" && r.ETag != etag {
		t.Fatalf("get %s: etag %s, want %s", key, r.ETag, etag)
	}
}

func expectAbsent(t T, s store.Store, key string) {
	t.Helper()
	expect(t, "get "+key, s.Get(t.Context(), store.GetRequest{Key: key}), store.NotFound)
	expect(t, "head "+key, s.Head(t.Context(), key), store.NotFound)
}

func list(t T, s store.Store, req store.ListRequest) []string {
	t.Helper()
	r := s.List(t.Context(), req)
	expect(t, "list "+req.Prefix, r, store.OK)
	return r.Keys()
}

func expectKeys(t T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: keys %q, want %q", what, got, want)
	}
}

// race starts n calls at once and waits for all of them.
func race(n int, call func(w int) store.Result) []store.Result {
	out := make([]store.Result, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range n {
		wg.Go(func() {
			<-start
			out[w] = call(w)
		})
	}
	close(start)
	wg.Wait()
	return out
}

// winners returns the indexes of OK results and fails on outcomes a race
// may not produce: losers must see 412, or 409 for a concurrent conflict.
func winners(t T, results []store.Result, strict bool) []int {
	t.Helper()
	var won []int
	for i, r := range results {
		switch {
		case r.Outcome == store.OK:
			won = append(won, i)
		case strict && r.Outcome != store.PreconditionFailed && r.Outcome != store.Conflict:
			t.Fatalf("writer %d: got %v, want ok, precondition_failed or conflict", i, r)
		}
	}
	return won
}
