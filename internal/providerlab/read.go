package providerlab

import (
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// Reads right after a write are sent once: an attempt that failed and was
// sent again would arrive later and be easier to answer.
func (t *trial) once(what string, send func() store.Result) (store.Result, bool) {
	t.alive()
	r := send()
	switch {
	case r.Outcome == store.Exhausted:
		t.stop("the request budget ran out: %v", r.Err)
	case r.Outcome == store.Fatal:
		t.stop("%s: %v", what, r)
	case r.Outcome.Retryable():
		t.count("unanswered", 1)
		return r, false
	}
	t.tried()
	return r, true
}

var readAfterCreate = Suite{
	ID: "PL-04", Name: "read after create", Criterion: "a GET right after another client's 200 returns the content",
	Project: func(p Params) store.Usage { return store.Usage{Put: uint64(p.Trials), Get: uint64(p.Trials)} },
	run: func(t *trial) {
		writer, reader := t.client(ClientConfig{}), t.client(ClientConfig{})
		t.each(t.p.Trials, 4, func(i int) {
			key, want := fmt.Sprintf("fresh/%06d.json", i), body("PL-04", i, 0)
			t.mustPut(writer, store.PutRequest{Key: key, Body: want})
			r, ok := t.once("get "+key, func() store.Result { return reader.Get(t.ctx, store.GetRequest{Key: key}) })
			if ok && (r.Outcome != store.OK || string(r.Body) != string(want)) {
				t.count("stale_reads", 1)
				t.violated("%s: read right after its create: %v", key, r)
			}
		})
	},
}

var missingThenCreated = Suite{
	ID: "PL-05", Name: "404, then create, then read", Criterion: "the second GET sees the object",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(5))
		return store.Usage{Put: n, Get: 2 * n}
	},
	run: func(t *trial) {
		writer, reader := t.client(ClientConfig{}), t.client(ClientConfig{})
		t.each(t.p.part(5), 4, func(i int) {
			key, want := fmt.Sprintf("probed/%06d.json", i), body("PL-05", i, 0)
			if r := t.get(reader, key); r.Outcome != store.NotFound {
				t.stop("%s exists before it was created", key)
			}
			t.mustPut(writer, store.PutRequest{Key: key, Body: want})
			r, ok := t.once("get "+key, func() store.Result { return reader.Get(t.ctx, store.GetRequest{Key: key}) })
			if ok && (r.Outcome != store.OK || string(r.Body) != string(want)) {
				t.count("stale_reads", 1)
				t.violated("%s: still missing after its create: %v", key, r)
			}
		})
	},
}

var listAfterCreate = Suite{
	ID: "PL-06", Name: "list after create", Criterion: "a LIST right after a create names the key",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(5))
		return store.Usage{Put: n, List: n}
	},
	run: func(t *trial) {
		writer, reader := t.client(ClientConfig{}), t.client(ClientConfig{})
		after := ""
		for i := range t.p.part(5) {
			key := fmt.Sprintf("listed/%06d.json", i)
			t.mustPut(writer, store.PutRequest{Key: key, Body: body("PL-06", i, 0)})
			r, ok := t.once("list", func() store.Result {
				return reader.List(t.ctx, store.ListRequest{Prefix: "listed/", StartAfter: after, Max: 10})
			})
			if ok && !slices.Contains(r.Keys(), key) {
				t.count("missing", 1)
				t.violated("%s: a LIST right after its create shows %q", key, r.Keys())
			}
			after = key
		}
	},
}
