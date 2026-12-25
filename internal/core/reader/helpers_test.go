package reader

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var (
	p0    = format.PartitionRef{Topic: "orders", Partition: 0}
	prodA = format.UUID{0x01, 0x94, 15: 0xa}
)

const cg = "orders.g0"

// world hosts a writer and readers on one store through the scripted driver.
type world struct {
	t     testing.TB
	d     *coretest.Driver
	store store.Store
	clock *env.Manual
	seq   uint64
	sent  map[uint64][]format.Record
	nodes int
	// readers are the machines behind the names of nodes.
	readers map[string]*Reader
	// inline is the writer's threshold.
	inline int
}

func newWorld(t testing.TB, s store.Store, clock *env.Manual) *world {
	return &world{t: t, d: coretest.New(s, clock, 1), store: s, clock: clock, sent: map[uint64][]format.Record{}, readers: map[string]*Reader{}}
}

func memWorld(t testing.TB, cfg memory.Config) (*world, *memory.Store) {
	clock := env.NewManual(1)
	cfg.Clock = clock
	s := memory.New(cfg)
	return newWorld(t, s, clock), s
}

func (w *world) addWriter() {
	w.t.Helper()
	wr, err := writer.New(writer.Config{Cluster: "c1", CG: cg, Agent: "agent-a", Partitions: []format.PartitionRef{p0, {Topic: "orders", Partition: 1}}, MaxBatchDelay: time.Millisecond, InlineBytes: w.inline}, nil)
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Add("w", wr, 1)
	w.d.Start("w")
}

func (w *world) addReader(cluster string) string {
	return w.addReaderWith(Config{Cluster: cluster})
}

func (w *world) addReaderWith(cfg Config) string {
	w.t.Helper()
	w.nodes++
	name := fmt.Sprintf("r%d", w.nodes)
	cfg.CG = cg
	r, err := New(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	w.readers[name] = r
	w.d.Add(name, r, uint64(w.nodes)+10)
	w.d.Start(name)
	return name
}

func (w *world) await(ref core.ClientRef) any {
	w.t.Helper()
	for range 100000 {
		if r, ok := w.d.Reply(ref); ok {
			return r
		}
		if w.d.Queued() > 0 {
			w.d.Step()
			continue
		}
		w.d.Advance(time.Millisecond)
	}
	w.t.Fatal("request never answered")
	return nil
}

// produce appends n records with fresh content and returns their offsets.
func (w *world) produce(n int) format.OffsetRange {
	w.t.Helper()
	recs := make([]format.Record, n)
	for i := range recs {
		recs[i] = format.Record{TimestampDelta: int64(i), Key: fmt.Appendf(nil, "k%d", w.seq), Value: fmt.Appendf(nil, "batch %d record %d %s", w.seq, i, bytes.Repeat([]byte("x"), int(w.seq%7)*10))}
	}
	ref := w.d.Call("w", writer.Produce{Topic: p0.Topic, Partition: p0.Partition, Producer: prodA, Seq: w.seq, Records: recs})
	res := w.await(ref).(writer.Result)
	if res.Code != core.Committed {
		w.t.Fatalf("produce seq %d: %+v", w.seq, res)
	}
	for i := range recs {
		w.sent[res.Offsets.First+uint64(i)] = []format.Record{recs[i]}
	}
	w.seq++
	return res.Offsets
}

func (w *world) fetch(node string, req Fetch) Result {
	w.t.Helper()
	if req.Topic == "" {
		req.Topic, req.Partition = p0.Topic, p0.Partition
	}
	return w.await(w.d.Call(node, req)).(Result)
}

// check requires a contiguous run of exactly what was produced, starting at
// the requested offset.
func (w *world) check(res Result, from uint64) {
	w.t.Helper()
	if res.Code != core.OK {
		w.t.Fatalf("fetch from %d: %+v", from, res)
	}
	for i, rec := range res.Records {
		off := from + uint64(i)
		sent, ok := w.sent[off]
		if rec.Offset != off || !ok {
			w.t.Fatalf("record %d has offset %d, want %d (sent: %v)", i, rec.Offset, off, ok)
		}
		if !bytes.Equal(rec.Key, sent[0].Key) || !bytes.Equal(rec.Value, sent[0].Value) {
			w.t.Fatalf("offset %d holds %q, produced %q", off, rec.Value, sent[0].Value)
		}
	}
}

// overwrite replaces stored bytes, as only a broken store or an operator could.
func overwrite(t testing.TB, s store.Store, key string, body []byte) {
	t.Helper()
	if r := s.Put(context.Background(), store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()}); r.Outcome != store.OK {
		t.Fatalf("overwrite %s: %v", key, r)
	}
}

func get(t testing.TB, s store.Store, key string) []byte {
	t.Helper()
	r := s.Get(context.Background(), store.GetRequest{Key: key})
	if r.Outcome != store.OK {
		t.Fatalf("get %s: %v", key, r)
	}
	return r.Body
}

func one[T core.Effect](t testing.TB, effects []core.Effect) T {
	t.Helper()
	got := all[T](effects)
	if len(got) != 1 {
		t.Fatalf("want one %T in %#v", *new(T), effects)
	}
	return got[0]
}

func all[T core.Effect](effects []core.Effect) []T {
	var out []T
	for _, e := range effects {
		if v, ok := e.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

// exec runs one read effect against the store, as the runtime would.
func exec(t testing.TB, s store.Store, eff core.Effect) core.StoreResult {
	t.Helper()
	ctx := context.Background()
	switch eff := eff.(type) {
	case core.StoreGet:
		return core.ResultFor(eff.ID, s.Get(ctx, store.GetRequest{Key: eff.Key, Range: eff.Range}))
	case core.StoreList:
		return core.ResultFor(eff.ID, s.List(ctx, store.ListRequest{Prefix: eff.Prefix, StartAfter: eff.StartAfter, Max: eff.Max}))
	}
	t.Fatalf("cannot exec %#v", eff)
	return core.StoreResult{}
}
