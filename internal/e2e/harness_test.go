package e2e

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	cluster = "c1"
	cg      = "orders.g0"
)

var parts = []format.PartitionRef{{Topic: "orders", Partition: 0}, {Topic: "orders", Partition: 1}}

type harness struct {
	t       testing.TB
	ctx     context.Context
	s       store.Store
	rt      *runtime.Runtime
	writer  *runtime.Actor
	readers []*runtime.Actor
}

func start(t testing.TB, s store.Store, readers int) *harness {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	rt := runtime.New(runtime.Config{Store: s, NewEnv: func(string) env.Env { return env.NewSystem() }})
	t.Cleanup(rt.Close)
	h := &harness{t: t, ctx: ctx, s: s, rt: rt}
	wr, err := writer.New(writer.Config{Cluster: cluster, CG: cg, Agent: "agent-a", Partitions: parts, MaxBatchDelay: 2 * time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if h.writer, err = rt.Spawn("writer", wr); err != nil {
		t.Fatal(err)
	}
	for i := range readers {
		h.addReader(fmt.Sprintf("reader%d", i))
	}
	return h
}

func (h *harness) addReader(name string) *runtime.Actor {
	h.t.Helper()
	rd, err := reader.New(reader.Config{Cluster: cluster, CG: cg, RefreshInterval: 20 * time.Millisecond})
	if err != nil {
		h.t.Fatal(err)
	}
	a, err := h.rt.Spawn(name, rd)
	if err != nil {
		h.t.Fatal(err)
	}
	h.readers = append(h.readers, a)
	return a
}

func (h *harness) produce(p writer.Produce) (writer.Result, error) {
	res, err := h.writer.Call(h.ctx, p)
	if err != nil {
		return writer.Result{}, err
	}
	return res.(writer.Result), nil
}

func (h *harness) fetch(a *runtime.Actor, f reader.Fetch) (reader.Result, error) {
	res, err := a.Call(h.ctx, f)
	if err != nil {
		return reader.Result{}, err
	}
	return res.(reader.Result), nil
}

// ledger records what every acked offset holds, as the producers sent it.
type ledger struct {
	mu   sync.Mutex
	recs map[format.PartitionRef]map[uint64]format.Record
}

func newLedger() *ledger {
	return &ledger{recs: map[format.PartitionRef]map[uint64]format.Record{}}
}

func (l *ledger) ack(ref format.PartitionRef, first uint64, recs []format.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.recs[ref]
	if m == nil {
		m = map[uint64]format.Record{}
		l.recs[ref] = m
	}
	for i, r := range recs {
		if _, dup := m[first+uint64(i)]; dup {
			return fmt.Errorf("offset %d of %v acked twice", first+uint64(i), ref)
		}
		m[first+uint64(i)] = r
	}
	return nil
}

func (l *ledger) count(ref format.PartitionRef) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return uint64(len(l.recs[ref]))
}

// same reports whether a fetched run matches what was acked at its offsets.
func (l *ledger) same(ref format.PartitionRef, got []reader.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range got {
		want, ok := l.recs[ref][r.Offset]
		if !ok {
			return fmt.Errorf("offset %d of %v was never acked", r.Offset, ref)
		}
		if !bytes.Equal(r.Key, want.Key) || !bytes.Equal(r.Value, want.Value) {
			return fmt.Errorf("offset %d of %v holds %q, acked %q", r.Offset, ref, r.Value, want.Value)
		}
	}
	return nil
}

func contiguous(from uint64, got []reader.Record) error {
	for i, r := range got {
		if r.Offset != from+uint64(i) {
			return fmt.Errorf("record %d has offset %d, want %d", i, r.Offset, from+uint64(i))
		}
	}
	return nil
}

// get and put retry what a faulty store refuses, so that test setup and
// verification see through injected faults.
func get(t testing.TB, s store.Store, key string) store.Result {
	t.Helper()
	for range 50 {
		r := s.Get(context.Background(), store.GetRequest{Key: key})
		if r.Outcome == store.OK || r.Outcome == store.NotFound {
			return r
		}
	}
	t.Fatalf("get %s keeps failing", key)
	return store.Result{}
}

func put(t testing.TB, s store.Store, key string, body []byte, cond store.Condition) {
	t.Helper()
	for range 50 {
		r := s.Put(context.Background(), store.PutRequest{Key: key, Body: body, Cond: cond})
		switch {
		case r.Outcome == store.OK:
			return
		case r.Outcome == store.PreconditionFailed && cond.IsIfAbsent():
			if g := get(t, s, key); g.Outcome == store.OK && bytes.Equal(g.Body, body) {
				return
			}
			t.Fatalf("put %s: the key holds other bytes", key)
		}
	}
	t.Fatalf("put %s keeps failing", key)
}

// verifyChain replays the whole chain from the store through the reference
// model, rule 4 included, and returns the final state.
func verifyChain(t testing.TB, s store.Store) refmodel.State {
	t.Helper()
	m := refmodel.New(refmodel.Config{}, segments{t: t, s: s})
	for gen := uint64(1); ; gen++ {
		r := get(t, s, format.LogKey(cg, gen))
		if r.Outcome == store.NotFound {
			break
		}
		if err := m.ApplyBytes(r.Body); err != nil {
			t.Fatalf("record %d breaks the chain: %v", gen, err)
		}
	}
	return m.State()
}

type segments struct {
	t testing.TB
	s store.Store
}

func (g segments) Segment(key string) (refmodel.SegmentInfo, bool) {
	r := get(g.t, g.s, key)
	if r.Outcome != store.OK {
		return refmodel.SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(r.Body)
	if err != nil {
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(seg), true
}

func nextOffset(st refmodel.State, ref format.PartitionRef) uint64 {
	for _, p := range st.Partitions {
		if p.Topic == ref.Topic && p.Partition == ref.Partition {
			return p.NextOffset
		}
	}
	return 0
}

func wantCode(t testing.TB, res reader.Result, err error, code core.Code) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if res.Code != code {
		t.Fatalf("got %+v, want %v", res, code)
	}
}
