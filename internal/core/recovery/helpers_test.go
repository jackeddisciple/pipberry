package recovery_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const (
	cluster = "c1"
	cg      = "orders.g0"
)

var (
	p0    = format.PartitionRef{Topic: "orders", Partition: 0}
	prodA = format.UUID{0x01, 0x93, 6: 0x70, 8: 0x80, 15: 0xa}
)

func config() recovery.Config { return recovery.Config{Cluster: cluster, CG: cg} }

func writerConfig() writer.Config {
	return writer.Config{Cluster: cluster, CG: cg, Agent: "agent-a", Partitions: []format.PartitionRef{p0}, MaxBatchDelay: time.Millisecond}
}

type world struct {
	t     testing.TB
	clock *env.Manual
	s     *memory.Store
	d     *coretest.Driver
	nodes int
	seq   uint64
}

func newWorld(t testing.TB, cfg memory.Config) *world {
	clock := env.NewManual(1)
	cfg.Clock = clock
	s := memory.New(cfg)
	return &world{t: t, clock: clock, s: s, d: coretest.New(s, clock, 1)}
}

func (w *world) node(m core.Machine) string {
	w.nodes++
	name := fmt.Sprintf("n%d", w.nodes)
	w.d.Add(name, m, uint64(w.nodes))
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
	w.t.Fatal("no reply")
	return nil
}

// seed commits genesis and n single-batch appends with a real writer.
func (w *world) seed(n int) {
	w.t.Helper()
	wr, err := writer.New(writerConfig(), nil)
	if err != nil {
		w.t.Fatal(err)
	}
	name := w.node(wr)
	w.d.Start(name)
	w.grow(name, n)
}

func (w *world) grow(name string, n int) {
	w.t.Helper()
	for range n {
		p := writer.Produce{Topic: p0.Topic, Partition: p0.Partition, Producer: prodA, Seq: w.seq, Records: []format.Record{{Value: fmt.Appendf(nil, "v%d", w.seq)}}}
		if r := w.await(w.d.Call(name, p)).(writer.Result); r.Code != core.Committed {
			w.t.Fatalf("seed seq %d: %+v", w.seq, r)
		}
		w.seq++
	}
	w.d.RunUntilIdle(time.Second)
}

func (w *world) recover(cfg recovery.Config) recovery.Result {
	w.t.Helper()
	m, err := recovery.New(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	return w.await(w.d.Call(w.node(m), recovery.Recover{})).(recovery.Result)
}

func (w *world) bucket() coretest.Bucket { return coretest.Bucket(w.s.Snapshot()) }

func (w *world) model() refmodel.State {
	w.t.Helper()
	st, _, err := w.bucket().Replay(cg, producer.Config{})
	if err != nil {
		w.t.Fatal(err)
	}
	return st
}

func (w *world) put(key string, body []byte) {
	w.t.Helper()
	if r := w.s.Put(context.Background(), store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()}); r.Outcome != store.OK {
		w.t.Fatalf("put %s: %v", key, r)
	}
}

func (w *world) hint(h format.Hint) {
	w.t.Helper()
	h.Format, h.Epoch, h.Owner = format.HintFormat, max(h.Epoch, 1), "agent-a"
	if h.Cluster == "" {
		h.Cluster = cluster
	}
	if h.CG == "" {
		h.CG = cg
	}
	b, err := format.EncodeHint(&h)
	if err != nil {
		w.t.Fatal(err)
	}
	w.put(format.HintKey(cg), b)
}

func sameState(t testing.TB, want refmodel.State, got *chain.State) {
	t.Helper()
	if diff := cmp.Diff(want, coretest.ModelState(got)); diff != "" {
		t.Fatalf("recovered state differs from the reference model (-model +recovered):\n%s", diff)
	}
}

func ok(t testing.TB, r recovery.Result) {
	t.Helper()
	if r.Code != core.OK {
		t.Fatalf("recovery failed: %s", r.Reason)
	}
}

// writeCheckpoints stores a checkpoint at each of gens, in increasing
// order, each linked to the one before as a writer would.
func writeCheckpoints(t testing.TB, s *memory.Store, gens ...uint64) map[uint64][]byte {
	t.Helper()
	b := coretest.Bucket(s.Snapshot())
	st := chain.New(producer.Config{})
	var d chain.Delta
	var prev *format.PrevLink
	out := map[uint64][]byte{}
	for gen, i := uint64(1), 0; i < len(gens); gen++ {
		c, err := st.ApplyBytes(b[format.LogKey(cg, gen)])
		if err != nil {
			t.Fatalf("record %d: %v", gen, err)
		}
		d.Add(c)
		if gen != gens[i] {
			continue
		}
		raw, err := format.EncodeCheckpoint(st.Checkpoint(d.Manifest(gen), prev))
		if err != nil {
			t.Fatal(err)
		}
		if r := s.Put(context.Background(), store.PutRequest{Key: format.CheckpointKey(cg, gen), Body: raw, Cond: store.Unconditional()}); r.Outcome != store.OK {
			t.Fatalf("put checkpoint %d: %v", gen, r.Outcome)
		}
		out[gen] = raw
		prev = &format.PrevLink{Gen: gen, SHA256: format.SumSHA256(raw)}
		d.Advance(gen)
		i++
	}
	return out
}
