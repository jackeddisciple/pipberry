package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var (
	p0    = format.PartitionRef{Topic: "orders", Partition: 0}
	prodA = format.UUID{0x01, 0x93, 15: 0xa}
	prodB = format.UUID{0x01, 0x93, 15: 0xb}
)

func testConfig() Config {
	return Config{Cluster: "c1", CG: "orders.g0", Agent: "agent-a", Partitions: []format.PartitionRef{p0}, MaxBatchDelay: 10 * time.Millisecond}
}

func records(n int, tag string) []format.Record {
	out := make([]format.Record, n)
	for i := range out {
		out[i] = format.Record{TimestampDelta: int64(i), Key: []byte(tag), Value: []byte(tag + "-" + strings.Repeat("v", i))}
	}
	return out
}

func produce(id format.UUID, seq uint64, n int) Produce {
	return Produce{Topic: p0.Topic, Partition: p0.Partition, Producer: id, Seq: seq, Records: records(n, id.String()[30:]+"/"+string(rune('a'+seq%26)))}
}

// stepper drives a writer by hand, one event at a time.
type stepper struct {
	t   *testing.T
	w   *Writer
	env *env.Manual
}

func newStepper(t *testing.T, cfg Config) *stepper {
	t.Helper()
	w, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &stepper{t: t, w: w, env: env.NewManual(1)}
}

func (s *stepper) send(ev core.Event) []core.Effect { return s.w.Handle(ev, s.env) }

func one[T core.Effect](t *testing.T, effects []core.Effect) T {
	t.Helper()
	var got []T
	for _, e := range effects {
		if v, ok := e.(T); ok {
			got = append(got, v)
		}
	}
	if len(got) != 1 {
		var zero T
		t.Fatalf("want one %T in %#v", zero, effects)
	}
	return got[0]
}

func all[T core.Effect](effects []core.Effect) []T {
	var got []T
	for _, e := range effects {
		if v, ok := e.(T); ok {
			got = append(got, v)
		}
	}
	return got
}

func replies(effects []core.Effect) map[core.ClientRef]Result {
	out := map[core.ClientRef]Result{}
	for _, r := range all[core.Reply](effects) {
		out[r.To] = r.Body.(Result)
	}
	return out
}

// started bootstraps a writer by hand.
func (s *stepper) started() {
	s.t.Helper()
	put := one[core.StorePut](s.t, s.send(core.Start{}))
	if got := s.send(core.StoreResult{ID: put.ID, Outcome: store.OK}); len(got) != 0 {
		s.t.Fatalf("genesis ok produced %#v", got)
	}
	if ph, _ := s.w.Phase(); ph != "serving" {
		s.t.Fatalf("phase %s after genesis", ph)
	}
}

type bucket map[string][]byte

func (b bucket) Segment(key string) (refmodel.SegmentInfo, bool) {
	raw, ok := b[key]
	if !ok {
		return refmodel.SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(raw)
	if err != nil {
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(seg), true
}

// replay checks every record in the bucket against the reference model,
// rule 4 included, and returns the final state.
func replay(t testing.TB, b bucket) (refmodel.State, []*format.Commit) {
	t.Helper()
	const cg = "orders.g0"
	m := refmodel.New(refmodel.Config{}, b)
	var chainRecords []*format.Commit
	for gen := uint64(1); ; gen++ {
		raw, ok := b[format.LogKey(cg, gen)]
		if !ok {
			break
		}
		if err := m.ApplyBytes(raw); err != nil {
			t.Fatalf("record %d breaks the chain: %v", gen, err)
		}
		c, _ := format.DecodeCommit(raw)
		chainRecords = append(chainRecords, c)
	}
	for key := range b {
		if strings.HasPrefix(key, "cg/"+cg+"/log/") {
			if _, gen, err := format.ParseLogKey(key); err != nil || gen > uint64(len(chainRecords)) {
				t.Fatalf("stray or detached log key %s", key)
			}
		}
	}
	return m.State(), chainRecords
}

func stateOf(s *chain.State) refmodel.State {
	out := refmodel.State{Cluster: s.Cluster(), CG: s.CG(), Head: s.Head(), HeadHash: s.HeadHash(), Epoch: s.Epoch(), Owner: s.Owner(), Sealed: s.Sealed(), Producers: []refmodel.ProducerState{}}
	for _, ref := range s.Partitions() {
		p, _ := s.Partition(ref)
		out.Partitions = append(out.Partitions, refmodel.PartitionState{Topic: ref.Topic, Partition: ref.Partition, NextOffset: p.Next, LogStart: p.LogStart})
	}
	for _, ps := range s.Producers().Snapshot() {
		st := refmodel.ProducerState{Topic: ps.Part.Topic, Partition: ps.Part.Partition, ID: ps.ID, LastSeq: ps.LastSeq, LastWriteMs: ps.LastWriteMs}
		for _, b := range ps.Recent {
			st.Recent = append(st.Recent, refmodel.Batch{Seq: b.Seq, First: b.First, Last: b.Last})
		}
		out.Producers = append(out.Producers, st)
	}
	return out
}

// cluster runs writers on a memory store through the scripted driver.
type cluster struct {
	t     testing.TB
	d     *coretest.Driver
	store *memory.Store
	clock *env.Manual
}

func newCluster(t testing.TB, seed uint64, profile memory.Profile) *cluster {
	clock := env.NewManual(seed)
	s := memory.New(memory.Config{Clock: clock, Seed: seed, Profile: profile})
	return &cluster{t: t, d: coretest.New(s, clock, seed), store: s, clock: clock}
}

func (c *cluster) add(name string, cfg Config, initial *chain.State) *Writer {
	c.t.Helper()
	w, err := New(cfg, initial)
	if err != nil {
		c.t.Fatal(err)
	}
	c.d.Add(name, w, uint64(len(name))+7)
	c.d.Start(name)
	return w
}

// produce sends p and runs until it is answered.
func (c *cluster) produce(name string, p Produce) Result {
	c.t.Helper()
	ref := c.d.Call(name, p)
	for range 10000 {
		if r, ok := c.d.Reply(ref); ok {
			return r.(Result)
		}
		if c.d.Queued() > 0 {
			c.d.Step()
			continue
		}
		c.d.Advance(time.Millisecond)
	}
	c.t.Fatalf("produce %+v never answered", p)
	return Result{}
}

func (c *cluster) bucket() bucket { return bucket(c.store.Snapshot()) }
