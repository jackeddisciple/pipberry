package writer

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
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

// send returns what the writer asks for. What it tells its host is in
// tell_test.go.
func (s *stepper) send(ev core.Event) []core.Effect {
	return slices.DeleteFunc(s.w.Handle(ev, s.env), func(e core.Effect) bool { _, ok := e.(core.Tell); return ok })
}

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

// bare drops what attempt_test.go checks from the answers.
func bare(answers map[core.ClientRef]Result) map[core.ClientRef]Result {
	for ref, r := range answers {
		r.Accepted, r.Attempt = 0, nil
		answers[ref] = r
	}
	return answers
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

type bucket = coretest.Bucket

// replay checks every record in the bucket against the reference model,
// rule 4 included, and returns the final state.
func replay(t testing.TB, b bucket) (refmodel.State, []*format.Commit) {
	t.Helper()
	st, recs, err := b.Replay("orders.g0", producer.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return st, recs
}

func stateOf(s *chain.State) refmodel.State { return coretest.ModelState(s) }

// cluster runs writers on a memory store through the scripted driver.
type cluster struct {
	t     testing.TB
	d     *coretest.Driver
	store *memory.Store
	clock *env.Manual
}

func newCluster(t testing.TB, seed uint64) *cluster {
	clock := env.NewManual(seed)
	s := memory.New(memory.Config{Clock: clock, Seed: seed})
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
