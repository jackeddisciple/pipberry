package writer

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func (c *cluster) model(rules producer.Config) *refmodel.Model {
	c.t.Helper()
	m, _, err := c.bucket().Model("orders.g0", rules)
	if err != nil {
		c.t.Fatal(err)
	}
	return m
}

func (c *cluster) wallMs() int64 { return c.clock.Wall().UnixMilli() }

// jumpTo moves the wall clock, and only it, to ms.
func (c *cluster) jumpTo(ms int64) {
	c.t.Helper()
	d := time.Duration(ms-c.wallMs()) * time.Millisecond
	if d < 0 {
		c.t.Fatalf("cannot jump back %v", d)
	}
	c.clock.Jump(d)
}

func lastWrite(t *testing.T, w *Writer, k producer.Key) int64 {
	t.Helper()
	e := w.State().Producers().Lookup(k, 0)
	if e == nil {
		t.Fatalf("no state for %v", k)
	}
	return e.LastWriteMs
}

func TestTheDedupWindowEdgeThroughTheChain(t *testing.T) {
	for _, window := range []int{1, 2, 5} {
		cfg := testConfig()
		cfg.Producers.Window = window
		c := newCluster(t, 31)
		w := c.add("w", cfg, nil)
		var acked []format.OffsetRange
		for seq := range uint64(8) {
			r := c.produce("w", produce(prodA, seq, 2))
			if r.Code != core.Committed {
				t.Fatalf("seq %d: %+v", seq, r)
			}
			acked = append(acked, r.Offsets)
		}
		for seq := range uint64(8) {
			r := c.produce("w", produce(prodA, seq, 2))
			inWindow := seq+uint64(window) >= 8
			if r.Code != core.Duplicate || r.OutOfWindow == inWindow || inWindow && r.Offsets != acked[seq] {
				t.Fatalf("window %d seq %d: %+v, in window %v", window, seq, r, inWindow)
			}
		}
		if diff := cmp.Diff(c.model(cfg.Producers).State(), stateOf(w.State())); diff != "" {
			t.Fatalf("window %d: state differs from the model:\n%s", window, diff)
		}
	}
}

// TestExpiryIsDecidedInCommitTime walks a producer up to its expiry edge,
// measured in commit timestamps: one millisecond short it is live, at the
// edge it is gone and may start over at sequence 0.
func TestExpiryIsDecidedInCommitTime(t *testing.T) {
	for _, restart := range []bool{false, true} {
		cfg := testConfig()
		cfg.Producers.ExpiryMs = 1000
		delay := cfg.MaxBatchDelay.Milliseconds()
		c := newCluster(t, 32)
		name := "w"
		w := c.add(name, cfg, nil)
		k := producer.Key{Part: p0, ID: prodA}
		if r := c.produce(name, produce(prodA, 0, 1)); r.Code != core.Committed {
			t.Fatalf("got %+v", r)
		}

		c.jumpTo(lastWrite(t, w, k) + 1000 - 1 - delay)
		if r := c.produce(name, produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 1 {
			t.Fatalf("one millisecond short of the expiry: %+v", r)
		}
		if restart {
			name = "again"
			w = c.recoverWriter(name, cfg)
			c.d.RunUntilIdle(time.Second)
		}

		// Live when it arrives, expired by the time its commit is built.
		edge := lastWrite(t, w, k) + 1000
		c.jumpTo(edge - delay)
		if r := c.produce(name, produce(prodA, 2, 1)); r.Code != core.UnknownProducer {
			t.Fatalf("at the expiry, restart %v: %+v", restart, r)
		}
		if r := c.produce(name, produce(prodA, 1, 1)); r.Code != core.UnknownProducer {
			t.Fatalf("a duplicate of an expired producer: %+v", r)
		}
		r := c.produce(name, produce(prodA, 0, 1))
		if r.Code != core.Committed || r.Offsets.First != 2 {
			t.Fatalf("an expired producer starts over at 0: %+v", r)
		}
		if again := c.produce(name, produce(prodA, 0, 1)); again.Code != core.Duplicate || again.Offsets != r.Offsets {
			t.Fatalf("the new incarnation's duplicate: %+v", again)
		}
		if diff := cmp.Diff(c.model(cfg.Producers).State(), stateOf(w.State())); diff != "" {
			t.Fatalf("state differs from the model:\n%s", diff)
		}
	}
}

// TestProducerVerdictsMatchTheReferenceModel sends one request at a time
// with random sequences, windows, expiries and wall clock jumps, many of
// them onto an expiry edge, and predicts every answer from the reference
// model: decided when the request arrives, confirmed when its commit is
// built.
func TestProducerVerdictsMatchTheReferenceModel(t *testing.T) {
	p1 := format.PartitionRef{Topic: "orders", Partition: 1}
	rapid.Check(t, func(rt *rapid.T) {
		cfg := testConfig()
		cfg.Partitions = []format.PartitionRef{p0, p1}
		cfg.Producers = producer.Config{Window: rapid.IntRange(1, 6).Draw(rt, "window"), ExpiryMs: rapid.Int64Range(50, 3000).Draw(rt, "expiry")}
		delay := cfg.MaxBatchDelay.Milliseconds()
		c := newCluster(t, rapid.Uint64().Draw(rt, "seed"))
		w := c.add("w", cfg, nil)
		c.d.RunUntilIdle(time.Second)
		keys := []producer.Key{{Part: p0, ID: prodA}, {Part: p0, ID: prodB}, {Part: p1, ID: prodA}}
		for step := range rapid.IntRange(1, 40).Draw(rt, "steps") {
			k := rapid.SampledFrom(keys).Draw(rt, "key")
			m := c.model(cfg.Producers)
			var next uint64
			var last int64 = -1
			for _, p := range m.State().Producers {
				if p.Topic == k.Part.Topic && p.Partition == k.Part.Partition && p.ID == k.ID {
					next, last = p.LastSeq+1, p.LastWriteMs
				}
			}
			switch rapid.IntRange(0, 3).Draw(rt, "clock") {
			case 1:
				c.clock.Jump(time.Duration(rapid.Int64Range(0, 2*cfg.Producers.ExpiryMs).Draw(rt, "jump")) * time.Millisecond)
			case 2, 3:
				if last >= 0 {
					aim := last + cfg.Producers.ExpiryMs + rapid.Int64Range(-1, 1).Draw(rt, "edge")
					if rapid.Bool().Draw(rt, "aim at the commit") {
						aim -= delay
					}
					if aim > c.wallMs() {
						c.jumpTo(aim)
					}
				}
			}
			seq := rapid.OneOf(rapid.Just(next), rapid.Uint64Range(0, next+2)).Draw(rt, "seq")
			arrive := c.wallMs()
			want := m.CheckProducerAt(k.Part, k.ID, seq, arrive)
			if want.Verdict == refmodel.Accept {
				want = m.CheckProducerAt(k.Part, k.ID, seq, arrive+delay)
			}
			p := produce(k.ID, seq, 1+rapid.IntRange(0, 2).Draw(rt, "records"))
			p.Partition = k.Part.Partition
			got := c.produce("w", p)
			switch want.Verdict {
			case refmodel.Accept:
				after := c.model(cfg.Producers).CheckProducerAt(k.Part, k.ID, seq, c.wallMs())
				if got.Code != core.Committed || after.Verdict != refmodel.Duplicate || after.Original.First != got.Offsets.First || after.Original.Last != got.Offsets.Last {
					rt.Fatalf("step %d %v seq %d: got %+v, the chain now holds %+v", step, k, seq, got, after)
				}
			case refmodel.Duplicate:
				if got.Code != core.Duplicate || got.OutOfWindow || got.Offsets.First != want.Original.First || got.Offsets.Last != want.Original.Last {
					rt.Fatalf("step %d %v seq %d: got %+v, want the duplicate of %+v", step, k, seq, got, want.Original)
				}
			case refmodel.DuplicateOutOfWindow:
				if got.Code != core.Duplicate || !got.OutOfWindow {
					rt.Fatalf("step %d %v seq %d: got %+v, want out of window", step, k, seq, got)
				}
			case refmodel.OutOfOrderSequence:
				if got.Code != core.OutOfOrderSequence {
					rt.Fatalf("step %d %v seq %d: got %+v, want a gap", step, k, seq, got)
				}
			case refmodel.UnknownProducer:
				if got.Code != core.UnknownProducer {
					rt.Fatalf("step %d %v seq %d: got %+v, want unknown", step, k, seq, got)
				}
			}
		}
		if diff := cmp.Diff(c.model(cfg.Producers).State(), stateOf(w.State())); diff != "" {
			rt.Fatalf("state differs from the model:\n%s", diff)
		}
	})
}
