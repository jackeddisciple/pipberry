package packer

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const linger = 5 * time.Millisecond

type world struct {
	t *testing.T
	d *coretest.Driver
	s *memory.Store
	// puts are the segment uploads sent, in order.
	puts []core.StorePut
}

func newWorld(t *testing.T, change func(*Config)) *world {
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	w := &world{t: t, d: coretest.New(s, clock, 1), s: s}
	cfg := Config{Agent: "agent-a", Linger: linger}
	if change != nil {
		change(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	w.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if put, ok := eff.(core.StorePut); ok {
				w.puts = append(w.puts, put)
			}
		}
	}
	w.d.Add("packer", p, 1)
	w.d.Start("packer")
	return w
}

// batch is an offer of group g for slot gen, with one block of each size.
func batch(t *testing.T, g string, gen uint64, sizes ...int) Offer {
	t.Helper()
	blocks := make([]format.Block, len(sizes))
	for i, size := range sizes {
		blocks[i] = format.Block{Topic: "orders", Partition: uint32(i), Producer: format.UUID{1}, Seq: gen, Records: []format.Record{{Value: bytes.Repeat([]byte(g[len(g)-1:]), size)}}}
	}
	raw, index, err := format.EncodeBlocks(blocks)
	if err != nil {
		t.Fatal(err)
	}
	return Offer{Intent: format.Intent{CG: g, Gen: gen}, Epoch: 1, Raw: raw, Index: index}
}

func (w *world) offer(o Offer) core.ClientRef { return w.d.Call("packer", o) }

func (w *world) stored(ref core.ClientRef) Stored {
	w.t.Helper()
	r, ok := w.d.Reply(ref)
	if !ok {
		w.t.Fatal("no answer yet")
	}
	return r.(Stored)
}

// holds checks that the blocks of o are where s says, in a sound segment that
// lists the slot.
func (w *world) holds(o Offer, s Stored) *format.Segment {
	w.t.Helper()
	body := w.s.Snapshot()[s.Key]
	seg, err := format.DecodeSegment(body)
	if s.Outcome != store.OK || err != nil {
		w.t.Fatalf("%+v: %v", s, err)
	}
	h, _, err := format.DecodeSegmentHeader(s.Header)
	if err != nil || !slices.Equal(h.Intents, seg.Header.Intents) || !h.HasIntent(o.Intent.CG, o.Intent.Gen) {
		w.t.Fatalf("told %+v: %v, the segment lists %v", h, err, seg.Header.Intents)
	}
	if name, err := format.ParseSegmentKey(s.Key); err != nil || format.SegmentKey(h.CreatedMs, h.WriterAgent, h.WriterEpoch, name.ULID) != s.Key {
		w.t.Fatalf("%s does not go with its header %+v: %v", s.Key, h, err)
	}
	if !bytes.Equal(body[s.At:s.At+uint64(len(o.Raw))], o.Raw) {
		w.t.Fatalf("the blocks are not at %d", s.At)
	}
	for _, e := range o.Index {
		if e.Offset += s.At; !slices.Contains(seg.Index, e) {
			w.t.Fatalf("the footer has no block %+v", e)
		}
	}
	return seg
}

func TestOffersWithinTheLingerShareASegment(t *testing.T) {
	w := newWorld(t, nil)
	offers := []Offer{batch(t, "orders.g0", 7, 100, 20), batch(t, "orders.g1", 3, 500), batch(t, "clicks.g0", 12, 1, 2, 3)}
	offers[1].Epoch = 4
	var refs []core.ClientRef
	for i, o := range offers {
		refs = append(refs, w.offer(o))
		if i < len(offers)-1 {
			w.d.Advance(linger/2 - 1)
		}
	}
	if len(w.puts) != 0 {
		t.Fatal("uploaded before the linger was over")
	}
	w.d.Advance(linger)
	if len(w.puts) != 1 {
		t.Fatalf("%d uploads", len(w.puts))
	}
	key := w.stored(refs[0]).Key
	for i, o := range offers {
		s := w.stored(refs[i])
		if seg := w.holds(o, s); s.Key != key || len(seg.Header.Intents) != 3 || len(seg.Blocks) != 6 || seg.Header.WriterEpoch != 4 {
			t.Fatalf("offer %d: %+v in %+v", i, s, seg.Header)
		}
	}

	// The next one starts over.
	late := batch(t, "orders.g0", 8, 10)
	ref := w.offer(late)
	w.d.Advance(linger)
	if seg := w.holds(late, w.stored(ref)); len(w.puts) != 2 || len(seg.Header.Intents) != 1 {
		t.Fatalf("%d uploads, the second for %v", len(w.puts), seg.Header.Intents)
	}
}

func TestAFullSegmentDoesNotWait(t *testing.T) {
	w := newWorld(t, func(c *Config) { c.MaxBytes = 2000 })
	var refs []core.ClientRef
	offers := []Offer{batch(t, "orders.g0", 2, 900), batch(t, "orders.g1", 2, 1200), batch(t, "orders.g2", 2, 100)}
	for _, o := range offers {
		refs = append(refs, w.offer(o))
	}
	w.d.Settle()
	if len(w.puts) != 1 || w.stored(refs[0]).Key != w.stored(refs[1]).Key {
		t.Fatalf("%d uploads", len(w.puts))
	}
	if _, ok := w.d.Reply(refs[2]); ok {
		t.Fatal("the offer after a full segment did not wait for others")
	}
	w.d.Advance(linger)
	for i, o := range offers {
		w.holds(o, w.stored(refs[i]))
	}
	if len(w.puts) != 2 {
		t.Fatalf("%d uploads", len(w.puts))
	}
}

// A slot may be offered again when its writer gave the first batch up.
func TestASlotOfferedTwiceIsListedOnce(t *testing.T) {
	w := newWorld(t, nil)
	a, b := batch(t, "orders.g0", 5, 10), batch(t, "orders.g0", 5, 20)
	ra, rb := w.offer(a), w.offer(b)
	w.d.Advance(linger)
	w.holds(b, w.stored(rb))
	if seg := w.holds(a, w.stored(ra)); len(seg.Header.Intents) != 1 {
		t.Fatalf("intents %v", seg.Header.Intents)
	}
}

func outcome(o store.Outcome) func(string, core.Effect) (store.Result, bool) {
	return func(string, core.Effect) (store.Result, bool) { return store.Result{Outcome: o}, true }
}

// An upload that may have landed goes again with the same bytes under the
// same key, and a 412 to that is settled by reading.
func TestAnUploadThatGotNoAnswerIsSentAgain(t *testing.T) {
	for _, landed := range []bool{false, true} {
		w := newWorld(t, nil)
		n := 0
		w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
			put, ok := eff.(core.StorePut)
			if !ok {
				return store.Result{}, false
			}
			if n++; n > 3 {
				return store.Result{}, false
			}
			if landed && n == 1 {
				w.s.Put(t.Context(), put.Request())
			}
			return store.Result{Outcome: store.Ambiguous}, true
		}
		o := batch(t, "orders.g0", 2, 64)
		ref := w.offer(o)
		w.d.RunUntilIdle(10 * time.Second)
		w.holds(o, w.stored(ref))
		for _, p := range w.puts[1:] {
			if p.Key != w.puts[0].Key || !bytes.Equal(p.Body, w.puts[0].Body) || p.SHA256 != w.puts[0].SHA256 {
				t.Fatal("a retry changed the segment")
			}
		}
		if len(w.puts) != 4 || len(w.s.Snapshot()) != 1 {
			t.Fatalf("landed %v: %d uploads, %d objects", landed, len(w.puts), len(w.s.Snapshot()))
		}
	}
}

func TestATakenKeyIsNotUsed(t *testing.T) {
	w := newWorld(t, nil)
	taken := false
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if put, ok := eff.(core.StorePut); ok && !taken {
			taken = true
			w.s.Put(t.Context(), store.PutRequest{Key: put.Key, Body: []byte("other"), Cond: store.Unconditional()})
		}
		return store.Result{}, false
	}
	o := batch(t, "orders.g0", 2, 64)
	ref := w.offer(o)
	w.d.RunUntilIdle(10 * time.Second)
	w.holds(o, w.stored(ref))
	if w.puts[0].Key == w.puts[1].Key || string(w.s.Snapshot()[w.puts[0].Key]) != "other" {
		t.Fatal("the other object is gone")
	}
}

// The collector may take a segment between a 412 and the read, once other
// writers filled every slot. Those who offered find out at their commits.
func TestASegmentCollectedMeanwhileGoesUpOnceMore(t *testing.T) {
	w := newWorld(t, nil)
	gets := 0
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		switch eff.(type) {
		case core.StorePut:
			if len(w.puts) < 3 && gets == 0 {
				return store.Result{Outcome: store.PreconditionFailed}, true
			}
		case core.StoreGet:
			gets++
			return store.Result{Outcome: store.NotFound}, true
		}
		return store.Result{}, false
	}
	o := batch(t, "orders.g0", 2, 64)
	ref := w.offer(o)
	w.d.RunUntilIdle(10 * time.Second)
	w.holds(o, w.stored(ref))
	if gets != 1 || len(w.puts) != 2 {
		t.Fatalf("%d reads, %d uploads", gets, len(w.puts))
	}
}

func TestARefusalReachesEveryOfferAndNoLaterOne(t *testing.T) {
	w := newWorld(t, nil)
	a, b := w.offer(batch(t, "orders.g0", 2, 10)), w.offer(batch(t, "orders.g1", 2, 10))
	w.d.Intercept = outcome(store.Fatal)
	w.d.Advance(linger)
	for _, ref := range []core.ClientRef{a, b} {
		if s := w.stored(ref); s.Outcome != store.Fatal || s.Key != "" {
			t.Fatalf("got %+v", s)
		}
	}
	w.d.Intercept = nil
	o := batch(t, "orders.g0", 3, 10)
	ref := w.offer(o)
	w.d.Advance(linger)
	w.holds(o, w.stored(ref))
}

func TestAStoreThatStaysSilentIsGivenUp(t *testing.T) {
	w := newWorld(t, func(c *Config) { c.Deadline = 3 * time.Second })
	w.d.Intercept = outcome(store.Ambiguous)
	ref := w.offer(batch(t, "orders.g0", 2, 10))
	w.d.Advance(3 * time.Second)
	if _, ok := w.d.Reply(ref); ok {
		t.Fatal("gave up early")
	}
	w.d.Advance(linger)
	if s := w.stored(ref); s.Outcome != store.Ambiguous {
		t.Fatalf("got %+v", s)
	}
	n := len(w.puts)
	w.d.Advance(time.Minute)
	if len(w.puts) != n || w.d.Timers() != 0 {
		t.Fatalf("%d more uploads, %d timers", len(w.puts)-n, w.d.Timers())
	}
}

// A segment that hangs holds up neither the next one nor its offers.
func TestUploadsDoNotWaitForEachOther(t *testing.T) {
	w := newWorld(t, nil)
	first := true
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); ok && first {
			first = false
			return store.Result{Outcome: store.Ambiguous}, true
		}
		return store.Result{}, false
	}
	slow, next := batch(t, "orders.g0", 2, 10), batch(t, "orders.g1", 2, 10)
	a := w.offer(slow)
	w.d.Advance(linger)
	b := w.offer(next)
	w.d.Advance(linger)
	w.holds(next, w.stored(b))
	if _, ok := w.d.Reply(a); ok {
		t.Fatal("the first upload was answered without another try")
	}
	w.d.RunUntilIdle(time.Second)
	w.holds(slow, w.stored(a))
	if w.puts[0].Key == w.puts[1].Key {
		t.Fatal("two segments with one key")
	}
	p, err := New(Config{Agent: "agent-a"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Lane(w.puts[0].Key) == p.Lane(w.puts[1].Key) {
		t.Fatal("two segments in one lane")
	}
}

func TestWhatMakesNoSegmentIsTurnedDown(t *testing.T) {
	w := newWorld(t, nil)
	good := batch(t, "orders.g0", 2, 10)
	for name, o := range map[string]Offer{
		"no blocks": {Intent: good.Intent}, "no slot": {Raw: good.Raw, Index: good.Index},
		"a bad group": {Intent: format.Intent{CG: "a/b", Gen: 1}, Raw: good.Raw, Index: good.Index},
	} {
		if s := w.stored(w.offer(o)); s.Outcome != store.Fatal {
			t.Errorf("%s: %+v", name, s)
		}
	}
	ref := w.offer(good)
	w.d.Advance(linger)
	if seg := w.holds(good, w.stored(ref)); len(seg.Blocks) != 1 {
		t.Fatalf("%d blocks", len(seg.Blocks))
	}
	cut := good
	cut.Raw = cut.Raw[1:]
	ref = w.offer(cut)
	w.d.Advance(linger)
	if s := w.stored(ref); s.Outcome != store.Fatal || len(w.puts) != 1 {
		t.Errorf("blocks that are not whole: %+v", s)
	}
	if r, _ := w.d.Reply(w.d.Call("packer", "hello")); r.(Stored).Outcome != store.Fatal {
		t.Errorf("a stray request: %+v", r)
	}
	if _, err := New(Config{Agent: "a/b"}); err == nil {
		t.Error("a bad agent id is fine")
	}
}

// Offers of any size at any time under a store that loses, delays and
// reorders: each is stored once, where its answer says.
func TestRandomOffersAreStoredWhereTheySay(t *testing.T) {
	for seed := range uint64(50) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, func(c *Config) { c.MaxBytes = 4000 })
			w.d.Shuffle = true
			r := env.NewManual(seed).Rand()
			w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
				put, ok := eff.(core.StorePut)
				switch n := r.IntN(10); {
				case n == 0:
					return store.Result{Outcome: store.Throttled}, true
				case n == 1:
					return store.Result{Outcome: store.Ambiguous}, true
				case n == 2 && ok:
					w.s.Put(t.Context(), put.Request())
					return store.Result{Outcome: store.Ambiguous}, true
				}
				return store.Result{}, false
			}
			offers := map[core.ClientRef]Offer{}
			for i := range 60 {
				sizes := make([]int, 1+r.IntN(3))
				for j := range sizes {
					sizes[j] = r.IntN(1500)
				}
				o := batch(t, fmt.Sprintf("orders.g%d", r.IntN(9)), uint64(i)+1, sizes...)
				offers[w.offer(o)] = o
				w.d.Advance(time.Duration(r.Int64N(int64(linger))))
			}
			w.d.RunUntilIdle(time.Hour)
			segs := map[string]bool{}
			for ref, o := range offers {
				s := w.stored(ref)
				w.holds(o, s)
				segs[s.Key] = true
			}
			if len(segs) != len(w.s.Snapshot()) || len(segs) >= len(offers) {
				t.Fatalf("%d segments named of %d stored, for %d offers", len(segs), len(w.s.Snapshot()), len(offers))
			}
		})
	}
}
