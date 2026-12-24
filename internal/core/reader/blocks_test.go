package reader

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func segmentOf(t *testing.T, s store.Store, gen uint64) format.BlockRef {
	t.Helper()
	c, err := format.DecodeCommit(get(t, s, format.LogKey(cg, gen)))
	if err != nil {
		t.Fatal(err)
	}
	return c.Entries[0].Blocks[0]
}

func TestABitFlipInTransitIsRetried(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(3)
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: "seg/", Times: DefaultCorruptRetries, Fault: memory.Fault{Corrupt: true}})
	r := w.addReader("c1")
	w.check(w.fetch(r, Fetch{}), 0)
}

func TestACorruptBlockIsNeverServed(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	w.produce(2)
	ref := segmentOf(t, s, 3)
	seg := get(t, s, ref.Segment)
	bad := append([]byte(nil), seg...)
	bad[ref.Range.Offset+uint64(ref.Range.Length)-1] ^= 0x40
	overwrite(t, s, ref.Segment, bad)

	r := w.addReader("c1")
	before := s.Usage()
	res := w.fetch(r, Fetch{Offset: 2})
	if res.Code != core.Unavailable || !strings.Contains(res.Reason, "corrupt block") || len(res.Records) != 0 {
		t.Fatalf("got %+v", res)
	}
	if used := s.Usage().Sub(before); used.Get != 3+1+1+DefaultCorruptRetries {
		t.Fatalf("three records, one probe and %d reads of the block, used %v", 1+DefaultCorruptRetries, used)
	}
	// A fetch that spans the corrupt block fails whole rather than serving a
	// prefix that ends early without saying why.
	if res := w.fetch(r, Fetch{Offset: 0}); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
	w.check(w.fetch(r, Fetch{Offset: 0, MaxBytes: 1}), 0)

	overwrite(t, s, ref.Segment, seg)
	w.check(w.fetch(r, Fetch{Offset: 2}), 2)
}

func TestDecodeChecksTheBlockAgainstItsCommit(t *testing.T) {
	blk := format.Block{Topic: "orders", Partition: 0, Producer: prodA, Seq: 4, Records: []format.Record{{Value: []byte("v")}}}
	body, idx, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: 1, WriterAgent: "a", Intents: []format.Intent{{CG: cg, Gen: 2}}}, []format.Block{blk})
	if err != nil {
		t.Fatal(err)
	}
	raw := body[idx[0].Offset : idx[0].Offset+uint64(idx[0].Length)]
	rng := format.ByteRange{Offset: idx[0].Offset, Length: idx[0].Length}
	good := planned{part: p0, ref: format.BlockRef{Segment: "seg/x", Range: rng, SHA256: idx[0].SHA256, Records: 1, Producer: format.ProducerSeq{ID: prodA, Seq: 4}}}
	if _, err := decode(blockKey{}, good, raw); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*planned){
		"partition": func(p *planned) { p.part.Partition = 1 },
		"topic":     func(p *planned) { p.part.Topic = "audit" },
		"producer":  func(p *planned) { p.ref.Producer.ID[0]++ },
		"seq":       func(p *planned) { p.ref.Producer.Seq++ },
		"records":   func(p *planned) { p.ref.Records++ },
		"length":    func(p *planned) { p.ref.Range.Length++ },
	} {
		p := good
		mutate(&p)
		if _, err := decode(blockKey{}, p, raw); err == nil {
			t.Errorf("a block with the wrong %s decoded", name)
		}
	}
}

func TestAMissingCommittedSegmentFailsTheFetch(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	ref := segmentOf(t, s, 2)
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: ref.Segment, Times: 1, Fault: memory.Fault{Reject: store.NotFound}})
	r := w.addReader("c1")
	if res := w.fetch(r, Fetch{}); res.Code != core.Unavailable || !strings.Contains(res.Reason, "missing") {
		t.Fatalf("got %+v", res)
	}
	w.check(w.fetch(r, Fetch{}), 0)
}

func TestRepeatReadsHitTheCache(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 4 {
		w.produce(2)
	}
	r := w.addReader("c1")
	w.check(w.fetch(r, Fetch{}), 0)
	before := s.Usage()
	for off := range uint64(8) {
		w.check(w.fetch(r, Fetch{Offset: off}), off)
	}
	if used := s.Usage().Sub(before); used.Get != 0 {
		t.Fatalf("cached mode within the refresh interval needs no store calls, used %v", used)
	}
	before = s.Usage()
	for off := range uint64(8) {
		w.check(w.fetch(r, Fetch{Offset: off, Mode: Fresh}), off)
	}
	if used := s.Usage().Sub(before); used.Get != 8 {
		t.Fatalf("fresh mode probes once per fetch and reads no blocks, used %v", used)
	}

}

func TestConcurrentFetchesShareOneBlockRead(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	rd, err := New(Config{Cluster: "c1", CG: cg, CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	e := env.NewManual(5)
	offsets := []uint64{0, 1, 0}
	var queue, held []core.Effect
	for i, off := range offsets {
		queue = append(queue, rd.Handle(core.Request{From: core.ClientRef(i + 1), Body: Fetch{Topic: "orders", Offset: off}}, e)...)
	}
	got := map[core.ClientRef]Result{}
	blockGets := 0
	for len(queue) > 0 || len(held) > 0 {
		if len(queue) == 0 {
			queue, held = held, nil
		}
		eff := queue[0]
		queue = queue[1:]
		if g, ok := eff.(core.StoreGet); ok && g.Range != nil && len(queue) > 0 {
			held = append(held, eff)
			continue
		}
		switch eff := eff.(type) {
		case core.Reply:
			got[eff.To] = eff.Body.(Result)
		case core.StoreGet:
			if eff.Range != nil {
				blockGets++
			}
			queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
		case core.StoreList:
			queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
		case core.SetTimer:
		default:
			t.Fatalf("unexpected %#v", eff)
		}
	}
	for i, off := range offsets {
		w.check(got[core.ClientRef(i+1)], off)
	}
	if blockGets != 1 {
		t.Fatalf("%d block reads, want one shared read", blockGets)
	}
}

func TestCacheEvictsLeastRecentlyUsedByBytes(t *testing.T) {
	c := newBlockCache(100)
	k := func(i int, n uint32) blockKey { return blockKey{object: "seg/x", offset: uint64(i), length: n} }
	c.put(k(1, 40), nil)
	c.put(k(2, 40), nil)
	c.get(k(1, 40))
	c.put(k(3, 40), nil)
	if _, ok := c.get(k(2, 40)); ok {
		t.Fatal("the least recently used entry survived")
	}
	if _, ok := c.get(k(1, 40)); !ok || c.used != 80 || c.len() != 2 {
		t.Fatalf("used %d, %d entries", c.used, c.len())
	}
	c.put(k(4, 101), nil)
	if c.used != 80 {
		t.Fatal("an entry larger than the cache was kept")
	}
	off := newBlockCache(0)
	off.put(k(1, 1), nil)
	if off.len() != 0 {
		t.Fatal("a disabled cache kept an entry")
	}
}

// TestHaltFailsWaitersInAFixedOrder halts a reader while seven fetches wait
// on six block reads. The replies must come out in the same order every run,
// one per fetch.
func TestHaltFailsWaitersInAFixedOrder(t *testing.T) {
	var first string
	for run := range 30 {
		w, s := memWorld(t, memory.Config{})
		w.addWriter()
		for range 6 {
			w.produce(1)
		}
		rd, err := New(Config{Cluster: "c1", CG: cg, CacheBytes: -1})
		if err != nil {
			t.Fatal(err)
		}
		e := w.clock
		queue := rd.Handle(core.Request{From: 100, Body: Fetch{Topic: "orders"}}, e)
		for len(queue) > 0 {
			eff := queue[0]
			queue = queue[1:]
			switch eff := eff.(type) {
			case core.StoreGet:
				if eff.Range == nil {
					queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
				}
			case core.StoreList:
				queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
			}
		}
		for i := range 6 {
			rd.Handle(core.Request{From: core.ClientRef(i + 1), Body: Fetch{Topic: "orders", Offset: uint64(i), MaxBytes: 1}}, e)
		}
		bad, err := format.EncodeCommit(&format.Commit{Format: 1, Cluster: "c1", CG: cg, Gen: 99, Kind: format.KindSeal, Epoch: 1,
			Writer: format.Writer{Agent: "x", Attempt: format.NewULID(1, [10]byte{})}, Prev: &format.PrevLink{Gen: 98}, Seal: &format.Seal{}})
		if err != nil {
			t.Fatal(err)
		}
		var order []core.ClientRef
		probe := one[core.StoreGet](t, rd.Handle(core.Request{From: 50, Body: Fetch{Topic: "orders", Offset: 100, Mode: Fresh}}, e))
		for _, eff := range rd.Handle(core.StoreResult{ID: probe.ID, Outcome: store.OK, Body: bad}, e) {
			order = append(order, eff.(core.Reply).To)
		}
		if len(order) != 8 {
			t.Fatalf("%d replies for 8 waiting fetches: %v", len(order), order)
		}
		got := fmt.Sprint(order)
		if run == 0 {
			first = got
		} else if got != first {
			t.Fatalf("run %d replied in order %s, run 0 in %s", run, got, first)
		}
	}
}
