package reader

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"weak"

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

// drive runs what a reader wants done, but for reads of blocks: those it
// returns.
func (w *world) drive(rd *Reader, got map[core.ClientRef]Result, queue []core.Effect) []core.StoreGet {
	w.t.Helper()
	var blocks []core.StoreGet
	for len(queue) > 0 {
		eff := queue[0]
		queue = queue[1:]
		switch eff := eff.(type) {
		case core.Reply:
			got[eff.To] = eff.Body.(Result)
		case core.StoreGet:
			if eff.Range != nil {
				blocks = append(blocks, eff)
				continue
			}
			queue = append(queue, rd.Handle(exec(w.t, w.store, eff), w.clock)...)
		case core.StoreList:
			queue = append(queue, rd.Handle(exec(w.t, w.store, eff), w.clock)...)
		}
	}
	return blocks
}

func (w *world) atHead(cache Cache) (*Reader, map[core.ClientRef]Result) {
	w.t.Helper()
	rd, err := New(Config{Cluster: "c1", CG: cg, Cache: cache})
	if err != nil {
		w.t.Fatal(err)
	}
	got := map[core.ClientRef]Result{}
	w.drive(rd, got, rd.Handle(core.Request{From: 100, Body: Fetch{Topic: "orders", Offset: 1 << 40}}, w.clock))
	if got[100].Code != core.OK {
		w.t.Fatalf("at the head: %+v", got[100])
	}
	return rd, got
}

func ask(from core.ClientRef, offset uint64, max int) core.Request {
	return core.Request{From: from, Body: Fetch{Topic: "orders", Offset: offset, MaxBytes: max}}
}

func rangeOf(blocks ...format.BlockRef) store.ByteRange {
	r := store.ByteRange{Off: int64(blocks[0].Range.Offset)}
	for _, b := range blocks {
		r.Len += int64(b.Range.Length)
	}
	return r
}

func (w *world) blocksOf(gen uint64) []format.BlockRef {
	w.t.Helper()
	c, err := format.DecodeCommit(get(w.t, w.store, format.LogKey(cg, gen)))
	if err != nil {
		w.t.Fatal(err)
	}
	return c.Entries[0].Blocks
}

// An append is a block, so a consumer of small ones would pay for each.
func TestBlocksNextToEachOtherComeWithOneGet(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 3 {
		w.together(5)
	}
	r := w.addReader("c1")
	w.fetch(r, Fetch{Offset: 1 << 40})
	for _, step := range []struct {
		what          string
		req           Fetch
		records, gets int
	}{
		{"one block from the middle", Fetch{Offset: 7, MaxBytes: 1}, 1, 1},
		{"what lies around it, in three segments", Fetch{}, 15, 4},
		{"the same again", Fetch{}, 15, 0},
	} {
		before := s.Usage()
		res := w.fetch(r, step.req)
		w.check(res, step.req.Offset)
		if used := s.Usage().Sub(before); len(res.Records) != step.records || int(used.Get) != step.gets {
			t.Fatalf("%s: %d records for %v, want %d for %d GETs", step.what, len(res.Records), used, step.records, step.gets)
		}
	}
}

func TestAReadBringsWhatWasPlannedAndNoMore(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.together(6)
	refs := w.blocksOf(2)
	rd, got := w.atHead(NewLRU(0))

	first := w.drive(rd, got, rd.Handle(ask(1, 1, refs[1].Size()+refs[2].Size()), w.clock))
	if len(first) != 1 || *first[0].Range != rangeOf(refs[1:3]...) {
		t.Fatalf("blocks 1 and 2: %+v", first)
	}
	// The next one waits for what is on its way and has only the rest read.
	second := w.drive(rd, got, rd.Handle(ask(2, 2, 1<<20), w.clock))
	if len(second) != 1 || *second[0].Range != rangeOf(refs[3:]...) {
		t.Fatalf("blocks 3 to 5: %+v", second)
	}
	w.drive(rd, got, rd.Handle(exec(t, w.store, second[0]), w.clock))
	if len(got) != 1 {
		t.Fatalf("answered before all blocks were there: %+v", got)
	}
	w.drive(rd, got, rd.Handle(exec(t, w.store, first[0]), w.clock))
	w.check(got[1], 1)
	w.check(got[2], 2)
	if len(got[1].Records) != 2 || len(got[2].Records) != 4 {
		t.Fatalf("%d and %d records, want 2 and 4", len(got[1].Records), len(got[2].Records))
	}
}

// Damage to one block is no concern of a fetch that needs the others.
func TestOnlyDamagedBlocksAreReadAgain(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.together(5)
	refs := w.blocksOf(2)
	rd, got := w.atHead(NewLRU(0))
	reads := w.drive(rd, got, rd.Handle(ask(1, 0, 0), w.clock))
	reads = append(reads, w.drive(rd, got, rd.Handle(ask(2, 4, 0), w.clock))...)
	reads = append(reads, w.drive(rd, got, rd.Handle(ask(3, 1, 1), w.clock))...)
	if len(reads) != 1 {
		t.Fatalf("%d GETs for one segment", len(reads))
	}
	flip := func(get core.StoreGet, block format.BlockRef) core.StoreResult {
		res := exec(t, w.store, get)
		res.Body = append([]byte(nil), res.Body...)
		res.Body[int64(block.Range.Offset)-get.Range.Off+3] ^= 0x10
		return res
	}
	for try := range DefaultCorruptRetries {
		reads = w.drive(rd, got, rd.Handle(flip(reads[0], refs[1]), w.clock))
		if len(reads) != 1 || *reads[0].Range != rangeOf(refs[1]) {
			t.Fatalf("after %d damaged answers: %+v", try+1, reads)
		}
		w.check(got[2], 4)
		if len(got) != 2 {
			t.Fatalf("a fetch of the damaged block was answered: %+v", got)
		}
	}
	w.drive(rd, got, rd.Handle(exec(t, w.store, reads[0]), w.clock))
	w.check(got[1], 0)
	w.check(got[3], 1)
	if len(got[1].Records) != 5 {
		t.Fatalf("%d records, want all 5", len(got[1].Records))
	}

	reads = w.drive(rd, got, rd.Handle(ask(4, 0, 0), w.clock))
	for range 1 + DefaultCorruptRetries {
		reads = w.drive(rd, got, rd.Handle(flip(reads[0], refs[1]), w.clock))
	}
	if len(reads) != 0 || got[4].Code != core.Unavailable || !strings.Contains(got[4].Reason, "corrupt block") {
		t.Fatalf("%d reads left, %+v", len(reads), got[4])
	}
}

func TestAnAnswerOfTheWrongLengthIsReadAgainWhole(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.together(4)
	refs := w.blocksOf(2)
	for _, change := range []func([]byte) []byte{
		func(b []byte) []byte { return b[:len(b)-1] },
		func(b []byte) []byte { return append(append([]byte(nil), b...), 0) },
		func([]byte) []byte { return nil },
	} {
		rd, got := w.atHead(NewLRU(0))
		reads := w.drive(rd, got, rd.Handle(ask(1, 0, 0), w.clock))
		res := exec(t, w.store, reads[0])
		res.Body = change(res.Body)
		reads = w.drive(rd, got, rd.Handle(res, w.clock))
		if len(reads) != 1 || *reads[0].Range != rangeOf(refs...) {
			t.Fatalf("%d bytes: %+v", len(res.Body), reads)
		}
		w.drive(rd, got, rd.Handle(exec(t, w.store, reads[0]), w.clock))
		w.check(got[1], 0)
	}
}

// The cache counts a block for what it takes itself, so it must not keep
// alive what came with it.
func TestACachedBlockKeepsNothingElseInMemory(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.together(5)
	rd, got := w.atHead(NewLRU(1 << 20))
	reads := w.drive(rd, got, rd.Handle(ask(1, 0, 0), w.clock))
	if len(reads) != 1 {
		t.Fatalf("%d GETs for one segment", len(reads))
	}
	res := exec(t, w.store, reads[0])
	res.Body = append([]byte(nil), res.Body...)
	body := weak.Make(&res.Body[0])
	w.drive(rd, got, rd.Handle(res, w.clock))
	res.Body = nil
	runtime.GC()
	if body.Value() != nil {
		t.Fatal("the whole answer is still in memory")
	}
	w.check(got[1], 0)
	if reads := w.drive(rd, got, rd.Handle(ask(2, 0, 0), w.clock)); len(reads) != 0 {
		t.Fatalf("not from the cache: %+v", reads)
	}
	w.check(got[2], 0)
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
	open := func(p planned) error {
		_, _, err := (&blockRead{blocks: []planned{p}}).open(p.ref.Segment, raw)
		return err
	}
	if err := open(good); err != nil {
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
		if open(p) == nil {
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
	rd, err := New(Config{Cluster: "c1", CG: cg, Cache: NewLRU(0)})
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
		rd, err := New(Config{Cluster: "c1", CG: cg, Cache: NewLRU(0)})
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
