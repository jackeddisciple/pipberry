package reader

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestNewRejectsBadIDs(t *testing.T) {
	if _, err := New(Config{Cluster: "c1", CG: "bad cg"}); err == nil {
		t.Fatal("accepted a bad group id")
	}
}

func TestColdStartListsThenProbesAndServesEverything(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 6 {
		w.produce(3)
	}
	before := s.Usage()
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 0})
	w.check(res, 0)
	if len(res.Records) != 18 || res.HighWatermark != 18 || res.LogStart != 0 || res.Epoch != 1 {
		t.Fatalf("got %d records, hw %d, epoch %d", len(res.Records), res.HighWatermark, res.Epoch)
	}
	used := s.Usage().Sub(before)
	// One LIST that finds no checkpoint and one of the log, 7 records, one
	// probe that finds nothing, 6 blocks.
	if used.List != 2 || used.Get != 7+1+6 || used.Put != 0 {
		t.Fatalf("cold start used %v", used)
	}
}

func TestFetchStartsMidBlockAndHonorsMaxBytes(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	first := w.produce(4)
	w.produce(4)
	w.produce(4)
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 2})
	w.check(res, 2)
	if len(res.Records) != 10 {
		t.Fatalf("from offset 2 got %d records", len(res.Records))
	}
	res = w.fetch(r, Fetch{Offset: 1, MaxBytes: 1})
	w.check(res, 1)
	if len(res.Records) != int(first.Last) {
		t.Fatalf("MaxBytes=1 must still return the rest of one block: got %d records", len(res.Records))
	}
	res = w.fetch(r, Fetch{Offset: 11})
	w.check(res, 11)
	if len(res.Records) != 1 || res.HighWatermark != 12 {
		t.Fatalf("last offset: %+v", res)
	}
}

func TestOffsetsAtAndPastTheHeadReturnNothing(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	r := w.addReader("c1")
	for _, off := range []uint64{2, 3, 1 << 40} {
		res := w.fetch(r, Fetch{Offset: off})
		if res.Code != core.OK || len(res.Records) != 0 || res.HighWatermark != 2 {
			t.Fatalf("offset %d: %+v", off, res)
		}
	}
	if res := w.fetch(r, Fetch{Topic: "orders", Partition: 7}); res.Code != core.TopicNotFound {
		t.Fatalf("unknown partition: %+v", res)
	}
	if res := w.fetch(r, Fetch{Topic: "orders", Partition: 1}); res.Code != core.OK || res.HighWatermark != 0 {
		t.Fatalf("empty partition: %+v", res)
	}
	if res := w.fetch(r, Fetch{Topic: "bad topic"}); res.Code != core.InvalidRequest {
		t.Fatalf("bad topic: %+v", res)
	}
	if res := w.await(w.d.Call(r, "not a fetch")).(Result); res.Code != core.InvalidRequest {
		t.Fatalf("wrong body: %+v", res)
	}
}

func TestGoldenSnapshotBoundaries(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	root := "../../../testdata/formats/snapshot"
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		key, _ := filepath.Rel(root, path)
		overwrite(t, s, filepath.ToSlash(key), body)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	r := w.addReader("c-golden")
	if res := w.fetch(r, Fetch{Offset: 0}); res.Code != core.OffsetOutOfRange || res.LogStart != 1 || res.HighWatermark != 2 {
		t.Fatalf("offset 0 is trimmed: %+v", res)
	}
	res := w.fetch(r, Fetch{Offset: 1})
	if res.Code != core.OK || len(res.Records) != 1 {
		t.Fatalf("offset 1: %+v", res)
	}
	rec := res.Records[0]
	if rec.Offset != 1 || string(rec.Value) != "world" || rec.Key != nil || len(rec.Headers) != 1 || rec.TimestampMs != 1765411202000+3 {
		t.Fatalf("record %+v", rec)
	}
	if res := w.fetch(r, Fetch{Offset: 2}); res.Code != core.OK || len(res.Records) != 0 {
		t.Fatalf("offset 2: %+v", res)
	}
}

func TestListLagIsCoveredByProbing(t *testing.T) {
	w, s := memWorld(t, memory.Config{Profile: memory.ListLag, MaxLag: time.Hour})
	w.addWriter()
	for range 4 {
		w.produce(1)
	}
	before := s.Usage()
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 0})
	w.check(res, 0)
	if len(res.Records) != 4 {
		t.Fatalf("got %d records", len(res.Records))
	}
	if used := s.Usage().Sub(before); used.List != 2 {
		t.Fatalf("used %v", used)
	}
}

// TestRecordsPastAGapAreNeverServed plants a record two slots past the head:
// it can only have come from outside the protocol, and the reader must not
// apply it even though LIST shows it.
func TestRecordsPastAGapAreNeverServed(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	w.produce(2)
	planted := get(t, s, format.LogKey(cg, 3))
	overwrite(t, s, format.LogKey(cg, 9), planted)
	before := s.Usage()
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 0})
	w.check(res, 0)
	if res.HighWatermark != 4 {
		t.Fatalf("hw %d", res.HighWatermark)
	}
	// Three records, one probe and two blocks: the planted key is never read.
	if used := s.Usage().Sub(before); used.Get != 6 {
		t.Fatalf("used %v", used)
	}
}

func TestABrokenChainHaltsTheReader(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	w.produce(2)
	key := format.LogKey(cg, 2)
	c, err := format.DecodeCommit(get(t, s, key))
	if err != nil {
		t.Fatal(err)
	}
	c.CreatedMs++
	forged, _ := format.EncodeCommit(c)
	overwrite(t, s, key, forged)
	r := w.addReader("c1")
	for range 2 {
		res := w.fetch(r, Fetch{Offset: 0})
		if res.Code != core.Unavailable || !strings.Contains(res.Reason, "breaks the chain") || len(res.Records) != 0 {
			t.Fatalf("got %+v", res)
		}
	}
}

func TestAReaderForAnotherClusterHalts(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	r := w.addReader("someone-else")
	if res := w.fetch(r, Fetch{}); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
}

func TestTransientStoreErrorsAreRetried(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 3 {
		w.produce(2)
	}
	s.Inject(
		memory.Rule{Op: store.OpList, Times: 2, Fault: memory.Fault{Reject: store.Throttled}},
		memory.Rule{Op: store.OpGet, Prefix: "cg/", Times: 3, Fault: memory.Fault{Reject: store.Transient}},
		memory.Rule{Op: store.OpGet, Prefix: "seg/", Times: 2, Fault: memory.Fault{Reject: store.Ambiguous}},
	)
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 0})
	w.check(res, 0)
	if len(res.Records) != 6 {
		t.Fatalf("got %d records", len(res.Records))
	}
}

func TestAFatalStoreErrorFailsTheFetchButNotTheReader(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: "cg/", Times: 1, Fault: memory.Fault{Reject: store.Fatal}})
	r := w.addReader("c1")
	if res := w.fetch(r, Fetch{}); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
	w.check(w.fetch(r, Fetch{}), 0)
}

// TestReadersNeverListSegments plants valid but uncommitted segments and
// records every request: the reader lists only the chain and never returns
// a planted record.
func TestReadersNeverListSegments(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	var mu sync.Mutex
	var lists []string
	s.SetHook(func(c memory.Call) memory.Fault {
		if c.Op == store.OpList {
			mu.Lock()
			lists = append(lists, c.Key)
			mu.Unlock()
		}
		return memory.Fault{}
	})
	w.addWriter()
	w.produce(2)
	for i, gen := range []uint64{3, 4, 2} {
		body, idx, err := format.EncodeSegment(
			format.SegmentHeader{WriterEpoch: 1, CreatedMs: 1, WriterAgent: "agent-a", Intents: []format.Intent{{CG: cg, Gen: gen}}},
			[]format.Block{{Topic: "orders", Partition: 0, Producer: prodA, Seq: uint64(10 + i), Records: []format.Record{{Value: []byte("PLANTED")}}}},
		)
		if err != nil || len(idx) != 1 {
			t.Fatal(err)
		}
		overwrite(t, s, format.SegmentKey(1765400000000, "agent-a", 1, format.NewULID(uint64(i), [10]byte{9, byte(i)})), body)
	}
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{Offset: 0})
	w.check(res, 0)
	for _, off := range []uint64{2, 3} {
		if res := w.fetch(r, Fetch{Offset: off}); len(res.Records) != 0 {
			t.Fatalf("offset %d served %q", off, res.Records[0].Value)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, prefix := range lists {
		if !strings.HasPrefix(prefix, "cg/"+cg+"/") {
			t.Fatalf("reader listed %q", prefix)
		}
	}
}

func TestColdStartPagesTheList(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 9 {
		w.produce(1)
	}
	before := s.Usage()
	r := w.addReaderWith(Config{Cluster: "c1", ListPage: 3, Parallel: 2})
	w.check(w.fetch(r, Fetch{}), 0)
	if used := s.Usage().Sub(before); used.List != 1+4 {
		t.Fatalf("checkpoints take a LIST and 10 records at 3 a page take 4, used %v", used)
	}
}

func TestColdStartBoundsParallelGetsAndAppliesInOrder(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 5 {
		w.produce(1)
	}
	rd, err := New(Config{Cluster: "c1", CG: cg, Parallel: 2, NoCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	e := env.NewManual(3)
	list := one[core.StoreList](t, rd.Handle(core.Request{From: 1, Body: Fetch{Topic: "orders"}}, e))
	keys := make([]string, 6)
	for i := range keys {
		keys[i] = format.LogKey(cg, uint64(i+1))
	}
	gets := all[core.StoreGet](rd.Handle(core.StoreResult{ID: list.ID, Outcome: store.OK, Keys: keys}, e))
	if len(gets) != 2 {
		t.Fatalf("%d GETs in flight, want 2", len(gets))
	}
	// Completing gen 2 before gen 1 must not apply anything out of order.
	next := all[core.StoreGet](rd.Handle(core.StoreResult{ID: gets[1].ID, Outcome: store.OK, Body: get(t, s, gets[1].Key)}, e))
	if len(next) != 1 || rd.Head() != 0 {
		t.Fatalf("head %d after an out of order completion, %d new GETs", rd.Head(), len(next))
	}
	rd.Handle(core.StoreResult{ID: gets[0].ID, Outcome: store.OK, Body: get(t, s, gets[0].Key)}, e)
	if rd.Head() != 2 {
		t.Fatalf("head %d, want 2", rd.Head())
	}
}

func TestAListedKeyThatAGetCannotSeeIsLeftToProbing(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 4 {
		w.produce(1)
	}
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: format.LogKey(cg, 3), Times: 1, Fault: memory.Fault{Reject: store.NotFound}})
	r := w.addReader("c1")
	res := w.fetch(r, Fetch{})
	if res.Code != core.OK || res.HighWatermark < 2 {
		t.Fatalf("got %+v", res)
	}
	res = w.fetch(r, Fetch{})
	w.check(res, 0)
	if res.HighWatermark != 4 {
		t.Fatalf("the next refresh must find the rest: %+v", res)
	}
}

// TestAListedRecordThatVanishesMidListingDoesNotHalt: LIST shows a record a
// GET then cannot see while later pages are still on their way. The reader
// must fall back to probing without two probes ever racing.
func TestAListedRecordThatVanishesMidListingDoesNotHalt(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 9 {
		w.produce(1)
	}
	s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 2), Times: 1, Fault: memory.Fault{Reject: store.NotFound}})
	r := w.addReaderWith(Config{Cluster: "c1", ListPage: 3, Parallel: 1})
	res := w.fetch(r, Fetch{})
	w.check(res, 0)
	if res.HighWatermark != 9 {
		t.Fatalf("got %+v", res)
	}
}

// TestColdStartsSurviveAnyCompletionOrder runs cold starts with random page
// sizes, parallelism and completion order while records randomly vanish for
// one GET. A vanished probe may shorten the first answer, but the reader must
// never halt, must serve a correct prefix, and must see everything next time.
func TestColdStartsSurviveAnyCompletionOrder(t *testing.T) {
	for seed := range uint64(300) {
		r := rand.New(rand.NewPCG(seed, 11))
		w, s := memWorld(t, memory.Config{})
		w.addWriter()
		n := 1 + r.IntN(14)
		for range n {
			w.produce(1)
		}
		for range r.IntN(3) {
			gen := 1 + uint64(r.IntN(n+1))
			s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, gen), Times: 1, Fault: memory.Fault{Reject: store.NotFound}})
		}
		w.d.Shuffle = true
		rd := w.addReaderWith(Config{Cluster: "c1", ListPage: 1 + r.IntN(4), Parallel: 1 + r.IntN(4)})
		// A vanished genesis looks like a chain that has not begun.
		res := w.fetch(rd, Fetch{Mode: Fresh})
		switch {
		case res.Code == core.Unavailable && strings.Contains(res.Reason, "no chain yet"):
		case res.Code != core.OK || len(res.Records) != int(res.HighWatermark):
			t.Fatalf("seed %d: got %+v", seed, res)
		default:
			w.check(res, 0)
		}
		res = w.fetch(rd, Fetch{Mode: Fresh})
		if res.Code != core.OK || res.HighWatermark != uint64(n) || len(res.Records) != n {
			t.Fatalf("seed %d: %d records, second read got %+v", seed, n, res)
		}
		w.check(res, 0)
	}
}

func TestRecordsFetchedBeforeAListingIsAbandonedAreNotReadAgain(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 9 {
		w.produce(1)
	}
	s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 2), Times: 1, Fault: memory.Fault{Reject: store.NotFound}})
	before := s.Usage()
	r := w.addReader("c1")
	w.check(w.fetch(r, Fetch{}), 0)
	// Ten listed records, a probe that finds record 2, a probe past the
	// head and nine blocks. Records 3 to 10 are applied from the first reads.
	if used := s.Usage().Sub(before); used.Get != 10+2+9 {
		t.Fatalf("used %v", used)
	}
}

// TestAProducerRuleRejectionNamesTheSharedSettings: the dedup window and
// expiry are chain rules, so a reader set up differently from the writers
// rejects a valid chain. The halt must say why.
func TestAProducerRuleRejectionNamesTheSharedSettings(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	w.d.Advance(time.Second)
	w.produce(1)
	r := w.addReaderWith(Config{Cluster: "c1", Producers: producer.Config{ExpiryMs: 10}})
	res := w.fetch(r, Fetch{})
	if res.Code != core.Unavailable || !strings.Contains(res.Reason, "producer window and expiry") {
		t.Fatalf("got %+v", res)
	}
}
