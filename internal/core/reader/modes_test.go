package reader

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// TestFreshReadsObserveEveryAckBeforeThem interleaves acks and fresh reads
// with no time passing, so only probing can find the new records.
func TestFreshReadsObserveEveryAckBeforeThem(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	if res := w.fetch(r, Fetch{Mode: Fresh}); res.HighWatermark != 0 {
		t.Fatalf("got %+v", res)
	}
	for i := range 40 {
		acked := w.produce(1 + i%4)
		res := w.fetch(r, Fetch{Offset: acked.First, Mode: Fresh})
		w.check(res, acked.First)
		if len(res.Records) != int(acked.Last-acked.First+1) || res.HighWatermark != acked.Last+1 {
			t.Fatalf("ack %+v, fetch returned %d records, hw %d", acked, len(res.Records), res.HighWatermark)
		}
		if res := w.fetch(r, Fetch{Mode: Fresh}); res.HighWatermark != acked.Last+1 {
			t.Fatalf("a fetch from 0 stopped at %d, before the ack at %d", res.HighWatermark, acked.Last)
		}
	}
}

func TestCachedReadsAreStaleByAtMostTheRefreshInterval(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	r := w.addReader("c1")
	w.check(w.fetch(r, Fetch{}), 0)

	acked := w.produce(1)
	before := s.Usage()
	res := w.fetch(r, Fetch{Offset: acked.First})
	if res.Code != core.OK || len(res.Records) != 0 || res.HighWatermark != acked.First {
		t.Fatalf("within the interval a cached read answers from the known head: %+v", res)
	}
	if used := s.Usage().Sub(before); used.Get != 0 {
		t.Fatalf("used %v", used)
	}
	w.d.Advance(DefaultRefreshInterval + time.Millisecond)
	res = w.fetch(r, Fetch{Offset: acked.First})
	w.check(res, acked.First)
	if len(res.Records) != 1 {
		t.Fatalf("after the interval the record must be visible: %+v", res)
	}
}

func TestAnIdleCachedReaderRefreshesBeforeAnswering(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.fetch(r, Fetch{})
	w.d.Advance(10 * time.Second)
	acked := w.produce(3)
	res := w.fetch(r, Fetch{})
	w.check(res, 0)
	if res.HighWatermark != acked.Last+1 {
		t.Fatalf("a head confirmed long ago must be refreshed: %+v", res)
	}
}

func TestLongPollWakesWhenRecordsCommit(t *testing.T) {
	for _, mode := range []Mode{Cached, Fresh} {
		t.Run(mode.String(), func(t *testing.T) {
			w, _ := memWorld(t, memory.Config{})
			w.addWriter()
			w.produce(2)
			r := w.addReader("c1")
			w.fetch(r, Fetch{})
			ref := w.d.Call(r, Fetch{Topic: "orders", Offset: 2, Mode: mode, MaxWait: 5 * time.Second})
			w.d.Settle()
			if _, ok := w.d.Reply(ref); ok {
				t.Fatal("a fetch at the head answered at once despite MaxWait")
			}
			start := w.clock.Now()
			acked := w.produce(2)
			res := w.await(ref).(Result)
			w.check(res, 2)
			if len(res.Records) != 2 || res.HighWatermark != acked.Last+1 {
				t.Fatalf("got %+v", res)
			}
			if waited := w.clock.Now() - start; waited > DefaultRefreshInterval+10*time.Millisecond {
				t.Fatalf("woke after %v, want within one refresh interval", waited)
			}
		})
	}
}

func TestLongPollTimesOutEmptyAndIsCapped(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	r := w.addReader("c1")
	w.fetch(r, Fetch{})
	start := w.clock.Now()
	res := w.fetch(r, Fetch{Offset: 1, MaxWait: 300 * time.Millisecond})
	waited := w.clock.Now() - start
	if res.Code != core.OK || len(res.Records) != 0 || res.HighWatermark != 1 {
		t.Fatalf("got %+v", res)
	}
	if waited < 300*time.Millisecond || waited > 310*time.Millisecond {
		t.Fatalf("answered after %v", waited)
	}
	start = w.clock.Now()
	w.fetch(r, Fetch{Offset: 1, MaxWait: time.Hour})
	if waited := w.clock.Now() - start; waited > DefaultMaxWait+10*time.Millisecond {
		t.Fatalf("a long poll of an hour waited %v, past the cap", waited)
	}
}

func TestAnIdleReaderStopsProbing(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.fetch(r, Fetch{})
	before := s.Usage()
	w.d.Advance(DefaultIdleAfter + DefaultRefreshInterval)
	active := s.Usage().Sub(before)
	// One refresh per interval until IdleAfter has passed since the fetch.
	if want := uint64(DefaultIdleAfter/DefaultRefreshInterval) - 1; active.Get != want {
		t.Fatalf("%d probes while active, want %d", active.Get, want)
	}
	before = s.Usage()
	w.d.Advance(time.Minute)
	if idle := s.Usage().Sub(before); idle.Get+idle.List != 0 {
		t.Fatalf("an idle reader kept probing: %v", idle)
	}
}

func TestBadFetchesAreRejected(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	for _, f := range []Fetch{{MaxWait: -1}, {MaxBytes: -1}, {Mode: 9}} {
		if res := w.fetch(r, f); res.Code != core.InvalidRequest {
			t.Fatalf("%+v: %+v", f, res)
		}
	}
}

// probeFor scripts a synced reader to the point where a refresh probe for
// gen 3 is outstanding.
func probeFor(t *testing.T) (*Reader, *env.Manual, store.Store, core.StoreGet, *world) {
	t.Helper()
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	rd, err := New(Config{Cluster: "c1", CG: cg})
	if err != nil {
		t.Fatal(err)
	}
	e := env.NewManual(9)
	queue := rd.Handle(core.Request{From: 1, Body: Fetch{Topic: "orders"}}, e)
	var timer core.SetTimer
	for len(queue) > 0 {
		eff := queue[0]
		queue = queue[1:]
		switch eff := eff.(type) {
		case core.StoreGet, core.StoreList:
			queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
		case core.SetTimer:
			timer = eff
		}
	}
	e.Advance(timer.After)
	probe := one[core.StoreGet](t, rd.Handle(core.TimerFired{ID: timer.ID}, e))
	if probe.Key != format.LogKey(cg, 3) {
		t.Fatalf("refresh probed %s", probe.Key)
	}
	return rd, e, s, probe, w
}

// TestAProbeIssuedBeforeAFreshFetchCannotAnswerIt: the probe may have run
// before an ack the client saw, so a 404 from it says nothing about records
// acked before the fetch arrived.
func TestAProbeIssuedBeforeAFreshFetchCannotAnswerIt(t *testing.T) {
	rd, e, s, probe, w := probeFor(t)
	effects := rd.Handle(core.Request{From: 2, Body: Fetch{Topic: "orders", Offset: 1, Mode: Fresh}}, e)
	if len(all[core.Reply](effects)) != 0 {
		t.Fatal("answered before any probe followed the fetch")
	}
	acked := w.produce(2)
	effects = rd.Handle(core.StoreResult{ID: probe.ID, Outcome: store.NotFound}, e)
	if len(all[core.Reply](effects)) != 0 {
		t.Fatal("a probe issued before the fetch answered it")
	}
	again := one[core.StoreGet](t, effects)
	effects = rd.Handle(exec(t, s, again), e)
	effects = append(effects, rd.Handle(exec(t, s, one[core.StoreGet](t, effects)), e)...)
	for _, g := range all[core.StoreGet](effects) {
		effects = append(effects, rd.Handle(exec(t, s, g), e)...)
	}
	res := one[core.Reply](t, effects).Body.(Result)
	w.check(res, 1)
	if res.HighWatermark != acked.Last+1 {
		t.Fatalf("got %+v", res)
	}
}

func TestACachedFetchMayUseARecentRefresh(t *testing.T) {
	rd, e, _, probe, _ := probeFor(t)
	e.Advance(time.Millisecond)
	effects := rd.Handle(core.Request{From: 2, Body: Fetch{Topic: "orders", Offset: 1}}, e)
	if len(all[core.Reply](effects)) != 0 {
		t.Fatal("the head was confirmed more than one interval ago")
	}
	res := one[core.Reply](t, rd.Handle(core.StoreResult{ID: probe.ID, Outcome: store.NotFound}, e)).Body.(Result)
	if res.Code != core.OK || res.HighWatermark != 1 {
		t.Fatalf("got %+v", res)
	}
}

// TestResultsOfAnAbandonedRefreshAreIgnored fails one record GET of a cold
// start while others are in flight, then delivers their stale results, one
// a failure, during the next refresh: neither may touch that refresh.
func TestResultsOfAnAbandonedRefreshAreIgnored(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	w.produce(1)
	rd, err := New(Config{Cluster: "c1", CG: cg, NoCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	e := env.NewManual(9)
	list := one[core.StoreList](t, rd.Handle(core.Request{From: 1, Body: Fetch{Topic: "orders"}}, e))
	gets := all[core.StoreGet](rd.Handle(exec(t, s, list), e))
	if len(gets) != 3 {
		t.Fatalf("%d GETs", len(gets))
	}
	failed := rd.Handle(core.StoreResult{ID: gets[0].ID, Outcome: store.Fatal}, e)
	if res := one[core.Reply](t, failed).Body.(Result); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
	queue := rd.Handle(core.Request{From: 2, Body: Fetch{Topic: "orders"}}, e)
	queue = append(queue, rd.Handle(core.StoreResult{ID: gets[1].ID, Outcome: store.Fatal}, e)...)
	queue = append(queue, rd.Handle(exec(t, s, gets[2]), e)...)
	var got []Result
	for len(queue) > 0 {
		eff := queue[0]
		queue = queue[1:]
		switch eff := eff.(type) {
		case core.StoreGet, core.StoreList:
			queue = append(queue, rd.Handle(exec(t, s, eff), e)...)
		case core.Reply:
			got = append(got, eff.Body.(Result))
		}
	}
	if len(got) != 1 {
		t.Fatalf("%d replies", len(got))
	}
	w.check(got[0], 0)
	if got[0].HighWatermark != 2 {
		t.Fatalf("got %+v", got[0])
	}
}

func TestABrokenChainFailsParkedPolls(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	r := w.addReader("c1")
	w.fetch(r, Fetch{})
	ref := w.d.Call(r, Fetch{Topic: "orders", Offset: 1, MaxWait: 5 * time.Second})
	w.d.Settle()
	forged := get(t, s, format.LogKey(cg, 2))
	overwrite(t, s, format.LogKey(cg, 3), forged)
	res := w.await(ref).(Result)
	if res.Code != core.Unavailable || !strings.Contains(res.Reason, "breaks the chain") {
		t.Fatalf("got %+v", res)
	}
	if res := w.fetch(r, Fetch{}); res.Code != core.Unavailable {
		t.Fatalf("a halted reader served: %+v", res)
	}
}

// A reader can see an empty chain before the writer creates genesis. A
// cached fetch inside the refresh window must not then call the partition
// missing: only a head read after the fetch arrived can say so.
func TestStaleHeadNeverAnswersTopicNotFound(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	r := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour})
	if got := w.fetch(r, Fetch{Mode: Fresh}); got.Code != core.Unavailable {
		t.Fatalf("fetch from an empty group: %+v", got)
	}
	w.addWriter()
	w.produce(2)
	res := w.fetch(r, Fetch{Mode: Cached})
	w.check(res, 0)
	if len(res.Records) != 2 {
		t.Fatalf("cached fetch after genesis: %+v", res)
	}
	if got := w.fetch(r, Fetch{Topic: "orders", Partition: 7, Mode: Cached}); got.Code != core.TopicNotFound {
		t.Fatalf("a partition outside the group: %+v", got)
	}
}

// Until a chain begins it cannot say which partitions it holds. A client
// told "not found" gives up for good, so it must hear "try again", in either
// mode and whichever partition it asks for.
func TestAGroupWithoutAChainIsUnavailable(t *testing.T) {
	for _, mode := range []Mode{Cached, Fresh} {
		w, _ := memWorld(t, memory.Config{})
		r := w.addReaderWith(Config{Cluster: "c1"})
		for _, p := range []uint32{0, 7} {
			got := w.fetch(r, Fetch{Topic: "orders", Partition: p, Mode: mode})
			if got.Code != core.Unavailable || !strings.Contains(got.Reason, "no chain yet") {
				t.Fatalf("%v read of partition %d: %+v", mode, p, got)
			}
		}
		w.addWriter()
		w.produce(2)
		if got := w.fetch(r, Fetch{Mode: Fresh}); got.Code != core.OK || len(got.Records) != 2 {
			t.Fatalf("once it has one: %+v", got)
		}
		if got := w.fetch(r, Fetch{Topic: "orders", Partition: 7, Mode: Fresh}); got.Code != core.TopicNotFound {
			t.Fatalf("a partition it does not list: %+v", got)
		}
	}
}

// A writer on the same agent says what it acknowledged; a cached fetch that
// is behind that waits for a fresh head, so a client reads its own acks.
func TestAcknowledgedOffsetsAreReadFromCache(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	r := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour})
	w.check(w.fetch(r, Fetch{Mode: Cached}), 0)
	acked := w.produce(3)
	if got := w.fetch(r, Fetch{Mode: Cached}); len(got.Records) != 2 {
		t.Fatalf("without a hint the cached head may lag; got %d records", len(got.Records))
	}
	if got := w.await(w.d.Call(r, Acked{Ref: p0, Next: acked.Last + 1})); got != (AckedResult{}) {
		t.Fatalf("ack answered %+v", got)
	}
	res := w.fetch(r, Fetch{Mode: Cached})
	w.check(res, 0)
	if res.HighWatermark != 5 || len(res.Records) != 5 {
		t.Fatalf("cached fetch after the ack: hwm %d, %d records", res.HighWatermark, len(res.Records))
	}
	mark := len(w.d.Log())
	w.fetch(r, Fetch{Mode: Cached})
	for _, e := range w.d.Log()[mark:] {
		if e.Node == r && len(all[core.StoreGet](e.Effects)) > 0 {
			t.Fatalf("a caught-up cached fetch read the store: %+v", e.Effects)
		}
	}
}

// What a fetch waited for records to arrive says nothing about how fast it
// is, so it is told apart.
func TestAFetchSaysHowLongItWaitedForRecords(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.produce(1)
	if res := w.fetch(r, Fetch{}); len(res.Records) != 1 || res.Waited != 0 {
		t.Fatalf("waited %v for %d records that were there", res.Waited, len(res.Records))
	}
	if res := w.fetch(r, Fetch{Offset: 1, MaxWait: 300 * time.Millisecond}); len(res.Records) != 0 || res.Waited != 300*time.Millisecond {
		t.Fatalf("waited %v of 300ms and got %d records", res.Waited, len(res.Records))
	}
	start := w.clock.Now()
	ref := w.d.Call(r, Fetch{Topic: p0.Topic, Offset: 1, MaxWait: 5 * time.Second})
	for range 700 {
		w.d.Advance(time.Millisecond)
	}
	w.produce(1)
	res := w.await(ref).(Result)
	if took := w.clock.Now() - start; len(res.Records) != 1 || res.Waited < 700*time.Millisecond || res.Waited > took {
		t.Fatalf("waited %v of %v and got %d records", res.Waited, took, len(res.Records))
	}
}
