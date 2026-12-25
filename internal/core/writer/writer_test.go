package writer

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestNewRejectsBadConfig(t *testing.T) {
	cfg := testConfig()
	cfg.Agent = "bad agent"
	if _, err := New(cfg, nil); err == nil {
		t.Fatal("accepted an invalid agent id")
	}
	cfg = testConfig()
	cfg.Partitions = nil
	if _, err := New(cfg, nil); err == nil {
		t.Fatal("bootstrapping needs partitions for genesis")
	}
	other := chain.New(producer.Config{})
	if _, err := New(testConfig(), other); err == nil {
		t.Fatal("accepted state for another group")
	}
}

// TestAppendPathStepByStep walks one flush through every step and checks
// each effect the writer asks for.
func TestAppendPathStepByStep(t *testing.T) {
	s := newStepper(t, testConfig())
	b := bucket{}

	put := one[core.StorePut](t, s.send(core.Start{}))
	if put.Key != format.LogKey("orders.g0", 1) || !put.Cond.IsIfAbsent() || put.SHA256 != format.SumSHA256(put.Body) {
		t.Fatalf("genesis put %s %v", put.Key, put.Cond)
	}
	g, err := format.DecodeCommit(put.Body)
	if err != nil || g.Kind != format.KindGenesis || g.Genesis.Owner != "agent-a" {
		t.Fatalf("genesis %+v %v", g, err)
	}
	b[put.Key] = put.Body
	if got := s.send(core.StoreResult{ID: put.ID, Outcome: store.OK}); len(got) != 0 {
		t.Fatalf("genesis ack produced %#v", got)
	}

	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 2)}))
	if timer.After != 10*time.Millisecond {
		t.Fatalf("batch timer %v", timer.After)
	}
	if got := s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)}); len(got) != 0 {
		t.Fatalf("second request in the batch produced %#v", got)
	}

	segPut := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	name, err := format.ParseSegmentKey(segPut.Key)
	if err != nil || name.Agent != "agent-a" || name.Epoch != 1 || !segPut.Cond.IsIfAbsent() {
		t.Fatalf("segment key %s: %+v %v", segPut.Key, name, err)
	}
	seg, err := format.DecodeSegment(segPut.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !seg.Header.HasIntent("orders.g0", 2) || len(seg.Header.Intents) != 1 {
		t.Fatalf("intents %+v, want exactly (orders.g0, 2)", seg.Header.Intents)
	}
	if len(seg.Blocks) != 2 || seg.Blocks[0].Producer != prodA || seg.Blocks[1].Producer != prodB || len(seg.Blocks[0].Records) != 2 {
		t.Fatalf("blocks %+v", seg.Blocks)
	}
	b[segPut.Key] = segPut.Body

	commitPut := one[core.StorePut](t, s.send(core.StoreResult{ID: segPut.ID, Outcome: store.OK}))
	if commitPut.Key != format.LogKey("orders.g0", 2) || !commitPut.Cond.IsIfAbsent() {
		t.Fatalf("commit put %s", commitPut.Key)
	}
	c, err := format.DecodeCommit(commitPut.Body)
	if err != nil {
		t.Fatal(err)
	}
	if c.Prev.SHA256 != format.SumSHA256(put.Body) || c.Epoch != 1 || c.Writer.Agent != "agent-a" || c.CreatedMs != seg.Header.CreatedMs {
		t.Fatalf("commit header %+v", c)
	}
	e := c.Entries[0]
	if e.Offsets != (format.OffsetRange{First: 0, Last: 2}) || len(e.Blocks) != 2 {
		t.Fatalf("entry %+v", e)
	}
	for i, ref := range e.Blocks {
		loc := seg.Index[i]
		if ref.Segment != segPut.Key || ref.Range.Offset != loc.Offset || ref.Range.Length != loc.Length || ref.SHA256 != loc.SHA256 {
			t.Fatalf("block %d ref %+v does not match footer %+v", i, ref, loc)
		}
	}
	b[commitPut.Key] = commitPut.Body

	got := bare(replies(s.send(core.StoreResult{ID: commitPut.ID, Outcome: store.OK})))
	want := map[core.ClientRef]Result{
		1: {Code: core.Committed, Offsets: format.OffsetRange{First: 0, Last: 1}},
		2: {Code: core.Committed, Offsets: format.OffsetRange{First: 2, Last: 2}},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("acks (-want +got):\n%s", diff)
	}
	final, _ := replay(t, b)
	if diff := cmp.Diff(final, stateOf(s.w.State())); diff != "" {
		t.Fatalf("writer state differs from the replayed chain:\n%s", diff)
	}
}

func TestBatchSealsAtMaxBytesWithoutWaitingForTheTimer(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatchBytes = 200
	s := newStepper(t, cfg)
	s.started()
	p := produce(prodA, 0, 3)
	if p.Size() < 100 || p.Size() > 200 {
		t.Fatalf("test batch is %d bytes", p.Size())
	}
	one[core.SetTimer](t, s.send(core.Request{From: 1, Body: p}))
	q := produce(prodB, 0, 3)
	if put := one[core.StorePut](t, s.send(core.Request{From: 2, Body: q})); put.Key[:4] != "seg/" {
		t.Fatalf("expected a segment upload, got %s", put.Key)
	}
}

// TestGroupCommitAndPipelining checks that later batches upload while a
// commit is in flight, that the next commit waits for it, and that batches
// arriving meanwhile share one commit.
func TestGroupCommitAndPipelining(t *testing.T) {
	s := newStepper(t, testConfig())
	s.started()
	fire := func(effects []core.Effect) []core.Effect {
		return s.send(core.TimerFired{ID: one[core.SetTimer](t, effects).ID})
	}

	seg2 := one[core.StorePut](t, fire(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	c2 := one[core.StorePut](t, s.send(core.StoreResult{ID: seg2.ID, Outcome: store.OK}))

	seg3 := one[core.StorePut](t, fire(s.send(core.Request{From: 2, Body: produce(prodA, 1, 1)})))
	hdr, _, err := format.DecodeSegmentHeader(seg3.Body)
	if err != nil || !hdr.HasIntent("orders.g0", 3) {
		t.Fatalf("pipelined segment must name slot 3: %+v %v", hdr.Intents, err)
	}
	timer := one[core.SetTimer](t, s.send(core.Request{From: 3, Body: produce(prodB, 0, 2)}))
	if got := s.send(core.Request{From: 4, Body: produce(prodA, 2, 1)}); len(got) != 0 {
		t.Fatalf("got %#v", got)
	}
	if got := s.send(core.TimerFired{ID: timer.ID}); len(got) != 0 {
		t.Fatalf("pipeline is full, yet the writer sealed: %#v", got)
	}
	if got := s.send(core.StoreResult{ID: seg3.ID, Outcome: store.OK}); len(got) != 0 {
		t.Fatalf("commit 3 built while commit 2 is in flight: %#v", got)
	}

	effects := s.send(core.StoreResult{ID: c2.ID, Outcome: store.OK})
	if r := replies(effects); r[1].Code != core.Committed || len(r) != 1 {
		t.Fatalf("acks after commit 2: %+v", r)
	}
	puts := all[core.StorePut](effects)
	if len(puts) != 2 || puts[0].Key != format.LogKey("orders.g0", 3) || puts[1].Key[:4] != "seg/" {
		t.Fatalf("after commit 2 want commit 3 then segment 4, got %d puts", len(puts))
	}
	c3, _ := format.DecodeCommit(puts[0].Body)
	if c3.Prev.SHA256 != format.SumSHA256(c2.Body) {
		t.Fatal("commit 3 does not link to commit 2")
	}
	seg4, _ := format.DecodeSegment(puts[1].Body)
	if !seg4.Header.HasIntent("orders.g0", 4) || len(seg4.Blocks) != 2 {
		t.Fatalf("both waiting batches belong in segment 4: %+v", seg4.Header)
	}
	r := replies(s.send(core.StoreResult{ID: puts[0].ID, Outcome: store.OK}))
	if r[2].Offsets != (format.OffsetRange{First: 1, Last: 1}) {
		t.Fatalf("ack for commit 3: %+v", r)
	}
	c4 := one[core.StorePut](t, s.send(core.StoreResult{ID: puts[1].ID, Outcome: store.OK}))
	r = replies(s.send(core.StoreResult{ID: c4.ID, Outcome: store.OK}))
	if r[3].Code != core.Committed || r[4].Code != core.Committed || r[3].Offsets.First != 2 || r[4].Offsets.First != 4 {
		t.Fatalf("group commit acks: %+v", r)
	}
}

func TestRequestValidation(t *testing.T) {
	cfg := testConfig()
	cfg.MaxRecordBytes = 64
	s := newStepper(t, cfg)
	s.started()
	big := produce(prodA, 0, 1)
	big.Records[0].Value = make([]byte, 100)
	unknown := produce(prodA, 0, 1)
	unknown.Partition = 9
	empty := produce(prodA, 0, 1)
	empty.Records = nil
	nilID := produce(format.UUID{}, 0, 1)
	for name, tc := range map[string]struct {
		body any
		want core.Code
	}{
		"unknown partition": {unknown, core.TopicNotFound},
		"empty batch":       {empty, core.InvalidRequest},
		"oversized record":  {big, core.InvalidRequest},
		"nil producer":      {nilID, core.InvalidRequest},
		"wrong body":        {"hello", core.InvalidRequest},
	} {
		r := replies(s.send(core.Request{From: 9, Body: tc.body}))
		if r[9].Code != tc.want {
			t.Errorf("%s: %+v, want %v", name, r[9], tc.want)
		}
	}
}

func TestProducerVerdicts(t *testing.T) {
	c := newCluster(t, 1)
	w := c.add("w", testConfig(), nil)
	acked := map[uint64]format.OffsetRange{}
	for seq := range uint64(7) {
		r := c.produce("w", produce(prodA, seq, 2))
		if r.Code != core.Committed {
			t.Fatalf("seq %d: %+v", seq, r)
		}
		acked[seq] = r.Offsets
	}
	if r := c.produce("w", produce(prodA, 3, 2)); r.Code != core.Duplicate || r.Offsets != acked[3] || r.OutOfWindow {
		t.Fatalf("in-window duplicate: %+v, want offsets %+v", r, acked[3])
	}
	if r := c.produce("w", produce(prodA, 1, 2)); r.Code != core.Duplicate || !r.OutOfWindow {
		t.Fatalf("out-of-window duplicate: %+v", r)
	}
	if r := c.produce("w", produce(prodA, 9, 2)); r.Code != core.OutOfOrderSequence {
		t.Fatalf("gap: %+v", r)
	}
	if r := c.produce("w", produce(prodB, 1, 2)); r.Code != core.UnknownProducer {
		t.Fatalf("unknown producer: %+v", r)
	}

	// A retry of a batch still in flight joins it; a pipelined next sequence
	// queues behind it; a gap behind the pending batch is refused once the
	// slot past the head shows the queue was not stale.
	first := c.d.Call("w", produce(prodA, 7, 1))
	retry := c.d.Call("w", produce(prodA, 7, 1))
	next := c.d.Call("w", produce(prodA, 8, 1))
	gap := c.d.Call("w", produce(prodA, 10, 1))
	if r, ok := c.d.Reply(gap); ok {
		t.Fatalf("gap answered before the head was checked: %+v", r)
	}
	c.d.RunUntilIdle(time.Second)
	if r, ok := c.d.Reply(gap); !ok || r.(Result).Code != core.OutOfOrderSequence {
		t.Fatalf("gap behind pending: %+v", r)
	}
	r1, _ := c.d.Reply(first)
	r2, _ := c.d.Reply(retry)
	r3, _ := c.d.Reply(next)
	if r1.(Result).Code != core.Committed || r2.(Result).Code != core.Duplicate || r1.(Result).Offsets != r2.(Result).Offsets {
		t.Fatalf("join: original %+v, retry %+v", r1, r2)
	}
	if r3.(Result).Code != core.Committed || r3.(Result).Offsets.First != r1.(Result).Offsets.Last+1 {
		t.Fatalf("pipelined next: %+v after %+v", r3, r1)
	}
	final, _ := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatalf("writer state differs from the replayed chain:\n%s", diff)
	}
}

func TestMultiPartitionEntriesSortedBlocksInArrivalOrder(t *testing.T) {
	cfg := testConfig()
	o1, a0 := format.PartitionRef{Topic: "orders", Partition: 1}, format.PartitionRef{Topic: "audit", Partition: 0}
	cfg.Partitions = []format.PartitionRef{o1, p0, a0}
	c := newCluster(t, 2)
	c.add("w", cfg, nil)
	c.d.RunUntilIdle(time.Second)
	at := func(ref format.PartitionRef, id format.UUID, seq uint64, n int) Produce {
		p := produce(id, seq, n)
		p.Topic, p.Partition = ref.Topic, ref.Partition
		return p
	}
	refs := []any{at(o1, prodA, 0, 2), at(p0, prodB, 0, 1), at(o1, prodA, 1, 3), at(a0, prodA, 0, 1)}
	var calls []core.ClientRef
	for _, p := range refs {
		calls = append(calls, c.d.Call("w", p))
	}
	c.d.RunUntilIdle(time.Second)
	_, recs := replay(t, c.bucket())
	if len(recs) != 2 {
		t.Fatalf("want one append for one flush, got %d records", len(recs))
	}
	entries := recs[1].Entries
	order := []format.PartitionRef{entries[0].Ref(), entries[1].Ref(), entries[2].Ref()}
	if diff := cmp.Diff([]format.PartitionRef{a0, p0, o1}, order); diff != "" {
		t.Fatalf("entries not sorted:\n%s", diff)
	}
	if bl := entries[2].Blocks; bl[0].Producer.Seq != 0 || bl[1].Producer.Seq != 1 || entries[2].Offsets != (format.OffsetRange{First: 0, Last: 4}) {
		t.Fatalf("orders/1 entry %+v", entries[2])
	}
	want := []format.OffsetRange{{First: 0, Last: 1}, {First: 0, Last: 0}, {First: 2, Last: 4}, {First: 0, Last: 0}}
	for i, ref := range calls {
		r, _ := c.d.Reply(ref)
		if r.(Result).Offsets != want[i] {
			t.Errorf("request %d: %+v, want %+v", i, r, want[i])
		}
	}
}

func TestContinuesFromARecoveredChain(t *testing.T) {
	c := newCluster(t, 3)
	c.add("old", testConfig(), nil)
	for seq := range uint64(3) {
		c.produce("old", produce(prodA, seq, 2))
	}
	recover := func() *chain.State {
		st := chain.New(producer.Config{})
		b := c.bucket()
		for gen := uint64(1); ; gen++ {
			raw, ok := b[format.LogKey("orders.g0", gen)]
			if !ok {
				return st
			}
			if _, err := st.ApplyBytes(raw); err != nil {
				t.Fatal(err)
			}
		}
	}
	st := recover()
	c.add("new", testConfig(), st)
	if r := c.produce("new", produce(prodA, 1, 1)); r.Code != core.Duplicate || r.Offsets != (format.OffsetRange{First: 2, Last: 3}) {
		t.Fatalf("dedup must survive a restart: %+v", r)
	}
	r := c.produce("new", produce(prodA, 3, 2))
	if r.Code != core.Committed || r.Offsets != (format.OffsetRange{First: 6, Last: 7}) {
		t.Fatalf("continued at %+v", r)
	}
	final, recs := replay(t, c.bucket())
	if len(recs) != 5 || final.Partitions[0].NextOffset != 8 {
		t.Fatalf("chain has %d records, next offset %d", len(recs), final.Partitions[0].NextOffset)
	}

	other := testConfig()
	other.Agent = "agent-b"
	c.add("stranger", other, recover())
	if r := c.produce("stranger", produce(prodB, 0, 1)); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("a non-owner accepted a write, or did not name the owner: %+v", r)
	}
}

// TestExpiryIsRecheckedAtCommitTime accepts a sequence just before the
// producer's state expires and seals it just after: the chain would reject
// it, so the writer must too.
func TestExpiryIsRecheckedAtCommitTime(t *testing.T) {
	cfg := testConfig()
	cfg.Producers.ExpiryMs = 1000
	s := newStepper(t, cfg)
	s.started()
	seg := one[core.StorePut](t, s.send(core.TimerFired{ID: one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})).ID}))
	commit := one[core.StorePut](t, s.send(core.StoreResult{ID: seg.ID, Outcome: store.OK}))
	if r := replies(s.send(core.StoreResult{ID: commit.ID, Outcome: store.OK})); r[1].Code != core.Committed {
		t.Fatal(r)
	}
	s.env.Advance(995 * time.Millisecond)
	timer := one[core.SetTimer](t, s.send(core.Request{From: 2, Body: produce(prodA, 1, 1)}))
	s.env.Advance(10 * time.Millisecond)
	effects := s.send(core.TimerFired{ID: timer.ID})
	if r := replies(effects); r[2].Code != core.UnknownProducer {
		t.Fatalf("got %+v", r)
	}
	if len(all[core.StorePut](effects)) != 0 {
		t.Fatal("an empty batch was uploaded")
	}
	if r := replies(s.send(core.Request{From: 3, Body: produce(prodA, 0, 1)})); len(r) != 0 {
		t.Fatalf("an expired producer must be able to start over at 0: %+v", r)
	}
}

// A sequence refusal rests on the writer's view of the producer table, so
// the slot past the head is read before the client hears it.
func TestASequenceRefusalIsConfirmedAgainstTheChainFirst(t *testing.T) {
	for _, tc := range []struct {
		probe store.Outcome
		want  core.Code
	}{
		{store.NotFound, core.UnknownProducer},
		{store.Transient, core.Unavailable},
	} {
		s := newStepper(t, testConfig())
		s.started()
		effects := s.send(core.Request{From: 9, Body: produce(prodA, 3, 1)})
		get := one[core.StoreGet](t, effects)
		if get.Key != format.LogKey("orders.g0", 2) || len(all[core.Reply](effects)) != 0 {
			t.Fatalf("effects %#v", effects)
		}
		if r := replies(s.result(get.ID, tc.probe, nil)); r[9].Code != tc.want {
			t.Fatalf("%v: %+v, want %v", tc.probe, r[9], tc.want)
		}
	}
}

// After a takeover the client moves its sequence on at the new owner. The
// old owner, still serving, must redirect it rather than call it a gap.
func TestAStaleOwnerRedirectsASequenceItHasNotSeen(t *testing.T) {
	c := newCluster(t, 57)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
	for _, seq := range []uint64{2, 5} {
		if r := c.produce("a", produce(prodA, seq, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
			t.Fatalf("seq %d at the old owner: %+v", seq, r)
		}
	}
	other := produce(prodA, 3, 1)
	other.Producer = format.UUID{0x01, 0x93, 15: 0xb}
	if r := c.produce("b", other); r.Code != core.UnknownProducer {
		t.Fatalf("a real gap at the owner: %+v", r)
	}
}

// The same, while the old owner still has a batch of that producer queued
// behind a commit in flight: the queue is as stale as the table.
func TestAStaleOwnerWithACommitInFlightRedirectsALaterSequence(t *testing.T) {
	c := newCluster(t, 58)
	c.add("old", testConfig(), nil)
	c.produce("old", produce(prodA, 0, 1))
	c.produce("old", produce(prodB, 0, 1))
	c.recoverWriter("new", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	land := c.holdCommit("old", 4)
	stuck := c.d.Call("old", produce(prodA, 1, 1))
	c.d.RunUntilIdle(time.Second)
	if r := c.takeOver("new"); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		if r := c.produce("new", produce(prodA, seq, 1)); r.Code != core.Committed {
			t.Fatalf("seq %d at the new owner: %+v", seq, r)
		}
	}
	later := c.d.Call("old", produce(prodA, 3, 1))
	if out := land(); out != store.PreconditionFailed {
		t.Fatalf("the held create landed with %v", out)
	}
	c.d.Resume("old")
	if r, _ := c.await(later, time.Millisecond); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("seq 3 at the old owner: %+v", r)
	}
	if r, _ := c.await(stuck, time.Millisecond); r.Code == core.Committed {
		t.Fatalf("the old owner acked a batch it lost: %+v", r)
	}
}
