package writer

import (
	"bytes"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// toCommit bootstraps and drives one request, from client 1, to its
// outstanding commit create at gen 2.
func (s *stepper) toCommit(p Produce) core.StorePut {
	s.t.Helper()
	s.started()
	timer := one[core.SetTimer](s.t, s.send(core.Request{From: 1, Body: p}))
	seg := one[core.StorePut](s.t, s.send(core.TimerFired{ID: timer.ID}))
	return one[core.StorePut](s.t, s.send(core.StoreResult{ID: seg.ID, Outcome: store.OK}))
}

func (s *stepper) result(id uint64, o store.Outcome, body []byte) []core.Effect {
	return s.send(core.StoreResult{ID: id, Outcome: o, Body: body})
}

func (s *stepper) retryAfter(effects []core.Effect) []core.Effect {
	s.t.Helper()
	return s.send(core.TimerFired{ID: one[core.SetTimer](s.t, effects).ID})
}

func sameAttempt(t *testing.T, a, b core.StorePut) {
	t.Helper()
	if a.ID == b.ID || a.Key != b.Key || !bytes.Equal(a.Body, b.Body) || a.SHA256 != b.SHA256 || !b.Cond.IsIfAbsent() {
		t.Fatalf("retry is not the identical create: %s vs %s", a.Key, b.Key)
	}
}

func wantPhase(t *testing.T, w *Writer, want string) {
	t.Helper()
	if got, why := w.Phase(); got != want {
		t.Fatalf("phase %s (%s), want %s", got, why, want)
	}
}

func TestAmbiguousCommitIsRetriedWithIdenticalBytes(t *testing.T) {
	for _, o := range []store.Outcome{store.Ambiguous, store.Transient, store.Throttled} {
		t.Run(o.String(), func(t *testing.T) {
			s := newStepper(t, testConfig())
			put := s.toCommit(produce(prodA, 0, 2))
			effects := s.result(put.ID, o, nil)
			timer := one[core.SetTimer](t, effects)
			if len(all[core.Reply](effects)) != 0 {
				t.Fatal("an ambiguous outcome answered the client")
			}
			if timer.After < DefaultRetryBase/2 || timer.After > DefaultRetryBase {
				t.Fatalf("first backoff %v", timer.After)
			}
			again := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
			sameAttempt(t, put, again)
			r := replies(s.result(again.ID, store.OK, nil))
			if r[1].Code != core.Committed {
				t.Fatalf("got %+v", r)
			}
		})
	}
}

func TestA412AfterARetryIsSettledByReadingOurOwnBytes(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	again := one[core.StorePut](t, s.retryAfter(s.result(put.ID, store.Ambiguous, nil)))
	sameAttempt(t, put, again)
	get := one[core.StoreGet](t, s.result(again.ID, store.PreconditionFailed, nil))
	if get.Key != put.Key || get.Range != nil {
		t.Fatalf("read back %s", get.Key)
	}
	if r := replies(s.result(get.ID, store.OK, put.Body)); r[1].Code != core.Committed || r[1].Offsets != (format.OffsetRange{First: 0, Last: 0}) {
		t.Fatalf("got %+v", r)
	}
	if s.w.State().Head() != 2 {
		t.Fatal("a resolved commit must advance the head")
	}
}

func TestConflictReadsBackAndRetriesWhenTheSlotIsEmpty(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.Conflict, nil))
	again := one[core.StorePut](t, s.retryAfter(s.result(get.ID, store.NotFound, nil)))
	sameAttempt(t, put, again)
	get2 := one[core.StoreGet](t, s.result(again.ID, store.Conflict, nil))
	if r := replies(s.result(get2.ID, store.OK, put.Body)); r[1].Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
}

func TestReadBackErrorsAreRetriedNotDecided(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	effects := s.result(get.ID, store.Transient, nil)
	if len(all[core.Reply](effects)) != 0 {
		t.Fatal("a failed read back decided the commit")
	}
	get2 := one[core.StoreGet](t, s.retryAfter(effects))
	if r := replies(s.result(get2.ID, store.OK, put.Body)); r[1].Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
}

// foreignRecord is a valid record another writer put in slot 2.
func foreignRecord(t *testing.T, s *stepper, kind format.Kind, epoch uint64) []byte {
	t.Helper()
	st := s.w.State()
	c := &format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: 2, Kind: kind, Epoch: epoch,
		Writer:    format.Writer{Agent: "agent-b", Attempt: format.NewULID(7, [10]byte{7})},
		Prev:      &format.PrevLink{Gen: 1, SHA256: st.HeadHash()},
		CreatedMs: 5,
	}
	switch kind {
	case format.KindEpochChange:
		c.Change = &format.EpochChange{From: epoch - 1, Owner: "agent-b", Reason: format.ReasonTakeover}
	default:
		c.Seal = &format.Seal{}
	}
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestAHigherEpochInOurSlotFencesTheWriter(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	one[core.SetTimer](t, s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)}))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	r := replies(s.result(get.ID, store.OK, foreignRecord(t, s, format.KindEpochChange, 2)))
	if r[1].Code != core.NotOwner || r[2].Code != core.NotOwner {
		t.Fatalf("in-flight and queued must both get NOT_OWNER: %+v", r)
	}
	if r[1].Owner != "agent-b" || r[2].Owner != "agent-b" {
		t.Fatalf("NOT_OWNER must name the new owner: %+v", r)
	}
	wantPhase(t, s.w, "fenced")
	if r := replies(s.send(core.Request{From: 3, Body: produce(prodB, 1, 1)})); r[3].Code != core.NotOwner || r[3].Owner != "agent-b" {
		t.Fatalf("a fenced writer accepted, or lost the owner: %+v", r)
	}
	if st := s.w.State(); st.Head() != 2 || st.Epoch() != 2 || st.Owner() != "agent-b" {
		t.Fatalf("the other record is the chain's, never ours: head %d, epoch %d, owner %s", st.Head(), st.Epoch(), st.Owner())
	}
}

func TestASameEpochForeignRecordIsImpossibleAndHalts(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	one[core.SetTimer](t, s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)}))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	r := replies(s.result(get.ID, store.OK, foreignRecord(t, s, format.KindSeal, 1)))
	if r[1].Code != core.UnknownResult || r[2].Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, s.w, "halted")
	if r := replies(s.send(core.Request{From: 3, Body: produce(prodB, 1, 1)})); r[3].Code != core.Unavailable {
		t.Fatalf("a halted writer accepted: %+v", r)
	}
}

func TestA412ThenA404IsAReadAfterWriteViolation(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	if r := replies(s.result(get.ID, store.NotFound, nil)); r[1].Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, s.w, "halted")
}

func TestAnUnreadableRecordInOurSlotHalts(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	if r := replies(s.result(get.ID, store.OK, []byte("{not a record"))); r[1].Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
}

func TestAFatalRefusalDecidesOnlyWhenNoAttemptCouldHaveLanded(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	if r := replies(s.result(put.ID, store.Fatal, nil)); r[1].Code != core.Unavailable {
		t.Fatalf("first attempt refused: %+v", r)
	}
	wantPhase(t, s.w, "halted")

	s = newStepper(t, testConfig())
	put = s.toCommit(produce(prodA, 0, 1))
	again := one[core.StorePut](t, s.retryAfter(s.result(put.ID, store.Ambiguous, nil)))
	if r := replies(s.result(again.ID, store.Fatal, nil)); r[1].Code != core.UnknownResult {
		t.Fatalf("refused after an ambiguous attempt: %+v", r)
	}
}

func TestBackoffGrowsWithJitterAndIsCapped(t *testing.T) {
	cfg := testConfig()
	cfg.RetryBase, cfg.RetryMax = 10*time.Millisecond, 100*time.Millisecond
	s := newStepper(t, cfg)
	put := s.toCommit(produce(prodA, 0, 1))
	id := put.ID
	for i, ceiling := range []time.Duration{10, 20, 40, 80, 100, 100, 100} {
		ceiling *= time.Millisecond
		timer := one[core.SetTimer](t, s.result(id, store.Ambiguous, nil))
		if timer.After < ceiling/2 || timer.After > ceiling {
			t.Fatalf("retry %d waits %v, want within [%v, %v]", i, timer.After, ceiling/2, ceiling)
		}
		again := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
		sameAttempt(t, put, again)
		id = again.ID
	}
}

func TestSegment412ReadsBackItsOwnBytes(t *testing.T) {
	s := newStepper(t, testConfig())
	s.started()
	seg := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	get := one[core.StoreGet](t, s.result(seg.ID, store.PreconditionFailed, nil))
	if get.Key != seg.Key {
		t.Fatalf("read back %s", get.Key)
	}
	commit := one[core.StorePut](t, s.result(get.ID, store.OK, seg.Body))
	if commit.Key != format.LogKey("orders.g0", 2) {
		t.Fatalf("got %s", commit.Key)
	}

	s = newStepper(t, testConfig())
	s.started()
	seg = one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	get = one[core.StoreGet](t, s.result(seg.ID, store.PreconditionFailed, nil))
	fresh := one[core.StorePut](t, s.result(get.ID, store.OK, []byte("someone else's bytes")))
	if fresh.Key == seg.Key || !bytes.Equal(fresh.Body, seg.Body) {
		t.Fatal("a key collision must move the same bytes to a fresh key")
	}
	commit = one[core.StorePut](t, s.result(fresh.ID, store.OK, nil))
	c, _ := format.DecodeCommit(commit.Body)
	if c.Entries[0].Blocks[0].Segment != fresh.Key {
		t.Fatal("the commit must reference the segment where it landed")
	}
}

// A 404 after our own 412 means the segment landed and is gone. The GC
// deletes a segment once every slot it names is filled, which happens when
// another writer took ours, so the writer uploads the same bytes again and
// lets the commit find out. A second disappearance is the store's doing.
func TestASegmentCollectedAfterOur412IsUploadedOnceMore(t *testing.T) {
	s := newStepper(t, testConfig())
	s.started()
	seg := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	get := one[core.StoreGet](t, s.result(seg.ID, store.PreconditionFailed, nil))
	again := one[core.StorePut](t, s.result(get.ID, store.NotFound, nil))
	if again.Key != seg.Key || !bytes.Equal(again.Body, seg.Body) {
		t.Fatal("the collected segment must go up again as the same bytes")
	}
	commit := one[core.StorePut](t, s.result(again.ID, store.OK, nil))
	if commit.Key != format.LogKey("orders.g0", 2) {
		t.Fatalf("got %s", commit.Key)
	}

	s = newStepper(t, testConfig())
	s.started()
	seg = one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	get = one[core.StoreGet](t, s.result(seg.ID, store.PreconditionFailed, nil))
	again = one[core.StorePut](t, s.result(get.ID, store.NotFound, nil))
	get = one[core.StoreGet](t, s.result(again.ID, store.PreconditionFailed, nil))
	if r := replies(s.result(get.ID, store.NotFound, nil)); r[1].Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, s.w, "halted")
}

// An upload that got no clear answer may have landed, and then the GC may
// have collected that one as well. It says nothing about the store.
func TestASegmentCollectedAgainAfterALostAnswerIsUploadedAgain(t *testing.T) {
	for _, lost := range []store.Outcome{store.Conflict, store.Throttled, store.Transient, store.Ambiguous} {
		s := newStepper(t, testConfig())
		s.started()
		seg := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
		put := seg
		for range 3 {
			get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
			put = one[core.StorePut](t, s.result(get.ID, store.NotFound, nil))
			put = one[core.StorePut](t, s.retryAfter(s.result(put.ID, lost, nil)))
			if put.Key != seg.Key || !bytes.Equal(put.Body, seg.Body) {
				t.Fatalf("%v: the collected segment must go up again as the same bytes", lost)
			}
		}
		commit := one[core.StorePut](t, s.result(put.ID, store.OK, nil))
		if commit.Key != format.LogKey("orders.g0", 2) {
			t.Fatalf("%v: got %s", lost, commit.Key)
		}
	}
}

func TestARefusedSegmentFailsItsBatchWhileTheCommitInFlightResolves(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	seg3 := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)})))
	r := replies(s.result(seg3.ID, store.Fatal, nil))
	if r[2].Code != core.Unavailable || len(r) != 1 {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, s.w, "halted")
	if r := replies(s.send(core.Request{From: 3, Body: produce(prodB, 0, 1)})); r[3].Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	if r := replies(s.result(put.ID, store.OK, nil)); r[1].Code != core.Committed {
		t.Fatalf("the commit in flight must still be decided: %+v", r)
	}
}

func TestGenesisRaceIsDecidedByTheChain(t *testing.T) {
	s := newStepper(t, testConfig())
	put := one[core.StorePut](t, s.send(core.Start{}))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	if got := s.result(get.ID, store.OK, put.Body); len(got) != 0 {
		t.Fatalf("got %#v", got)
	}
	wantPhase(t, s.w, "serving")

	s = newStepper(t, testConfig())
	one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	put = one[core.StorePut](t, s.send(core.Start{}))
	other := testConfig()
	other.Agent = "agent-b"
	theirs, _ := New(other, nil)
	theirPut := one[core.StorePut](t, theirs.Handle(core.Start{}, s.env))
	get = one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	if r := replies(s.result(get.ID, store.OK, theirPut.Body)); r[1].Code != core.NotOwner || r[1].Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, s.w, "fenced")
}

func TestLateResultsAndTimersAreIgnored(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	timer := one[core.SetTimer](t, s.result(put.ID, store.Ambiguous, nil))
	again := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	if got := s.send(core.TimerFired{ID: timer.ID}); len(got) != 0 {
		t.Fatal("a timer fired twice reissued the create")
	}
	if got := s.result(put.ID, store.OK, nil); len(got) != 0 {
		t.Fatal("a result for a superseded attempt was used")
	}
	replies(s.result(again.ID, store.OK, nil))
	if got := s.result(again.ID, store.OK, nil); len(got) != 0 {
		t.Fatal("a duplicate result acked twice")
	}
}

// TestStoreFaultsNeverLoseOrDuplicateACommit runs the writer against the
// memory store's fault hooks at every put boundary.
func TestStoreFaultsNeverLoseOrDuplicateACommit(t *testing.T) {
	faults := map[string]memory.Fault{
		"lost reply":        {Mask: store.Ambiguous},
		"500 after apply":   {Mask: store.Transient},
		"500 before apply":  {Reject: store.Transient},
		"503 slow down":     {Reject: store.Throttled},
		"409":               {Reject: store.Conflict},
		"delayed apply":     {Delay: 5 * time.Millisecond},
		"long delayed":      {Delay: 300 * time.Millisecond},
		"lost reply twice!": {Mask: store.Ambiguous},
	}
	for name, f := range faults {
		for _, prefix := range []string{"cg/orders.g0/log/", "seg/", "inline"} {
			t.Run(name+" on "+prefix, func(t *testing.T) {
				c := newCluster(t, 11)
				cfg, prefix := testConfig(), prefix
				if prefix == "inline" {
					cfg.InlineBytes, prefix = format.MaxInline, "cg/orders.g0/log/"
				}
				w := c.add("w", cfg, nil)
				times := 3
				if name == "lost reply twice!" {
					times = 6
				}
				c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: prefix, Times: times, Fault: f})
				var acked []format.OffsetRange
				for seq := range uint64(5) {
					r := c.produce("w", produce(prodA, seq, 2))
					if r.Code != core.Committed {
						t.Fatalf("seq %d: %+v", seq, r)
					}
					acked = append(acked, r.Offsets)
				}
				c.d.RunUntilIdle(time.Second)
				c.store.Flush()
				final, recs := replay(t, c.bucket())
				if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
					t.Fatalf("writer state differs from the chain:\n%s", diff)
				}
				if final.Partitions[0].NextOffset != 10 {
					t.Fatalf("chain holds %d records, want exactly 10", final.Partitions[0].NextOffset)
				}
				for seq, off := range acked {
					if !committedAt(recs, uint64(seq), off) {
						t.Fatalf("seq %d acked at %+v but the chain disagrees", seq, off)
					}
				}
			})
		}
	}
}

func committedAt(recs []*format.Commit, seq uint64, off format.OffsetRange) bool {
	for _, c := range recs {
		for _, e := range c.Entries {
			first := e.Offsets.First
			for _, b := range e.Blocks {
				last := first + uint64(b.Records) - 1
				if b.Producer.Seq == seq && b.Producer.ID == prodA {
					return off == format.OffsetRange{First: first, Last: last}
				}
				first = last + 1
			}
		}
	}
	return false
}

// TestAnEarlierGenesisOfOursIsTakenOver covers a genesis this agent wrote
// with other bytes: an earlier writer, stopped while its create was
// ambiguous, lands it after the new writer found the chain empty. It is an
// earlier incarnation's, so the writer fences it with an epoch change
// before serving.
func TestAnEarlierGenesisOfOursIsTakenOver(t *testing.T) {
	s := newStepper(t, testConfig())
	delay := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	put := one[core.StorePut](t, s.send(core.Start{}))
	earlier, _ := New(testConfig(), nil)
	theirs := one[core.StorePut](t, earlier.Handle(core.Start{}, s.env))
	if bytes.Equal(theirs.Body, put.Body) {
		t.Fatal("both genesis attempts have the same bytes")
	}
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	got := s.result(get.ID, store.OK, theirs.Body)
	if len(all[core.Reply](got)) != 0 {
		t.Fatalf("answered %#v", got)
	}
	wantPhase(t, s.w, "taking_over")
	// Slot 1 was read, not written, so it is read again before linking.
	verify := one[core.StoreGet](t, got)
	if verify.Key != get.Key {
		t.Fatalf("verified %s", verify.Key)
	}
	change := one[core.StorePut](t, s.result(verify.ID, store.OK, theirs.Body))
	ec, err := format.DecodeCommit(change.Body)
	if err != nil || ec.Gen != 2 || ec.Kind != format.KindEpochChange || ec.Epoch != 2 || ec.Change.Reason != format.ReasonTakeover || ec.Prev.SHA256 != format.SumSHA256(theirs.Body) {
		t.Fatalf("epoch change %+v %v", ec, err)
	}
	s.result(change.ID, store.OK, nil)
	wantPhase(t, s.w, "serving")
	seg := one[core.StorePut](t, s.send(core.TimerFired{ID: delay.ID}))
	commit := one[core.StorePut](t, s.result(seg.ID, store.OK, nil))
	c, err := format.DecodeCommit(commit.Body)
	if err != nil || c.Gen != 3 || c.Epoch != 2 || c.Prev.SHA256 != format.SumSHA256(change.Body) {
		t.Fatalf("commit %+v %v", c, err)
	}
	if r := replies(s.result(commit.ID, store.OK, nil)); r[1].Code != core.Committed {
		t.Fatalf("got %+v", r)
	}

	s = newStepper(t, testConfig())
	put = one[core.StorePut](t, s.send(core.Start{}))
	wider := testConfig()
	wider.Partitions = append(wider.Partitions, format.PartitionRef{Topic: "orders", Partition: 1})
	earlier, _ = New(wider, nil)
	theirs = one[core.StorePut](t, earlier.Handle(core.Start{}, s.env))
	get = one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	al := one[core.Alert](t, s.result(get.ID, store.OK, theirs.Body))
	objs := map[string][]byte{}
	for _, o := range al.Objects {
		objs[o.Key] = o.Body
	}
	if al.Code != core.AlertImpossible || !bytes.Equal(objs[put.Key], theirs.Body) || !bytes.Equal(objs[attemptObject], put.Body) {
		t.Fatalf("alert %s (%s) with %v", al.Code, al.Reason, keys(objs))
	}
	wantPhase(t, s.w, "halted")
}
