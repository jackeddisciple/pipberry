package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const logPrefix = "cg/orders.g0/log/"

// await runs the cluster until ref is answered, stepping the clock by step
// whenever nothing is queued, and returns the answer and when it came.
func (c *cluster) await(ref core.ClientRef, step time.Duration) (Result, time.Duration) {
	c.t.Helper()
	for range 200000 {
		if r, ok := c.d.Reply(ref); ok {
			return r.(Result), c.clock.Now()
		}
		if c.d.Queued() > 0 {
			c.d.Step()
			continue
		}
		c.d.Advance(step)
	}
	c.t.Fatal("never answered")
	return Result{}, 0
}

func (c *cluster) phaseAfter(w *Writer, d time.Duration) string {
	c.d.Advance(d)
	ph, _ := w.Phase()
	return ph
}

func alertCodes(alerts []coretest.NodeAlert) []core.AlertCode {
	var out []core.AlertCode
	for _, a := range alerts {
		out = append(out, a.Code)
	}
	return out
}

func TestAnAmbiguousCommitPastItsDeadlineTurnsUncertain(t *testing.T) {
	c := newCluster(t, 1)
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: logPrefix, Until: c.clock.Now() + 100*time.Second, Fault: memory.Fault{Reject: store.Transient}})
	start := c.clock.Now()
	r, at := c.await(c.d.Call("w", produce(prodA, 0, 2)), 10*time.Millisecond)
	if r.Code != core.UnknownResult || !strings.Contains(r.Reason, "still ambiguous") {
		t.Fatalf("got %+v", r)
	}
	if took := at - start; took < DefaultCommitDeadline || took > DefaultCommitDeadline+time.Second {
		t.Fatalf("answered after %v, deadline is %v", took, DefaultCommitDeadline)
	}
	wantPhase(t, w, "uncertain")
	if diff := cmp.Diff([]core.AlertCode{core.AlertUncertain}, alertCodes(c.d.Alerts())); diff != "" {
		t.Fatalf("alerts:\n%s", diff)
	}
	if obj := c.d.Alerts()[0].Objects; len(obj) != 1 || obj[0].Key != format.LogKey("orders.g0", 2) {
		t.Fatalf("the alert must carry the undecided record: %+v", obj)
	}
	if r := c.produce("w", produce(prodB, 0, 1)); r.Code != core.Unavailable {
		t.Fatalf("an uncertain writer accepted: %+v", r)
	}

	// The store heals; a recheck sends the identical record, which lands.
	r, _ = c.await(c.d.Call("w", produce(prodA, 0, 2)), time.Second)
	for r.Code == core.Unavailable && c.clock.Now() < 10*time.Minute {
		c.d.Advance(time.Second)
		r, _ = c.await(c.d.Call("w", produce(prodA, 0, 2)), time.Second)
	}
	if r.Code != core.Duplicate || r.Offsets != (format.OffsetRange{First: 0, Last: 1}) {
		t.Fatalf("the retry must find the record the slot was filled with: %+v", r)
	}
	wantPhase(t, w, "serving")
	c.d.RunUntilIdle(10 * time.Minute)
	final, recs := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatalf("writer state differs from the chain:\n%s", diff)
	}
	if len(recs) != 2 || final.Partitions[0].NextOffset != 2 {
		t.Fatalf("chain has %d records and %d offsets", len(recs), final.Partitions[0].NextOffset)
	}
}

func TestADelayedApplyLandsWhileUncertainAndIsFound(t *testing.T) {
	c := newCluster(t, 2)
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: logPrefix, Until: c.clock.Now() + 2*time.Minute, Fault: memory.Fault{Delay: 90 * time.Second}})
	r, _ := c.await(c.d.Call("w", produce(prodA, 0, 3)), 10*time.Millisecond)
	if r.Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
	for c.phaseAfter(w, time.Second) == "uncertain" {
		if c.clock.Now() > 10*time.Minute {
			t.Fatal("the slot was never decided")
		}
	}
	wantPhase(t, w, "serving")
	if s := w.State(); s.Head() != 2 {
		t.Fatalf("head %d: the landed record must be applied", s.Head())
	}
	if r := c.produce("w", produce(prodA, 0, 3)); r.Code != core.Duplicate || r.Offsets.Last != 2 {
		t.Fatalf("retry: %+v", r)
	}
	if r := c.produce("w", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 3 {
		t.Fatalf("next: %+v", r)
	}
	final, _ := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatalf("writer state differs from the chain:\n%s", diff)
	}
}

func TestQueuedWorkFailsUnavailableAndJoinersHearUnknown(t *testing.T) {
	c := newCluster(t, 3)
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: logPrefix, Fault: memory.Fault{Reject: store.Ambiguous}})
	first := c.d.Call("w", produce(prodA, 0, 1))
	c.d.Advance(50 * time.Millisecond)
	joiner := c.d.Call("w", produce(prodA, 0, 1))
	queued := c.d.Call("w", produce(prodB, 0, 1))
	r1, _ := c.await(first, 10*time.Millisecond)
	rj, _ := c.d.Reply(joiner)
	rq, _ := c.d.Reply(queued)
	if r1.Code != core.UnknownResult || rj.(Result).Code != core.UnknownResult || rq.(Result).Code != core.Unavailable {
		t.Fatalf("in flight %+v, joiner %+v, queued %+v", r1, rj, rq)
	}
	wantPhase(t, w, "uncertain")
	if _, reason := w.Phase(); !strings.Contains(reason, "commit at 2") {
		t.Fatalf("reason %q", reason)
	}
	ref := c.d.Call("w", Describe{})
	if st, ok := c.d.Reply(ref); !ok || st.(Status).Phase != "uncertain" {
		t.Fatalf("describe: %+v", st)
	}
}

func TestASegmentNotStoredByTheDeadlineFailsUnavailable(t *testing.T) {
	c := newCluster(t, 4)
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "seg/", Until: c.clock.Now() + 70*time.Second, Fault: memory.Fault{Reject: store.Throttled}})
	r, _ := c.await(c.d.Call("w", produce(prodA, 0, 1)), 10*time.Millisecond)
	if r.Code != core.Unavailable || !strings.Contains(r.Reason, "segment") {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, w, "serving")
	c.d.Advance(20 * time.Second)
	if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Committed || r.Offsets.First != 0 {
		t.Fatalf("the same sequence must still be free: %+v", r)
	}
	if len(c.d.Alerts()) != 0 {
		t.Fatalf("alerts %+v", c.d.Alerts())
	}
}

func TestAHigherEpochFoundWhileUncertainFencesTheWriter(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	one[core.SetTimer](t, s.result(put.ID, store.Ambiguous, nil))
	effects := s.send(core.TimerFired{ID: deadlineTimer(t, s)})
	if r := replies(effects); r[1].Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
	recheck := one[core.SetTimer](t, effects)
	again := one[core.StorePut](t, s.send(core.TimerFired{ID: recheck.ID}))
	sameAttempt(t, put, again)
	get := one[core.StoreGet](t, s.result(again.ID, store.PreconditionFailed, nil))
	if got := s.result(get.ID, store.OK, foreignRecord(t, s, format.KindEpochChange, 2)); len(all[core.Reply](got)) != 0 {
		t.Fatalf("clients were already answered: %#v", got)
	}
	wantPhase(t, s.w, "fenced")
	if r := replies(s.send(core.Request{From: 9, Body: produce(prodA, 0, 1)})); r[9].Code != core.NotOwner || r[9].Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
}

func TestALateSuccessEndsUncertaintyWithoutAnsweringTwice(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	deadline := deadlineTimer(t, s)
	replies(s.send(core.TimerFired{ID: deadline}))
	wantPhase(t, s.w, "uncertain")
	if got := s.result(put.ID, store.OK, nil); len(all[core.Reply](got)) != 0 {
		t.Fatalf("answered twice: %#v", got)
	}
	wantPhase(t, s.w, "serving")
	if s.w.State().Head() != 2 {
		t.Fatal("the landed record must be applied")
	}
	if r := replies(s.send(core.Request{From: 5, Body: produce(prodA, 0, 1)})); r[5].Code != core.Duplicate || r[5].Offsets.First != 0 {
		t.Fatalf("got %+v", r)
	}
}

func TestARefusalWhileUncertainHalts(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	effects := s.send(core.TimerFired{ID: deadlineTimer(t, s)})
	again := one[core.StorePut](t, s.send(core.TimerFired{ID: one[core.SetTimer](t, effects).ID}))
	sameAttempt(t, put, again)
	if got := s.result(again.ID, store.Fatal, nil); len(all[core.Reply](got)) != 0 {
		t.Fatalf("answered twice: %#v", got)
	}
	wantPhase(t, s.w, "halted")
}

func TestStaleDeadlinesAreIgnored(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	deadline := deadlineTimer(t, s)
	if r := replies(s.result(put.ID, store.OK, nil)); r[1].Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
	if got := s.send(core.TimerFired{ID: deadline}); len(got) != 0 {
		t.Fatalf("a deadline for a resolved commit did something: %#v", got)
	}
	wantPhase(t, s.w, "serving")
}

func TestGenesisPastItsDeadlineIsUncertainUntilDecided(t *testing.T) {
	c := newCluster(t, 5)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: logPrefix, Until: 90 * time.Second, Fault: memory.Fault{Reject: store.Transient}})
	w := c.add("w", testConfig(), nil)
	early := c.d.Call("w", produce(prodA, 0, 1))
	c.d.Advance(61 * time.Second)
	wantPhase(t, w, "uncertain")
	if r, ok := c.d.Reply(early); !ok || r.(Result).Code != core.Unavailable {
		t.Fatalf("a request queued behind genesis: %+v", r)
	}
	for c.phaseAfter(w, time.Second) == "uncertain" {
		if c.clock.Now() > 10*time.Minute {
			t.Fatal("genesis never decided")
		}
	}
	wantPhase(t, w, "serving")
	if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
}

// deadlineTimer is the live deadline of the commit in flight.
func deadlineTimer(t *testing.T, s *stepper) uint64 {
	t.Helper()
	f := s.w.inflight
	if f == nil || s.w.ops[f.deadline].kind != opDeadline {
		t.Fatal("no deadline for the commit in flight")
	}
	return f.deadline
}
