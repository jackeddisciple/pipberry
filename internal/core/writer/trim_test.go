package writer

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var p1 = format.PartitionRef{Topic: "orders", Partition: 1}

func trimTo(ref format.PartitionRef, before uint64) Trim {
	return Trim{Topic: ref.Topic, Partition: ref.Partition, Before: before}
}

func (c *cluster) trim(name string, t Trim) TrimResult {
	c.t.Helper()
	return c.call(name, t).(TrimResult)
}

func TestATrimMovesTheLogStart(t *testing.T) {
	c := newCluster(t, 71)
	w := c.add("a", testConfig(), nil)
	for seq := range uint64(3) {
		c.produce("a", produce(prodA, seq, 2))
	}
	if r := c.trim("a", trimTo(p0, 3)); r != (TrimResult{Code: core.OK, LogStart: 3}) {
		t.Fatalf("got %+v", r)
	}
	if rec := c.record(5); rec.Kind != format.KindTrim || rec.Epoch != 1 || !cmp.Equal(rec.Trims, []format.Trim{{Topic: "orders", Partition: 0, LogStart: 3}}) {
		t.Fatalf("record 5 %+v", rec)
	}
	if r := c.produce("a", produce(prodA, 3, 1)); r.Code != core.Committed || r.Offsets.First != 6 {
		t.Fatalf("after the trim: %+v", r)
	}
	if st := c.call("a", Describe{}).(Status); st.Partitions[0] != (PartitionStatus{Ref: p0, Next: 7, LogStart: 3}) {
		t.Fatalf("status %+v", st)
	}
	final, _ := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatal(diff)
	}
}

// Asking for more than there is empties the log, and no more than that.
func TestATrimStopsAtTheEndOfTheLog(t *testing.T) {
	c := newCluster(t, 72)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 4))
	if r := c.trim("a", trimTo(p0, 1<<50)); r != (TrimResult{Code: core.OK, LogStart: 4}) {
		t.Fatalf("got %+v", r)
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Offsets.First != 4 {
		t.Fatalf("offsets start over: %+v", r)
	}
	replay(t, c.bucket())
}

func TestATrimThatMovesNothingWritesNothing(t *testing.T) {
	c := newCluster(t, 73)
	w := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 4))
	c.trim("a", trimTo(p0, 3))
	head := w.State().Head()
	for _, before := range []uint64{0, 2, 3} {
		if r := c.trim("a", trimTo(p0, before)); r != (TrimResult{Code: core.OK, LogStart: 3}) {
			t.Fatalf("before %d: %+v", before, r)
		}
	}
	if got := w.State().Head(); got != head {
		t.Fatalf("head went from %d to %d", head, got)
	}
}

// Trims that wait together go in one record, which has room for each
// partition once.
func TestTrimsAskedTogetherShareARecord(t *testing.T) {
	c := newCluster(t, 74)
	cfg := testConfig()
	cfg.Partitions = []format.PartitionRef{p0, p1}
	cfg.MaxBatchBytes = produce(prodA, 1, 5).Size()
	w := c.add("a", cfg, nil)
	c.produce("a", produce(prodA, 0, 5))
	second := produce(prodB, 0, 5)
	second.Partition = 1
	c.produce("a", second)
	head := w.State().Head()
	busy := c.d.Call("a", produce(prodA, 1, 5))
	var refs []core.ClientRef
	for _, tr := range []Trim{trimTo(p1, 2), trimTo(p0, 1), trimTo(p1, 4), trimTo(p1, 3)} {
		refs = append(refs, c.d.Call("a", tr))
	}
	c.d.RunUntilIdle(time.Minute)
	if r, ok := c.d.Reply(busy); !ok || r.(Result).Code != core.Committed {
		t.Fatalf("the batch ahead of them: %+v", r)
	}
	for i, want := range []uint64{4, 1, 4, 4} {
		if r, _ := c.d.Reply(refs[i]); r != (TrimResult{Code: core.OK, LogStart: want}) {
			t.Fatalf("trim %d: %+v, want log start %d", i, r, want)
		}
	}
	if rec := c.record(head + 2); !cmp.Equal(rec.Trims, []format.Trim{{Topic: "orders", Partition: 0, LogStart: 1}, {Topic: "orders", Partition: 1, LogStart: 4}}) || w.State().Head() != head+2 {
		t.Fatalf("head %d, record %+v", w.State().Head(), rec)
	}
	replay(t, c.bucket())
}

// Batches keep coming, so the pipeline never drains by itself.
func TestATrimGetsInBetweenBatches(t *testing.T) {
	c := newCluster(t, 75)
	cfg := testConfig()
	cfg.MaxBatchBytes = produce(prodA, 0, 1).Size()
	w := c.add("a", cfg, nil)
	c.d.RunUntilIdle(time.Second)
	var trim core.ClientRef
	for seq := range uint64(400) {
		c.d.Call("a", produce(prodA, seq, 1))
		if seq == 100 {
			trim = c.d.Call("a", trimTo(p0, 5))
		}
		c.d.Step()
		r, ok := c.d.Reply(trim)
		if seq <= 100 || !ok {
			continue
		}
		if r != (TrimResult{Code: core.OK, LogStart: 5}) || seq > 110 {
			t.Fatalf("answered %+v after %d more batches, at head %d", r, seq-100, w.State().Head())
		}
		c.d.RunUntilIdle(time.Minute)
		replay(t, c.bucket())
		return
	}
	t.Fatal("the trim never got a slot")
}

func TestTrimRefusals(t *testing.T) {
	c := newCluster(t, 76)
	cfg := testConfig()
	cfg.MaxBatchBytes = produce(prodA, 1, 3).Size()
	c.add("a", cfg, nil)
	c.produce("a", produce(prodA, 0, 3))
	if r := c.trim("a", trimTo(p1, 1)); r.Code != core.TopicNotFound {
		t.Fatalf("a partition of another group: %+v", r)
	}
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.trim("b", trimTo(p0, 1)); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("at another agent: %+v", r)
	}

	c.d.Call("a", produce(prodA, 1, 3))
	trim := c.d.Call("a", trimTo(p0, 1))
	c.d.Call("a", HandOff{Successor: "agent-b", Force: true})
	c.d.RunUntilIdle(time.Minute)
	if r, _ := c.d.Reply(trim); r.(TrimResult).Code != core.Unavailable {
		t.Fatalf("while handing off: %+v", r)
	}
}

func TestATrimThatLosesItsSlotIsNotDone(t *testing.T) {
	c := newCluster(t, 77)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 3))
	raced := false
	c.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); !ok || node != "a" || raced {
			return store.Result{}, false
		}
		raced = true
		c.plant(func(st *chain.State, attempt string) *format.Commit {
			return ownership.EpochChange(st, "agent-c", format.ReasonTakeover, attempt, 7)
		})
		return store.Result{Outcome: store.PreconditionFailed}, true
	}
	if r := c.trim("a", trimTo(p0, 2)); r.Code != core.NotOwner || r.Owner != "agent-c" {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, a, "fenced")
}

// A trim is a commit like any other: one that got no answer may have landed.
func TestAnAmbiguousTrimIsSettledByTheChain(t *testing.T) {
	for name, f := range map[string]memory.Fault{
		"applied":     {Mask: store.Ambiguous},
		"not applied": {Reject: store.Ambiguous},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 78)
			c.add("a", testConfig(), nil)
			c.produce("a", produce(prodA, 0, 3))
			c.store.Inject(memory.Rule{Op: store.OpPut, Key: format.LogKey("orders.g0", 3), Times: 1, Fault: f})
			if r := c.trim("a", trimTo(p0, 2)); r != (TrimResult{Code: core.OK, LogStart: 2}) {
				t.Fatalf("got %+v", r)
			}
			replay(t, c.bucket())
		})
	}
	c := newCluster(t, 79)
	w := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 3))
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: logPrefix, Until: c.clock.Now() + 100*time.Second, Fault: memory.Fault{Reject: store.Transient}})
	ref := c.d.Call("a", trimTo(p0, 2))
	c.d.Advance(DefaultCommitDeadline + time.Second)
	if r, ok := c.d.Reply(ref); !ok || r.(TrimResult).Code != core.UnknownResult {
		t.Fatalf("past the deadline: %+v", r)
	}
	c.d.RunUntilIdle(10 * time.Minute)
	wantPhase(t, w, "serving")
	if p, _ := w.State().Partition(p0); p.LogStart != 2 {
		t.Fatalf("the chain took it in the end, yet the log starts at %d", p.LogStart)
	}
}

// A handoff that arrives while a trim is on its way still happens.
func TestAHandoffWaitsForTheTrimInFlight(t *testing.T) {
	c := newCluster(t, 80)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 3))
	trim := c.d.Call("a", trimTo(p0, 1))
	if r := c.handOff("a", HandOff{Successor: "agent-b", Force: true}); r.Code != core.OK {
		t.Fatalf("handoff: %+v", r)
	}
	if r, _ := c.d.Reply(trim); r != (TrimResult{Code: core.OK, LogStart: 1}) {
		t.Fatalf("trim: %+v", r)
	}
	wantPhase(t, a, "fenced")
}

// An owner that was replaced and does not know it yet has nothing to trim
// by its own view. It must look before it says so.
func TestAStaleOwnerDoesNotCallATrimDone(t *testing.T) {
	c := newCluster(t, 81)
	a := c.add("a", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	b := c.recoverWriter("b", agentConfig("agent-b"))
	c.takeOver("b")
	c.produce("b", produce(prodA, 0, 4))
	wantPhase(t, a, "serving")
	if r := c.trim("a", trimTo(p0, 4)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("the old owner: %+v", r)
	}
	wantPhase(t, a, "fenced")
	wantPhase(t, b, "serving")

	c.store.Inject(memory.Rule{Op: store.OpGet, Prefix: logPrefix, Times: 1, Fault: memory.Fault{Reject: store.Transient}})
	if r := c.trim("b", trimTo(p0, 0)); r.Code != core.Unavailable {
		t.Fatalf("the look failed: %+v", r)
	}
	if r := c.trim("b", trimTo(p0, 0)); r.Code != core.OK {
		t.Fatalf("the owner: %+v", r)
	}
}

// The owner's own commit in the slot it looked at is as good as an empty one.
func TestATrimThatMovesNothingIsNotHeldUpByTraffic(t *testing.T) {
	c := newCluster(t, 82)
	cfg := testConfig()
	cfg.MaxBatchBytes = produce(prodA, 0, 1).Size()
	c.add("a", cfg, nil)
	c.d.RunUntilIdle(time.Second)
	c.d.Shuffle = true
	answered := 0
	var trims []core.ClientRef
	for seq := range uint64(300) {
		c.d.Call("a", produce(prodA, seq, 1))
		if seq%10 == 0 {
			trims = append(trims, c.d.Call("a", trimTo(p0, 0)))
		}
		c.d.Step()
	}
	for _, ref := range trims {
		if r, ok := c.d.Reply(ref); ok && r.(TrimResult).Code == core.OK {
			answered++
		}
	}
	if answered < len(trims)-3 {
		t.Fatalf("%d of %d answered while batches kept coming", answered, len(trims))
	}
}
