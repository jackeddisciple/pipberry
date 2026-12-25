package writer

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// attempts collects the commits each writer tells its host of from now on.
func attempts(c *cluster) map[string][]Attempt {
	out := map[string][]Attempt{}
	c.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if t, ok := eff.(core.Tell); ok {
				if a, ok := t.Body.(Attempt); ok {
					out[e.Node] = append(out[e.Node], a)
				}
			}
		}
	}
	return out
}

// Each stage takes a time of its own here, so none can pass for another.
func TestAnAttemptSaysWhenEachStageWasOver(t *testing.T) {
	s := newStepper(t, testConfig())
	s.started()
	s.env.Advance(time.Second)
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	s.env.Advance(4 * time.Millisecond)
	s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)})
	s.env.Advance(6 * time.Millisecond)
	seg := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	s.env.Advance(20 * time.Millisecond)
	put := one[core.StorePut](t, s.send(core.StoreResult{ID: seg.ID, Outcome: store.OK}))
	s.env.Advance(300 * time.Millisecond)
	again := one[core.SetTimer](t, s.send(core.StoreResult{ID: put.ID, Outcome: store.Ambiguous}))
	s.env.Advance(again.After)
	second := one[core.StorePut](t, s.send(core.TimerFired{ID: again.ID}))
	read := one[core.StoreGet](t, s.send(core.StoreResult{ID: second.ID, Outcome: store.PreconditionFailed}))
	s.env.Advance(5 * time.Millisecond)
	got := replies(s.send(core.StoreResult{ID: read.ID, Outcome: store.OK, Body: put.Body}))

	rec, err := format.DecodeCommit(put.Body)
	if err != nil {
		t.Fatal(err)
	}
	sealed := time.Second + 10*time.Millisecond
	want := &Attempt{
		CG: "orders.g0", Kind: format.KindAppend, Gen: 2, Epoch: 1, ID: rec.Writer.Attempt, Segment: seg.Key,
		Outcome: ReadBackOurs, Creates: 2, Requests: 2,
		Sealed: sealed, Stored: sealed + 20*time.Millisecond, Sent: sealed + 20*time.Millisecond,
		ReadBack: sealed + 320*time.Millisecond + again.After, Decided: sealed + 325*time.Millisecond + again.After,
	}
	for from, accepted := range map[core.ClientRef]time.Duration{1: time.Second, 2: time.Second + 4*time.Millisecond} {
		r := got[from]
		if r.Code != core.Committed || r.Accepted != accepted {
			t.Fatalf("client %d got %+v", from, r)
		}
		if diff := cmp.Diff(want, r.Attempt); diff != "" {
			t.Fatalf("attempt (-want +got):\n%s", diff)
		}
	}
}

func TestAnInlineAttemptHasNoSegment(t *testing.T) {
	c := newCluster(t, 61)
	c.add("w", inlineConfig(), nil)
	r := c.produce("w", produce(prodA, 0, 1))
	if a := r.Attempt; a == nil || a.Segment != "" || a.Stored != a.Sealed || a.Outcome != Committed || a.Creates != 1 || a.ReadBack != 0 {
		t.Fatalf("%+v", a)
	}
}

func TestARefusedBatchHasNoAttempt(t *testing.T) {
	c := newCluster(t, 65)
	c.add("w", testConfig(), nil)
	p := produce(prodA, 0, 1)
	p.Topic = "nope"
	if r := c.produce("w", p); r.Code != core.TopicNotFound || r.Attempt != nil {
		t.Fatalf("%+v", r)
	}
}

// The chain decides an uncertain slot later on, so its attempt has a second
// outcome under the same ID.
func TestAnUncertainAttemptIsToldAgainOnceDecided(t *testing.T) {
	c := newCluster(t, 62)
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	got := attempts(c)
	c.store.Inject(memory.Rule{Op: store.OpPut, Key: format.LogKey("orders.g0", 2), Until: 2 * time.Minute, Fault: memory.Fault{Mask: store.Transient}})
	if r, _ := c.await(c.d.Call("w", produce(prodA, 0, 2)), 10*time.Millisecond); r.Code != core.UnknownResult || r.Attempt == nil {
		t.Fatalf("%+v", r)
	}
	for ph := c.phaseAfter(w); ph != "serving"; ph = c.phaseAfter(w) {
		if c.clock.Now() > 10*time.Minute {
			t.Fatalf("still %s", ph)
		}
	}
	tries := got["w"]
	if len(tries) != 2 || tries[0].Outcome != Uncertain || tries[1].Outcome != ReadBackOurs || tries[0].ID != tries[1].ID || tries[1].Decided <= tries[0].Decided {
		t.Fatalf("told of %+v", tries)
	}
}

func TestRecordsWithoutABatchAreAttemptsToo(t *testing.T) {
	c := newCluster(t, 63)
	got := attempts(c)
	c.recoverWriter("a", agentConfig("agent-a"))
	c.d.RunUntilIdle(time.Minute)
	c.produce("a", produce(prodA, 0, 3))
	if r := c.call("a", Trim{Topic: p0.Topic, Partition: p0.Partition, Before: 1}).(TrimResult); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	c.produce("a", produce(prodA, 1, 1))
	if r := c.call("b", HandOff{Successor: "agent-a", Force: true}).(OwnershipResult); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	if r := c.takeOver("a"); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	type told struct {
		Kind    format.Kind
		Gen     uint64
		Reason  format.ChangeReason
		Outcome Outcome
	}
	short := map[string][]told{}
	for who, as := range got {
		for _, a := range as {
			short[who] = append(short[who], told{a.Kind, a.Gen, a.Reason, a.Outcome})
		}
	}
	want := map[string][]told{
		"a": {
			{format.KindGenesis, 1, "", Committed}, {format.KindAppend, 2, "", Committed}, {format.KindTrim, 3, "", Committed},
			{format.KindAppend, 4, "", Fenced}, {format.KindEpochChange, 6, format.ReasonHandoff, Committed},
		},
		"b": {{format.KindEpochChange, 4, format.ReasonTakeover, Committed}, {format.KindSeal, 5, "", Committed}},
	}
	if diff := cmp.Diff(want, short); diff != "" {
		t.Fatalf("told (-want +got):\n%s", diff)
	}
}

// A host shows operators what a writer is at, so it hears of every change.
func TestTheWriterTellsItsHostWhereItIsAt(t *testing.T) {
	c := newCluster(t, 64)
	var got []Standing
	c.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if t, ok := eff.(core.Tell); ok {
				if s, ok := t.Body.(Standing); ok {
					got = append(got, s)
				}
			}
		}
	}
	w := c.recoverWriter("a", agentConfig("agent-a"))
	c.d.RunUntilIdle(time.Second)
	c.store.Inject(memory.Rule{Op: store.OpPut, Key: format.LogKey("orders.g0", 2), Until: 2 * time.Minute, Fault: memory.Fault{Reject: store.Transient}})
	c.await(c.d.Call("a", produce(prodA, 0, 1)), 10*time.Millisecond)
	for ph := c.phaseAfter(w); ph != "serving"; ph = c.phaseAfter(w) {
		if c.clock.Now() > 10*time.Minute {
			t.Fatalf("still %s", ph)
		}
	}
	last := Standing{}
	var phases []string
	for _, s := range got {
		if s == last {
			t.Fatalf("told twice of %+v", s)
		}
		if s.Phase != last.Phase {
			phases = append(phases, s.Phase)
		}
		last = s
	}
	if first := phases[0]; first != "recovering" && first != "bootstrapping" {
		t.Errorf("began %s", first)
	}
	if last != (Standing{CG: "orders.g0", Phase: "serving", Epoch: 1, Head: 2}) {
		t.Errorf("ended at %+v", last)
	}
	if i := len(phases) - 3; i < 0 || phases[i] != "uncertain" && phases[i] != "recovering" {
		t.Errorf("went through %v", phases)
	}
}
