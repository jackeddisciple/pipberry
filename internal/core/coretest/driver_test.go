package coretest

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func newDriver(seed uint64) *Driver {
	clock := env.NewManual(seed)
	return New(memory.New(memory.Config{Clock: clock, Seed: seed}), clock, seed)
}

// relay writes toy/1..n one after another, reading each back and pausing
// 10ms between them, then answers every request that waited.
type relay struct {
	prefix  string
	ids     core.IDs
	n, at   int
	pending map[uint64]string
	waiting []core.ClientRef
	done    bool
}

func (r *relay) put() []core.Effect {
	r.at++
	id := r.ids.Next()
	r.pending[id] = "put"
	return []core.Effect{core.StorePut{ID: id, Key: fmt.Sprintf("%stoy/%d", r.prefix, r.at), Body: fmt.Appendf(nil, "v%d", r.at)}}
}

func (r *relay) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Start:
		return r.put()
	case core.Request:
		if r.done {
			return []core.Effect{core.Reply{To: ev.From, Body: r.at}}
		}
		r.waiting = append(r.waiting, ev.From)
	case core.StoreResult:
		kind := r.pending[ev.ID]
		delete(r.pending, ev.ID)
		switch {
		case kind == "put" && ev.Outcome == store.OK:
			id := r.ids.Next()
			r.pending[id] = "get"
			return []core.Effect{core.StoreGet{ID: id, Key: fmt.Sprintf("%stoy/%d", r.prefix, r.at)}}
		case kind == "get" && ev.Outcome == store.OK:
			id := r.ids.Next()
			r.pending[id] = "timer"
			return []core.Effect{core.SetTimer{ID: id, After: 10 * time.Millisecond}}
		}
	case core.TimerFired:
		if r.pending[ev.ID] != "timer" {
			return nil
		}
		delete(r.pending, ev.ID)
		if r.at < r.n {
			return r.put()
		}
		r.done = true
		var out []core.Effect
		for _, c := range r.waiting {
			out = append(out, core.Reply{To: c, Body: r.at})
		}
		r.waiting = nil
		return out
	}
	return nil
}

func TestRelayRunsToCompletionOnVirtualTime(t *testing.T) {
	d := newDriver(1)
	d.Add("relay", &relay{n: 5, pending: map[uint64]string{}}, 1)
	d.Start("relay")
	ref := d.Call("relay", nil)
	if !d.RunUntilIdle(time.Minute) {
		t.Fatal("did not go idle")
	}
	if got, ok := d.Reply(ref); !ok || got != 5 {
		t.Fatalf("reply %v %v", got, ok)
	}
	if d.Clock().Now() != 50*time.Millisecond {
		t.Fatalf("clock at %v, want five 10ms pauses", d.Clock().Now())
	}
	if d.Outstanding() != 0 || d.Queued() != 0 || d.Timers() != 0 {
		t.Fatal("work left over")
	}
	if snap := d.Store().(*memory.Store).Snapshot(); len(snap) != 5 || string(snap["toy/5"]) != "v5" {
		t.Fatalf("store holds %v", snap)
	}
}

// fanout issues k reads in one Handle call and replies with the order in
// which their results arrived.
type fanout struct {
	ids   core.IDs
	k     int
	order []uint64
	from  core.ClientRef
}

func (f *fanout) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Request:
		f.from = ev.From
		out := make([]core.Effect, f.k)
		for i := range out {
			out[i] = core.StoreGet{ID: f.ids.Next(), Key: fmt.Sprintf("k/%d", i)}
		}
		return out
	case core.StoreResult:
		if ev.Outcome != store.NotFound {
			panic("expected not found")
		}
		f.order = append(f.order, ev.ID)
		if len(f.order) == f.k {
			return []core.Effect{core.Reply{To: f.from, Body: slices.Clone(f.order)}}
		}
	}
	return nil
}

func completionOrder(seed uint64, shuffle bool) []uint64 {
	d := newDriver(seed)
	d.Shuffle = shuffle
	d.Add("f", &fanout{k: 16}, 7)
	ref := d.Call("f", nil)
	d.Settle()
	got, _ := d.Reply(ref)
	return got.([]uint64)
}

func TestCompletionOrderIsFIFOOrSeededShuffle(t *testing.T) {
	fifo := completionOrder(1, false)
	if !slices.IsSorted(fifo) || len(fifo) != 16 {
		t.Fatalf("fifo order %v", fifo)
	}
	if a, b := completionOrder(3, true), completionOrder(3, true); !slices.Equal(a, b) {
		t.Fatalf("same seed, different orders: %v %v", a, b)
	}
	differs := false
	for seed := uint64(1); seed < 20 && !differs; seed++ {
		differs = !slices.IsSorted(completionOrder(seed, true))
	}
	if !differs {
		t.Fatal("shuffle never reordered completions")
	}
}

type timers struct{ fired []uint64 }

func (m *timers) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Start:
		return []core.Effect{
			core.SetTimer{ID: 30, After: 30 * time.Millisecond},
			core.SetTimer{ID: 10, After: 10 * time.Millisecond},
			core.SetTimer{ID: 20, After: 20 * time.Millisecond},
			core.SetTimer{ID: 11, After: 10 * time.Millisecond},
		}
	case core.TimerFired:
		m.fired = append(m.fired, ev.ID)
	}
	return nil
}

func TestTimersFireInTimeOrderAndNeverEarly(t *testing.T) {
	d := newDriver(1)
	m := &timers{}
	d.Add("t", m, 1)
	d.Start("t")
	d.Advance(9 * time.Millisecond)
	if len(m.fired) != 0 {
		t.Fatalf("fired early: %v", m.fired)
	}
	d.Advance(6 * time.Millisecond)
	if !slices.Equal(m.fired, []uint64{10, 11}) || d.Clock().Now() != 15*time.Millisecond {
		t.Fatalf("fired %v at %v", m.fired, d.Clock().Now())
	}
	d.Advance(time.Second)
	if !slices.Equal(m.fired, []uint64{10, 11, 20, 30}) {
		t.Fatalf("fired %v", m.fired)
	}
}

type replier struct{ times int }

func (m *replier) Handle(ev core.Event, _ env.Env) []core.Effect {
	req, ok := ev.(core.Request)
	if !ok {
		return nil
	}
	out := make([]core.Effect, m.times)
	for i := range out {
		out[i] = core.Reply{To: req.From}
	}
	return out
}

func mustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", name)
		}
	}()
	f()
}

func TestEveryRequestGetsExactlyOneReply(t *testing.T) {
	mustPanic(t, "double reply", func() {
		d := newDriver(1)
		d.Add("m", &replier{times: 2}, 1)
		d.Call("m", nil)
	})
	d := newDriver(1)
	d.Add("silent", &replier{}, 1)
	d.Call("silent", nil)
	if d.Outstanding() != 1 {
		t.Fatal("an unanswered request was not counted")
	}
	mustPanic(t, "reply to a stranger", func() {
		d := newDriver(1)
		d.Add("m", core.Machine(&stranger{}), 1)
		d.Start("m")
	})
}

type stranger struct{}

func (stranger) Handle(core.Event, env.Env) []core.Effect {
	return []core.Effect{core.Reply{To: 42}}
}

func TestInterceptAnswersInPlaceOfTheStore(t *testing.T) {
	d := newDriver(1)
	d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); ok {
			return store.Result{Outcome: store.PreconditionFailed, Status: 412}, true
		}
		return store.Result{}, false
	}
	var got []core.StoreResult
	m := machineFunc(func(ev core.Event) []core.Effect {
		switch ev := ev.(type) {
		case core.Start:
			return []core.Effect{core.StorePut{ID: 1, Key: "a", Body: []byte("x")}, core.StoreGet{ID: 2, Key: "a"}}
		case core.StoreResult:
			got = append(got, ev)
		}
		return nil
	})
	d.Add("m", m, 1)
	d.Start("m")
	d.Settle()
	want := []core.StoreResult{{ID: 1, Outcome: store.PreconditionFailed}, {ID: 2, Outcome: store.NotFound}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("(-want +got):\n%s", diff)
	}
	if d.Store().(*memory.Store).Len() != 0 {
		t.Fatal("an intercepted put reached the store")
	}
}

type machineFunc func(core.Event) []core.Effect

func (f machineFunc) Handle(ev core.Event, _ env.Env) []core.Effect { return f(ev) }

func TestSameSeedGivesTheSameLog(t *testing.T) {
	run := func() []Entry {
		d := newDriver(9)
		d.Record, d.Shuffle = true, true
		d.Add("relay", &relay{n: 3, pending: map[uint64]string{}}, 1)
		d.Add("f", &fanout{k: 8}, 2)
		d.Start("relay")
		d.Call("f", nil)
		d.RunUntilIdle(time.Minute)
		return d.Log()
	}
	a, b := run(), run()
	if len(a) < 10 {
		t.Fatalf("log too short: %d entries", len(a))
	}
	if diff := cmp.Diff(a, b, cmp.AllowUnexported(store.Condition{})); diff != "" {
		t.Fatalf("logs differ (-first +second):\n%s", diff)
	}
}

func TestEachNodeHasItsOwnRandomStream(t *testing.T) {
	d := newDriver(1)
	d.Add("a", &replier{}, 1)
	d.Add("b", &replier{}, 2)
	mustPanic(t, "duplicate node", func() { d.Add("a", &replier{}, 3) })
	ea, eb := d.nodes["a"].env, d.nodes["b"].env
	if ea.Rand().Uint64() == eb.Rand().Uint64() {
		t.Fatal("nodes share a stream")
	}
	d.Clock().Advance(time.Second)
	if ea.Now() != time.Second || eb.Now() != time.Second || ea.Wall() != eb.Wall() {
		t.Fatal("nodes do not share the clock")
	}
}

func TestAlertsAreKeptWithTheirNodeAndAskForNothing(t *testing.T) {
	d := newDriver(1)
	alert := core.Alert{Code: core.AlertImpossible, Reason: "slot 2", Objects: []core.Object{{Key: "k", Body: []byte("v")}}}
	d.Add("w", machineFunc(func(ev core.Event) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{alert, core.Reply{To: req.From, Body: 1}}
		}
		return nil
	}), 1)
	d.Call("w", nil)
	if d.Queued() != 0 || d.Timers() != 0 {
		t.Fatal("an alert queued work")
	}
	if diff := cmp.Diff([]NodeAlert{{Node: "w", Alert: alert}}, d.Alerts()); diff != "" {
		t.Fatalf("alerts (-want +got):\n%s", diff)
	}
}

func TestACrashKeepsSentWritesAndDropsEverythingElse(t *testing.T) {
	d := newDriver(1)
	var seen []core.Event
	d.Add("w", machineFunc(func(ev core.Event) []core.Effect {
		seen = append(seen, ev)
		if _, ok := ev.(core.Start); ok {
			return []core.Effect{
				core.StorePut{ID: 1, Key: "sent", Body: []byte("a"), Cond: store.IfAbsent()},
				core.StorePut{ID: 2, Key: "unsent", Body: []byte("b"), Cond: store.IfAbsent()},
				core.SetTimer{ID: 3, After: time.Second},
			}
		}
		return nil
	}), 1)
	d.Start("w")
	ref := d.Call("w", "hello")
	lost := d.Crash("w", func(eff core.Effect) bool { return eff.(core.StorePut).Key == "sent" })
	if diff := cmp.Diff([]core.ClientRef{ref}, lost); diff != "" {
		t.Fatalf("lost calls:\n%s", diff)
	}
	if d.Outstanding() != 0 || d.Timers() != 0 {
		t.Fatalf("%d calls open, %d timers left", d.Outstanding(), d.Timers())
	}

	var reborn []core.Event
	d.Add("w", machineFunc(func(ev core.Event) []core.Effect { reborn = append(reborn, ev); return nil }), 2)
	if !d.RunUntilIdle(time.Minute) {
		t.Fatal("not idle")
	}
	snap := d.Store().(*memory.Store).Snapshot()
	if string(snap["sent"]) != "a" || snap["unsent"] != nil {
		t.Fatalf("store holds %v", snap)
	}
	if len(seen) != 2 || len(reborn) != 0 {
		t.Fatalf("the dead machine saw %d events after Start and Request, the new one %d", len(seen), len(reborn))
	}
}

// A paused machine sends nothing, hears nothing and fires no timer until it
// resumes, while others keep running; its overdue timers then fire late.
func TestPauseFreezesOneMachine(t *testing.T) {
	d := newDriver(5)
	frozen, running := &relay{prefix: "f/", n: 3, pending: map[uint64]string{}}, &relay{prefix: "r/", n: 3, pending: map[uint64]string{}}
	d.Add("frozen", frozen, 1)
	d.Add("running", running, 2)
	d.Pause("frozen")
	d.Start("frozen")
	d.Start("running")
	ref := d.Call("frozen", "wait")
	if !d.Paused("frozen") || frozen.at != 0 {
		t.Fatalf("a paused machine handled events: at %d", frozen.at)
	}
	d.Advance(time.Second)
	if !running.done || frozen.at != 0 {
		t.Fatalf("running done %v, frozen at %d", running.done, frozen.at)
	}
	d.Resume("frozen")
	d.Step()
	d.Step()
	d.Pause("frozen")
	d.Advance(time.Second)
	if frozen.done || len(frozen.pending) != 1 || d.Timers() != 1 {
		t.Fatalf("frozen relay moved while paused: %+v", frozen)
	}
	before := d.Clock().Now()
	d.Resume("frozen")
	d.Resume("frozen")
	if !d.RunUntilIdle(time.Minute) || !frozen.done {
		t.Fatalf("resumed relay did not finish: %+v", frozen)
	}
	if got, ok := d.Reply(ref); !ok || got != 3 {
		t.Fatalf("reply %v %v", got, ok)
	}
	if d.Clock().Now()-before != 20*time.Millisecond {
		t.Fatalf("an overdue timer must fire at once on resume: took %v", d.Clock().Now()-before)
	}
	d.Pause("frozen")
	d.Crash("frozen", func(core.Effect) bool { return false })
	if d.Paused("frozen") {
		t.Fatal("a crashed machine stays paused")
	}
}

// curious passes every request on to "oracle" and replies with the answer.
type curious struct {
	ids     core.IDs
	waiting map[uint64]core.ClientRef
	heard   []any
}

func (c *curious) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Request:
		id := c.ids.Next()
		c.waiting[id] = ev.From
		return []core.Effect{core.Ask{ID: id, Body: ev.Body}}
	case core.Answer:
		c.heard = append(c.heard, ev.Body)
		return []core.Effect{core.Reply{To: c.waiting[ev.ID], Body: ev.Body}}
	}
	return nil
}

// oracle doubles what it is asked.
type oracle struct{ asked []any }

func (o *oracle) Handle(ev core.Event, _ env.Env) []core.Effect {
	if r, ok := ev.(core.Request); ok {
		o.asked = append(o.asked, r.Body)
		return []core.Effect{core.Reply{To: r.From, Body: 2 * r.Body.(int)}}
	}
	return nil
}

func TestMachinesAskEachOther(t *testing.T) {
	d := newDriver(1)
	d.Route = func(any) string { return "oracle" }
	who, what := &curious{waiting: map[uint64]core.ClientRef{}}, &oracle{}
	d.Add("curious", who, 1)
	call := func(n int) core.ClientRef { return d.Call("curious", n) }
	replied := func(ref core.ClientRef, want any) {
		t.Helper()
		if got, ok := d.Reply(ref); ok != (want != nil) || got != want {
			t.Errorf("replied %v %v, want %v", got, ok, want)
		}
	}

	nobody := call(1)
	d.Settle()
	replied(nobody, nil)

	d.Add("oracle", what, 2)
	ok := call(2)
	if d.Queued() != 1 || len(d.Pending()) != 0 || len(what.asked) != 0 {
		t.Fatalf("%d queued, %d of them store effects, asked %v already", d.Queued(), len(d.Pending()), what.asked)
	}
	d.Settle()
	replied(ok, 4)

	d.Pause("oracle")
	late := call(3)
	d.Settle()
	replied(late, nil)
	d.Resume("oracle")
	d.Settle()
	replied(late, 6)

	// The question dies with whoever should answer it. A new machine under
	// that name has not heard it.
	lost := call(4)
	if refs := d.Crash("oracle", func(core.Effect) bool { return true }); len(refs) != 0 {
		t.Errorf("clients %v lost, but the oracle has none of its own", refs)
	}
	d.Add("oracle", what, 3)
	d.Settle()
	replied(lost, nil)

	// An answer that comes after the asker died goes nowhere.
	gone := call(5)
	d.Step()
	if refs := d.Crash("curious", func(core.Effect) bool { return true }); !slices.Contains(refs, gone) || !slices.Contains(refs, lost) {
		t.Errorf("clients %v lost, want %d and %d among them", refs, lost, gone)
	}
	again := &curious{waiting: map[uint64]core.ClientRef{}}
	d.Add("curious", again, 4)
	d.Settle()
	if want := []any{2, 3, 5}; !slices.Equal(what.asked, want) || len(again.heard) != 0 {
		t.Errorf("asked %v, want %v; the new machine heard %v", what.asked, want, again.heard)
	}
	if d.Queued() != 0 {
		t.Errorf("%d left in the queue", d.Queued())
	}
}
