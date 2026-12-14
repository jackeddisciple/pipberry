package sim

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func newSched(seed uint64) *Scheduler {
	return NewScheduler(NewEntropy(seed).Stream("sched/ties"))
}

func TestEventsFireInTimeOrderAndTimeJumps(t *testing.T) {
	s := newSched(1)
	var got []string
	at := func(d time.Duration, name string) {
		s.At(d, func() { got = append(got, fmt.Sprintf("%s@%v", name, s.Now())) })
	}
	at(3*time.Minute, "c")
	at(time.Millisecond, "a")
	at(2*time.Second, "b")
	if s.Len() != 3 {
		t.Fatalf("len %d", s.Len())
	}
	for s.Step() {
	}
	if want := "a@1ms b@2s c@3m0s"; strings.Join(got, " ") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
	if s.Fired() != 3 || s.Len() != 0 {
		t.Fatalf("fired %d left %d", s.Fired(), s.Len())
	}
}

func TestEventsScheduledFromEventsAndInThePast(t *testing.T) {
	s := newSched(1)
	var got []time.Duration
	s.After(time.Second, func() {
		got = append(got, s.Now())
		s.After(time.Second, func() { got = append(got, s.Now()) })
		s.At(0, func() { got = append(got, s.Now()) })
	})
	for s.Step() {
	}
	if len(got) != 3 || got[0] != time.Second || got[1] != time.Second || got[2] != 2*time.Second {
		t.Fatalf("got %v", got)
	}
}

func order(seed uint64) string {
	s := newSched(seed)
	var b strings.Builder
	for i := range 6 {
		s.At(time.Second, func() { fmt.Fprint(&b, i) })
	}
	for s.Step() {
	}
	return b.String()
}

// Ties at one instant are broken by the scheduler's stream: a seed always
// picks the same order, and seeds explore different ones.
func TestEqualTimeRacesAreSeededNotFixed(t *testing.T) {
	seen := map[string]bool{}
	for seed := range uint64(50) {
		o := order(seed)
		if o != order(seed) {
			t.Fatalf("seed %d ordered ties two ways", seed)
		}
		seen[o] = true
	}
	if len(seen) < 10 {
		t.Fatalf("50 seeds explored only %d orders of 6 ties", len(seen))
	}
}

func TestRunStopsForEachReason(t *testing.T) {
	tick := func(s *Scheduler, every time.Duration) {
		var f func()
		f = func() { s.After(every, f) }
		s.After(every, f)
	}

	s := newSched(1)
	n := 0
	s.After(time.Second, func() { n++ })
	if r := s.Run(nil, Limits{}); r != Idle || n != 1 {
		t.Fatalf("idle: %v %d", r, n)
	}

	s = newSched(1)
	tick(s, time.Millisecond)
	if r := s.Run(func() bool { return s.Now() >= 50*time.Millisecond }, Limits{}); r != Done || s.Now() != 50*time.Millisecond {
		t.Fatalf("done: %v at %v", r, s.Now())
	}

	s = newSched(1)
	tick(s, time.Millisecond)
	if r := s.Run(nil, Limits{Events: 100}); r != EventLimit || s.Fired() != 100 {
		t.Fatalf("events: %v %d", r, s.Fired())
	}

	s = newSched(1)
	tick(s, time.Millisecond)
	if r := s.Run(nil, Limits{Time: time.Second}); r != TimeLimit || s.Now() > time.Second {
		t.Fatalf("time: %v at %v", r, s.Now())
	}
	if r := s.Run(nil, Limits{Time: time.Second}); r != TimeLimit {
		t.Fatalf("a limit already reached: %v", r)
	}
}

func TestSchedulerIsTheGlobalClock(t *testing.T) {
	s := newSched(1)
	var c env.Clock = s
	s.After(90*time.Second, func() {})
	s.Step()
	if c.Now() != 90*time.Second || !c.Wall().Equal(env.Epoch.Add(90*time.Second)) {
		t.Fatalf("now %v wall %v", c.Now(), c.Wall())
	}
}

func TestTraceHashCoversEveryField(t *testing.T) {
	run := func(mut func(*Scheduler, *Trace)) string {
		s := newSched(1)
		tr := NewTrace(s, false)
		s.After(time.Millisecond, func() {
			tr.Line("agent-a", "put").S("key", "cg/x/log/1").U("id", 7).D("after", time.Second).Q("why", "a b").End()
			mut(s, tr)
		})
		for s.Step() {
		}
		return tr.Sum()
	}
	base := run(func(*Scheduler, *Trace) {})
	if base != run(func(*Scheduler, *Trace) {}) {
		t.Fatal("same lines, different hash")
	}
	variants := []func(*Scheduler, *Trace){
		func(_ *Scheduler, tr *Trace) { tr.Line("agent-a", "get").End() },
		func(s *Scheduler, tr *Trace) {
			s.After(time.Nanosecond, func() { tr.Line("agent-a", "get").End() })
		},
		func(_ *Scheduler, tr *Trace) { tr.Line("agent-b", "get").End() },
		func(_ *Scheduler, tr *Trace) { tr.Line("agent-a", "get").U("id", 1).End() },
	}
	seen := map[string]bool{base: true}
	for i, v := range variants {
		h := run(v)
		if seen[h] {
			t.Fatalf("variant %d collides", i)
		}
		seen[h] = true
	}
}

func TestTraceKeepsTextOnRequest(t *testing.T) {
	s := newSched(1)
	tr := NewTrace(s, true)
	s.After(1500*time.Microsecond, func() {
		tr.Line("store", "apply").S("op", "put").Q("reason", `say "hi"`).End()
	})
	s.Step()
	tr.Line("client-1", "ack").U("seq", 3).End()
	want := "1500000 store apply op=put reason=\"say \\\"hi\\\"\"\n1500000 client-1 ack seq=3\n"
	if tr.Text() != want || tr.Lines() != 2 {
		t.Fatalf("text %q lines %d", tr.Text(), tr.Lines())
	}
	quiet := NewTrace(s, false)
	quiet.Line("x", "y").End()
	if quiet.Text() != "" || quiet.Lines() != 1 {
		t.Fatal("kept text when told not to")
	}
}
