package sim

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func advance(s *Scheduler, to time.Duration) {
	s.At(to, func() {})
	s.Run(nil, Limits{Time: to})
}

func TestClockWithoutDriftFollowsVirtualTime(t *testing.T) {
	s := newSched(1)
	c := NewClock(s)
	advance(s, 1500*time.Millisecond)
	if c.Now() != 1500*time.Millisecond || !c.Wall().Equal(env.Epoch.Add(1500*time.Millisecond)) {
		t.Fatalf("now %v wall %v", c.Now(), c.Wall())
	}
}

func TestDriftStretchesAndShrinksLocalTime(t *testing.T) {
	s := newSched(1)
	fast, slow := NewClock(s), NewClock(s)
	fast.Drift(1000)
	slow.Drift(-500)
	advance(s, 10*time.Second)
	if fast.Now() != 10*time.Second+10*time.Millisecond {
		t.Fatalf("fast %v", fast.Now())
	}
	if slow.Now() != 10*time.Second-5*time.Millisecond {
		t.Fatalf("slow %v", slow.Now())
	}
	// A new rate applies from now on; time so far is kept.
	fast.Drift(0)
	advance(s, 20*time.Second)
	if fast.Now() != 20*time.Second+10*time.Millisecond {
		t.Fatalf("fast after reset %v", fast.Now())
	}
}

func TestDriftOutOfRangePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a 20% drift was accepted")
		}
	}()
	NewClock(newSched(1)).Drift(200_000)
}

func TestWallJumpsLeaveMonotonicTimeAlone(t *testing.T) {
	s := newSched(1)
	c := NewClock(s)
	advance(s, time.Second)
	c.Jump(-10 * time.Minute)
	if c.Now() != time.Second {
		t.Fatalf("monotonic moved: %v", c.Now())
	}
	if want := env.Epoch.Add(time.Second - 10*time.Minute); !c.Wall().Equal(want) {
		t.Fatalf("wall %v, want %v", c.Wall(), want)
	}
}

func TestRebootRestartsUptimeButNotTheWallClock(t *testing.T) {
	s := newSched(1)
	c := NewClock(s)
	c.Drift(2000)
	advance(s, time.Minute)
	wall := c.Wall()
	c.Reboot()
	if c.Now() != 0 || !c.Wall().Equal(wall) {
		t.Fatalf("after reboot now %v wall %v, was %v", c.Now(), c.Wall(), wall)
	}
	advance(s, 2*time.Minute)
	if c.Now() != time.Minute+120*time.Millisecond {
		t.Fatalf("uptime %v", c.Now())
	}
}

// A timer fires at the first global instant its node's clock reaches the
// target: never early on the node's clock, whatever the drift.
func TestTimersFollowTheNodeClockAndNeverFireEarly(t *testing.T) {
	r := NewEntropy(3).Stream("t")
	for range 300 {
		s := newSched(r.Uint64())
		p := NewProcess(s, "agent-a")
		p.Drift(int64(r.IntN(200_001) - 100_000))
		after := r.Between(time.Nanosecond, time.Hour)
		var fired, target time.Duration
		s.At(r.Between(0, time.Second), func() {
			target = p.Clock().Now() + after
			p.Timer(after, func() { fired = p.Clock().Now() })
		})
		if r.IntN(2) == 0 {
			s.At(r.Between(0, time.Hour), func() { p.Drift(int64(r.IntN(200_001) - 100_000)) })
		}
		s.Run(nil, Limits{})
		if fired < target {
			t.Fatalf("fired at local %v, before %v", fired, target)
		}
		if fired-target > 2*time.Nanosecond {
			t.Fatalf("fired at local %v, %v after %v", fired, fired-target, target)
		}
	}
}

func TestPausedNodeFiresTimersLateAndInOrder(t *testing.T) {
	s := newSched(1)
	p := NewProcess(s, "agent-a")
	var got []string
	note := func(what string) func() {
		return func() { got = append(got, what+"@"+s.Now().String()) }
	}
	p.Timer(100*time.Millisecond, note("timer"))
	s.At(50*time.Millisecond, p.Pause)
	s.At(200*time.Millisecond, func() { p.Deliver(note("message")) })
	s.At(300*time.Millisecond, p.Resume)
	s.At(400*time.Millisecond, func() { p.Deliver(note("after")) })
	s.Run(nil, Limits{})
	want := []string{"timer@300ms", "message@300ms", "after@400ms"}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	if p.Paused() {
		t.Fatal("still paused")
	}
}

func TestNodeEnvDrawsFromItsOwnStream(t *testing.T) {
	s := newSched(1)
	e := NewEntropy(4)
	p := NewProcess(s, "agent-a")
	a := p.Env(e.Stream("agent-a/rand"), nil)
	b := NewProcess(newSched(1), "agent-a").Env(NewEntropy(4).Stream("agent-a/rand"), nil)
	if a.Rand().Uint64() != b.Rand().Uint64() {
		t.Fatal("same stream, different draws")
	}
	advance(s, time.Second)
	if a.Now() != time.Second || a.Buggify("writer.tiny_batches") {
		t.Fatalf("env now %v", a.Now())
	}
	on := p.Env(e.Stream("x"), func(site string) bool { return site == "hint.fail" })
	if !on.Buggify("hint.fail") || on.Buggify("ckpt.now") {
		t.Fatal("buggify not routed")
	}
}

func TestPausingAgainWhileResumingHoldsTheRest(t *testing.T) {
	s := newSched(1)
	p := NewProcess(s, "agent-a")
	var got []int
	p.Pause()
	p.Deliver(func() { got = append(got, 1); p.Pause(); p.Deliver(func() { got = append(got, 3) }) })
	p.Deliver(func() { got = append(got, 2) })
	p.Resume()
	s.Run(nil, Limits{})
	if len(got) != 1 || !p.Paused() {
		t.Fatalf("got %v paused %v", got, p.Paused())
	}
	p.Resume()
	s.Run(nil, Limits{})
	if len(got) != 3 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("got %v", got)
	}
}
