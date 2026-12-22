package sim

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

// Scheduler is the discrete event loop. It pops the earliest event, moves
// virtual time straight to it and runs it. Events at one instant are
// ordered by a draw from the scheduler's own stream, so equal-time races
// are explored across seeds rather than fixed, then by insertion.
type Scheduler struct {
	now   time.Duration
	heap  []item
	seq   uint64
	fired uint64
	ties  *Stream
}

type item struct {
	at       time.Duration
	tie, seq uint64
	fn       func()
}

func (a *item) before(b *item) bool {
	if a.at != b.at {
		return a.at < b.at
	}
	if a.tie != b.tie {
		return a.tie < b.tie
	}
	return a.seq < b.seq
}

func NewScheduler(ties *Stream) *Scheduler { return &Scheduler{ties: ties} }

// Now is global virtual time. Nodes see it through their own clocks.
func (s *Scheduler) Now() time.Duration { return s.now }

// Wall makes the scheduler the true clock of the simulated store.
func (s *Scheduler) Wall() time.Time { return env.Epoch.Add(s.now) }

func (s *Scheduler) Len() int { return len(s.heap) }

func (s *Scheduler) Fired() uint64 { return s.fired }

// At runs fn at virtual time t, or now if t has passed.
func (s *Scheduler) At(t time.Duration, fn func()) {
	s.seq++
	s.heap = append(s.heap, item{at: max(t, s.now), tie: s.ties.Uint64(), seq: s.seq, fn: fn})
	s.up(len(s.heap) - 1)
}

func (s *Scheduler) After(d time.Duration, fn func()) { s.At(s.now+max(d, 0), fn) }

// Step runs the earliest event. It reports false when none is left.
func (s *Scheduler) Step() bool {
	if len(s.heap) == 0 {
		return false
	}
	it := s.pop()
	s.now = it.at
	s.fired++
	it.fn()
	return true
}

func (s *Scheduler) peek() (time.Duration, bool) {
	if len(s.heap) == 0 {
		return 0, false
	}
	return s.heap[0].at, true
}

// Limits cap a run. Zero means no cap. Cut counts events too, but gives way
// to every other reason to stop.
type Limits struct {
	Events uint64
	Time   time.Duration
	Cut    uint64
}

type Stop uint8

const (
	_ Stop = iota
	Done
	Idle
	EventLimit
	TimeLimit
	Cut
)

func (r Stop) String() string {
	switch r {
	case Done:
		return "done"
	case Idle:
		return "idle"
	case EventLimit:
		return "event_limit"
	case TimeLimit:
		return "time_limit"
	case Cut:
		return "cut"
	default:
		return "invalid"
	}
}

// Run steps until done reports true, nothing is left, or a limit would be
// passed. done is checked before every event; nil never stops.
func (s *Scheduler) Run(done func() bool, lim Limits) Stop {
	for {
		if done != nil && done() {
			return Done
		}
		at, ok := s.peek()
		switch {
		case !ok:
			return Idle
		case lim.Events > 0 && s.fired >= lim.Events:
			return EventLimit
		case lim.Time > 0 && at > lim.Time:
			return TimeLimit
		case lim.Cut > 0 && s.fired >= lim.Cut:
			return Cut
		}
		s.Step()
	}
}

func (s *Scheduler) up(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !s.heap[i].before(&s.heap[p]) {
			return
		}
		s.heap[i], s.heap[p] = s.heap[p], s.heap[i]
		i = p
	}
}

func (s *Scheduler) pop() item {
	h := s.heap
	top := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h[last] = item{}
	h = h[:last]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < len(h) && h[l].before(&h[m]) {
			m = l
		}
		if r < len(h) && h[r].before(&h[m]) {
			m = r
		}
		if m == i {
			break
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
	s.heap = h
	return top
}
