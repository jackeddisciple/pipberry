package sim

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
)

// Process is a simulated OS process: a clock, the events it is handed, and
// the timers it set. A paused process holds what it is handed until it
// resumes, so its timers fire late.
type Process struct {
	name   string
	s      *Scheduler
	clock  *Clock
	inc    uint64
	down   bool
	paused bool
	held   []func()
	timers map[uint64]*timer
	tids   uint64
}

type timer struct {
	target time.Duration
	ver    uint64
	fn     func()
}

func NewProcess(s *Scheduler, name string) *Process {
	return &Process{name: name, s: s, clock: NewClock(s), inc: 1, timers: map[uint64]*timer{}}
}

func (p *Process) Name() string        { return p.name }
func (p *Process) Clock() *Clock       { return p.clock }
func (p *Process) Incarnation() uint64 { return p.inc }
func (p *Process) Up() bool            { return !p.down }
func (p *Process) Paused() bool        { return p.paused }

// Env is the environment of a machine this process hosts.
func (p *Process) Env(rand *Stream, buggify func(string) bool) env.Env {
	return &nodeEnv{clock: p.clock, rand: env.NewRand(rand), buggify: buggify}
}

// Deliver runs fn as this process: at once if it is running, at Resume if
// it is paused, and never if it is down.
func (p *Process) Deliver(fn func()) {
	switch {
	case p.down:
	case p.paused:
		p.held = append(p.held, fn)
	default:
		fn()
	}
}

// Timer delivers fn once the process clock has advanced by after. It never
// fires early on that clock, and dies with the incarnation that set it.
func (p *Process) Timer(after time.Duration, fn func()) {
	p.tids++
	t := &timer{target: p.clock.Now() + max(after, 0), fn: fn}
	p.timers[p.tids] = t
	p.arm(p.tids, t)
}

func (p *Process) arm(id uint64, t *timer) {
	ver, inc := t.ver, p.inc
	p.s.At(p.clock.GlobalAt(t.target), func() {
		if p.inc != inc || t.ver != ver || p.timers[id] != t {
			return
		}
		if p.clock.Now() < t.target {
			p.arm(id, t)
			return
		}
		delete(p.timers, id)
		p.Deliver(t.fn)
	})
}

// Drift changes the clock's rate and moves every pending timer to the
// instant the new rate reaches it.
func (p *Process) Drift(ppm int64) {
	p.clock.Drift(ppm)
	for _, id := range core.SortedKeys(p.timers) {
		t := p.timers[id]
		t.ver++
		p.arm(id, t)
	}
}

func (p *Process) Pause() { p.paused = true }

// Resume hands over what was held, in order.
func (p *Process) Resume() {
	if !p.paused {
		return
	}
	p.paused = false
	held := p.held
	p.held = nil
	for i, fn := range held {
		if p.down {
			return
		}
		if p.paused {
			p.held = append(append([]func(){}, held[i:]...), p.held...)
			return
		}
		fn()
	}
}
