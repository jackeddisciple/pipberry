package sim

import (
	"math/rand/v2"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

// MaxDrift bounds a clock's rate error, in parts per million.
const MaxDrift = 100_000

// Clock is one node's hardware clock. It runs at its own rate against
// virtual time; Now is uptime since the last reboot, and Wall adds an offset
// that can jump, as an NTP step or a bad clock would.
type Clock struct {
	s *Scheduler
	// hw(g) = baseL + stretch(g - baseG), continuous across rate changes.
	baseG, baseL time.Duration
	ppm          int64
	boot         time.Duration
	offset       time.Duration
}

func NewClock(s *Scheduler) *Clock {
	return &Clock{s: s, baseG: s.Now()}
}

func stretch(e time.Duration, ppm int64) time.Duration {
	const m = 1_000_000
	return e + (e/m)*time.Duration(ppm) + (e%m)*time.Duration(ppm)/m
}

func (c *Clock) hw() time.Duration { return c.baseL + stretch(c.s.Now()-c.baseG, c.ppm) }

func (c *Clock) Now() time.Duration { return c.hw() - c.boot }

func (c *Clock) Wall() time.Time { return env.Epoch.Add(c.hw() + c.offset) }

// Drift sets the rate error from now on: positive runs fast.
func (c *Clock) Drift(ppm int64) {
	if ppm < -MaxDrift || ppm > MaxDrift {
		panic("sim: clock drift out of range")
	}
	c.baseL, c.baseG, c.ppm = c.hw(), c.s.Now(), ppm
}

func (c *Clock) Rate() int64 { return c.ppm }

// Jump moves the wall clock only.
func (c *Clock) Jump(d time.Duration) { c.offset += d }

// Reboot restarts uptime at zero, as a new process would see it.
func (c *Clock) Reboot() { c.boot = c.hw() }

// GlobalAt is the first virtual time at which Now reaches local, or the
// present if it already has.
func (c *Clock) GlobalAt(local time.Duration) time.Duration {
	d := local + c.boot - c.baseL
	if d <= 0 || local <= c.Now() {
		return c.s.Now()
	}
	rate := time.Duration(1_000_000 + c.ppm)
	e := d/rate*1_000_000 + d%rate*1_000_000/rate
	for stretch(e, c.ppm) < d {
		e++
	}
	for e > 0 && stretch(e-1, c.ppm) >= d {
		e--
	}
	return max(c.baseG+e, c.s.Now())
}

// nodeEnv is the environment a hosted machine sees.
type nodeEnv struct {
	clock   *Clock
	rand    *rand.Rand
	buggify func(string) bool
	plant   env.Plant
}

func (e *nodeEnv) Now() time.Duration { return e.clock.Now() }
func (e *nodeEnv) Wall() time.Time    { return e.clock.Wall() }
func (e *nodeEnv) Rand() *rand.Rand   { return e.rand }

func (e *nodeEnv) Buggify(site string) bool { return e.buggify != nil && e.buggify(site) }

func (e *nodeEnv) Planted(p env.Plant) bool { return p == e.plant }
