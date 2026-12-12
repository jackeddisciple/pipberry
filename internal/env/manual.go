package env

import (
	"math/rand/v2"
	"sync"
	"time"
)

// Epoch is the wall time of a Manual clock at Now() == 0.
var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Manual is a deterministic Env whose time moves only when told to. The
// clock and buggify switches are safe for concurrent use.
type Manual struct {
	mu      sync.Mutex
	now     time.Duration
	skew    time.Duration
	rand    *rand.Rand
	buggify map[string]bool
}

func NewManual(seed uint64) *Manual {
	return &Manual{rand: newRand(seed), buggify: map[string]bool{}}
}

func (m *Manual) Now() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *Manual) Wall() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Epoch.Add(m.now + m.skew)
}

// Advance moves both clocks forward. Monotonic time never goes back.
func (m *Manual) Advance(d time.Duration) {
	if d < 0 {
		panic("env: negative advance")
	}
	m.mu.Lock()
	m.now += d
	m.mu.Unlock()
}

// Jump shifts the wall clock only, as an NTP step or a bad clock would.
func (m *Manual) Jump(d time.Duration) {
	m.mu.Lock()
	m.skew += d
	m.mu.Unlock()
}

func (m *Manual) Rand() *rand.Rand { return m.rand }

func (m *Manual) Buggify(site string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buggify[site]
}

func (m *Manual) SetBuggify(site string, on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if on {
		m.buggify[site] = true
	} else {
		delete(m.buggify, site)
	}
}
