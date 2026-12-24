package env

import (
	crand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"
	"time"
)

// System is the production environment: real clocks, a randomly seeded
// stream and no buggify.
type System struct {
	start time.Time
	rand  *rand.Rand
}

func NewSystem() *System {
	var seed [8]byte
	_, _ = crand.Read(seed[:]) // never fails on supported platforms
	return &System{start: time.Now(), rand: newRand(binary.LittleEndian.Uint64(seed[:]))}
}

// Fork is an environment on the same clock with a random stream of its own.
func (s *System) Fork() *System {
	f := NewSystem()
	f.start = s.start
	return f
}

// Now uses the monotonic reading captured in start, so wall clock jumps
// never move it.
func (s *System) Now() time.Duration { return time.Since(s.start) }

func (s *System) Wall() time.Time { return time.Now() }

func (s *System) Rand() *rand.Rand { return s.rand }

func (s *System) Buggify(string) bool { return false }
