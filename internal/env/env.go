package env

import (
	"encoding/binary"
	"math/rand/v2"
	"time"
)

// Clock is node-local time. Now is monotonic and drives timers and leases.
// Wall is informational only (commit timestamps, retention) and may jump.
type Clock interface {
	Now() time.Duration
	Wall() time.Time
}

// Env is everything nondeterministic a state machine may observe. An Env
// belongs to one actor: Rand is not safe for concurrent use.
type Env interface {
	Clock
	Rand() *rand.Rand
	Buggify(site string) bool
}

func newRand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

// Entropy draws the random part of a ULID.
func Entropy(r *rand.Rand) [10]byte {
	var out [10]byte
	binary.LittleEndian.PutUint64(out[:], r.Uint64())
	binary.LittleEndian.PutUint16(out[8:], uint16(r.Uint64()))
	return out
}

// NewRand wraps src, such as a simulator stream, as a machine's random.
func NewRand(src rand.Source) *rand.Rand { return rand.New(src) }
