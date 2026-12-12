package clean

import (
	"math/rand/v2"
	"time"
)

type Env interface {
	Now() time.Duration
	Wall() time.Time
	Rand() *rand.Rand
}

func Allowed(e Env) (time.Duration, int, string) {
	deadline := e.Now() + 50*time.Millisecond
	r := e.Rand()
	n := r.IntN(10)
	r.Shuffle(3, func(int, int) {})
	stamp := e.Wall().UTC().Format(time.RFC3339)
	d, _ := time.ParseDuration("1s")
	_ = time.Unix(0, 0).Add(d)
	return deadline, n, stamp
}
