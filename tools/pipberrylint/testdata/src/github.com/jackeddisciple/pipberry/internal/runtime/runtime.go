package runtime

import (
	"math/rand/v2"
	"time"
)

// The production driver is where real time and concurrency live.
func Jitter() time.Duration { return time.Duration(rand.IntN(10)) * time.Since(time.Now()) }
