package planted

import (
	crand "crypto/rand" // want `crypto/rand is nondeterministic`
	"math/rand"
	randv2 "math/rand/v2"
	"time"
	. "time"

	"github.com/google/go-cmp/cmp" // want `go-cmp words a difference in one of two ways`
)

var _ = cmp.Diff

func clocks() {
	_ = time.Now()                   // want `time.Now depends on the real clock: use env.Now\(\)`
	_ = time.Since(time.Time{})      // want `time.Since depends`
	_ = time.Until(time.Time{})      // want `time.Until depends`
	time.Sleep(time.Millisecond)     // want `time.Sleep depends on the real clock: use a SetTimer effect`
	<-time.After(time.Second)        // want `channel receives` `time.After depends`
	_ = time.AfterFunc(0, func() {}) // want `time.AfterFunc depends`
	_ = time.Tick(time.Second)       // want `time.Tick depends`
	_ = time.NewTimer(time.Second)   // want `time.NewTimer depends`
	_ = time.NewTicker(time.Second)  // want `time.NewTicker depends`
	now := time.Now                  // want `time.Now depends`
	_ = now
	_ = Now() // want `time.Now depends`
}

func randomness() {
	_ = rand.Intn(3)                    // want `rand.Intn uses randomness outside the environment`
	_ = randv2.N(10)                    // want `rand.N uses randomness`
	_ = randv2.New(randv2.NewPCG(1, 2)) // want `rand.New uses randomness` `rand.NewPCG uses randomness`
	var b [8]byte
	_, _ = crand.Read(b[:]) // want `rand.Read uses randomness`
}
