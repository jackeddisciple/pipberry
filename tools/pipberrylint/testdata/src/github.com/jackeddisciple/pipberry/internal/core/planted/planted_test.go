package planted

import (
	"math/rand/v2"
	"testing"
	"time"
)

// Tests may seed their own generators and time themselves.
func TestAllowed(t *testing.T) {
	_ = time.Now()
	_ = rand.New(rand.NewPCG(1, 2)).IntN(3)
}
