package e2e

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestMemory(t *testing.T) {
	suite(t, func(*testing.T) store.Store { return memory.New(memory.Config{}) }, 4)
}

// TestMemoryWithFaults loses replies, fails calls before and after they
// apply and delays writes, at fixed points in the call sequence.
func TestMemoryWithFaults(t *testing.T) {
	suite(t, func(*testing.T) store.Store {
		s := memory.New(memory.Config{Seed: 5})
		s.SetHook(func(c memory.Call) memory.Fault {
			switch {
			case c.Op == store.OpPut && c.Seq%7 == 3:
				return memory.Fault{Mask: store.Ambiguous}
			case c.Op == store.OpPut && c.Seq%11 == 5:
				return memory.Fault{Reject: store.Transient}
			case c.Op == store.OpPut && c.Seq%13 == 6:
				return memory.Fault{Delay: 3 * time.Millisecond}
			case c.Op == store.OpGet && c.Seq%9 == 4:
				return memory.Fault{Reject: store.Throttled}
			case c.Op == store.OpList && c.Seq%3 == 1:
				return memory.Fault{Reject: store.Transient}
			}
			return memory.Fault{}
		})
		return s
	}, 2)
}
