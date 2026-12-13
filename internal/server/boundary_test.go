package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// The store goes away: requests fill the group's buffer and wait, the
// rest are refused at once, and the waiting ones are refused when the
// commit deadline passes. Nothing is written and nothing is lost.
func TestAnUnavailableStoreFillsTheBufferThenRefuses(t *testing.T) {
	s := memory.New(memory.Config{})
	batch := recs("x", 1)
	size := writer.Produce{Records: batch}.Size() + runtime.RequestOverhead
	a := startTuned(t, s, func(c *AgentConfig) {
		c.MaxGroupBytes, c.MaxAgentBytes = int64(4*size), int64(64*size)
		c.Writer.CommitDeadline = 300 * time.Millisecond
	})
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: batch}, core.Committed)
	s.Inject(memory.Rule{Op: store.OpPut, Fault: memory.Fault{Reject: store.Transient}})

	var mu sync.Mutex
	got := map[string]int{}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			id := format.UUID{0x01, 0x95, 14: byte(i), 15: 0xb}
			res, err := a.Produce(context.Background(), writer.Produce{Topic: "orders", Producer: id, Records: batch})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case res.Code == core.Unavailable && strings.Contains(res.Reason, "buffer full"):
				got["buffer"]++
			case res.Code == core.Unavailable:
				got["deadline"]++
			default:
				got[fmt.Sprint(res.Code)]++
			}
		})
	}
	wg.Wait()
	if got["buffer"] == 0 || got["deadline"] == 0 || got["buffer"]+got["deadline"] != 12 {
		t.Fatalf("answers %v", got)
	}
	if st := replayGroup(t, s, "orders.g0"); st.Head != 2 || st.Partitions[0].NextOffset != 1 {
		t.Fatalf("chain %+v", st)
	}
	s.ClearFaults()
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: format.UUID{0x01, 0x95, 15: 0xc}, Records: batch}, core.Committed)
}
