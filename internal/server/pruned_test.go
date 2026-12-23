package server

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// The agent that made the cluster decided that its chains may be pruned. One
// that was not told so still reads and writes them right, from before and
// after the pruning.
func TestAgentsGoByTheClustersStride(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, func(c *AgentConfig) { c.Catalog.PruneStride, c.Writer.CheckpointEvery = 8, 8 })
	b := startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-b" })
	mustCreate(t, a, "orders", 1)
	seq := uint64(0)
	produce := func(to *Agent, n int) {
		for range n {
			mustProduce(t, to, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
			seq++
		}
	}
	produce(a, 3)
	if got := fetchAll(t, b, "orders", 0); len(got) != 3 {
		t.Fatalf("read %d records", len(got))
	}
	produce(a, 60)
	pruned := 0
	eventually(t, "the third checkpoint", func() bool {
		pruned += len(coretest.Prune(t, s, "orders.g0", 8, 40))
		return pruned >= 30
	})
	if got := fetchAll(t, b, "orders", 0); len(got) != 63 {
		t.Fatalf("a reader from before the pruning read %d records", len(got))
	}
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("take over: %+v, %v", res, err)
	}
	produce(b, 20)
	c := startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-c" })
	if got := fetchAll(t, c, "orders", 0); len(got) != 83 {
		t.Fatalf("a reader from after it read %d records", len(got))
	}
	time.Sleep(10 * time.Millisecond)
	if d := describe(t, b); d.Epoch != 2 || d.Next != 83 {
		t.Fatalf("described %+v", d)
	}
}
