package server

import (
	"log/slog"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// An agent remembers the logs it serves. One that another agent serves it
// forgets once nobody reads it there, and reads it again for whoever does.
func TestAgentsForgetLogsThatOthersServe(t *testing.T) {
	s := memory.New(memory.Config{})
	start := func(name string) (*Agent, *lockedBuffer) {
		logs := &lockedBuffer{}
		return startTuned(t, s, func(c *AgentConfig) {
			c.Agent, c.Logger = name, slog.New(slog.NewJSONHandler(logs, nil))
			c.ReaderIdle, c.Reader.IdleAfter = 50*time.Millisecond, 20*time.Millisecond
		}), logs
	}
	a, atA := start("agent-a")
	b, atB := start("agent-b")
	mustCreate(t, a, "orders", 1)
	fill(t, a, "orders", 0, 10)
	want := fetchAll(t, a, "orders", 0)
	forgot := func(logs *lockedBuffer) int { return len(logs.lines(t, "log forgotten")) }
	for i := 1; i <= 2; i++ {
		if diff := cmp.Diff(want, fetchAll(t, b, "orders", 0)); diff != "" {
			t.Fatalf("records (-agent-a +agent-b, read %d):\n%s", i, diff)
		}
		eventually(t, "agent-b forgets what it does not serve", func() bool { return forgot(atB) >= i })
	}
	for _, l := range atB.lines(t, "log forgotten") {
		if l["cg"] != "orders.g0" || l["appends"] != 10.0 {
			t.Fatalf("agent-b forgot %v, there are 10 appends in orders.g0", l)
		}
	}
	if forgot(atA) != 0 {
		t.Fatal("agent-a forgot a log that it serves")
	}

	if res, _, err := a.HandOff(testCtx(t), "orders", 0, "agent-b", true); err != nil || res.Code != core.OK {
		t.Fatalf("handoff: %+v %v", res, err)
	}
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("takeover: %+v %v", res, err)
	}
	eventually(t, "agent-a forgets what it serves no more", func() bool { return forgot(atA) > 0 })
	before := forgot(atB)
	if diff := cmp.Diff(want, fetchAll(t, b, "orders", 0)); diff != "" {
		t.Fatalf("records (-before +after the handoff):\n%s", diff)
	}
	// Agent-a needs the log to see that the offset exists, and not for long.
	seen := forgot(atA)
	chain := format.OffsetChain{Group: "billing", Topic: "orders"}
	if res, err := a.CommitOffset(testCtx(t), offsets.Commit{Chain: chain, Offset: 20, Member: "m1"}); err != nil || res.Code != core.OK {
		t.Fatalf("commit: %+v %v", res, err)
	}
	eventually(t, "agent-a forgets it again", func() bool { return forgot(atA) > seen })
	if forgot(atB) != before {
		t.Fatal("agent-b forgot a log that it serves")
	}
}
