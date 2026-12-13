package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// newBudgetCluster runs writers on a memory store behind a request budget.
func newBudgetCluster(t testing.TB, seed uint64, b store.Budget) (*cluster, *store.Limited) {
	clock := env.NewManual(seed)
	s := memory.New(memory.Config{Clock: clock, Seed: seed})
	l := store.Limit(s, b)
	return &cluster{t: t, d: coretest.New(l, clock, seed), store: s, clock: clock}, l
}

// The budget runs out between an attempt that landed and its retry: the
// reserved read-back still finds it, the client hears COMMITTED, and new
// work is refused until the budget is raised.
func TestABudgetExhaustedMidCommitIsDecidedByTheReservedReadBack(t *testing.T) {
	// Genesis, the segment and one commit attempt; reads only from the reserve.
	c, l := newBudgetCluster(t, 91, store.Budget{ClassA: 3, ClassB: 1, Reserve: 1})
	w := c.add("a", testConfig(), nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", After: 1, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	r := c.produce("a", produce(prodA, 0, 2))
	if r.Code != core.Committed || r.Offsets != (format.OffsetRange{First: 0, Last: 1}) {
		t.Fatalf("got %+v", r)
	}
	if codes := alertCodes(c.d.Alerts()); len(codes) != 1 || codes[0] != core.AlertBudget {
		t.Fatalf("alerts %v", codes)
	}
	wantPhase(t, w, "halted")
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.Unavailable || !strings.Contains(r.Reason, "budget") {
		t.Fatalf("new work: %+v", r)
	}
	if a, b := l.Spent(); a != 3 || b != 1 {
		t.Fatalf("spent %d A, %d B", a, b)
	}
	final, _ := replay(t, c.bucket())
	if final.Head != 2 || final.Partitions[0].NextOffset != 2 {
		t.Fatalf("chain %+v", final)
	}
}

// An attempt that never landed cannot be retried: the client hears
// UNKNOWN_RESULT at the deadline, never a failure, and nothing is written.
func TestABudgetExhaustedBeforeTheAttemptLandsIsNeverAFailure(t *testing.T) {
	c, _ := newBudgetCluster(t, 92, store.Budget{ClassA: 3, ClassB: 20, Reserve: 20})
	cfg := testConfig()
	cfg.CommitDeadline = 2 * time.Second
	c.add("a", cfg, nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", After: 1, Times: 1, Fault: memory.Fault{Reject: store.Ambiguous}})
	ref := c.d.Call("a", produce(prodA, 0, 1))
	r, _ := c.await(ref, 10*time.Millisecond)
	if r.Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
	if final, _ := replay(t, c.bucket()); final.Head != 1 {
		t.Fatalf("chain %+v", final)
	}
}

func TestACommitTheBudgetNeverLetOutFailsUnavailable(t *testing.T) {
	c, _ := newBudgetCluster(t, 93, store.Budget{ClassA: 2})
	w := c.add("a", testConfig(), nil)
	if r := c.produce("a", produce(prodA, 0, 1)); r.Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, w, "halted")
	if codes := alertCodes(c.d.Alerts()); len(codes) != 1 || codes[0] != core.AlertBudget {
		t.Fatalf("alerts %v", codes)
	}

	c, _ = newBudgetCluster(t, 94, store.Budget{ClassA: 1})
	w = c.add("a", testConfig(), nil)
	if r := c.produce("a", produce(prodA, 0, 1)); r.Code != core.Unavailable {
		t.Fatalf("a refused segment: %+v", r)
	}
	wantPhase(t, w, "halted")
}

func TestRecoveryStopsWithABudgetAlert(t *testing.T) {
	c, _ := newBudgetCluster(t, 95, store.Budget{ClassB: 3})
	c.add("a", testConfig(), nil)
	for seq := range uint64(5) {
		c.produce("a", produce(prodA, seq, 1))
	}
	w := c.recoverWriter("b", testConfig())
	c.d.RunUntilIdle(time.Minute)
	wantPhase(t, w, "halted")
	codes := alertCodes(c.d.Alerts())
	if len(codes) == 0 || codes[len(codes)-1] != core.AlertBudget {
		t.Fatalf("alerts %v", codes)
	}
}
