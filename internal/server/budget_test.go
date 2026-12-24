package server

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/store/s3/s3test"
)

func budgetedAgent(t *testing.T, srv *s3test.Server, name string, b store.Budget) (*Agent, *store.Meter) {
	t.Helper()
	m := store.NewMeter(b)
	s, err := s3.New(context.Background(), s3.Config{Endpoint: srv.URL, Bucket: "b", PathStyle: true, AccessKey: "k", SecretKey: "s", Meter: m})
	if err != nil {
		t.Fatal(err)
	}
	cfg := testAgentConfig(s, name)
	cfg.Budget = m.Open
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a, m
}

// The budget runs out while three groups append and every fourth answer to a
// write gets lost. Whatever was accepted is settled, the rest is told why it
// was refused, and nobody is left wondering.
func TestABudgetThatRunsOutSettlesWhatItAccepted(t *testing.T) {
	const partitions = 3
	srv := s3test.New()
	defer srv.Close()
	a, m := budgetedAgent(t, srv, "a", store.Budget{ClassA: 150, ClassB: 2000, Reserve: 100})
	mustCreate(t, a, "orders", partitions)
	srv.Store.SetHook(func(c memory.Call) memory.Fault {
		if c.Op == store.OpPut && c.Seq%4 == 0 {
			return memory.Fault{Mask: store.Ambiguous}
		}
		return memory.Fault{}
	})
	var acked [partitions]uint64
	var wg sync.WaitGroup
	for p := range uint32(partitions) {
		wg.Go(func() {
			for seq := uint64(0); ; seq++ {
				res, err := a.Produce(testCtx(t), writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: recs("r", 1)})
				switch {
				case err != nil:
					t.Error(err)
					return
				case res.Code == core.Committed || res.Code == core.Duplicate:
					acked[p]++
					continue
				case res.Code != core.Unavailable || !strings.HasPrefix(res.Reason, store.ReasonBudget):
					t.Errorf("partition %d, batch %d: %v, %s", p, seq, res.Code, res.Reason)
				}
				return
			}
		})
	}
	wg.Wait()
	classA, _ := m.Open()
	if classA >= partitions*store.SettleA || classA == 0 {
		t.Errorf("%d class A requests left: it stopped too early or too late", classA)
	}
	if got := srv.Usage(); got != m.Usage() || got.ByClass(store.ClassA) > 150 {
		t.Errorf("%v arrived, %v counted", got, m.Usage())
	}
	if a.busy != 0 {
		t.Errorf("%d groups still have work in hand", a.busy)
	}
	// Reads go on, from an agent with a budget of its own.
	b, _ := budgetedAgent(t, srv, "b", store.Budget{ClassB: 1000})
	for p, n := range acked {
		if got := fetchAll(t, b, "orders", uint32(p)); n < 5 || uint64(len(got)) != n {
			t.Errorf("partition %d: %d records acknowledged, %d in the log", p, n, len(got))
		}
	}
}

func TestAReadPastTheBudgetSaysSo(t *testing.T) {
	srv := s3test.New()
	defer srv.Close()
	a, m := budgetedAgent(t, srv, "a", store.Budget{ClassB: 40})
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("r", 1)}, core.Committed)
	for start := time.Now(); ; {
		res, err := a.Fetch(testCtx(t), reader.Fetch{Topic: "orders", Mode: reader.Fresh})
		if err != nil {
			t.Fatal(err)
		}
		if res.Code == core.OK {
			if time.Since(start) > 20*time.Second {
				t.Fatalf("still reading after %v", m.Usage())
			}
			continue
		}
		if res.Code != core.Unavailable || !strings.HasPrefix(res.Reason, store.ReasonBudget) {
			t.Fatalf("%v, %s", res.Code, res.Reason)
		}
		break
	}
	res := mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("r", 1)}, core.Unavailable)
	if !strings.HasPrefix(res.Reason, store.ReasonBudget) {
		t.Fatalf("an append nobody could read back: %s", res.Reason)
	}
	if _, err := format.DecodeCommit(srv.Store.Snapshot()[format.LogKey("orders.g0", 2)]); err != nil {
		t.Fatal(err)
	}
	if srv.Store.Snapshot()[format.LogKey("orders.g0", 3)] != nil {
		t.Fatal("it went through after all")
	}
}
