package writer

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// TestOutcomeTable drives one commit through each row of the outcome table
// in docs/protocols/commit.md, using the memory store's fault hooks. Every
// row checks the answer, the phase, the alerts, that each create of the slot
// carried identical bytes, and that a serving writer's state is what the
// bucket replays to.
func TestOutcomeTable(t *testing.T) {
	slot := format.LogKey("orders.g0", 2)
	faulty := func(rules ...memory.Rule) func(*cluster, *Writer) {
		return func(c *cluster, _ *Writer) {
			for i := range rules {
				rules[i].Op, rules[i].Key = store.OpPut, slot
			}
			c.store.Inject(rules...)
		}
	}
	once := func(f memory.Fault) memory.Rule { return memory.Rule{Times: 1, Fault: f} }
	thrice := func(f memory.Fault) memory.Rule { return memory.Rule{Times: 3, Fault: f} }
	rows := []struct {
		name     string
		setup    func(*cluster, *Writer)
		code     core.Code
		phase    string
		alerts   []core.AlertCode
		readBack bool
		head     uint64
		told     Outcome
	}{
		{name: "200", code: core.Committed, phase: "serving", head: 2, told: Committed},
		{name: "412 with our exact bytes", setup: faulty(once(memory.Fault{Mask: store.Ambiguous})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: ReadBackOurs},
		{name: "412 with a higher epoch", setup: plantAtSlot(format.KindEpochChange, 2), code: core.NotOwner, phase: "fenced", readBack: true, head: 2, told: Fenced},
		{name: "412 at our epoch from another writer", setup: plantAtSlot(format.KindSeal, 1), code: core.UnknownResult, phase: "halted", alerts: []core.AlertCode{core.AlertImpossible}, readBack: true, head: 1, told: Impossible},
		{name: "412 then 404", setup: faulty(once(memory.Fault{Reject: store.PreconditionFailed})), code: core.UnknownResult, phase: "halted", alerts: []core.AlertCode{core.AlertReadAfterWrite}, readBack: true, head: 1, told: Impossible},
		{name: "409 before apply", setup: faulty(once(memory.Fault{Reject: store.Conflict})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: Committed},
		{name: "409 after apply", setup: faulty(once(memory.Fault{Mask: store.Conflict})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: ReadBackOurs},
		{name: "timeout after apply", setup: faulty(thrice(memory.Fault{Mask: store.Ambiguous})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: ReadBackOurs},
		{name: "reset before apply", setup: faulty(thrice(memory.Fault{Reject: store.Ambiguous})), code: core.Committed, phase: "serving", head: 2, told: Committed},
		{name: "500 after apply", setup: faulty(thrice(memory.Fault{Mask: store.Transient})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: ReadBackOurs},
		{name: "500 before apply", setup: faulty(thrice(memory.Fault{Reject: store.Transient})), code: core.Committed, phase: "serving", head: 2, told: Committed},
		{name: "503 slow down", setup: faulty(thrice(memory.Fault{Reject: store.Throttled})), code: core.Committed, phase: "serving", head: 2, told: Committed},
		{name: "delayed apply lands before the retry", setup: faulty(once(memory.Fault{Delay: 5 * time.Millisecond})), code: core.Committed, phase: "serving", readBack: true, head: 2, told: ReadBackOurs},
		{name: "delayed apply lands after the retry", setup: faulty(once(memory.Fault{Delay: 300 * time.Millisecond})), code: core.Committed, phase: "serving", head: 2, told: Committed},
		{name: "403 on the first create", setup: faulty(memory.Rule{Fault: memory.Fault{Reject: store.Fatal}}), code: core.Unavailable, phase: "halted", alerts: []core.AlertCode{core.AlertStoreRefused}, head: 1, told: Refused},
		{name: "403 after an ambiguous create", setup: faulty(once(memory.Fault{Reject: store.Transient}), memory.Rule{Fault: memory.Fault{Reject: store.Fatal}}), code: core.UnknownResult, phase: "halted", alerts: []core.AlertCode{core.AlertStoreRefused}, head: 1, told: Uncertain},
		{name: "ambiguous past the deadline", setup: faulty(memory.Rule{Until: 2 * time.Minute, Fault: memory.Fault{Reject: store.Transient}}), code: core.UnknownResult, phase: "uncertain", alerts: []core.AlertCode{core.AlertUncertain}, head: 1, told: Uncertain},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := newCluster(t, 21)
			c.d.Record = true
			w := c.add("w", testConfig(), nil)
			c.d.RunUntilIdle(time.Second)
			if row.setup != nil {
				row.setup(c, w)
			}
			got := attempts(c)
			r, _ := c.await(c.d.Call("w", produce(prodA, 0, 2)), 10*time.Millisecond)
			if r.Code != row.code {
				t.Fatalf("answer %+v, want %v", r, row.code)
			}
			if row.code == core.NotOwner && r.Owner != "agent-b" {
				t.Fatalf("NOT_OWNER must name the new owner: %+v", r)
			}
			wantPhase(t, w, row.phase)
			if tries := got["w"]; len(tries) != 1 || tries[0].Outcome != row.told || r.Attempt == nil || *r.Attempt != tries[0] {
				t.Fatalf("told of %+v and answered with %+v, want one that is %s", tries, r.Attempt, row.told)
			}
			if diff := cmp.Diff(row.alerts, alertCodes(c.d.Alerts())); diff != "" {
				t.Fatalf("alerts:\n%s", diff)
			}
			creates, reads := slotTraffic(t, c, slot)
			if creates == 0 || reads > 0 != row.readBack {
				t.Fatalf("%d creates, %d read-backs of the slot", creates, reads)
			}
			if w.State().Head() != row.head {
				t.Fatalf("writer head %d, want %d", w.State().Head(), row.head)
			}
			if row.phase == "serving" {
				final, recs := replay(t, c.bucket())
				if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
					t.Fatalf("writer state differs from the chain:\n%s", diff)
				}
				if len(recs) != 2 || final.Partitions[0].NextOffset != 2 {
					t.Fatalf("%d records and %d offsets: the batch must commit exactly once", len(recs), final.Partitions[0].NextOffset)
				}
			}
		})
	}
}

// slotTraffic counts the writer's creates and reads of key, and fails if
// any two creates differ: retries must send the identical record.
func slotTraffic(t *testing.T, c *cluster, key string) (creates, reads int) {
	t.Helper()
	var first []byte
	for _, e := range c.d.Log() {
		for _, eff := range e.Effects {
			switch eff := eff.(type) {
			case core.StorePut:
				if eff.Key != key {
					continue
				}
				if creates++; first == nil {
					first = eff.Body
				}
				if !bytes.Equal(first, eff.Body) || !eff.Cond.IsIfAbsent() {
					t.Fatalf("create %d of %s is not the identical create", creates, key)
				}
			case core.StoreGet:
				if eff.Key == key {
					reads++
				}
			}
		}
	}
	return creates, reads
}

// plantAtSlot writes a record by agent-b into slot 2 before the writer's
// commit gets there.
func plantAtSlot(kind format.Kind, epoch uint64) func(*cluster, *Writer) {
	return func(c *cluster, w *Writer) {
		rec := &format.Commit{
			Format: format.CommitFormat, Cluster: "c1", CG: "orders.g0", Gen: 2, Kind: kind, Epoch: epoch,
			Writer:    format.Writer{Agent: "agent-b", Attempt: format.NewULID(7, [10]byte{7})},
			Prev:      &format.PrevLink{Gen: 1, SHA256: w.State().HeadHash()},
			CreatedMs: 5,
		}
		if kind == format.KindEpochChange {
			rec.Change = &format.EpochChange{From: epoch - 1, Owner: "agent-b", Reason: format.ReasonTakeover}
		} else {
			rec.Seal = &format.Seal{}
		}
		raw, err := format.EncodeCommit(rec)
		if err != nil {
			c.t.Fatal(err)
		}
		if r := c.store.Put(context.Background(), store.PutRequest{Key: format.LogKey("orders.g0", 2), Body: raw, Cond: store.IfAbsent()}); r.Outcome != store.OK {
			c.t.Fatalf("plant: %v", r.Outcome)
		}
	}
}

// TestAnUncertainSlotIsDecidedByTheChainOnly settles the deadline row: the
// writer waits, keeps the bytes, and commits the batch exactly once when
// the store heals, so a retry of the sequence learns its offsets.
func TestAnUncertainSlotIsDecidedByTheChainOnly(t *testing.T) {
	c := newCluster(t, 22)
	c.d.Record = true
	w := c.add("w", testConfig(), nil)
	c.d.RunUntilIdle(time.Second)
	slot := format.LogKey("orders.g0", 2)
	c.store.Inject(memory.Rule{Op: store.OpPut, Key: slot, Until: 2 * time.Minute, Fault: memory.Fault{Reject: store.Transient}})
	if r, _ := c.await(c.d.Call("w", produce(prodA, 0, 2)), 10*time.Millisecond); r.Code != core.UnknownResult {
		t.Fatalf("got %+v", r)
	}
	for ph := c.phaseAfter(w); ph != "serving"; ph = c.phaseAfter(w) {
		if c.clock.Now() > 10*time.Minute {
			t.Fatalf("still %s", ph)
		}
	}
	slotTraffic(t, c, slot)
	if r := c.produce("w", produce(prodA, 0, 2)); r.Code != core.Duplicate || r.Offsets != (format.OffsetRange{First: 0, Last: 1}) {
		t.Fatalf("retry: %+v", r)
	}
	final, recs := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" || len(recs) != 2 {
		t.Fatalf("%d records; state differs:\n%s", len(recs), diff)
	}
}
