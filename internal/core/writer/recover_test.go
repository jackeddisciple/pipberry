package writer

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func (c *cluster) recoverWriter(name string, cfg Config) *Writer {
	c.t.Helper()
	w, err := Recover(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.d.Add(name, w, uint64(len(name))+11)
	c.d.Start(name)
	return w
}

func TestRecoverBootstrapsAnEmptyGroup(t *testing.T) {
	c := newCluster(t, 1)
	w := c.recoverWriter("w", testConfig())
	wantPhase(t, w, "recovering")
	if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Unavailable {
		t.Fatalf("a recovering writer accepted: %+v", r)
	}
	ref := c.d.Call("w", Describe{})
	if _, ok := c.d.Reply(ref); ok {
		t.Fatal("describe answered before the group was settled")
	}
	c.d.RunUntilIdle(time.Second)
	st, ok := c.d.Reply(ref)
	if !ok || st.(Status).Phase != "serving" || st.(Status).Head != 1 {
		t.Fatalf("describe %+v", st)
	}
	if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
}

func TestRecoverContinuesTheChainWithItsProducerTable(t *testing.T) {
	c := newCluster(t, 2)
	c.add("old", testConfig(), nil)
	var acked []format.OffsetRange
	for seq := range uint64(7) {
		acked = append(acked, c.produce("old", produce(prodA, seq, 2)).Offsets)
	}
	c.d.RunUntilIdle(10 * time.Minute)
	w := c.recoverWriter("new", testConfig())
	c.d.RunUntilIdle(time.Second)
	wantPhase(t, w, "serving")
	final, _ := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatalf("recovered state differs from the chain:\n%s", diff)
	}
	if r := c.produce("new", produce(prodA, 6, 2)); r.Code != core.Duplicate || r.Offsets != acked[6] {
		t.Fatalf("dedup must survive recovery: %+v", r)
	}
	if r := c.produce("new", produce(prodA, 1, 2)); r.Code != core.Duplicate || !r.OutOfWindow {
		t.Fatalf("out of window: %+v", r)
	}
	if r := c.produce("new", produce(prodA, 9, 1)); r.Code != core.OutOfOrderSequence {
		t.Fatalf("gap: %+v", r)
	}
	if r := c.produce("new", produce(prodA, 7, 1)); r.Code != core.Committed || r.Offsets.First != 14 {
		t.Fatalf("next: %+v", r)
	}
}

func TestRecoverFencesWhenTheChainNamesAnotherOwner(t *testing.T) {
	c := newCluster(t, 3)
	other := testConfig()
	other.Agent = "agent-b"
	c.add("b", other, nil)
	c.d.RunUntilIdle(time.Second)
	w := c.recoverWriter("a", testConfig())
	c.d.RunUntilIdle(time.Second)
	wantPhase(t, w, "fenced")
	if r := c.produce("a", produce(prodA, 0, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
}

func TestRecoverHaltsOnACorruptChain(t *testing.T) {
	c := newCluster(t, 4)
	c.add("old", testConfig(), nil)
	for seq := range uint64(3) {
		c.produce("old", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(10 * time.Minute)
	key := format.LogKey("orders.g0", 2)
	c.store.Put(context.Background(), store.PutRequest{Key: key, Body: []byte("{}"), Cond: store.Unconditional()})
	w := c.recoverWriter("new", testConfig())
	ref := c.d.Call("new", Describe{})
	c.d.RunUntilIdle(time.Second)
	wantPhase(t, w, "halted")
	if st, ok := c.d.Reply(ref); !ok || st.(Status).Phase != "halted" {
		t.Fatalf("describe %+v", st)
	}
	if r := c.produce("new", produce(prodA, 3, 1)); r.Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	alerts := c.d.Alerts()
	if len(alerts) != 1 || alerts[0].Code != core.AlertCorruptChain || alerts[0].Objects[0].Key != key {
		t.Fatalf("alerts %+v", alerts)
	}
}
