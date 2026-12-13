package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// pauseAtCommit freezes name as soon as it queues a commit create.
func (c *cluster) pauseAtCommit(name string) {
	c.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && e.Node == name && strings.Contains(p.Key, "/log/") {
				c.d.Pause(name)
				c.d.OnHandle = nil
				return
			}
		}
	}
}

func (c *cluster) settled(name string, w *Writer) {
	c.t.Helper()
	c.d.Start(name)
	for range 1000 {
		if ph, _ := w.Phase(); ph != "recovering" && ph != "taking_over" && c.d.Queued() == 0 {
			return
		}
		if !c.d.Step() {
			c.d.Advance(time.Millisecond)
		}
	}
	c.t.Fatal("writer never settled")
}

// storeOps counts the reads and writes agent a sent.
func (c *cluster) storeOps() (gets, puts int) {
	for _, e := range c.d.Log() {
		if e.Node != "a" {
			continue
		}
		for _, eff := range e.Effects {
			switch eff.(type) {
			case core.StoreGet:
				gets++
			case core.StorePut:
				puts++
			}
		}
	}
	return gets, puts
}

// TestAPausedOwnerStepsDownWhenItWakes is the stale owner: stopped for
// minutes with a commit about to go out, it finds the new owner's epoch
// change in its slot, answers NOT_OWNER and never writes again.
func TestAPausedOwnerStepsDownWhenItWakes(t *testing.T) {
	c := newCluster(t, 51)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)

	c.pauseAtCommit("a")
	ref := c.d.Call("a", produce(prodA, 1, 1))
	c.d.Advance(time.Second)
	if !c.d.Paused("a") {
		t.Fatal("the owner never got to its commit")
	}
	if r := c.takeOver("b"); r.Code != core.OK || r.Epoch != 2 {
		t.Fatalf("takeover: %+v", r)
	}
	c.d.Advance(5 * time.Minute)
	c.d.Resume("a")
	r, _ := c.await(ref, time.Millisecond)
	if r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("the stale owner answered %+v", r)
	}
	wantPhase(t, a, "fenced")
	if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 1 {
		t.Fatalf("retry at the new owner: %+v", r)
	}
	c.d.RunUntilIdle(time.Minute)
	final, recs := replay(t, c.bucket())
	epochWriters(t, recs)
	if final.Head != 4 || final.Partitions[0].NextOffset != 2 {
		t.Fatalf("chain %+v", final)
	}
	for _, rec := range recs[2:] {
		if rec.Writer.Agent != "agent-b" {
			t.Fatalf("record %d by %s after the takeover", rec.Gen, rec.Writer.Agent)
		}
	}
}

func TestAnIdleOwnerFindsTheTakeoverByProbing(t *testing.T) {
	c := newCluster(t, 52)
	c.d.Record = true
	cfg := testConfig()
	cfg.IdleProbe = 2 * time.Second
	a := c.add("a", cfg, nil)
	c.produce("a", produce(prodA, 0, 1))
	b := c.recoverWriter("b", agentConfig("agent-b"))
	c.settled("b", b)

	c.d.Advance(20 * time.Second)
	gets, puts := c.storeOps()
	if gets < 8 || gets > 11 || puts != 3 {
		t.Fatalf("an idle owner sent %d GETs and %d PUTs in 20s, want one probe per 2s", gets, puts)
	}
	wantPhase(t, a, "serving")

	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	at := c.clock.Now()
	for ph, _ := a.Phase(); ph != "fenced"; ph, _ = a.Phase() {
		if c.clock.Now()-at > 2*cfg.IdleProbe {
			t.Fatalf("still %s %v after the takeover", ph, c.clock.Now()-at)
		}
		c.d.Advance(100 * time.Millisecond)
	}
	if st := c.call("a", Describe{}).(Status); st.Owner != "agent-b" || st.Epoch != 2 {
		t.Fatalf("status %+v", st)
	}
	before, _ := c.storeOps()
	c.d.Advance(time.Minute)
	if after, _ := c.storeOps(); after != before {
		t.Fatalf("a fenced writer kept probing: %d GETs", after-before)
	}
}

func TestBusyOwnersDoNotProbe(t *testing.T) {
	c := newCluster(t, 53)
	c.d.Record = true
	cfg := testConfig()
	cfg.IdleProbe = 2 * time.Second
	c.add("a", cfg, nil)
	for seq := range uint64(40) {
		c.produce("a", produce(prodA, seq, 1))
		c.d.Advance(500 * time.Millisecond)
	}
	if gets, _ := c.storeOps(); gets != 0 {
		t.Fatalf("an owner committing every 500ms probed %d times", gets)
	}
}

func TestObserveOfAHigherEpochFencesAtOnce(t *testing.T) {
	c := newCluster(t, 54)
	c.d.Record = true
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	wantPhase(t, a, "serving")

	c.d.Send("a", core.Request{Body: Observe{Epoch: 1}})
	c.d.Settle()
	if gets, _ := c.storeOps(); gets != 0 {
		t.Fatalf("an epoch it already knows made the writer read %d times", gets)
	}
	c.d.Send("a", core.Request{Body: Observe{Epoch: 2}})
	c.d.Settle()
	wantPhase(t, a, "fenced")
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
}

// A fenced writer answers from what it knows when that is fresh, and
// reads the chain first when it is not, so redirects follow the owner.
func TestAFencedWriterRefreshesAStaleOwnerHint(t *testing.T) {
	c := newCluster(t, 55)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.recoverWriter("c", agentConfig("agent-c"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
	if r := c.takeOver("c"); r.Code != core.OK || r.Epoch != 3 {
		t.Fatalf("takeover: %+v", r)
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("a fresh view answers at once: %+v", r)
	}
	c.d.Advance(DefaultRetryMax)
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-c" {
		t.Fatalf("a stale view must be refreshed: %+v", r)
	}
	if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-c" {
		t.Fatalf("got %+v", r)
	}
	if r := c.produce("c", produce(prodA, 1, 1)); r.Code != core.Committed {
		t.Fatalf("got %+v", r)
	}
	_, recs := replay(t, c.bucket())
	if owners := epochWriters(t, recs); owners[3] != "agent-c" {
		t.Fatalf("owners %v", owners)
	}
	if recs[len(recs)-1].Kind != format.KindAppend {
		t.Fatal("the last record is not the append")
	}
}
