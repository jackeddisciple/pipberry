package writer

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func agentConfig(agent string) Config {
	cfg := testConfig()
	cfg.Agent = agent
	return cfg
}

// call sends body and runs the cluster until it is answered.
func (c *cluster) call(name string, body any) any {
	c.t.Helper()
	ref := c.d.Call(name, body)
	for range 100000 {
		if r, ok := c.d.Reply(ref); ok {
			return r
		}
		if c.d.Queued() > 0 {
			c.d.Step()
			continue
		}
		c.d.Advance(time.Millisecond)
	}
	c.t.Fatalf("%T to %s never answered", body, name)
	return nil
}

func (c *cluster) takeOver(name string) OwnershipResult {
	c.t.Helper()
	return c.call(name, TakeOver{}).(OwnershipResult)
}

func (c *cluster) record(gen uint64) *format.Commit {
	c.t.Helper()
	r := c.store.Get(context.Background(), store.GetRequest{Key: format.LogKey("orders.g0", gen)})
	if r.Outcome != store.OK {
		c.t.Fatalf("record %d: %v", gen, r.Outcome)
	}
	rec, err := format.DecodeCommit(r.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return rec
}

// epochWriters is INV-13 over a chain: every record at an epoch was written
// by the one agent that epoch's genesis or epoch change named.
func epochWriters(t testing.TB, recs []*format.Commit) map[uint64]string {
	t.Helper()
	owners := map[uint64]string{}
	for _, r := range recs {
		agent := ownership.OwnerOf(r)
		if prev, ok := owners[r.Epoch]; ok && prev != agent {
			t.Fatalf("INV-13: epoch %d has records by %s and %s (gen %d)", r.Epoch, prev, agent, r.Gen)
		}
		owners[r.Epoch] = agent
	}
	return owners
}

func TestARestartFencesItsEarlierIncarnation(t *testing.T) {
	c := newCluster(t, 31)
	c.add("old", testConfig(), nil)
	acked := c.produce("old", produce(prodA, 0, 2))
	c.d.RunUntilIdle(time.Minute)

	w := c.recoverWriter("new", testConfig())
	c.d.RunUntilIdle(time.Minute)
	wantPhase(t, w, "serving")
	rec := c.record(3)
	if rec.Kind != format.KindEpochChange || rec.Epoch != 2 || rec.Change.Reason != format.ReasonTakeover || rec.Change.Owner != "agent-a" {
		t.Fatalf("record 3 is %+v, want an epoch change to 2", rec)
	}
	if r := c.produce("new", produce(prodA, 0, 2)); r.Code != core.Duplicate || r.Offsets != acked.Offsets {
		t.Fatalf("retry after the restart: %+v", r)
	}
	if r := c.produce("new", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 2 {
		t.Fatalf("next: %+v", r)
	}
	if r := c.produce("old", produce(prodB, 0, 1)); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("the earlier incarnation must be fenced: %+v", r)
	}
	final, recs := replay(t, c.bucket())
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Fatalf("writer state differs from the chain:\n%s", diff)
	}
	epochWriters(t, recs)
	if final.Epoch != 2 || final.Head != 4 {
		t.Fatalf("chain %+v", final)
	}
}

func TestASealedGroupIsTakenOverByItsSuccessorOnly(t *testing.T) {
	for _, tc := range []struct {
		successor, agent string
		phase            string
		hint             string
	}{
		{"", "agent-b", "serving", ""},
		{"agent-b", "agent-b", "serving", ""},
		{"agent-c", "agent-b", "fenced", "agent-c"},
	} {
		t.Run(tc.successor+"/"+tc.agent, func(t *testing.T) {
			c := newCluster(t, 32)
			c.add("a", testConfig(), nil)
			c.produce("a", produce(prodA, 0, 1))
			c.plant(func(st *chain.State, attempt string) *format.Commit {
				return ownership.Seal(st, "agent-a", tc.successor, attempt, 9)
			})
			w := c.recoverWriter("b", agentConfig(tc.agent))
			c.d.RunUntilIdle(time.Minute)
			wantPhase(t, w, tc.phase)
			if tc.phase == "fenced" {
				if r := c.produce("b", produce(prodB, 0, 1)); r.Code != core.NotOwner || r.Owner != tc.hint {
					t.Fatalf("got %+v", r)
				}
				return
			}
			if rec := c.record(4); rec.Kind != format.KindEpochChange || rec.Change.Reason != format.ReasonHandoff || rec.Change.Owner != tc.agent {
				t.Fatalf("record 4 is %+v", rec)
			}
			if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 1 {
				t.Fatalf("got %+v", r)
			}
			_, recs := replay(t, c.bucket())
			epochWriters(t, recs)
		})
	}
}

func TestTakeOverClaimsTheGroupFromALiveOwner(t *testing.T) {
	c := newCluster(t, 33)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	b := c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	wantPhase(t, b, "fenced")
	if r := c.produce("b", produce(prodB, 0, 1)); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("got %+v", r)
	}
	if r := c.takeOver("b"); r.Code != core.OK || r.Owner != "agent-b" || r.Epoch != 2 {
		t.Fatalf("takeover: %+v", r)
	}
	if r := c.takeOver("b"); r.Code != core.OK || r.Epoch != 2 {
		t.Fatalf("a second takeover by the owner changes nothing: %+v", r)
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("the stale owner must step down: %+v", r)
	}
	wantPhase(t, a, "fenced")
	if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 1 {
		t.Fatalf("retry at the new owner: %+v", r)
	}
	if r := c.takeOver("a"); r.Code != core.OK || r.Epoch != 3 {
		t.Fatalf("taking it back: %+v", r)
	}
	_, recs := replay(t, c.bucket())
	if owners := epochWriters(t, recs); owners[1] != "agent-a" || owners[2] != "agent-b" || owners[3] != "agent-a" {
		t.Fatalf("owners %v", owners)
	}
}

// Claims racing in any order: each slot has one winner, every claim ends
// owning the group or naming who does, and the last winner owns the chain.
func TestDuelingTakeoversHaveOneWinnerPerSlot(t *testing.T) {
	lost := 0
	for seed := range uint64(30) {
		c := newCluster(t, 40+seed)
		c.d.Shuffle = true
		c.add("a", testConfig(), nil)
		c.produce("a", produce(prodA, 0, 1))
		for _, n := range []string{"b", "c"} {
			c.recoverWriter(n, agentConfig("agent-"+n))
		}
		c.d.RunUntilIdle(time.Minute)
		refs := []core.ClientRef{c.d.Call("b", TakeOver{}), c.d.Call("c", TakeOver{})}
		c.d.RunUntilIdle(time.Minute)
		final, recs := replay(t, c.bucket())
		epochWriters(t, recs)
		var won []OwnershipResult
		for _, ref := range refs {
			got, ok := c.d.Reply(ref)
			if !ok {
				t.Fatalf("seed %d: a claim was never answered", seed)
			}
			switch r := got.(OwnershipResult); r.Code {
			case core.OK:
				won = append(won, r)
			case core.NotOwner:
				lost++
				if r.Owner == "" || r.Owner == "agent-a" {
					t.Fatalf("seed %d: a lost claim must name the agent that won: %+v", seed, r)
				}
			default:
				t.Fatalf("seed %d: claim answered %+v", seed, r)
			}
		}
		last := won[len(won)-1]
		if len(won) == 2 && won[0].Epoch > last.Epoch {
			last = won[0]
		}
		if final.Owner != last.Owner || final.Epoch != last.Epoch || final.Epoch != uint64(1+len(won)) {
			t.Fatalf("seed %d: chain %+v, winners %+v", seed, final, won)
		}
	}
	if lost == 0 {
		t.Fatal("no seed raced two epoch changes for one slot")
	}
}

// A takeover whose slot another epoch change took first gives up and names
// the winner, as the protocol says: it never fights for the next slot.
func TestATakeoverThatLosesItsSlotAborts(t *testing.T) {
	c := newCluster(t, 36)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("c", agentConfig("agent-c"))
	c.d.RunUntilIdle(time.Minute)
	raced := false
	c.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); !ok || node != "c" || raced {
			return store.Result{}, false
		}
		raced = true
		c.plant(func(st *chain.State, attempt string) *format.Commit {
			return ownership.EpochChange(st, "agent-b", format.ReasonTakeover, attempt, 7)
		})
		return store.Result{Outcome: store.PreconditionFailed}, true
	}
	if r := c.takeOver("c"); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
	final, _ := replay(t, c.bucket())
	if final.Head != 3 || final.Owner != "agent-b" {
		t.Fatalf("chain %+v", final)
	}
}

// A takeover that finds an append by the owner in its slot backs off, reads
// the chain again and takes the next slot.
func TestATakeoverRetriesAfterTheOwnerWroteFirst(t *testing.T) {
	c := newCluster(t, 34)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)

	stolen := false
	c.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); !ok || node != "b" || stolen {
			return store.Result{}, false
		}
		stolen = true
		c.plant(func(st *chain.State, _ string) *format.Commit { return c.appendBy(st, prodB, 0) })
		return store.Result{Outcome: store.PreconditionFailed}, true
	}
	if r := c.takeOver("b"); r.Code != core.OK || r.Epoch != 2 {
		t.Fatalf("got %+v", r)
	}
	if rec := c.record(3); rec.Kind != format.KindAppend || rec.Writer.Agent != "agent-a" {
		t.Fatalf("record 3 %+v", rec)
	}
	if rec := c.record(4); rec.Kind != format.KindEpochChange || rec.Change.Owner != "agent-b" {
		t.Fatalf("record 4 %+v", rec)
	}
	_, recs := replay(t, c.bucket())
	epochWriters(t, recs)
}

// Requests that reach a writer while it takes over wait and are served at
// the new epoch.
func TestProducesWaitForATakeover(t *testing.T) {
	c := newCluster(t, 35)
	c.add("old", testConfig(), nil)
	c.produce("old", produce(prodA, 0, 1))
	c.d.RunUntilIdle(time.Minute)
	w, err := Recover(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	c.d.Add("new", w, 3)
	c.d.Start("new")
	for w.phase != takingOver {
		if !c.d.Step() {
			t.Fatal("never took over")
		}
	}
	ref := c.d.Call("new", produce(prodA, 1, 2))
	if _, ok := c.d.Reply(ref); ok {
		t.Fatal("answered during the takeover")
	}
	c.d.RunUntilIdle(time.Minute)
	r, ok := c.d.Reply(ref)
	if !ok || r.(Result).Code != core.Committed || r.(Result).Offsets.First != 1 {
		t.Fatalf("held produce: %+v", r)
	}
	if rec := c.record(4); rec.Epoch != 2 || rec.Kind != format.KindAppend {
		t.Fatalf("record 4 %+v", rec)
	}
}

func TestTakeOverOnAHaltedWriterIsUnavailable(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	s.result(get.ID, store.NotFound, nil)
	wantPhase(t, s.w, "halted")
	r := one[core.Reply](t, s.send(core.Request{From: 9, Body: TakeOver{}}))
	if res := r.Body.(OwnershipResult); res.Code != core.Unavailable || res.Reason == "" {
		t.Fatalf("got %+v", res)
	}
}

// chainState replays the group's chain in the store.
func (c *cluster) chainState() *chain.State {
	c.t.Helper()
	st := chain.New(producer.Config{})
	for gen := uint64(1); ; gen++ {
		r := c.store.Get(context.Background(), store.GetRequest{Key: format.LogKey("orders.g0", gen)})
		if r.Outcome == store.NotFound {
			return st
		}
		if _, err := st.ApplyBytes(r.Body); err != nil {
			c.t.Fatal(err)
		}
	}
}

// plant creates the record build makes from the chain's state at its next
// slot, as another agent would.
func (c *cluster) plant(build func(st *chain.State, attempt string) *format.Commit) {
	c.t.Helper()
	rec := build(c.chainState(), format.NewULID(99, [10]byte{9, 9}))
	raw, err := format.EncodeCommit(rec)
	if err != nil {
		c.t.Fatal(err)
	}
	if r := c.store.Put(context.Background(), store.PutRequest{Key: format.LogKey("orders.g0", rec.Gen), Body: raw}); r.Outcome != store.OK {
		c.t.Fatalf("plant %d: %v", rec.Gen, r.Outcome)
	}
}

// appendBy is a one-record append by the owner of st at its next slot,
// with its segment stored, as that owner would have written it.
func (c *cluster) appendBy(st *chain.State, id format.UUID, seq uint64) *format.Commit {
	c.t.Helper()
	gen := st.Head() + 1
	p, _ := st.Partition(p0)
	seg, idx, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: st.Epoch(), WriterAgent: st.Owner(), Intents: []format.Intent{{CG: "orders.g0", Gen: gen}}},
		[]format.Block{{Topic: p0.Topic, Partition: p0.Partition, Producer: id, Seq: seq, Records: records(1, "planted")}})
	if err != nil {
		c.t.Fatal(err)
	}
	key := format.SegmentKey(5, st.Owner(), st.Epoch(), format.NewULID(gen, [10]byte{5}))
	if r := c.store.Put(context.Background(), store.PutRequest{Key: key, Body: seg}); r.Outcome != store.OK {
		c.t.Fatalf("plant segment: %v", r.Outcome)
	}
	return &format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: gen, Kind: format.KindAppend, Epoch: st.Epoch(),
		Writer:    format.Writer{Agent: st.Owner(), Attempt: format.NewULID(6, [10]byte{6})},
		Prev:      &format.PrevLink{Gen: st.Head(), SHA256: st.HeadHash()},
		CreatedMs: st.HeadMs(),
		Entries: []format.Entry{{Topic: p0.Topic, Partition: p0.Partition, Offsets: format.OffsetRange{First: p.Next, Last: p.Next}, Blocks: []format.BlockRef{{
			Segment: key, Range: format.ByteRange{Offset: idx[0].Offset, Length: idx[0].Length}, SHA256: idx[0].SHA256, Records: 1,
			Producer: format.ProducerSeq{ID: id, Seq: seq},
		}}}},
	}
}

// TestAHeadDamagedInTransitIsNeverLinked: the read recovery took the head
// from was damaged yet still decodes. The next record must link to the
// stored bytes, so the head is read again before anything links to it.
func TestAHeadDamagedInTransitIsNeverLinked(t *testing.T) {
	for _, damaged := range []int{1, 2, 3, 2*MaxRereads + 4} {
		c := newCluster(t, 37)
		c.add("a", testConfig(), nil)
		c.produce("a", produce(prodA, 0, 1))
		c.produce("a", produce(prodA, 1, 1))
		c.d.RunUntilIdle(time.Minute)
		head := format.LogKey("orders.g0", 3)
		left := damaged
		c.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
			g, ok := eff.(core.StoreGet)
			if !ok || node != "b" || g.Key != head || left == 0 {
				return store.Result{}, false
			}
			left--
			rec := c.record(3)
			rec.CreatedMs += int64(1 + left)
			raw, err := format.EncodeCommit(rec)
			if err != nil {
				t.Fatal(err)
			}
			return store.Result{Outcome: store.OK, Status: 200, Body: raw}, true
		}
		b := c.recoverWriter("b", agentConfig("agent-b"))
		c.d.RunUntilIdle(time.Minute)
		r := c.takeOver("b")
		if damaged > MaxRereads {
			if r.Code != core.Unavailable || len(c.d.Alerts()) != 1 || c.d.Alerts()[0].Code != core.AlertCorruptChain {
				t.Fatalf("a head that never reads alike: %+v, alerts %+v", r, c.d.Alerts())
			}
			if final, _ := replay(t, c.bucket()); final.Head != 3 {
				t.Fatalf("chain %+v", final)
			}
			continue
		}
		if r.Code != core.OK {
			t.Fatalf("%d damaged reads: takeover %+v", damaged, r)
		}
		wantPhase(t, b, "serving")
		if r := c.produce("b", produce(prodB, 0, 1)); r.Code != core.Committed {
			t.Fatalf("%d damaged reads: %+v", damaged, r)
		}
		final, recs := replay(t, c.bucket())
		epochWriters(t, recs)
		if final.Head != 5 || final.Owner != "agent-b" {
			t.Fatalf("%d damaged reads: chain %+v", damaged, final)
		}
	}
}
