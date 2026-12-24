package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func startTuned(t testing.TB, s store.Store, tune func(*AgentConfig)) *Agent {
	t.Helper()
	cfg := testAgentConfig(s, "agent-a")
	tune(&cfg)
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a
}

func describe(t testing.TB, a *Agent) PartitionInfo {
	t.Helper()
	info, refused, err := a.DescribePartition(testCtx(t), "orders", 0)
	if err != nil || refused != nil {
		t.Fatalf("describe: %v %v", refused, err)
	}
	return info
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// follow sends p as a client does: to the agent a NOT_OWNER names, backing
// off between tries. It returns the answer and the agent that gave it.
func follow(t testing.TB, agents []*Agent, at int, p writer.Produce) (writer.Result, int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for wait := time.Millisecond; ; wait = min(2*wait, 50*time.Millisecond) {
		res, err := agents[at].Produce(testCtx(t), p)
		if err != nil {
			t.Fatal(err)
		}
		if res.Code != core.NotOwner {
			return res, at
		}
		if time.Now().After(deadline) {
			t.Fatalf("seq %d still redirected: %+v", p.Seq, res)
		}
		for i, a := range agents {
			if a.ID() == res.Owner {
				at = i
			}
		}
		time.Sleep(wait)
	}
}

func TestTwoAgentsShareABucketAndMoveAGroupByTakeover(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	b := startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 2)
	p0 := writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("a", 2)}
	mustProduce(t, a, p0, core.Committed)
	if r := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 1, Records: recs("b", 1)}, core.NotOwner); r.Owner != "agent-a" {
		t.Fatalf("hint %q", r.Owner)
	}

	res, cg, err := b.TakeOver(testCtx(t), "orders", 0)
	if err != nil || res.Code != core.OK || res.Owner != "agent-b" || res.Epoch != 2 || cg != "orders.g0" {
		t.Fatalf("takeover %+v %q %v", res, cg, err)
	}
	mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 1, Records: recs("b", 1)}, core.Committed)
	// The old owner learns from its next commit attempt and redirects.
	if r := mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 2, Records: recs("a2", 1)}, core.NotOwner); r.Owner != "agent-b" {
		t.Fatalf("hint %q", r.Owner)
	}
	if info := describe(t, a); info.State != "fenced" || info.Owner != "agent-b" || info.Epoch != 2 {
		t.Fatalf("old owner %+v", info)
	}
	// Partition 1 never moved.
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Records: recs("p1", 1)}, core.Committed)
	if got := fetchAll(t, a, "orders", 0); len(got) != 3 || string(got[2].Value) != "b-0" {
		t.Fatalf("fetched %d from the old owner", len(got))
	}
	if st := replayGroup(t, s, "orders.g0"); st.Head != 4 || st.Epoch != 2 || st.Owner != "agent-b" {
		t.Fatalf("chain %+v", st)
	}
}

// The partitions of a group share a chain and an owner, and nothing else.
func TestAGroupOfPartitionsMovesAsOne(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b := startAgent(t, s, "agent-a"), startAgent(t, s, "agent-b")
	r, err := a.CreateTopic(testCtx(t), topics.Create{Name: "orders", Partitions: 8, CGSize: 4})
	if err != nil || r.Outcome != topics.OK {
		t.Fatalf("%+v %v", r, err)
	}
	if g := genesisOf(t, s, "orders.g1").Genesis.Partitions; len(g) != 4 || g[0].Partition != 4 || g[3].Partition != 7 {
		t.Fatalf("the second group has %+v", g)
	}
	batch := func(p uint32, seq uint64) writer.Produce {
		return writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: recs(fmt.Sprintf("p%d s%d", p, seq), int(p%4)+1)}
	}
	for p := range uint32(8) {
		mustProduce(t, a, batch(p, 0), core.Committed)
	}
	if res, cg, err := b.TakeOver(testCtx(t), "orders", 2); err != nil || res.Code != core.OK || cg != "orders.g0" {
		t.Fatalf("%+v %s %v", res, cg, err)
	}
	for p := range uint32(8) {
		owner, other := b, a
		if p >= 4 {
			owner, other = a, b
		}
		if r := mustProduce(t, other, batch(p, 1), core.NotOwner); r.Owner != owner.ID() {
			t.Fatalf("partition %d belongs to %s, not %s", p, owner.ID(), r.Owner)
		}
		if r := mustProduce(t, owner, batch(p, 1), core.Committed); r.Offsets.First != uint64(p%4+1) {
			t.Fatalf("partition %d goes on at %d", p, r.Offsets.First)
		}
		got := fetchAll(t, other, "orders", p)
		if len(got) != 2*int(p%4+1) || string(got[0].Value) != fmt.Sprintf("p%d s0-0", p) || string(got[p%4+1].Value) != fmt.Sprintf("p%d s1-0", p) {
			t.Fatalf("partition %d holds %d records", p, len(got))
		}
	}
	if st := replayGroup(t, s, "orders.g0"); st.Epoch != 2 || st.Owner != "agent-b" || len(st.Partitions) != 4 {
		t.Fatalf("%+v", st)
	}
	if st := replayGroup(t, s, "orders.g1"); st.Epoch != 1 || st.Owner != "agent-a" {
		t.Fatalf("%+v", st)
	}
}

func TestAHandoffSealsForTheSuccessorWhichTakesOverOnFirstUse(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, func(c *AgentConfig) { c.Writer.MinDwell = time.Hour })
	b := startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("a", 1)}, core.Committed)
	describe(t, b)

	if res, _, _ := a.HandOff(testCtx(t), "orders", 0, "agent-b", false); res.Code != core.Unavailable {
		t.Fatalf("handoff inside the dwell: %+v", res)
	}
	if res, _, _ := a.HandOff(testCtx(t), "orders", 0, "agent-a", true); res.Code != core.InvalidRequest {
		t.Fatalf("handoff to itself: %+v", res)
	}
	if res, _, _ := b.HandOff(testCtx(t), "orders", 0, "agent-a", true); res.Code != core.NotOwner || res.Owner != "agent-a" {
		t.Fatalf("handoff from a non-owner: %+v", res)
	}
	res, _, err := a.HandOff(testCtx(t), "orders", 0, "agent-b", true)
	if err != nil || res.Code != core.OK || res.Owner != "agent-b" || res.Epoch != 1 {
		t.Fatalf("handoff %+v %v", res, err)
	}
	if info := describe(t, a); !info.Sealed || info.Successor != "agent-b" {
		t.Fatalf("sealed owner %+v", info)
	}
	if r := mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 1, Records: recs("x", 1)}, core.NotOwner); r.Owner != "agent-b" {
		t.Fatalf("hint after the seal %q", r.Owner)
	}
	// A client sent on to the successor makes it look again, find the seal
	// naming it and take over.
	r, at := follow(t, []*Agent{a, b}, 1, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 1, Records: recs("x", 1)})
	if r.Code != core.Committed || at != 1 || r.Offsets.First != 1 {
		t.Fatalf("%+v at %d", r, at)
	}
	if st := replayGroup(t, s, "orders.g0"); st.Head != 5 || st.Epoch != 2 || st.Owner != "agent-b" {
		t.Fatalf("chain %+v", st)
	}
}

// A read through any agent that sees a newer epoch tells a stale owner.
func TestAReadThatSeesANewerEpochFencesTheStaleOwner(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	b := startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("a", 1)}, core.Committed)
	if res, _, _ := b.TakeOver(testCtx(t), "orders", 0); res.Code != core.OK {
		t.Fatalf("takeover %+v", res)
	}
	if info := describe(t, a); info.State != "serving" {
		t.Fatalf("the old owner learned too early: %+v", info)
	}
	if res, err := a.Fetch(testCtx(t), reader.Fetch{Topic: "orders", Partition: 0, Mode: reader.Fresh}); err != nil || res.Code != core.OK || res.Epoch != 2 {
		t.Fatalf("fetch %+v %v", res, err)
	}
	eventually(t, "the old owner steps down", func() bool { return describe(t, a).State == "fenced" })
}

func TestAnIdleOwnerFindsATakeoverByProbing(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, func(c *AgentConfig) { c.Writer.IdleProbe = 20 * time.Millisecond })
	b := startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 1)
	if res, _, _ := b.TakeOver(testCtx(t), "orders", 0); res.Code != core.OK {
		t.Fatalf("takeover %+v", res)
	}
	eventually(t, "the idle owner steps down", func() bool {
		info := describe(t, a)
		return info.State == "fenced" && info.Owner == "agent-b"
	})
}

// Producers keep writing while the group moves back and forth; every
// acknowledged batch is in the chain exactly once, in order.
func TestWritesSurviveRepeatedMovesBetweenTwoAgents(t *testing.T) {
	s := memory.New(memory.Config{})
	agents := []*Agent{startAgent(t, s, "agent-a"), startAgent(t, s, "agent-b")}
	mustCreate(t, agents[0], "orders", 1)
	owner, acked := 0, 0
	for seq := uint64(0); seq < 40; seq++ {
		if seq%5 == 4 {
			if seq%10 == 4 {
				next := 1 - owner
				if res, _, _ := agents[next].TakeOver(testCtx(t), "orders", 0); res.Code != core.OK {
					t.Fatalf("takeover by %d: %+v", next, res)
				}
				owner = next
			} else {
				next := 1 - owner
				if res, _, _ := agents[owner].HandOff(testCtx(t), "orders", 0, agents[next].ID(), true); res.Code != core.OK {
					t.Fatalf("handoff to %d: %+v", next, res)
				}
				owner = next
			}
		}
		p := writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: seq, Records: recs(fmt.Sprint(seq), 1)}
		res, at := follow(t, agents, owner, p)
		if res.Code != core.Committed || at != owner {
			t.Fatalf("seq %d: %+v at %d, owner %d", seq, res, at, owner)
		}
		acked++
	}
	st := replayGroup(t, s, "orders.g0")
	if st.Partitions[0].NextOffset != uint64(acked) || acked != 40 {
		t.Fatalf("chain %+v after %d acks", st, acked)
	}
	got := fetchAll(t, agents[0], "orders", 0)
	for i, r := range got {
		if string(r.Value) != fmt.Sprintf("%d-0", i) {
			t.Fatalf("record %d is %q", i, r.Value)
		}
	}
	if len(got) != 40 {
		t.Fatalf("fetched %d", len(got))
	}
}

func TestDescribeShowsTheCheckpointTheOwnerWrote(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, func(c *AgentConfig) { c.Writer.CheckpointEvery = 3 })
	mustCreate(t, a, "orders", 1)
	for seq := range uint64(4) {
		mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: seq, Records: recs("x", 1)}, core.Committed)
	}
	eventually(t, "a checkpoint at 3", func() bool { return describe(t, a).Checkpoint == 3 })
	if r := s.Get(testCtx(t), store.GetRequest{Key: format.CheckpointKey("orders.g0", 3)}); r.Outcome != store.OK {
		t.Fatalf("checkpoint object %v", r.Outcome)
	}
}
