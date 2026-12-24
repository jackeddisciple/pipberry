package server

import (
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func shareSegments(c *AgentConfig) {
	c.Writer.Shared, c.Writer.MaxBatchDelay = true, 40*time.Millisecond
}

// appendEverywhere sends one batch to each partition at about the same time.
func appendEverywhere(t *testing.T, a *Agent, partitions uint32, seq uint64) {
	var wg sync.WaitGroup
	for p := range partitions {
		wg.Go(func() {
			if res, err := a.Produce(testCtx(t), writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: recs("r", 3)}); err != nil || res.Code != core.Committed {
				t.Errorf("partition %d, batch %d: %+v, %v", p, seq, res, err)
			}
		})
	}
	wg.Wait()
}

// Eight groups with something to say make one segment a tick instead of eight.
func TestGroupsOfAnAgentShareSegments(t *testing.T) {
	const partitions, rounds = 8, 12
	s := memory.New(memory.Config{})
	var sent store.Tally
	a := startTuned(t, store.Counted(s, &sent), shareSegments)
	mustCreate(t, a, "orders", partitions)
	for seq := range uint64(rounds) {
		appendEverywhere(t, a, partitions, seq)
	}
	var commits, segments uint64
	sent.Each(func(op store.Op, k store.Kind, _ store.Outcome, n uint64) {
		switch {
		case op != store.OpPut:
		case k == store.KindCommit:
			commits += n
		case k == store.KindSegment:
			segments += n
		}
	})
	if commits != partitions*(rounds+1) || int(segments) != segmentsIn(t, s) || segments > 2*rounds {
		t.Fatalf("%d commits and %d segments, %d stored", commits, segments, segmentsIn(t, s))
	}
	b := startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-b" })
	for p := range uint32(partitions) {
		for _, at := range []*Agent{a, b} {
			if got := fetchAll(t, at, "orders", p); len(got) != 3*rounds || string(got[3*rounds-1].Value) != "r-2" {
				t.Fatalf("%s reads %d records of partition %d", at.ID(), len(got), p)
			}
		}
	}

	// Another agent takes a group over, and both go on.
	if res, _, err := b.TakeOver(testCtx(t), "orders", 3); err != nil || res.Code != core.OK {
		t.Fatalf("take over: %+v, %v", res, err)
	}
	mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 3, Producer: producerA, Seq: rounds, Records: recs("r", 1)}, core.Committed)
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 4, Producer: producerA, Seq: rounds, Records: recs("r", 1)}, core.Committed)
}

// A segment goes once nothing in it is live for any of its groups.
func TestASharedSegmentStaysForItsLastGroup(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, shareSegments)
	mustCreate(t, a, "orders", 2)
	const rounds = 6
	for seq := range uint64(rounds) {
		appendEverywhere(t, a, 2, seq)
	}
	before := segmentsIn(t, s)
	if before >= 2*rounds {
		t.Fatalf("%d segments for %d rounds of two groups", before, rounds)
	}
	collected := func() uint64 {
		rep, err := collect.Segments(t.Context(), s, collect.Options{Cluster: "c1", OnAlert: func(al core.Alert) { t.Errorf("alert %+v", al) }})
		if err != nil || rep.Code != core.OK {
			t.Fatalf("%+v, %v", rep, err)
		}
		return rep.Deleted
	}
	trim := func(p uint32) {
		g, err := a.group(testCtx(t), "orders", p)
		if err != nil {
			t.Fatal(err)
		}
		out, err := g.writer.Call(testCtx(t), writer.Trim{Topic: "orders", Partition: p, Before: 3 * rounds})
		if res, ok := out.(writer.TrimResult); !ok || res.Code != core.OK || res.LogStart != 3*rounds {
			t.Fatalf("trim: %+v, %v", out, err)
		}
	}
	trim(0)
	if n := collected(); n > uint64(2*(2*rounds-before)) || segmentsIn(t, s) < rounds {
		t.Fatalf("%d of %d segments gone while the other group needs them", n, before)
	}
	if got := fetchAll(t, a, "orders", 1); len(got) != 3*rounds {
		t.Fatalf("the other group holds %d records", len(got))
	}
	trim(1)
	if collected(); segmentsIn(t, s) != 0 {
		t.Fatalf("%d segments left with nothing live in them", segmentsIn(t, s))
	}
	appendEverywhere(t, a, 2, rounds)
	more := uint32(4)
	if res, err := a.AlterTopic(testCtx(t), topics.Alter{Name: "orders", Partitions: &more}); err != nil || res.Outcome != topics.OK {
		t.Fatalf("%+v, %v", res, err)
	}
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 3, Producer: producerA, Records: recs("r", 1)}, core.Committed)
}
