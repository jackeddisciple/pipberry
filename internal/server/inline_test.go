package server

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func segmentsIn(t *testing.T, s store.Store) int {
	t.Helper()
	r := store.ListAll(t.Context(), s, store.ListRequest{Prefix: "seg/"})
	if r.Outcome != store.OK {
		t.Fatal(r)
	}
	return len(r.Keys())
}

// Small appends make no segment and are read without another request. An
// agent that writes only segments reads them all the same, takes over, and
// goes on with segments of its own.
func TestSmallAppendsNeedNoSegment(t *testing.T) {
	s := memory.New(memory.Config{})
	var sent store.Tally
	a := startTuned(t, store.Counted(s, &sent), func(c *AgentConfig) { c.Writer.InlineBytes = 4 << 10 })
	if res, err := a.CreateTopic(testCtx(t), topics.Create{Name: "orders", Partitions: 4, CGSize: 4}); err != nil || res.Outcome != topics.OK {
		t.Fatalf("%+v %v", res, err)
	}
	for seq := range uint64(10) {
		for p := range uint32(4) {
			mustProduce(t, a, writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: recs("small", 2)}, core.Committed)
		}
	}
	if n := segmentsIn(t, s); n != 0 {
		t.Fatalf("%d segments", n)
	}
	reads := func() (n uint64) {
		sent.Each(func(op store.Op, k store.Kind, o store.Outcome, c uint64) {
			if op == store.OpGet && o == store.OK && (k == store.KindCommit || k == store.KindSegment) {
				n += c
			}
		})
		return n
	}
	before := reads()
	for p := range uint32(4) {
		if got := fetchAll(t, a, "orders", p); len(got) != 20 || string(got[19].Value) != "small-1" {
			t.Fatalf("partition %d holds %d records", p, len(got))
		}
	}
	// The reader follows the log once, and that is all.
	if n := reads() - before; n > 44 {
		t.Fatalf("%d reads for 40 commits", n)
	}

	large := []format.Record{{Value: bytes.Repeat([]byte("x"), 5<<10)}}
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: 10, Records: large}, core.Committed)
	if n := segmentsIn(t, s); n != 1 {
		t.Fatalf("%d segments for one append above the threshold", n)
	}
	b := startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-b" })
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("take over: %+v, %v", res, err)
	}
	if res := mustProduce(t, b, writer.Produce{Topic: "orders", Producer: producerA, Seq: 9, Records: recs("small", 2)}, core.Duplicate); res.Offsets.First != 18 {
		t.Fatalf("%+v", res)
	}
	mustProduce(t, b, writer.Produce{Topic: "orders", Producer: producerA, Seq: 11, Records: recs("small", 1)}, core.Committed)
	if n := segmentsIn(t, s); n != 2 {
		t.Fatalf("%d segments after an append by an agent that keeps none inline", n)
	}
	for _, at := range []*Agent{a, b} {
		if got := fetchAll(t, at, "orders", 0); len(got) != 22 || len(got[20].Value) != 5<<10 || string(got[21].Value) != "small-0" {
			t.Fatalf("%s reads %d records", at.ID(), len(got))
		}
	}
	if st := replayGroup(t, s, "orders.g0"); st.Partitions[0].NextOffset != 22 {
		t.Fatalf("%+v", st)
	}
}

// What retention lets go of leaves the bucket with the records that held it,
// and nobody notices but those who ask for it.
func TestTrimmedInlineDataGoesWithThePruning(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, func(c *AgentConfig) {
		c.Catalog.PruneStride, c.Writer.CheckpointEvery, c.Writer.InlineBytes = 8, 8, format.MaxInline
		c.RetentionInterval = 5 * time.Millisecond
	})
	mustCreate(t, a, "orders", 1)
	for seq := range uint64(80) {
		mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
	}
	held := func() (n int) {
		for _, key := range store.ListAll(t.Context(), s, store.ListRequest{Prefix: "cg/orders.g0/log/"}).Keys() {
			if c, err := format.DecodeCommit(s.Get(t.Context(), store.GetRequest{Key: key}).Body); err == nil && c.Format == format.InlineCommitFormat {
				n++
			}
		}
		return n
	}
	prune := func() uint64 {
		rep, err := collect.Logs(t.Context(), s, collect.Options{Cluster: "c1", Stride: 8, OnAlert: func(al core.Alert) { t.Errorf("alert %+v", al) }})
		if err != nil || rep.Code != core.OK || rep.Kept+rep.Failed != 0 {
			t.Fatalf("%+v %v", rep, err)
		}
		return rep.Records
	}
	if n := prune(); n != 0 || held() != 80 {
		t.Fatalf("%d records gone while all are live, %d left", n, held())
	}
	keep := int64(2000)
	if res, err := a.AlterTopic(testCtx(t), topics.Alter{Name: "orders", RetentionBytes: &keep}); err != nil || res.Outcome != topics.OK {
		t.Fatalf("alter: %+v %v", res, err)
	}
	seq := uint64(80)
	eventually(t, "a third checkpoint after the trim", func() bool {
		mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
		seq++
		return prune() > 30
	})
	start := describe(t, a).LogStart
	if n := held(); start < 40 || n > int(seq-start)+3*8 {
		t.Fatalf("the log starts at %d of %d and %d records with inline data are left", start, seq, n)
	}
	for name, at := range map[string]*Agent{"the owner": a, "a new agent": startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-b" })} {
		// A reader may be behind the owner, and retention goes on meanwhile:
		// the start moves on until a fetch from it finds a record.
		from := uint64(0)
		eventually(t, name+" to serve the start of the log", func() bool {
			res, err := at.Fetch(testCtx(t), reader.Fetch{Topic: "orders", Offset: from, Mode: reader.Fresh})
			if err == nil && res.Code == core.OffsetOutOfRange && res.LogStart > from {
				from = res.LogStart
				return false
			}
			if err != nil || res.Code != core.OK || from < start || len(res.Records) == 0 || res.Records[0].Offset != from {
				t.Fatalf("%s from %d: %+v %v", name, from, res, err)
			}
			return true
		})
	}
}

func TestInlineDataWithoutPruningIsWarnedAbout(t *testing.T) {
	for stride, warns := range map[format.Stride]bool{0: true, 8: false} {
		var out lockedBuffer
		startTuned(t, memory.New(memory.Config{}), func(c *AgentConfig) {
			c.Writer.InlineBytes, c.Catalog.PruneStride, c.Logger = 1<<10, stride, slog.New(slog.NewTextHandler(&out, nil))
		})
		out.mu.Lock()
		if got := strings.Contains(out.b.String(), "inline data stays for good"); got != warns {
			t.Errorf("stride %d: %s", stride, out.b.String())
		}
		out.mu.Unlock()
	}
}
