package writer

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func inlineConfig() Config {
	cfg := testConfig()
	cfg.InlineBytes = format.MaxInline
	return cfg
}

// inlineFor is the threshold a seed runs with once more: none for half of
// them, and else some or all batches go inline.
func inlineFor(seed uint64) int { return []int{0, 250, 0, format.MaxInline}[seed/8%4] }

func encoded(p Produce) int {
	b := format.Block{Topic: p.Topic, Partition: p.Partition, Producer: p.Producer, Seq: p.Seq, Records: p.Records}
	return b.EncodedSize()
}

func decoded(t *testing.T, put core.StorePut) *format.Commit {
	t.Helper()
	c, err := format.DecodeCommit(put.Body)
	if err != nil {
		t.Fatalf("%s: %v", put.Key, err)
	}
	return c
}

// The flush of a small batch is one PUT: the commit, which holds it.
func TestASmallFlushIsOnePut(t *testing.T) {
	s := newStepper(t, inlineConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 2)}))
	s.send(core.Request{From: 2, Body: produce(prodB, 0, 1)})
	put := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	if put.Key != format.LogKey("orders.g0", 2) || !put.Cond.IsIfAbsent() {
		t.Fatalf("the flush put %s", put.Key)
	}
	c := decoded(t, put)
	if c.Format != format.InlineCommitFormat || len(c.Entries) != 1 || len(c.Entries[0].Blocks) != 2 || c.Entries[0].Offsets.Last != 2 {
		t.Fatalf("commit %+v", c)
	}
	for i, want := range []Produce{produce(prodA, 0, 2), produce(prodB, 0, 1)} {
		blk, err := c.Entries[0].Blocks[i].Open(p0, c.Entries[0].Blocks[i].Data)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(want.Records, blk.Records); diff != "" {
			t.Fatalf("block %d (-sent +stored):\n%s", i, diff)
		}
	}
	got := replies(s.send(core.StoreResult{ID: put.ID, Outcome: store.OK}))
	if got[1].Code != core.Committed || got[2].Code != core.Committed || got[2].Offsets.First != 2 {
		t.Fatalf("acks %+v", got)
	}
}

func TestTheThresholdCountsWhatTheBlocksTake(t *testing.T) {
	p := produce(prodA, 0, 4)
	for _, tc := range []struct {
		threshold int
		inline    bool
	}{{encoded(p), true}, {encoded(p) - 1, false}, {0, false}, {-1, false}, {1 << 30, true}} {
		cfg := testConfig()
		cfg.InlineBytes = tc.threshold
		s := newStepper(t, cfg)
		s.started()
		timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: p}))
		put := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
		if got := strings.HasPrefix(put.Key, "cg/"); got != tc.inline {
			t.Fatalf("%d bytes at a threshold of %d went to %s", encoded(p), tc.threshold, put.Key)
		}
	}

	// However high the threshold, a record holds no more than the format allows.
	cfg := testConfig()
	cfg.InlineBytes = 1 << 30
	s := newStepper(t, cfg)
	s.started()
	big := produce(prodA, 0, 1)
	big.Records[0].Value = make([]byte, format.MaxInline)
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: big}))
	if put := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID})); !strings.HasPrefix(put.Key, "seg/") {
		t.Fatalf("64 KiB and a header went to %s", put.Key)
	}
}

// Behind a commit in flight there is nothing to upload for an inline batch,
// so it stays open and the next commit takes all that came meanwhile.
func TestAnInlineBatchTakesMoreWhileACommitIsInFlight(t *testing.T) {
	s := newStepper(t, inlineConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	first := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))

	timer = one[core.SetTimer](t, s.send(core.Request{From: 2, Body: produce(prodA, 1, 1)}))
	if got := s.send(core.TimerFired{ID: timer.ID}); len(got) != 0 {
		t.Fatalf("a due batch behind a commit in flight did %#v", got)
	}
	if got := s.send(core.Request{From: 3, Body: produce(prodB, 0, 2)}); len(got) != 0 {
		t.Fatalf("one more batch did %#v", got)
	}
	effects := s.send(core.StoreResult{ID: first.ID, Outcome: store.OK})
	if r := replies(effects); len(r) != 1 || r[1].Code != core.Committed {
		t.Fatalf("acks %+v", r)
	}
	second := one[core.StorePut](t, effects)
	c := decoded(t, second)
	if c.Gen != 3 || c.Prev.SHA256 != format.SumSHA256(first.Body) || len(c.Entries[0].Blocks) != 2 || c.Entries[0].Offsets != (format.OffsetRange{First: 1, Last: 3}) {
		t.Fatalf("second commit %+v", c)
	}
	if r := replies(s.send(core.StoreResult{ID: second.ID, Outcome: store.OK})); r[2].Offsets.First != 1 || r[3].Offsets.First != 2 {
		t.Fatalf("acks %+v", r)
	}
}

// Once it is too large to go inline, there is something to upload ahead.
func TestABatchThatOutgrowsTheThresholdIsUploadedAhead(t *testing.T) {
	cfg := testConfig()
	cfg.InlineBytes = encoded(produce(prodA, 1, 1)) + 10
	s := newStepper(t, cfg)
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	first := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	timer = one[core.SetTimer](t, s.send(core.Request{From: 2, Body: produce(prodA, 1, 1)}))
	if got := s.send(core.TimerFired{ID: timer.ID}); len(got) != 0 {
		t.Fatalf("a small batch behind a commit in flight did %#v", got)
	}
	seg := one[core.StorePut](t, s.send(core.Request{From: 3, Body: produce(prodB, 0, 1)}))
	hdr, _, err := format.DecodeSegmentHeader(seg.Body)
	if err != nil || !hdr.HasIntent("orders.g0", 3) {
		t.Fatalf("%s is for %+v, %v", seg.Key, hdr.Intents, err)
	}
	if got := s.send(core.StoreResult{ID: seg.ID, Outcome: store.OK}); len(got) != 0 {
		t.Fatalf("commit 3 did not wait for commit 2: %#v", got)
	}
	third := one[core.StorePut](t, s.send(core.StoreResult{ID: first.ID, Outcome: store.OK}))
	if c := decoded(t, third); c.Format != format.CommitFormat || c.Entries[0].Blocks[0].Segment != seg.Key {
		t.Fatalf("commit 3 is %+v", c)
	}
}

// A full batch is sealed even if a commit is in flight, or it would take more
// than a batch may hold.
func TestAFullInlineBatchDoesNotGrow(t *testing.T) {
	cfg := inlineConfig()
	cfg.MaxBatchBytes = 200
	s := newStepper(t, cfg)
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	first := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	s.send(core.Request{From: 2, Body: produce(prodA, 1, 3)})
	if got := s.send(core.Request{From: 3, Body: produce(prodB, 0, 3)}); len(all[core.StorePut](got)) != 0 {
		t.Fatalf("a full batch behind a commit in flight did %#v", got)
	}
	timer = one[core.SetTimer](t, s.send(core.Request{From: 4, Body: produce(prodB, 1, 1)}))
	effects := s.send(core.StoreResult{ID: first.ID, Outcome: store.OK})
	if c := decoded(t, one[core.StorePut](t, effects)); len(c.Entries[0].Blocks) != 2 {
		t.Fatalf("commit 3 took %d batches, want the full one", len(c.Entries[0].Blocks))
	}
	if got := s.send(core.TimerFired{ID: timer.ID}); len(got) != 0 {
		t.Fatalf("batch 4 did %#v", got)
	}
}

// Every way a create can end is settled for an inline commit as for any
// other, and a flush that loses its slot leaves nothing in the bucket.
func TestAnInlineCommitIsSettledLikeAnyOther(t *testing.T) {
	s := newStepper(t, inlineConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	put := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	again := one[core.StorePut](t, s.send(core.TimerFired{ID: one[core.SetTimer](t, s.result(put.ID, store.Ambiguous, nil)).ID}))
	if again.Key != put.Key || string(again.Body) != string(put.Body) {
		t.Fatal("the retry is not the identical request")
	}
	get := one[core.StoreGet](t, s.result(again.ID, store.PreconditionFailed, nil))
	if r := replies(s.result(get.ID, store.OK, put.Body)); r[1].Code != core.Committed {
		t.Fatalf("our own bytes in the slot: %+v", r)
	}

	c := newCluster(t, 31)
	a := c.add("a", inlineConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	b := agentConfig("agent-b")
	b.InlineBytes = format.MaxInline
	c.recoverWriter("b", b)
	if r := c.call("b", TakeOver{}).(OwnershipResult); r.Code != core.OK {
		t.Fatalf("takeover: %+v", r)
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.NotOwner {
		t.Fatalf("at the fenced owner: %+v", r)
	}
	wantPhase(t, a, "fenced")
	if r := c.produce("b", produce(prodA, 1, 1)); r.Code != core.Committed || r.Offsets.First != 1 {
		t.Fatalf("at the new owner: %+v", r)
	}
	if segs := c.segments(); len(segs) != 0 {
		t.Fatalf("inline flushes left %v", segs)
	}
}

func TestAHandoffCommitsAnOpenInlineBatchFirst(t *testing.T) {
	s := newStepper(t, inlineConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	first := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	s.send(core.Request{From: 2, Body: produce(prodA, 1, 1)})
	if got := s.send(core.Request{From: 3, Body: HandOff{Successor: "agent-b", Force: true}}); len(all[core.StorePut](got)) != 0 {
		t.Fatalf("the handoff did not wait for the commit in flight: %#v", got)
	}
	second := one[core.StorePut](t, s.send(core.StoreResult{ID: first.ID, Outcome: store.OK}))
	if c := decoded(t, second); c.Kind != format.KindAppend || c.Gen != 3 {
		t.Fatalf("after commit 2 came %+v", c)
	}
	third := one[core.StorePut](t, s.send(core.StoreResult{ID: second.ID, Outcome: store.OK}))
	if c := decoded(t, third); c.Kind != format.KindSeal || c.Gen != 4 {
		t.Fatalf("after commit 3 came %+v", c)
	}
}

func TestATrimGoesBetweenInlineBatches(t *testing.T) {
	c := newCluster(t, 32)
	c.add("w", inlineConfig(), nil)
	c.produce("w", produce(prodA, 0, 3))
	batch := c.d.Call("w", produce(prodA, 1, 1))
	trim := c.d.Call("w", Trim{Topic: "orders", Partition: 0, Before: 2})
	later := c.d.Call("w", produce(prodA, 2, 1))
	c.d.RunUntilIdle(time.Minute)
	for _, ref := range []core.ClientRef{batch, later} {
		if r, _ := c.d.Reply(ref); r.(Result).Code != core.Committed {
			t.Fatalf("append: %+v", r)
		}
	}
	if r, _ := c.d.Reply(trim); r.(TrimResult).Code != core.OK || r.(TrimResult).LogStart != 2 {
		t.Fatalf("trim: %+v", r)
	}
	final, _ := replay(t, c.bucket())
	if final.Partitions[0].NextOffset != 5 || final.Partitions[0].LogStart != 2 {
		t.Fatalf("log %+v", final.Partitions[0])
	}
}

// A checkpoint names what is inline and leaves it where it is.
func TestCheckpointsDoNotHoldInlineData(t *testing.T) {
	c := newCluster(t, 33)
	cfg := ckConfig(3)
	cfg.InlineBytes = encoded(produce(prodA, 0, 2))
	c.add("w", cfg, nil)
	for seq := range uint64(6) {
		c.produce("w", produce(prodA, seq, 1+int(seq%4)))
	}
	c.d.RunUntilIdle(time.Minute)
	b := c.bucket()
	if gens := checkCheckpoints(t, b); !slices.Equal(gens, []uint64{3, 6}) {
		t.Fatalf("checkpoints at %v", gens)
	}
	ck, err := format.DecodeCheckpoint(b[format.CheckpointKey("orders.g0", 6)])
	if err != nil {
		t.Fatal(err)
	}
	var inline, apart int
	for _, mc := range ck.Manifest.Commits {
		for _, ref := range mc.Entries[0].Blocks {
			switch {
			case !ref.IsInline():
				apart++
			case ref.Data != nil || ref.Inline == 0:
				t.Fatalf("the manifest holds %+v", ref)
			default:
				inline++
			}
		}
	}
	if ck.Format != format.InlineCheckpointFormat || inline != 1 || apart != 2 {
		t.Fatalf("format %d names %d inline blocks and %d in segments", ck.Format, inline, apart)
	}
	n := c.recoverWriter("again", cfg)
	c.d.RunUntilIdle(time.Minute)
	if diff := cmp.Diff(stateOf(n.State()).Partitions[0].NextOffset, uint64(1+2+3+4+1+2)); diff != "" {
		t.Fatalf("recovered from it: %s", diff)
	}
}

// A crash between a segment and its commit leaves an orphan for the collector.
// An inline batch has no in between.
func TestACrashedInlineFlushLeavesNoOrphan(t *testing.T) {
	for _, tc := range []struct{ inline, orphans int }{{0, 1}, {format.MaxInline, 0}} {
		c := newCluster(t, 34)
		cfg := testConfig()
		cfg.InlineBytes = tc.inline
		c.add("a", cfg, nil)
		c.d.RunUntilIdle(time.Minute)
		c.d.Call("a", produce(prodA, 0, 1))
		c.crashAt("cg/orders.g0/log/", false)
		if segs := c.segments(); len(segs) != tc.orphans {
			t.Fatalf("a threshold of %d left %v", tc.inline, segs)
		}
	}
}
