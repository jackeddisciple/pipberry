package reader

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func (w *world) trim(before uint64) {
	w.t.Helper()
	if res := w.await(w.d.Call("w", writer.Trim{Topic: p0.Topic, Partition: p0.Partition, Before: before})).(writer.TrimResult); res.Code != core.OK {
		w.t.Fatalf("trim below %d: %+v", before, res)
	}
}

func TestAReaderStartsAtTheLogStart(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	warm := w.addReader("c1")
	for range 3 {
		w.produce(4)
	}
	w.check(w.fetch(warm, Fetch{Mode: Fresh}), 0)
	w.trim(6)
	for _, r := range []string{warm, w.addReader("c1")} {
		for _, off := range []uint64{0, 5} {
			if res := w.fetch(r, Fetch{Offset: off, Mode: Fresh}); res.Code != core.OffsetOutOfRange || res.LogStart != 6 || res.HighWatermark != 12 || len(res.Records) != 0 {
				t.Fatalf("%s at %d: %+v", r, off, res)
			}
		}
		// The log starts in the middle of a batch.
		res := w.fetch(r, Fetch{Offset: 6, Mode: Fresh})
		w.check(res, 6)
		if len(res.Records) != 6 || res.LogStart != 6 {
			t.Fatalf("%s from the log start: %d records, %+v", r, len(res.Records), res)
		}
	}
}

// Trimmed to the end, a log is empty and goes on from there.
func TestAReaderWaitsAtTheEndOfATrimmedLog(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(4)
	w.trim(1 << 40)
	r := w.addReader("c1")
	if res := w.fetch(r, Fetch{Offset: 3, Mode: Fresh}); res.Code != core.OffsetOutOfRange || res.LogStart != 4 {
		t.Fatalf("below: %+v", res)
	}
	if res := w.fetch(r, Fetch{Offset: 4, Mode: Fresh}); res.Code != core.OK || len(res.Records) != 0 || res.HighWatermark != 4 {
		t.Fatalf("at the end: %+v", res)
	}
	ref := w.d.Call(r, Fetch{Topic: p0.Topic, Partition: p0.Partition, Offset: 4, Mode: Fresh, MaxWait: 5 * time.Second})
	w.d.Advance(100 * time.Millisecond)
	if _, ok := w.d.Reply(ref); ok {
		t.Fatal("answered before there was anything")
	}
	w.produce(2)
	res := w.await(ref).(Result)
	w.check(res, 4)
	if len(res.Records) != 2 {
		t.Fatalf("%+v", res)
	}
}

// Garbage collection may take a segment while a reader that has not heard of
// the trim reads it. The records were trimmed, not lost.
func TestABlockCollectedUnderAReadIsOutOfRange(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	for range 3 {
		w.produce(4)
	}
	r := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour})
	if res := w.fetch(r, Fetch{Offset: 1 << 40}); res.HighWatermark != 12 {
		t.Fatalf("warm up: %+v", res)
	}
	w.trim(8)
	for _, gen := range []uint64{2, 3} {
		s.Delete(context.Background(), segmentOf(t, s, gen).Segment)
	}
	for _, off := range []uint64{0, 6} {
		if res := w.fetch(r, Fetch{Offset: off}); res.Code != core.OffsetOutOfRange || res.LogStart != 8 {
			t.Fatalf("offset %d: %+v", off, res)
		}
	}
	w.check(w.fetch(r, Fetch{Offset: 8}), 8)
	// One that was not trimmed is still a loss, whoever else reads it.
	s.Delete(context.Background(), segmentOf(t, s, 4).Segment)
	r = w.addReader("c1")
	a := w.d.Call(r, Fetch{Topic: p0.Topic, Partition: p0.Partition, Offset: 8})
	b := w.d.Call(r, Fetch{Topic: p0.Topic, Partition: p0.Partition, Offset: 9})
	for _, ref := range []core.ClientRef{a, b} {
		if res := w.await(ref).(Result); res.Code != core.Unavailable || !strings.Contains(res.Reason, "missing") {
			t.Fatalf("got %+v", res)
		}
	}
}

func (w *world) retain(node string, p Retain) Result {
	w.t.Helper()
	return w.await(w.d.Call(node, p)).(Result)
}

func TestRetentionByAgeStopsAtTheFirstCommitYoungEnough(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	for range 5 {
		w.produce(2)
		w.d.Advance(time.Second)
	}
	// The commits are 5, 4, 3, 2 and 1 seconds old, and a little.
	for _, c := range []struct {
		ms   int64
		want uint64
	}{{10_000, 0}, {3_500, 4}, {1_500, 8}, {1, 10}} {
		res := w.retain(r, Retain{Ms: c.ms})
		if c.want == 0 {
			if res.Code != core.OK || res.Trims != nil {
				t.Fatalf("nothing is older than %d ms: %+v", c.ms, res)
			}
			continue
		}
		if res.Code != core.OK || len(res.Trims) != 1 || res.Trims[0] != (format.Trim{Topic: "orders", LogStart: c.want}) {
			t.Fatalf("older than %d ms: %+v, want a trim to %d", c.ms, res, c.want)
		}
	}
	// What was trimmed already is not trimmed again.
	w.trim(4)
	if res := w.retain(r, Retain{Ms: 3_500}); res.Code != core.OK || res.Trims != nil {
		t.Fatalf("trimmed to there already: %+v", res)
	}
	before := s.Usage()
	if res := w.retain(r, Retain{Ms: 60_000}); res.Trims != nil {
		t.Fatalf("got %+v", res)
	}
	if used := s.Usage().Sub(before); used.Get+used.List != 0 {
		t.Fatalf("finding nothing old enough cost %v", used)
	}
}

// A log nobody reads can fill up behind a reader that saw it empty.
func TestRetentionByAgeLooksAgainWhereItSawNothing(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.produce(1)
	w.trim(1)
	spent := func(want uint64, start uint64) {
		t.Helper()
		before := s.Usage()
		res := w.retain(r, Retain{Ms: 5_000})
		var got uint64
		if len(res.Trims) == 1 {
			got = res.Trims[0].LogStart
		}
		if used := s.Usage().Sub(before); res.Code != core.OK || got != start || used.Get+used.List != want {
			t.Fatalf("got %+v for %v, want %d requests and a trim to %d", res, used, want, start)
		}
	}
	w.retain(r, Retain{Ms: 1})
	w.d.Advance(4 * time.Second)
	w.produce(2)
	// Whatever landed since the last look is too young to go.
	spent(0, 0)
	w.d.Advance(4 * time.Second)
	spent(2, 0)
	w.d.Advance(4 * time.Second)
	spent(1, 3)
	w.trim(3)
	w.d.Advance(10 * time.Second)
	spent(2, 0)
	w.d.Advance(4 * time.Second)
	spent(0, 0)
	w.d.Advance(4 * time.Second)
	spent(1, 0)
}

// Clocks jump. A commit stamped before its elders does not take them along.
func TestRetentionByAgeKeepsWhatFollowsAYoungCommit(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.produce(1)
	w.d.Advance(10 * time.Second)
	w.clock.Jump(time.Hour)
	w.produce(1)
	w.clock.Jump(-time.Hour)
	w.produce(1)
	w.d.Advance(10 * time.Second)
	if res := w.retain(r, Retain{Ms: 5_000}); len(res.Trims) != 1 || res.Trims[0].LogStart != 1 {
		t.Fatalf("got %+v", res)
	}
}

func TestRetentionBySizeKeepsTheNewestThatFit(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	var sizes []int64
	for i := range 6 {
		w.produce(2)
		sizes = append(sizes, int64(segmentOf(t, s, uint64(i+2)).Range.Length))
	}
	sum := func(from int) (n int64) {
		for _, b := range sizes[from:] {
			n += b
		}
		return n
	}
	for from := range sizes {
		for _, c := range []struct {
			bytes int64
			want  int
		}{{sum(from), from}, {sum(from) - 1, min(from+1, 5)}} {
			res := w.retain(r, Retain{Bytes: c.bytes})
			var got uint64
			if len(res.Trims) == 1 {
				got = res.Trims[0].LogStart
			}
			if res.Code != core.OK || got != uint64(2*c.want) {
				t.Fatalf("%d bytes of %v: %+v, want a trim to %d", c.bytes, sizes, res, 2*c.want)
			}
		}
	}
	// The stricter of two rules wins, and no rule keeps everything.
	w.d.Advance(time.Minute)
	if res := w.retain(r, Retain{Bytes: sum(2), Ms: 1000}); len(res.Trims) != 1 || res.Trims[0].LogStart != 12 {
		t.Fatalf("both rules: %+v", res)
	}
	if res := w.retain(r, Retain{}); res.Code != core.OK || res.Trims != nil {
		t.Fatalf("no rule: %+v", res)
	}
}

func TestRetentionSeesCommitsThisReaderHasNot(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	r := w.addReader("c1")
	w.produce(1)
	w.fetch(r, Fetch{})
	w.d.RunUntilIdle(time.Minute)
	w.produce(3)
	w.d.Advance(time.Minute)
	if res := w.retain(r, Retain{Ms: 1000}); len(res.Trims) != 1 || res.Trims[0].LogStart != 4 {
		t.Fatalf("got %+v", res)
	}
}
