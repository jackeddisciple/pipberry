package reader

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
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
