package reader

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestReachAnswersFromWhatIsKnownAndLooksOnlyPastIt(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(3)
	r := w.addReader("c1")
	reach := func(p uint32, offset uint64) Result {
		t.Helper()
		return w.await(w.d.Call(r, Reach{Ref: format.PartitionRef{Topic: "orders", Partition: p}, Offset: offset})).(Result)
	}
	if res := reach(0, 3); res.Code != core.OK || res.HighWatermark != 3 || len(res.Records) != 0 {
		t.Fatalf("3 of 3: %+v", res)
	}
	w.d.RunUntilIdle(time.Minute)
	before := s.Usage()
	for off := range uint64(4) {
		if res := reach(0, off); res.Code != core.OK {
			t.Fatalf("%d of 3: %+v", off, res)
		}
	}
	w.d.Advance(time.Minute)
	if used := s.Usage().Sub(before); used.Get+used.List+used.Put != 0 {
		t.Fatalf("offsets known to exist cost %v", used)
	}
	if res := reach(0, 4); res.Code != core.OffsetOutOfRange || res.HighWatermark != 3 || res.Reason == "" {
		t.Fatalf("4 of 3: %+v", res)
	}
	w.produce(2)
	if res := reach(0, 5); res.Code != core.OK || res.HighWatermark != 5 {
		t.Fatalf("5 of 5 right after the append: %+v", res)
	}
	if res := reach(7, 1); res.Code != core.TopicNotFound {
		t.Fatalf("unknown partition: %+v", res)
	}
	if res := w.await(w.d.Call(r, Reach{Ref: format.PartitionRef{Topic: "bad topic"}})).(Result); res.Code != core.InvalidRequest {
		t.Fatalf("bad topic: %+v", res)
	}
}
