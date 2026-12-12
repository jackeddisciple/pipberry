package reader

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func (w *world) snapshot(node string) SnapshotResult {
	w.t.Helper()
	return w.await(w.d.Call(node, Snapshot{})).(SnapshotResult)
}

func TestSnapshotOfAnEmptyGroup(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	r := w.addReader("c1")
	got := w.snapshot(r)
	if got.Code != core.OK || got.State.Head() != 0 {
		t.Fatalf("snapshot %+v", got)
	}
}

func TestSnapshotIsFreshAndValidated(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(3)
	r := w.addReader("c1")
	first := w.snapshot(r)
	if first.Code != core.OK || first.State.Head() != 2 || first.State.Owner() != "agent-a" {
		t.Fatalf("first snapshot %+v", first)
	}
	if p, _ := first.State.Partition(p0); p.Next != 3 {
		t.Fatalf("next offset %d", p.Next)
	}
	w.produce(2)
	second := w.snapshot(r)
	if second.State.Head() != 3 {
		t.Fatalf("a later snapshot reports head %d", second.State.Head())
	}
	if first.State.Head() != 2 {
		t.Fatal("a snapshot changed after it was handed out")
	}
}

func TestSnapshotRefusesABrokenChain(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	overwrite(t, s, format.LogKey(cg, 2), []byte(`{"format":1}`))
	r := w.addReader("c1")
	if got := w.snapshot(r); got.Code != core.Unavailable || got.State != nil {
		t.Fatalf("snapshot %+v", got)
	}
	if got := w.snapshot(r); got.Code != core.Unavailable {
		t.Fatalf("halted reader answered %+v", got)
	}
}

func TestSnapshotFailsWhileTheStoreIsDown(t *testing.T) {
	w, s := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(1)
	s.Inject(memory.Rule{Op: store.OpGet, Fault: memory.Fault{Reject: store.Fatal}})
	r := w.addReader("c1")
	if got := w.snapshot(r); got.Code != core.Unavailable {
		t.Fatalf("snapshot %+v", got)
	}
	s.ClearFaults()
	if got := w.snapshot(r); got.Code != core.OK || got.State.Head() != 2 {
		t.Fatalf("snapshot after recovery %+v", got)
	}
}

// A group opens by snapshotting its empty chain before the writer creates
// genesis. A cached fetch inside the refresh window must not then call the
// partition missing: only a head read after the fetch arrived can say so.
func TestStaleHeadNeverAnswersTopicNotFound(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	r := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour})
	if got := w.snapshot(r); got.State.Head() != 0 {
		t.Fatalf("snapshot %+v", got)
	}
	w.addWriter()
	w.produce(2)
	res := w.fetch(r, Fetch{Mode: Cached})
	w.check(res, 0)
	if len(res.Records) != 2 {
		t.Fatalf("cached fetch after genesis: %+v", res)
	}
	if got := w.fetch(r, Fetch{Topic: "orders", Partition: 7, Mode: Cached}); got.Code != core.TopicNotFound {
		t.Fatalf("a partition outside the group: %+v", got)
	}
}

// A writer on the same agent says what it acknowledged; a cached fetch that
// is behind that waits for a fresh head, so a client reads its own acks.
func TestAcknowledgedOffsetsAreReadFromCache(t *testing.T) {
	w, _ := memWorld(t, memory.Config{})
	w.addWriter()
	w.produce(2)
	r := w.addReaderWith(Config{Cluster: "c1", RefreshInterval: time.Hour})
	w.check(w.fetch(r, Fetch{Mode: Cached}), 0)
	acked := w.produce(3)
	if got := w.fetch(r, Fetch{Mode: Cached}); len(got.Records) != 2 {
		t.Fatalf("without a hint the cached head may lag; got %d records", len(got.Records))
	}
	if got := w.await(w.d.Call(r, Acked{Ref: p0, Next: acked.Last + 1})); got != (AckedResult{}) {
		t.Fatalf("ack answered %+v", got)
	}
	res := w.fetch(r, Fetch{Mode: Cached})
	w.check(res, 0)
	if res.HighWatermark != 5 || len(res.Records) != 5 {
		t.Fatalf("cached fetch after the ack: hwm %d, %d records", res.HighWatermark, len(res.Records))
	}
	mark := len(w.d.Log())
	w.fetch(r, Fetch{Mode: Cached})
	for _, e := range w.d.Log()[mark:] {
		if e.Node == r && len(all[core.StoreGet](e.Effects)) > 0 {
			t.Fatalf("a caught-up cached fetch read the store: %+v", e.Effects)
		}
	}
}
