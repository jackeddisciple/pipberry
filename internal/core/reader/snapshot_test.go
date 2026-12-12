package reader

import (
	"testing"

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
