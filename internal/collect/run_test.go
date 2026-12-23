package collect

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestARunReportsAndHoldsToItsBudget(t *testing.T) {
	s := memory.New(memory.Config{})
	for i := range byte(20) {
		body, _, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: 1, CreatedMs: 1, WriterAgent: "a", Intents: []format.Intent{{CG: "orders.g0", Gen: 1}}},
			[]format.Block{{Topic: "orders", Producer: format.UUID{1, 6: 0x70, 8: 0x80}, Records: []format.Record{{Value: []byte("x")}}}})
		if err != nil {
			t.Fatal(err)
		}
		s.Put(t.Context(), store.PutRequest{Key: format.SegmentKey(1, "a", 1, format.NewULID(1, [10]byte{i})), Body: body})
	}
	var told int
	rep, err := Segments(t.Context(), s, Options{Cluster: "c1", OnVerdict: func(v gc.Verdict) {
		if v.Why != gc.Open {
			t.Errorf("got %+v", v)
		}
		told++
	}})
	if err != nil || rep.Code != core.OK || rep.Open.Segments != 20 || told != 20 || rep.Deleted != 0 {
		t.Fatalf("%+v, %v, told %d", rep, err, told)
	}
	rep, err = Segments(t.Context(), store.Limit(s, store.Budget{ClassA: 5, ClassB: 10}), Options{Cluster: "c1"})
	if err != nil || rep.Code != core.Unavailable || !strings.Contains(rep.Reason, "budget") {
		t.Fatalf("%+v, %v", rep, err)
	}
	if _, err := Segments(t.Context(), s, Options{Cluster: "no/cluster"}); err == nil {
		t.Fatal("accepted a bad cluster name")
	}
}

// Logs prunes under a writer that goes on, and the next collection still
// knows what the pruned records proved.
func TestLogsArePrunedUnderAWriter(t *testing.T) {
	s := memory.New(memory.Config{})
	rt := runtime.New(runtime.Config{Store: store.Protect(s, store.RoleAgent)})
	defer rt.Close()
	w, err := writer.New(writer.Config{Cluster: "c1", CG: "orders.g0", Agent: "agent-a", Partitions: []format.PartitionRef{{Topic: "orders"}}, MaxBatchDelay: time.Millisecond, CheckpointEvery: 8, Stride: 8}, nil)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := rt.Spawn("w", w)
	if err != nil {
		t.Fatal(err)
	}
	seq := uint64(0)
	grow := func(n int) {
		t.Helper()
		for range n {
			r, err := actor.Call(t.Context(), writer.Produce{Topic: "orders", Producer: format.UUID{1, 6: 0x70, 8: 0x80}, Seq: seq, Records: []format.Record{{Value: []byte("v")}}})
			if err != nil || r.(writer.Result).Code != core.Committed {
				t.Fatalf("append: %+v, %v", r, err)
			}
			seq++
		}
	}
	grow(60)
	if _, err := actor.Call(t.Context(), writer.Trim{Topic: "orders", Before: 40}); err != nil {
		t.Fatal(err)
	}
	var told []gc.Pruned
	opts := Options{Cluster: "c1", Stride: 8, OnPruned: func(p gc.Pruned) { told = append(told, p) }, OnAlert: func(a core.Alert) { t.Errorf("alert %+v", a) }}
	plan := opts
	plan.DryRun = true
	would, err := Logs(t.Context(), s, plan)
	if err != nil || would.Code != core.OK || would.Records < 20 || would.Deleted != 0 || len(told) != 1 {
		t.Fatalf("plan %+v, %v, told %+v", would, err, told)
	}
	before := len(store.ListAll(t.Context(), s, store.ListRequest{Prefix: "cg/"}).Keys())
	stop, grown := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(grown)
		for {
			select {
			case <-stop:
				return
			default:
				grow(1)
			}
		}
	}()
	did, err := Logs(t.Context(), s, opts)
	close(stop)
	<-grown
	if err != nil || did.Code != core.OK || did.Records < would.Records || did.Deleted != did.Records+did.Checkpoints || did.Failed != 0 {
		t.Fatalf("%+v, %v; the plan was %+v", did, err, would)
	}
	if after := len(store.ListAll(t.Context(), s, store.ListRequest{Prefix: "cg/"}).Keys()); uint64(before) > uint64(after)+did.Deleted {
		t.Fatalf("%d keys before, %d after and %d deleted", before, after, did.Deleted)
	}
	rep, err := Segments(t.Context(), s, opts)
	if err != nil || rep.Code != core.OK || rep.Trimmed.Segments != 40 || rep.Unreadable.Segments != 0 || rep.Open.Segments != 0 {
		t.Fatalf("%+v, %v", rep, err)
	}
	if _, err := Logs(t.Context(), s, Options{Cluster: "c1"}); err == nil {
		t.Fatal("pruned a cluster that does not allow it")
	}
}
