package collect

import (
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/format"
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
	rep, err = Segments(t.Context(), s, Options{Cluster: "c1", Budget: &store.Budget{ClassA: 5, ClassB: 10}})
	if err != nil || rep.Code != core.Unavailable || !strings.Contains(rep.Reason, "budget") {
		t.Fatalf("%+v, %v", rep, err)
	}
	if _, err := Segments(t.Context(), s, Options{Cluster: "no/cluster"}); err == nil {
		t.Fatal("accepted a bad cluster name")
	}
}
