package pipberry

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Two agents share a bucket. The partition moves by takeover, then back
// by handoff, while one producer keeps writing through the same client.
func TestOwnershipMovesBetweenAgentsUnderOneProducer(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	b := startAgent(t, s, "agent-b")
	c := dial(t, a.url, WithEndpoints(b.url))
	ctx := testCtx(t)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	p := c.Producer("orders", ProducerOptions{})
	send := func(from, to int) {
		t.Helper()
		var rs []*Result
		for i := from; i < to; i++ {
			rs = append(rs, p.SendTo(ctx, 0, Record{Value: fmt.Appendf(nil, "%d", i)}))
		}
		for i, r := range rs {
			if _, err := r.Wait(ctx); err != nil {
				t.Fatalf("record %d: %v", from+i, err)
			}
		}
	}
	send(0, 10)

	own, err := c.TakeOverPartition(ctx, "agent-b", "orders", 0)
	if err != nil || own != (Ownership{CommitGroup: "orders.g0", Owner: "agent-b", Epoch: 2}) {
		t.Fatalf("takeover %+v %v", own, err)
	}
	send(10, 20)

	if _, err := c.HandOffPartition(ctx, "orders", 0, "agent-b", true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("handoff to the owner itself: %v", err)
	}
	own, err = c.HandOffPartition(ctx, "orders", 0, "agent-a", true)
	if err != nil || own.Owner != "agent-a" || own.Epoch != 2 {
		t.Fatalf("handoff %+v %v", own, err)
	}
	info, err := dial(t, b.url).DescribePartition(ctx, "orders", 0)
	if err != nil || info.Successor != "agent-a" || !info.Sealed || info.Epoch != 2 {
		t.Fatalf("after the handoff %+v %v", info, err)
	}
	send(20, 30)
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}

	got := drain(t, c.Consumer("orders", 0, StopAtEnd()))
	if len(got) != 30 {
		t.Fatalf("read %d records", len(got))
	}
	for i, r := range got {
		if r.Offset != uint64(i) || string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("record %d: offset %d value %q", i, r.Offset, r.Value)
		}
	}
	if _, err := c.TakeOverPartition(ctx, "agent-z", "orders", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown agent: %v", err)
	}
	if _, err := c.TakeOverPartition(ctx, "", "nope", 0); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("unknown topic: %v", err)
	}
}
