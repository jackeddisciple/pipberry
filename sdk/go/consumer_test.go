package pipberry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func produceN(t *testing.T, c *Client, partition uint32, from, n int) {
	t.Helper()
	p := c.Producer("orders", ProducerOptions{})
	for i := from; i < from+n; i++ {
		p.SendTo(testCtx(t), partition, Record{Key: fmt.Appendf(nil, "k%d", i), Value: fmt.Appendf(nil, "v%d", i), Headers: []Header{{Key: "i", Value: []byte{byte(i)}}}})
	}
	if err := p.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func drain(t *testing.T, cons *Consumer) []Record {
	t.Helper()
	var out []Record
	for cons.Next(testCtx(t)) {
		out = append(out, cons.Record())
	}
	if err := cons.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestConsumerReadsToTheEnd(t *testing.T) {
	c := dial(t, newAgent(t).url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 2})
	before := time.Now().Add(-time.Second)
	produceN(t, c, 1, 0, 50)
	for _, opts := range [][]ConsumerOption{{StopAtEnd()}, {StopAtEnd(), Fresh()}, {StopAtEnd(), MaxBytes(1)}} {
		cons := c.Consumer("orders", 1, opts...)
		got := drain(t, cons)
		if len(got) != 50 || cons.Offset() != 50 || cons.HighWatermark() != 50 || cons.LogStart() != 0 {
			t.Fatalf("read %d, offset %d, hwm %d", len(got), cons.Offset(), cons.HighWatermark())
		}
		for i, r := range got {
			if r.Offset != uint64(i) || string(r.Key) != fmt.Sprintf("k%d", i) || string(r.Value) != fmt.Sprintf("v%d", i) || r.Headers[0].Value[0] != byte(i) || r.Timestamp.Before(before) {
				t.Fatalf("record %d: %+v", i, r)
			}
		}
		if cons.Next(testCtx(t)) {
			t.Fatal("Next after the end")
		}
	}
	if got := drain(t, c.Consumer("orders", 0, StopAtEnd())); len(got) != 0 {
		t.Fatalf("empty partition gave %d", len(got))
	}
	if got := drain(t, c.Consumer("orders", 1, FromOffset(45), StopAtEnd())); len(got) != 5 || got[0].Offset != 45 {
		t.Fatalf("from 45: %d records", len(got))
	}
}

func TestConsumerFollowsFromTheEnd(t *testing.T) {
	c := dial(t, newAgent(t).url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	produceN(t, c, 0, 0, 5)
	cons := c.Consumer("orders", 0, FromEnd(), MaxWait(100*time.Millisecond))
	got := make(chan Record, 10)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for cons.Next(ctx) {
			got <- cons.Record()
		}
	}()
	time.Sleep(150 * time.Millisecond)
	produceN(t, c, 0, 5, 3)
	for i := range 3 {
		select {
		case r := <-got:
			if r.Offset != uint64(5+i) {
				t.Fatalf("followed record %d at offset %d", i, r.Offset)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("new records never arrived")
		}
	}
	cancel()
	<-done
	if !errors.Is(cons.Err(), context.Canceled) {
		t.Fatalf("err %v", cons.Err())
	}
}

func TestConsumerErrors(t *testing.T) {
	c := dial(t, newAgent(t).url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	for name, cons := range map[string]*Consumer{
		"missing topic":     c.Consumer("nope", 0),
		"missing partition": c.Consumer("orders", 3),
	} {
		if cons.Next(testCtx(t)) || !errors.Is(cons.Err(), ErrTopicNotFound) {
			t.Errorf("%s: %v", name, cons.Err())
		}
	}
	if cons := c.Consumer("bad/topic", 0); cons.Next(testCtx(t)) || !errors.Is(cons.Err(), ErrInvalid) {
		t.Errorf("bad topic: %v", cons.Err())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if cons := c.Consumer("orders", 0, MaxWait(time.Second)); cons.Next(ctx) || !errors.Is(cons.Err(), context.DeadlineExceeded) {
		t.Errorf("deadline: %v", cons.Err())
	}
}

func TestConsumerFailsOverToAnotherEndpoint(t *testing.T) {
	a := newAgent(t)
	dead := newAgent(t)
	dead.srv.Close()
	c := dial(t, dead.url, WithEndpoints(a.url))
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	produceN(t, c, 0, 0, 3)
	if got := drain(t, c.Consumer("orders", 0, StopAtEnd())); len(got) != 3 {
		t.Fatalf("read %d", len(got))
	}
}
