package pipberry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

func TestProducerRoundTrip(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 3})
	p := c.Producer("orders", ProducerOptions{MaxBatchDelay: 5 * time.Millisecond})
	ctx := testCtx(t)

	type sent struct {
		key, value string
		res        *Result
	}
	var mu sync.Mutex
	var all []sent
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			var mine []*Result
			for i := range 75 {
				key := fmt.Sprintf("k%d", (g*75+i)%17)
				value := fmt.Sprintf("g%d-%d", g, i)
				r := p.Send(ctx, Record{Key: []byte(key), Value: []byte(value), Headers: []Header{{Key: "g", Value: []byte{byte(g)}}}})
				mine = append(mine, r)
				mu.Lock()
				all = append(all, sent{key, value, r})
				mu.Unlock()
			}
			// One goroutine's records to a partition commit in send order.
			last := map[uint32]uint64{}
			for _, r := range mine {
				off, err := r.Wait(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if prev, ok := last[r.Partition()]; ok && off <= prev {
					t.Errorf("partition %d: offset %d after %d", r.Partition(), off, prev)
				}
				last[r.Partition()] = off
			}
		})
	}
	wg.Wait()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	logs := map[uint32][]string{}
	for part := range uint32(3) {
		for _, r := range fetchAll(t, a.url, "orders", part) {
			logs[part] = append(logs[part], string(r.Key)+"="+string(r.Value))
		}
	}
	total := 0
	for _, s := range all {
		off, err := s.res.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var rr uint32
		if want := PartitionFor([]byte(s.key), 3, &rr); s.res.Partition() != want {
			t.Fatalf("key %s went to %d, partitioner says %d", s.key, s.res.Partition(), want)
		}
		if got := logs[s.res.Partition()][off]; got != s.key+"="+s.value {
			t.Fatalf("offset %d of partition %d holds %s, want %s=%s", off, s.res.Partition(), got, s.key, s.value)
		}
		total++
	}
	if n := len(logs[0]) + len(logs[1]) + len(logs[2]); n != total || total != 300 {
		t.Fatalf("log holds %d records, sent %d", n, total)
	}
}

func TestRecordsAreBatched(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	p := c.Producer("orders", ProducerOptions{MaxBatchDelay: 50 * time.Millisecond})
	var rs []*Result
	for i := range 200 {
		rs = append(rs, p.SendTo(testCtx(t), 0, Record{Value: fmt.Appendf(nil, "%d", i)}))
	}
	for i, r := range rs {
		if off, err := r.Wait(testCtx(t)); err != nil || off != uint64(i) {
			t.Fatalf("record %d: %d %v", i, off, err)
		}
	}
	if n := len(f.seen()); n > 3 {
		t.Fatalf("200 records took %d requests", n)
	}
	small := c.Producer("orders", ProducerOptions{MaxBatchBytes: 64, MaxBatchDelay: time.Hour})
	before := len(f.seen())
	if _, err := small.SendTo(testCtx(t), 0, Record{Value: bytes.Repeat([]byte{1}, 100)}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if len(f.seen()) != before+1 {
		t.Fatal("a full batch waited for the delay")
	}
}

func dropReply(err error) func(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
	return func(n int, _ *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		res, ferr := forward()
		if n == 0 {
			return nil, err
		}
		return res, ferr
	}
}

func TestLostReplyIsRetriedWithIdenticalBytes(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(dropReply(connect.NewError(connect.CodeUnavailable, errors.New("connection reset"))))
	p := c.Producer("orders", ProducerOptions{})
	r1 := p.SendTo(testCtx(t), 0, Record{Key: []byte("a"), Value: []byte("1")})
	r2 := p.SendTo(testCtx(t), 0, Record{Value: []byte("2")})
	if off, err := r2.Wait(testCtx(t)); err != nil || off != 1 {
		t.Fatalf("r2 %d %v", off, err)
	}
	if off, _ := r1.Wait(testCtx(t)); off != 0 {
		t.Fatalf("r1 %d", off)
	}
	seen := f.seen()
	if len(seen) != 2 || !proto.Equal(seen[0], seen[1]) || seen[0].Sequence != 0 {
		t.Fatalf("retry was not identical: %v", seen)
	}
	if got := fetchAll(t, a.url, "orders", 0); len(got) != 2 {
		t.Fatalf("log holds %d records", len(got))
	}
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("3")}).Wait(testCtx(t)); err != nil || f.seen()[2].Sequence != 1 {
		t.Fatalf("next batch: %v %v", err, f.seen()[2])
	}
}

func TestUnknownResultAndUnavailableAreRetried(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(func(n int, _ *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		switch n {
		case 0:
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNAVAILABLE}, nil
		case 1:
			if _, err := forward(); err != nil {
				return nil, err
			}
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNKNOWN_RESULT}, nil
		}
		return forward()
	})
	p := c.Producer("orders", ProducerOptions{})
	if off, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != 0 {
		t.Fatalf("%d %v", off, err)
	}
	if got := fetchAll(t, a.url, "orders", 0); len(got) != 1 || len(f.seen()) != 3 {
		t.Fatalf("log %d records after %d requests", len(got), len(f.seen()))
	}
}

func TestNotOwnerFollowsTheHint(t *testing.T) {
	a := newAgent(t)
	wrong := newFront(t, a.url, "agent-a")
	wrong.setProduce(func(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_NOT_OWNER, OwnerHint: "agent-b"}, nil
	})
	c := dial(t, wrong.url, WithEndpoints(a.url))
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	p := c.Producer("orders", ProducerOptions{})
	for i := range 3 {
		if off, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != uint64(i) {
			t.Fatalf("%d %v", off, err)
		}
	}
	if n := len(wrong.seen()); n != 1 {
		t.Fatalf("the wrong agent got %d produces; the route did not stick", n)
	}
}

func TestNotOwnerWithoutHintTriesTheNextEndpoint(t *testing.T) {
	a := newAgent(t)
	wrong := newFront(t, a.url, "agent-a")
	wrong.setProduce(func(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_NOT_OWNER}, nil
	})
	c := dial(t, wrong.url, WithEndpoints(a.url))
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	if _, err := c.Producer("orders", ProducerOptions{}).SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func TestSequenceRefusalBreaksOnlyThatPartition(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 2})
	f.setProduce(func(_ int, req *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		if req.Partition == 0 {
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE, Reason: "expected 3"}, nil
		}
		return forward()
	})
	p := c.Producer("orders", ProducerOptions{})
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); !errors.Is(err, ErrOutOfOrderSequence) || !errors.Is(err, ErrSequence) || errors.Is(err, ErrUnknownProducer) || errors.Is(err, ErrUnknownResult) {
		t.Fatalf("got %v", err)
	}
	sent := len(f.seen())
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("y")}).Wait(testCtx(t)); !errors.Is(err, ErrNotSent) {
		t.Fatalf("broken partition accepted a record: %v", err)
	}
	if len(f.seen()) != sent {
		t.Fatal("broken partition sent a request")
	}
	if _, err := p.SendTo(testCtx(t), 1, Record{Value: []byte("z")}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func TestRefusedBatchKeepsItsSequence(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1, MaxRecordBytes: 1024})
	p := c.Producer("orders", ProducerOptions{})
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: make([]byte, 2048)}).Wait(testCtx(t)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized record: %v", err)
	}
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("ok")}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	seen := f.seen()
	if len(seen) != 2 || seen[0].Sequence != 0 || seen[1].Sequence != 0 {
		t.Fatalf("sequences %v", seen)
	}
}

func TestRefusalAfterAmbiguityBreaksThePartition(t *testing.T) {
	firsts := map[string]func() (*pipberryv1.ProduceResponse, error){
		"unknown result": func() (*pipberryv1.ProduceResponse, error) {
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNKNOWN_RESULT}, nil
		},
		"unavailable": func() (*pipberryv1.ProduceResponse, error) {
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNAVAILABLE}, nil
		},
		"lost reply": func() (*pipberryv1.ProduceResponse, error) {
			return nil, connect.NewError(connect.CodeDeadlineExceeded, errors.New("timeout"))
		},
	}
	for name, first := range firsts {
		t.Run(name, func(t *testing.T) {
			a := newAgent(t)
			f := newFront(t, a.url, "agent-b")
			c := dial(t, f.url)
			createTopic(t, c, "orders", TopicSpec{Partitions: 1})
			f.setProduce(func(n int, _ *pipberryv1.ProduceRequest, _ func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
				if n == 0 {
					return first()
				}
				return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_INVALID_REQUEST, Reason: "record too large"}, nil
			})
			p := c.Producer("orders", ProducerOptions{})
			if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); !errors.Is(err, ErrUnknownResult) || !errors.Is(err, ErrInvalid) {
				t.Fatalf("got %v", err)
			}
			sent := len(f.seen())
			if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("y")}).Wait(testCtx(t)); !errors.Is(err, ErrNotSent) || errors.Is(err, ErrUnknownResult) {
				t.Fatalf("a record after the break: %v", err)
			}
			if len(f.seen()) != sent {
				t.Fatal("partition reused a doubtful sequence")
			}
		})
	}
}

func alwaysUnavailable(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("down"))
}

func TestRetriesStopAtTheRetryTimeout(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(alwaysUnavailable)
	p := c.Producer("orders", ProducerOptions{RetryTimeout: 100 * time.Millisecond})
	r := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")})
	queued := p.SendTo(testCtx(t), 0, Record{Value: []byte("y")})
	if _, err := r.Wait(testCtx(t)); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("got %v", err)
	}
	if _, err := queued.Wait(testCtx(t)); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("queued record: %v", err)
	}
	if len(f.seen()) < 2 {
		t.Fatalf("only %d attempts", len(f.seen()))
	}
}

func TestCloseFlushesThenRefuses(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	p := c.Producer("orders", ProducerOptions{MaxBatchDelay: time.Hour})
	r := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")})
	if err := p.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.Done():
	default:
		t.Fatal("close returned before the record settled")
	}
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("y")}).Wait(testCtx(t)); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	if err := p.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func TestCloseWithAnEndedContextStopsRetrying(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(alwaysUnavailable)
	p := c.Producer("orders", ProducerOptions{RetryTimeout: time.Hour})
	r := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close: %v", err)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("close kept retrying")
	}
	if _, err := r.Wait(testCtx(t)); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("in-flight record: %v", err)
	}
}

func TestSendToAMissingTopic(t *testing.T) {
	c := dial(t, newAgent(t).url)
	if _, err := c.Producer("nope", ProducerOptions{}).Send(testCtx(t), Record{Value: []byte("x")}).Wait(testCtx(t)); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("got %v", err)
	}
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	if _, err := c.Producer("orders", ProducerOptions{}).SendTo(testCtx(t), 5, Record{Value: []byte("x")}).Wait(testCtx(t)); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("missing partition: %v", err)
	}
}

func TestPartitionFor(t *testing.T) {
	var rr uint32
	for i := range 6 {
		if got := PartitionFor(nil, 3, &rr); got != uint32(i%3) {
			t.Fatalf("round robin %d gave %d", i, got)
		}
	}
	// FNV-1a 32 of "order-42" is 0x572446f4; other SDKs must agree.
	if got := PartitionFor([]byte("order-42"), 1000, &rr); got != 0x572446f4%1000 {
		t.Fatalf("order-42 -> %d", got)
	}
	// FNV-1a 32 of the empty key is the offset basis 0x811c9dc5.
	if got := PartitionFor([]byte{}, 7, &rr); got != 0x811c9dc5%7 || rr != 6 {
		t.Fatalf("empty key -> %d, round robin moved to %d", got, rr)
	}
}

func TestProducerIDsAreUUIDv7(t *testing.T) {
	before := time.Now().UnixMilli()
	a, b := NewProducerID(), NewProducerID()
	if a == b || a[6]>>4 != 7 || a[8]>>6 != 2 {
		t.Fatalf("%x %x", a, b)
	}
	ms := int64(a[0])<<40 | int64(a[1])<<32 | int64(a[2])<<24 | int64(a[3])<<16 | int64(a[4])<<8 | int64(a[5])
	if ms < before || ms > time.Now().UnixMilli() {
		t.Fatalf("timestamp %d not in [%d, now]", ms, before)
	}
}

func TestSequenceRefusalsKeepTheirKindAndRespectAmbiguity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		answers   []pipberryv1.Result
		want      error
		ambiguous bool
	}{
		{"unknown producer", []pipberryv1.Result{pipberryv1.Result_RESULT_UNKNOWN_PRODUCER}, ErrUnknownProducer, false},
		{"out of order after an unknown result", []pipberryv1.Result{pipberryv1.Result_RESULT_UNKNOWN_RESULT, pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE}, ErrOutOfOrderSequence, true},
		{"unknown producer after unavailable", []pipberryv1.Result{pipberryv1.Result_RESULT_UNAVAILABLE, pipberryv1.Result_RESULT_UNKNOWN_PRODUCER}, ErrUnknownProducer, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAgent(t)
			f := newFront(t, a.url, "agent-b")
			c := dial(t, f.url)
			createTopic(t, c, "orders", TopicSpec{Partitions: 1})
			f.setProduce(func(i int, _ *pipberryv1.ProduceRequest, _ func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
				return &pipberryv1.ProduceResponse{Result: tc.answers[min(i, len(tc.answers)-1)], Reason: "scripted"}, nil
			})
			_, err := c.Producer("orders", ProducerOptions{}).SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t))
			if !errors.Is(err, tc.want) || !errors.Is(err, ErrSequence) || errors.Is(err, ErrUnknownResult) != tc.ambiguous {
				t.Fatalf("got %v", err)
			}
		})
	}
}
