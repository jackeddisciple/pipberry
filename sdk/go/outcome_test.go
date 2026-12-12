package pipberry

import (
	"context"
	"errors"
	"testing"
	"time"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func TestWaitReportsAKnownOutcomeAfterItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 200 {
		r := newResult(1)
		r.resolve(7, nil)
		if off, err := r.Wait(ctx); off != 7 || err != nil {
			t.Fatalf("a committed record reported %d %v", off, err)
		}
	}
}

func TestMaxRecordBytesIsTheTopicCeiling(t *testing.T) {
	if MaxRecordBytes != format.MaxRecordLimit {
		t.Fatalf("MaxRecordBytes %d, the agent's ceiling is %d", MaxRecordBytes, format.MaxRecordLimit)
	}
}

// A record no topic can take fails at once without a request, and costs the
// partition nothing. One exactly at the ceiling is the agent's to judge.
func TestRecordsTooLargeForAnyTopicFailAtOnce(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1, MaxRecordBytes: MaxRecordBytes})
	p := c.Producer("orders", ProducerOptions{RetryTimeout: 5 * time.Second})
	ctx := testCtx(t)
	hdr := []Header{{Key: "k", Value: []byte("v")}}
	over := Record{Key: []byte("key"), Value: make([]byte, MaxRecordBytes-16-3-6+1), Headers: hdr}
	start := time.Now()
	if _, err := p.SendTo(ctx, 0, over).Wait(ctx); !errors.Is(err, ErrInvalid) || time.Since(start) > time.Second {
		t.Fatalf("oversized record: %v after %v", err, time.Since(start))
	}
	if n := len(f.seen()); n != 0 {
		t.Fatalf("sent %d requests for a record no topic accepts", n)
	}
	at := over
	at.Value = at.Value[:len(at.Value)-1]
	if off, err := p.SendTo(ctx, 0, at).Wait(ctx); err != nil || off != 0 {
		t.Fatalf("a record at the ceiling: %d %v", off, err)
	}
	if got := f.seen(); len(got) != 1 || got[0].Sequence != 0 {
		t.Fatalf("requests %d", len(got))
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// Batches never outgrow what any agent accepts in one request.
func TestBatchesStayWithinTheRecordCeiling(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(func(_ int, req *pipberryv1.ProduceRequest, _ func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_COMMITTED, FirstOffset: 0, LastOffset: uint64(len(req.Records) - 1)}, nil
	})
	p := c.Producer("orders", ProducerOptions{MaxBatchBytes: 64 << 20, MaxBatchDelay: time.Hour})
	ctx := testCtx(t)
	for range 20 {
		p.SendTo(ctx, 0, Record{Value: make([]byte, 1<<20)})
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for i, req := range f.seen() {
		size := 0
		for _, r := range req.Records {
			size += 16 + len(r.Value)
		}
		if size > MaxRecordBytes {
			t.Fatalf("request %d carries %d bytes", i, size)
		}
	}
}

func unavailableAfter(entered chan<- struct{}) func(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
	return func(int, *pipberryv1.ProduceRequest, func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		time.Sleep(5 * time.Millisecond)
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNAVAILABLE}, nil
	}
}

// When a partition breaks, only the batch in flight has an unknown outcome.
// Records still queued, and records sent later, never left the producer.
func TestRecordsNeverSentAreNotReportedUnknown(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	entered := make(chan struct{}, 1)
	f.setProduce(unavailableAfter(entered))
	p := c.Producer("orders", ProducerOptions{RetryTimeout: 200 * time.Millisecond})
	ctx := testCtx(t)
	first := p.SendTo(ctx, 0, Record{Value: []byte("a")})
	<-entered
	queued := p.SendTo(ctx, 0, Record{Value: []byte("b")})
	if _, err := first.Wait(ctx); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("the batch in flight: %v", err)
	}
	later := p.SendTo(ctx, 0, Record{Value: []byte("c")})
	for name, r := range map[string]*Result{"queued": queued, "later": later} {
		if _, err := r.Wait(ctx); !errors.Is(err, ErrNotSent) || errors.Is(err, ErrUnknownResult) {
			t.Errorf("%s record: %v", name, err)
		}
	}
	for i, req := range f.seen() {
		if req.Sequence != 0 || len(req.Records) != 1 || string(req.Records[0].Value) != "a" {
			t.Fatalf("request %d sent something other than the first batch", i)
		}
	}
}

// Close with a context that ends stops retries: the batch in flight is
// unknown, queued records are closed, never unknown.
func TestCloseFailsQueuedRecordsAsClosed(t *testing.T) {
	a := newAgent(t)
	f := newFront(t, a.url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	entered := make(chan struct{}, 1)
	f.setProduce(unavailableAfter(entered))
	p := c.Producer("orders", ProducerOptions{RetryTimeout: time.Minute})
	ctx := testCtx(t)
	first := p.SendTo(ctx, 0, Record{Value: []byte("a")})
	<-entered
	queued := p.SendTo(ctx, 0, Record{Value: []byte("b")})
	cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := p.Close(cctx); err == nil {
		t.Fatal("close reported success")
	}
	if _, err := first.Wait(ctx); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("the batch in flight: %v", err)
	}
	if _, err := queued.Wait(ctx); !errors.Is(err, ErrClosed) || errors.Is(err, ErrUnknownResult) {
		t.Fatalf("the queued record: %v", err)
	}
}
