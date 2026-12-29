package pipberry

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

type Header struct {
	Key   string
	Value []byte
}

// Record is what producers send and consumers receive. A nil Key means no
// key; an empty non-nil Key is kept as empty.
type Record struct {
	Key     []byte
	Value   []byte
	Headers []Header
	// Offset and Timestamp are set on consumed records.
	Offset    uint64
	Timestamp time.Time
}

type ProducerOptions struct {
	// A partition's batch is sent when it reaches MaxBatchBytes or
	// MaxBatchDelay after its first record. Defaults: 1 MiB and 10ms.
	// MaxBatchBytes above MaxRecordBytes is lowered to it.
	MaxBatchBytes int
	MaxBatchDelay time.Duration
	// RetryTimeout is how long an ambiguous batch is retried before Wait
	// returns ErrUnknownResult. Default 2 minutes. One that an agent wants
	// later, as the token is over its limit, waits for as long as it says, or
	// fails with ErrOverLimit if that is past this.
	RetryTimeout time.Duration
	// ID is the producer ID; zero means a fresh UUIDv7. Reusing an ID across
	// producers is only safe if the new one continues the old sequences.
	ID [16]byte
}

// MaxRecordBytes is the largest record any topic accepts, measured as 16
// bytes plus key and value, plus 4 bytes, key and value per header.
const MaxRecordBytes = 8 << 20

const (
	DefaultMaxBatchBytes = 1 << 20
	DefaultMaxBatchDelay = 10 * time.Millisecond
	DefaultRetryTimeout  = 2 * time.Minute
)

// Producer sends records to one topic. Records sent to the same partition
// are committed in Send order. It is safe for concurrent use.
type Producer struct {
	c      *Client
	topic  string
	opts   ProducerOptions
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu         sync.Mutex
	parts      map[uint32]*partState
	closed     bool
	partitions uint32
	next       uint32
}

type partState struct {
	seq      uint64
	pending  []*pending
	bytes    int
	inflight []*pending
	sending  bool
	timer    *time.Timer
	broken   error
}

type pending struct {
	rec Record
	res *Result
}

// Result is the future of one record.
type Result struct {
	partition uint32
	done      chan struct{}
	offset    uint64
	err       error
}

func newResult(partition uint32) *Result {
	return &Result{partition: partition, done: make(chan struct{})}
}

func failed(partition uint32, err error) *Result {
	r := newResult(partition)
	r.resolve(0, err)
	return r
}

func (r *Result) resolve(off uint64, err error) {
	r.offset, r.err = off, err
	close(r.done)
}

// Wait returns the record's offset once committed.
func (r *Result) Wait(ctx context.Context) (uint64, error) {
	select {
	case <-r.done:
		return r.offset, r.err
	default:
	}
	select {
	case <-r.done:
		return r.offset, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (r *Result) Done() <-chan struct{} { return r.done }

func (r *Result) Partition() uint32 { return r.partition }

func (c *Client) Producer(topic string, opts ProducerOptions) *Producer {
	if opts.MaxBatchBytes <= 0 {
		opts.MaxBatchBytes = DefaultMaxBatchBytes
	}
	opts.MaxBatchBytes = min(opts.MaxBatchBytes, MaxRecordBytes)
	if opts.MaxBatchDelay <= 0 {
		opts.MaxBatchDelay = DefaultMaxBatchDelay
	}
	if opts.RetryTimeout <= 0 {
		opts.RetryTimeout = DefaultRetryTimeout
	}
	if opts.ID == ([16]byte{}) {
		opts.ID = NewProducerID()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Producer{c: c, topic: topic, opts: opts, ctx: ctx, cancel: cancel, parts: map[uint32]*partState{}}
}

func (p *Producer) ID() [16]byte { return p.opts.ID }

// Send picks the partition from the key (FNV-1a modulo the partition count)
// or round robin when the key is nil. The first call looks up the topic.
func (p *Producer) Send(ctx context.Context, r Record) *Result {
	n, err := p.partitionCount(ctx)
	if err != nil {
		return failed(0, err)
	}
	return p.SendTo(ctx, PartitionFor(r.Key, n, &p.next), r)
}

// PartitionFor is the default partitioner. rr advances for nil keys.
func PartitionFor(key []byte, partitions uint32, rr *uint32) uint32 {
	if key == nil {
		*rr++
		return (*rr - 1) % partitions
	}
	h := fnv.New32a()
	_, _ = h.Write(key)
	return h.Sum32() % partitions
}

func (p *Producer) partitionCount(ctx context.Context) (uint32, error) {
	p.mu.Lock()
	n := p.partitions
	p.mu.Unlock()
	if n > 0 {
		return n, nil
	}
	t, err := p.c.DescribeTopic(ctx, p.topic)
	if err != nil {
		return 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.partitions = t.Partitions
	return t.Partitions, nil
}

// SendTo queues a record for one partition. It never blocks on the network.
func (p *Producer) SendTo(_ context.Context, partition uint32, r Record) *Result {
	res := newResult(partition)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		res.resolve(0, ErrClosed)
		return res
	}
	if n := wireSize(r); n > MaxRecordBytes {
		res.resolve(0, fmt.Errorf("%w: record is %d bytes, no topic accepts more than %d", ErrInvalid, n, MaxRecordBytes))
		return res
	}
	ps := p.parts[partition]
	if ps == nil {
		ps = &partState{}
		p.parts[partition] = ps
	}
	if ps.broken != nil {
		res.resolve(0, notSent(ps.broken))
		return res
	}
	ps.pending = append(ps.pending, &pending{rec: r, res: res})
	ps.bytes += recordBytes(r)
	switch {
	case ps.sending:
	case ps.bytes >= p.opts.MaxBatchBytes:
		p.kick(partition, ps)
	case ps.timer == nil:
		ps.timer = time.AfterFunc(p.opts.MaxBatchDelay, func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			ps.timer = nil
			p.kick(partition, ps)
		})
	}
	return res
}

// wireSize measures a record the way agents check it against a limit.
func wireSize(r Record) int {
	n := 16 + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += 4 + len(h.Key) + len(h.Value)
	}
	return n
}

// notSentError names the failure that broke the partition without wrapping
// it: that outcome belongs to the batch that was in flight, not this record.
type notSentError struct{ cause error }

func (e notSentError) Error() string { return ErrNotSent.Error() + ": " + e.cause.Error() }

func (notSentError) Unwrap() error { return ErrNotSent }

func notSent(cause error) error { return notSentError{cause} }

func recordBytes(r Record) int {
	n := len(r.Key) + len(r.Value) + 16
	for _, h := range r.Headers {
		n += len(h.Key) + len(h.Value) + 8
	}
	return n
}

// kick starts the partition's sender unless it is running. Holds p.mu.
func (p *Producer) kick(partition uint32, ps *partState) {
	if ps.timer != nil {
		ps.timer.Stop()
		ps.timer = nil
	}
	if ps.sending || len(ps.pending) == 0 {
		return
	}
	ps.sending = true
	p.wg.Add(1)
	go p.sender(partition, ps)
}

// sender sends one batch at a time, in order, until nothing is pending.
// Records queued while a batch is in flight form the next batch.
func (p *Producer) sender(partition uint32, ps *partState) {
	defer p.wg.Done()
	for {
		p.mu.Lock()
		if len(ps.pending) == 0 {
			ps.sending = false
			p.mu.Unlock()
			return
		}
		n, size := 0, 0
		for n < len(ps.pending) && (n == 0 || size+recordBytes(ps.pending[n].rec) <= p.opts.MaxBatchBytes) {
			size += recordBytes(ps.pending[n].rec)
			n++
		}
		batch := ps.pending[:n:n]
		ps.pending, ps.bytes, ps.inflight = ps.pending[n:], ps.bytes-size, batch
		seq := ps.seq
		p.mu.Unlock()

		first, out, err := p.produce(partition, seq, batch)

		p.mu.Lock()
		ps.inflight = nil
		switch out {
		case committed:
			ps.seq = seq + 1
		case broken:
			ps.broken = err
		case refused:
		}
		for i, b := range batch {
			if err != nil {
				b.res.resolve(0, err)
			} else {
				b.res.resolve(first+uint64(i), nil)
			}
		}
		if ps.broken != nil {
			why := notSent(ps.broken)
			if p.ctx.Err() != nil {
				why = ErrClosed
			}
			for _, b := range ps.pending {
				b.res.resolve(0, why)
			}
			ps.pending, ps.bytes = nil, 0
		}
		p.mu.Unlock()
	}
}

type outcome int

const (
	committed outcome = iota // the sequence is used, even if err is set
	refused                  // nothing was written; the sequence is reused
	broken                   // the sequence's fate is unknown or refused
)

// produce sends one batch with identical bytes until the agent answers
// definitively or the retry timeout passes.
func (p *Producer) produce(partition uint32, seq uint64, batch []*pending) (uint64, outcome, error) {
	req := &pipberryv1.ProduceRequest{Topic: p.topic, Partition: partition, ProducerId: p.opts.ID[:], Sequence: seq, Records: make([]*pipberryv1.Record, len(batch))}
	for i, b := range batch {
		req.Records[i] = recordToWire(b.rec)
	}
	k := partKey{p.topic, partition}
	deadline := time.Now().Add(p.opts.RetryTimeout)
	var last error
	// After an ambiguous attempt a refusal no longer proves the sequence
	// unused, so reusing it would risk re-numbering a landed batch.
	ambiguous := false
	refuse := func(err error) (uint64, outcome, error) {
		if ambiguous {
			return 0, broken, fmt.Errorf("%w: sequence %d refused after an ambiguous attempt: %w", ErrUnknownResult, seq, err)
		}
		return 0, refused, err
	}
	var wait time.Duration
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if time.Now().After(deadline) {
				return 0, broken, fmt.Errorf("%w: %s partition %d sequence %d, retried for %v: %w", ErrUnknownResult, p.topic, partition, seq, p.opts.RetryTimeout, last)
			}
			if !sleep(p.ctx, wait+p.c.backoff(attempt-1)) {
				if !ambiguous {
					return 0, broken, fmt.Errorf("%w: %w", ErrClosed, last)
				}
				return 0, broken, fmt.Errorf("%w: %s partition %d sequence %d: producer closed while retrying: %w", ErrUnknownResult, p.topic, partition, seq, last)
			}
		} else if p.ctx.Err() != nil {
			return 0, broken, ErrClosed
		}
		ep := p.c.route(k)
		actx, cancel := context.WithTimeout(p.ctx, p.c.opts.attemptTimeout)
		res, rerr := ep.api.Produce(actx, connect.NewRequest(req))
		cancel()
		if rerr != nil {
			last = rerr
			if code := connect.CodeOf(rerr); code == connect.CodeUnauthenticated || code == connect.CodePermissionDenied || code == connect.CodeInvalidArgument {
				return refuse(rerr)
			}
			if wait = comeBack(rerr); wait > 0 {
				if time.Now().Add(wait).After(deadline) {
					return refuse(adminError(rerr))
				}
				continue
			}
			ambiguous = true
			p.c.rotate(k, ep)
			continue
		}
		wait = 0
		m := res.Msg
		switch m.Result {
		case pipberryv1.Result_RESULT_COMMITTED, pipberryv1.Result_RESULT_DUPLICATE:
			if m.OutOfWindow {
				return 0, committed, fmt.Errorf("%w: sequence %d was committed earlier but its offsets are no longer known", ErrUnknownResult, seq)
			}
			if m.LastOffset < m.FirstOffset || m.LastOffset-m.FirstOffset+1 != uint64(len(batch)) {
				return 0, committed, fmt.Errorf("%w: agent answered offsets %d..%d for %d records", ErrUnknownResult, m.FirstOffset, m.LastOffset, len(batch))
			}
			return m.FirstOffset, committed, nil
		case pipberryv1.Result_RESULT_NOT_OWNER:
			last = fmt.Errorf("not owner, owner is %q", m.OwnerHint)
			p.c.redirect(p.ctx, k, m.OwnerHint, m.OwnerEndpoint, ep)
		case pipberryv1.Result_RESULT_UNKNOWN_RESULT, pipberryv1.Result_RESULT_UNAVAILABLE:
			last = fmt.Errorf("%s: %s", m.Result, m.Reason)
			ambiguous = true
		case pipberryv1.Result_RESULT_INVALID_REQUEST:
			return refuse(fmt.Errorf("%w: %s", ErrInvalid, m.Reason))
		case pipberryv1.Result_RESULT_TOPIC_NOT_FOUND:
			return refuse(fmt.Errorf("%w: %s", ErrTopicNotFound, m.Reason))
		case pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE, pipberryv1.Result_RESULT_UNKNOWN_PRODUCER:
			kind := ErrOutOfOrderSequence
			if m.Result == pipberryv1.Result_RESULT_UNKNOWN_PRODUCER {
				kind = ErrUnknownProducer
			}
			err := fmt.Errorf("%w: %s partition %d sequence %d: %s", kind, p.topic, partition, seq, m.Reason)
			if ambiguous {
				err = fmt.Errorf("%w: %w", ErrUnknownResult, err)
			}
			return 0, broken, err
		default:
			return 0, broken, fmt.Errorf("%w: unexpected answer %s", ErrUnknownResult, m.Result)
		}
	}
}

func recordToWire(r Record) *pipberryv1.Record {
	w := &pipberryv1.Record{Key: r.Key, Value: r.Value}
	for _, h := range r.Headers {
		w.Headers = append(w.Headers, &pipberryv1.Header{Key: h.Key, Value: h.Value})
	}
	return w
}

// Flush sends everything queued and waits for the outcome of every record
// queued before the call. It returns the first record error.
func (p *Producer) Flush(ctx context.Context) error {
	p.mu.Lock()
	var waits []*Result
	for part, ps := range p.parts {
		for _, b := range ps.inflight {
			waits = append(waits, b.res)
		}
		for _, b := range ps.pending {
			waits = append(waits, b.res)
		}
		p.kick(part, ps)
	}
	p.mu.Unlock()
	var first error
	for _, r := range waits {
		if _, err := r.Wait(ctx); err != nil && first == nil {
			first = err
			if ctx.Err() != nil {
				return err
			}
		}
	}
	return first
}

// Close flushes and stops the producer. If ctx ends first, retries stop:
// records in flight then fail with ErrUnknownResult, and queued ones and those
// no agent has taken in with ErrClosed.
func (p *Producer) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	err := p.Flush(ctx)
	if ctx.Err() != nil {
		p.cancel()
	}
	p.wg.Wait()
	p.cancel()
	return err
}
