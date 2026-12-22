package pipberry

import (
	"context"
	"fmt"
	"math"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

type consumerOptions struct {
	from      uint64
	end       bool
	beginning bool
	fresh     bool
	maxBytes  uint32
	maxWait   time.Duration
	stopAtEnd bool
	group     string
	member    string
}

type ConsumerOption func(*consumerOptions)

// FromBeginning starts at the log start, following it if retention moves it.
func FromBeginning() ConsumerOption {
	return func(o *consumerOptions) { o.from, o.end, o.beginning = 0, false, true }
}

func FromOffset(off uint64) ConsumerOption {
	return func(o *consumerOptions) { o.from, o.end, o.beginning = off, false, false }
}

// FromEnd starts at the high watermark when the first fetch is made.
func FromEnd() ConsumerOption {
	return func(o *consumerOptions) { o.end, o.beginning = true, false }
}

// Fresh reads the newest committed head on every fetch instead of a head
// that may be one refresh interval old.
func Fresh() ConsumerOption { return func(o *consumerOptions) { o.fresh = true } }

func MaxBytes(n uint32) ConsumerOption { return func(o *consumerOptions) { o.maxBytes = n } }

// MaxWait is how long a fetch at the head waits for records (default 5s).
func MaxWait(d time.Duration) ConsumerOption { return func(o *consumerOptions) { o.maxWait = d } }

// StopAtEnd makes Next return false once the consumer reaches the high
// watermark, instead of waiting for more records.
func StopAtEnd() ConsumerOption { return func(o *consumerOptions) { o.stopAtEnd = true } }

// Consumer reads one partition in offset order. It is not safe for
// concurrent use.
type Consumer struct {
	c         *Client
	key       partKey
	opts      consumerOptions
	offset    uint64
	started   bool
	hwm       uint64
	logStart  uint64
	buf       []Record
	cur       Record
	err       error
	exhausted bool
	// group is nil for a consumer outside any group.
	group *membership
}

func (c *Client) Consumer(topic string, partition uint32, opts ...ConsumerOption) *Consumer {
	o := consumerOptions{beginning: true, maxWait: 5 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	if o.stopAtEnd {
		o.maxWait = 0
	}
	cons := &Consumer{c: c, key: partKey{topic, partition}, opts: o, offset: o.from}
	if o.group != "" || o.member != "" {
		cons.group = &membership{group: o.group, member: o.member}
	}
	return cons
}

// Next advances to the next record, fetching as needed. It returns false
// when ctx ends, on an error (see Err), or at the end with StopAtEnd.
func (c *Consumer) Next(ctx context.Context) bool {
	for {
		if len(c.buf) > 0 {
			c.cur, c.buf = c.buf[0], c.buf[1:]
			c.offset = c.cur.Offset + 1
			return true
		}
		if c.err != nil || c.exhausted {
			return false
		}
		if c.started && c.opts.stopAtEnd && c.offset >= c.hwm {
			c.exhausted = true
			return false
		}
		if err := c.fetch(ctx); err != nil {
			c.err = err
			return false
		}
	}
}

func (c *Consumer) Record() Record { return c.cur }

func (c *Consumer) Err() error { return c.err }

// Offset is the next offset Next will return.
func (c *Consumer) Offset() uint64 { return c.offset }

// HighWatermark is the next offset to be written, as of the last fetch.
func (c *Consumer) HighWatermark() uint64 { return c.hwm }

func (c *Consumer) LogStart() uint64 { return c.logStart }

func (c *Consumer) fetch(ctx context.Context) error {
	if err := c.join(ctx); err != nil {
		return err
	}
	offset, wait := c.offset, c.opts.maxWait
	if !c.started && c.opts.end {
		offset, wait = math.MaxUint64, 0
	}
	mode := pipberryv1.ReadMode_READ_MODE_CACHED
	if c.opts.fresh {
		mode = pipberryv1.ReadMode_READ_MODE_FRESH
	}
	req := &pipberryv1.FetchRequest{Topic: c.key.topic, Partition: c.key.partition, Offset: offset, MaxBytes: c.opts.maxBytes, Mode: mode, MaxWaitMs: uint32(wait / time.Millisecond)}
	for attempt := 0; ; attempt++ {
		ep := c.c.route(c.key)
		actx, cancel := context.WithTimeout(ctx, c.c.opts.attemptTimeout+wait)
		res, err := ep.api.Fetch(actx, connect.NewRequest(req))
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !retryable(err) {
				return adminError(err)
			}
			c.c.rotate(c.key, ep)
			if !sleep(ctx, c.c.backoff(attempt)) {
				return ctx.Err()
			}
			continue
		}
		m := res.Msg
		switch m.Result {
		case pipberryv1.Result_RESULT_OK:
			c.hwm, c.logStart = m.HighWatermark, m.LogStart
			if !c.started && c.opts.end {
				c.offset = m.HighWatermark
			}
			c.started = true
			for _, r := range m.Records {
				c.buf = append(c.buf, recordFromWire(r))
			}
			return nil
		case pipberryv1.Result_RESULT_OFFSET_OUT_OF_RANGE:
			if c.opts.beginning && c.offset < m.LogStart {
				c.offset, req.Offset = m.LogStart, m.LogStart
				continue
			}
			return fmt.Errorf("%w: offset %d, log holds %d..%d", ErrOffsetOutOfRange, c.offset, m.LogStart, m.HighWatermark)
		case pipberryv1.Result_RESULT_TOPIC_NOT_FOUND:
			return fmt.Errorf("%w: %s", ErrTopicNotFound, m.Reason)
		case pipberryv1.Result_RESULT_INVALID_REQUEST:
			return fmt.Errorf("%w: %s", ErrInvalid, m.Reason)
		default:
			c.c.rotate(c.key, ep)
			if !sleep(ctx, c.c.backoff(attempt)) {
				return ctx.Err()
			}
		}
	}
}

func recordFromWire(r *pipberryv1.FetchedRecord) Record {
	out := Record{Key: r.Key, Value: r.Value, Offset: r.Offset, Timestamp: time.UnixMilli(r.TimestampMs).UTC()}
	for _, h := range r.Headers {
		out.Headers = append(out.Headers, Header{Key: h.Key, Value: h.Value})
	}
	return out
}
