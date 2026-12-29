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
	trimmed   Trimmed
}

type ConsumerOption func(*consumerOptions)

// Trimmed is what a consumer does when retention has trimmed the records
// it was to read next.
type Trimmed uint8

const (
	// FailTrimmed ends the consumer with ErrOffsetOutOfRange.
	FailTrimmed Trimmed = iota + 1
	// SkipTrimmed goes on at the log start. Skipped counts what was missed.
	SkipTrimmed
)

// OnTrimmed overrides the default, which is to skip for a consumer that
// starts at the beginning and to fail for one that starts anywhere else.
// Starting at a log start that retention has moved skips nothing.
func OnTrimmed(t Trimmed) ConsumerOption { return func(o *consumerOptions) { o.trimmed = t } }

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
	// resumed: the group's offset says where to start, not the options.
	resumed bool
	skipped uint64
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

// Skipped is how many records retention trimmed before the consumer got to
// them.
func (c *Consumer) Skipped() uint64 { return c.skipped }

// passTrimmed moves the consumer up to the log start if it may go on there.
func (c *Consumer) passTrimmed(logStart uint64) bool {
	if c.offset >= logStart {
		return false
	}
	if c.started || c.resumed || !c.opts.beginning {
		if c.opts.trimmed == FailTrimmed || c.opts.trimmed == 0 && !c.opts.beginning {
			return false
		}
		c.skipped += logStart - c.offset
	}
	c.offset = logStart
	return true
}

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
			if over, err := c.c.sitOut(ctx, err, attempt); err != nil {
				return err
			} else if over {
				continue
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
			if c.passTrimmed(m.LogStart) {
				req.Offset = c.offset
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
