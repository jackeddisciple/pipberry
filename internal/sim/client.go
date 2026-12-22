package sim

import (
	"fmt"
	"strconv"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

const (
	retryBase = 25 * time.Millisecond
	retryMax  = time.Second
)

func backoff(r *Stream, tries int) time.Duration {
	d := retryBase << min(tries, 16)
	if d <= 0 || d > retryMax {
		d = retryMax
	}
	return d/2 + r.Between(0, d/2)
}

// Ack is a batch a producer was told is committed.
type Ack struct {
	Client   string
	Agent    string
	Producer format.UUID
	Ref      format.PartitionRef
	Seq      uint64
	Records  []format.Record
	// Offsets are known unless the answer was a duplicate past the window.
	Offsets format.OffsetRange
	Known   bool
}

// Producer sends batches with consecutive sequences to one partition, one
// at a time, and retries each with identical bytes until it is decided, as
// the SDK does: an ambiguous answer is retried at the same sequence, a
// NOT_OWNER follows the owner hint, and a refusal after an ambiguous
// attempt leaves the batch unknown and stops the producer.
type Producer struct {
	w      *World
	name   string
	r      *Stream
	id     format.UUID
	ref    format.PartitionRef
	total  int
	seq    uint64
	cur    *batch
	call   uint64
	target string
	rate   rate
	done   bool
}

// rate is how a producer paces its batches.
type rate uint8

const (
	steady rate = iota
	burst
	slow
)

func (r rate) String() string { return [...]string{"steady", "burst", "slow"}[r] }

type batch struct {
	seq       uint64
	records   []format.Record
	op        *history.Op
	ambiguous bool
	started   time.Duration
	tries     int
}

func newProducer(w *World, name string, ref format.PartitionRef, total int) *Producer {
	r := w.e.Stream("client/" + name)
	p := &Producer{w: w, name: name, r: r, ref: ref, total: total}
	for i := range 8 {
		a, b := r.Uint64(), r.Uint64()
		p.id[i], p.id[8+i] = byte(a>>(8*i)), byte(b>>(8*i))
	}
	p.id[0] |= 1
	p.target = w.cfg.Agents[r.IntN(len(w.cfg.Agents))]
	return p
}

func (p *Producer) Done() bool { return p.done }

func (p *Producer) start() { p.w.s.After(p.r.Between(0, 50*time.Millisecond), p.next) }

func (p *Producer) next() {
	if int(p.seq) == p.total {
		p.finish("done")
		return
	}
	cfg := p.w.cfg
	b := &batch{seq: p.seq, started: p.w.s.Now()}
	for i := range p.r.Between(time.Duration(cfg.Records[0]), time.Duration(cfg.Records[1])) {
		v := fmt.Appendf(nil, "%s/%d/%d/", p.name, p.seq, i)
		for range p.r.Between(time.Duration(cfg.ValueBytes[0]), time.Duration(cfg.ValueBytes[1])) {
			v = append(v, byte('a'+p.r.IntN(26)))
		}
		b.records = append(b.records, format.Record{Key: []byte(p.name), Value: v})
	}
	p.cur = b
	b.op = p.w.asked(history.Op{Client: p.name, Ref: p.ref, Kind: history.Append, Records: hashes(b.records, func(r *format.Record) ([]byte, []byte) { return r.Key, r.Value })})
	p.send()
}

func (p *Producer) finish(why string) {
	p.done, p.cur = true, nil
	p.w.tr.Line(p.name, "producer.done").S("why", why).U("acked", p.seq).End()
}

func (p *Producer) send() {
	b := p.cur
	req := writer.Produce{Topic: p.ref.Topic, Partition: p.ref.Partition, Producer: p.id, Seq: b.seq, Records: b.records}
	p.call = p.w.call(p.name, p.target, req, p.reply, p.lost)
}

func (p *Producer) reply(call uint64, from string, body any) {
	if call != p.call || p.done {
		return
	}
	p.call = 0
	b := p.cur
	res := body.(writer.Result)
	switch res.Code {
	case core.Committed, core.Duplicate:
		known := !res.OutOfWindow
		if known && res.Offsets.Last-res.Offsets.First+1 != uint64(len(b.records)) {
			p.w.violate("INV-01", fmt.Sprintf("%s seq %d: %s answered offsets %d..%d for %d records", p.name, b.seq, from, res.Offsets.First, res.Offsets.Last, len(b.records)))
		}
		b.op.First, b.op.FirstUnknown, b.op.Duplicate = res.Offsets.First, !known, res.Code == core.Duplicate
		p.w.heard(b.op, from, history.OK)
		p.w.acked(Ack{Client: p.name, Agent: from, Producer: p.id, Ref: p.ref, Seq: b.seq, Records: b.records, Offsets: res.Offsets, Known: known})
		p.w.decided(p.name, b.seq, b.started)
		p.seq++
		p.cur = nil
		p.w.s.After(p.think(), p.next)
	case core.NotOwner:
		if res.Owner != "" {
			p.target = res.Owner
		} else {
			p.rotate()
		}
		p.retry(false)
	case core.UnknownResult, core.Unavailable:
		p.retry(true)
	case core.OutOfOrderSequence, core.UnknownProducer:
		if !b.ambiguous {
			p.w.heard(b.op, from, history.Failed)
			p.w.violate("INV-06", fmt.Sprintf("%s seq %d: %s refused a fresh sequence with %v: %s", p.name, b.seq, from, res.Code, res.Reason))
		}
		p.w.unknown()
		p.finish("refused")
	default:
		p.w.heard(b.op, from, history.Failed)
		p.w.violate("API", fmt.Sprintf("%s seq %d: %s answered %v: %s", p.name, b.seq, from, res.Code, res.Reason))
		p.finish("rejected")
	}
}

// think is the pause before the next batch. With rate changes on, the
// producer now and then switches between steady sending, bursts with no
// pause and slow sending.
func (p *Producer) think() time.Duration {
	cfg := p.w.cfg
	if cfg.RateChange > 0 && p.r.Decide("producer.rate", cfg.RateChange) {
		p.rate = rate(p.r.Pick(siteRateMode, 3))
		p.w.tr.Line(p.name, "producer.rate").S("mode", p.rate.String()).End()
	}
	switch p.rate {
	case burst:
		return 0
	case slow:
		base := max(cfg.Think, 10*time.Millisecond)
		return p.r.Between(base, 10*base)
	default:
		return p.r.Between(0, cfg.Think)
	}
}

// lost is a timeout or a refused connection: the batch may have landed.
func (p *Producer) lost(call uint64) {
	if call != p.call || p.done {
		return
	}
	p.call = 0
	p.rotate()
	p.retry(true)
}

func (p *Producer) rotate() { p.target = p.w.nextAgent(p.target) }

func (p *Producer) retry(ambiguous bool) {
	b := p.cur
	b.ambiguous = b.ambiguous || ambiguous
	if p.w.s.Now()-b.started > p.w.cfg.RetryTimeout {
		p.w.decided(p.name, b.seq, b.started)
		p.w.unknown()
		p.finish("retry_timeout")
		return
	}
	b.tries++
	p.w.s.After(backoff(p.r, b.tries-1), func() {
		if !p.done && p.cur == b && p.call == 0 {
			p.send()
		}
	})
}

// Observation is a record a consumer read.
type Observation struct {
	Client string
	Agent  string
	Ref    format.PartitionRef
	Offset uint64
	Key    []byte
	Value  []byte
}

// Consumer reads one partition from offset 0 through any agent, and checks
// each answer is a contiguous run from the offset it asked for. Once every
// producer is done it switches to fresh reads, and stops at the head.
type Consumer struct {
	w      *World
	name   string
	r      *Stream
	ref    format.PartitionRef
	mode   reader.Mode
	next   uint64
	target string
	call   uint64
	op     *history.Op
	tries  int
	done   bool
}

func newConsumer(w *World, name string, ref format.PartitionRef) *Consumer {
	r := w.e.Stream("client/" + name)
	c := &Consumer{w: w, name: name, r: r, ref: ref, mode: reader.Mode(r.IntN(2))}
	c.target = w.cfg.Agents[r.IntN(len(w.cfg.Agents))]
	return c
}

func (c *Consumer) Done() bool { return c.done }

func (c *Consumer) start() { c.w.s.After(c.r.Between(0, 50*time.Millisecond), c.poll) }

func (c *Consumer) poll() {
	if c.done {
		return
	}
	mode := c.mode
	if c.w.producersDone() {
		mode = reader.Fresh
	}
	f := reader.Fetch{Topic: c.ref.Topic, Partition: c.ref.Partition, Offset: c.next, MaxBytes: 64 << 10, Mode: mode, MaxWait: c.r.Between(50*time.Millisecond, 300*time.Millisecond)}
	c.op = c.w.reads(c.name, f)
	c.call = c.w.call(c.name, c.target, f, func(call uint64, from string, body any) { c.reply(call, from, mode, body) }, c.lost)
}

func (c *Consumer) reply(call uint64, from string, mode reader.Mode, body any) {
	if call != c.call || c.done {
		return
	}
	c.call = 0
	res := body.(reader.Result)
	c.w.answered(c.op, from, &res)
	if c.w.skipped(c.name, from, c.ref, &c.next, &res) {
		c.w.s.After(c.r.Between(0, 20*time.Millisecond), c.poll)
		return
	}
	if res.Code != core.OK {
		if res.Code == core.OffsetOutOfRange || res.Code == core.TopicNotFound || res.Code == core.InvalidRequest {
			c.w.violate("INV-05", fmt.Sprintf("%s at %d: %s answered %v: %s", c.name, c.next, from, res.Code, res.Reason))
			c.finish()
			return
		}
		c.tries++
		c.w.s.After(backoff(c.r, c.tries-1), c.poll)
		return
	}
	c.tries = 0
	for i, rec := range res.Records {
		if want := c.next + uint64(i); rec.Offset != want {
			c.w.violate("INV-05", fmt.Sprintf("%s: %s answered offset %d where %d was due", c.name, from, rec.Offset, want))
			c.finish()
			return
		}
		c.w.observe(Observation{Client: c.name, Agent: from, Ref: c.ref, Offset: rec.Offset, Key: rec.Key, Value: rec.Value})
	}
	c.next += uint64(len(res.Records))
	if mode == reader.Fresh && res.HighWatermark < c.next {
		c.w.violate("INV-04", fmt.Sprintf("%s: a fresh read from %s ended at %d after offsets up to %d were read", c.name, from, res.HighWatermark, c.next))
	}
	if len(res.Records) == 0 && mode == reader.Fresh && c.w.producersDone() && res.HighWatermark <= c.next {
		c.finish()
		return
	}
	c.w.s.After(c.r.Between(0, 20*time.Millisecond), c.poll)
}

func (c *Consumer) lost(call uint64) {
	if call != c.call || c.done {
		return
	}
	c.call = 0
	c.target = c.w.nextAgent(c.target)
	c.tries++
	c.w.s.After(backoff(c.r, c.tries-1), c.poll)
}

func (c *Consumer) finish() {
	c.done = true
	c.w.tr.Line(c.name, "consumer.done").U("next", c.next).End()
}

// Operator sends ownership requests, as the CLI's partition takeover and
// handoff do, and does not retry them.
type Operator struct {
	w    *World
	name string
	n    int
}

func (o *Operator) Send(agent string, req Ownership) {
	o.n++
	o.w.call(o.name, agent, req, func(_ uint64, from string, body any) {
		res := body.(writer.OwnershipResult)
		o.w.tr.Line(o.name, "ownership").S("agent", from).S("code", res.Code.String()).S("owner", res.Owner).U("epoch", res.Epoch).End()
	}, func(uint64) {})
}

func clientName(kind string, i int) string { return kind + "-" + strconv.Itoa(i) }
