// Package packer is the machine that puts batches of several commit groups
// into one segment (ADR-040). A writer with blocks to store offers them. The
// packer waits a moment for those of other groups, uploads a segment that
// lists the slot of each, and tells every writer where its blocks are. Whether
// a slot is still the writer's to fill is for its commit to find out.
package packer

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultLinger    = 5 * time.Millisecond
	DefaultMaxBytes  = 16 << 20
	DefaultRetryBase = 20 * time.Millisecond
	DefaultRetryMax  = 2 * time.Second
	DefaultDeadline  = 60 * time.Second
)

type Config struct {
	Agent string
	// Linger is how long the first batch of a segment waits for others. It
	// only has to cover how far apart writers seal on the same tick.
	Linger time.Duration
	// A segment with MaxBytes of blocks goes at once.
	MaxBytes int
	// Uploads without a clear answer are sent again, backing off from
	// RetryBase to RetryMax, and given up after Deadline.
	RetryBase, RetryMax time.Duration
	Deadline            time.Duration
}

func (c Config) withDefaults() Config {
	if c.Linger <= 0 {
		c.Linger = DefaultLinger
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = DefaultMaxBytes
	}
	if c.RetryBase <= 0 {
		c.RetryBase = DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(DefaultRetryMax, c.RetryBase)
	}
	if c.Deadline <= 0 {
		c.Deadline = DefaultDeadline
	}
	return c
}

// Offer asks for encoded blocks to be stored for the commit at Intent. Its
// reply is a Stored.
type Offer struct {
	Intent format.Intent
	Epoch  uint64
	// Raw and Index are what format.EncodeBlocks returned.
	Raw   []byte
	Index []format.BlockIndexEntry
}

func (o *Offer) valid() bool {
	return o.Intent.Gen > 0 && format.ValidateID(o.Intent.CG) == nil && len(o.Index) > 0
}

// Stored says where the blocks of an offer are, or why they are not stored.
type Stored struct {
	Outcome store.Outcome
	Key     string
	// Header is the segment's own, which shows the slots it lists.
	Header []byte
	// At is where Raw begins in the segment.
	At uint64
}

type offer struct {
	from core.ClientRef
	Offer
	at uint64
}

// segment first collects offers, then goes up.
type segment struct {
	up     Upload
	header format.SegmentHeader
	// front is the length of the encoded header.
	front  int
	offers []offer
	bytes  int
	tries  int
	last   store.Outcome
	// settled: every offer has its answer.
	settled bool
}

type opKind uint8

const (
	opLinger opKind = iota + 1
	opPut
	opRead
	opDeadline
)

type op struct {
	kind opKind
	s    *segment
}

type Packer struct {
	cfg  Config
	ids  core.IDs
	ops  map[uint64]op
	open *segment
	// lastMs keeps created_ms from going back.
	lastMs int64

	env env.Env
	out []core.Effect
}

func New(cfg Config) (*Packer, error) {
	if err := format.ValidateID(cfg.Agent); err != nil {
		return nil, fmt.Errorf("packer: %w", err)
	}
	return &Packer{cfg: cfg.withDefaults(), ops: map[uint64]op{}}, nil
}

// Lane is one for each segment, so that uploads do not wait for each other.
func (p *Packer) Lane(key string) string { return key }

func (p *Packer) Handle(ev core.Event, e env.Env) []core.Effect {
	p.env, p.out = e, nil
	switch ev := ev.(type) {
	case core.Request:
		p.offered(ev)
	case core.StoreResult:
		if o, ok := p.take(ev.ID); ok {
			p.result(o, ev)
		}
	case core.TimerFired:
		if o, ok := p.take(ev.ID); ok {
			p.timer(o)
		}
	}
	out := p.out
	p.env, p.out = nil, nil
	return out
}

func (p *Packer) take(id uint64) (op, bool) {
	o, ok := p.ops[id]
	delete(p.ops, id)
	return o, ok && !o.s.settled
}

func (p *Packer) expect(kind opKind, s *segment) uint64 {
	id := p.ids.Next()
	p.ops[id] = op{kind: kind, s: s}
	return id
}

func (p *Packer) emit(eff core.Effect) { p.out = append(p.out, eff) }

func (p *Packer) after(d time.Duration, kind opKind, s *segment) {
	p.emit(core.SetTimer{ID: p.expect(kind, s), After: d})
}

func (p *Packer) offered(ev core.Request) {
	o, ok := ev.Body.(Offer)
	if !ok || !o.valid() {
		p.emit(core.Reply{To: ev.From, Body: Stored{Outcome: store.Fatal}})
		return
	}
	if p.open == nil {
		p.open = &segment{}
		p.after(p.cfg.Linger, opLinger, p.open)
	}
	s := p.open
	s.offers = append(s.offers, offer{from: ev.From, Offer: o})
	s.bytes += len(o.Raw)
	if s.bytes >= p.cfg.MaxBytes || len(s.offers) == format.MaxIntents {
		p.seal()
	}
}

// seal closes the open segment and sends it. Its epoch is the newest among the
// writers': one of theirs has to go into the key.
func (p *Packer) seal() {
	s := p.open
	p.open = nil
	p.lastMs = max(p.env.Wall().UnixMilli(), p.lastMs)
	s.header = format.SegmentHeader{CreatedMs: p.lastMs, WriterAgent: p.cfg.Agent}
	listed, blocks := map[format.Intent]bool{}, 0
	for i := range s.offers {
		o := &s.offers[i]
		s.header.WriterEpoch = max(s.header.WriterEpoch, o.Epoch)
		blocks += len(o.Index)
		if !listed[o.Intent] {
			listed[o.Intent] = true
			s.header.Intents = append(s.header.Intents, o.Intent)
		}
	}
	if err := s.encode(blocks); err != nil {
		p.settle(s, store.Fatal)
		return
	}
	p.name(s)
	p.after(p.cfg.Deadline, opDeadline, s)
	p.emit(s.up.Put(p.expect(opPut, s)))
}

func (s *segment) encode(blocks int) error {
	w, err := format.NewSegmentWriter(s.header)
	if err != nil {
		return err
	}
	s.front = w.Size()
	w.Grow(blocks, s.bytes)
	for i := range s.offers {
		o := &s.offers[i]
		if o.at, err = w.AppendEncoded(o.Raw, o.Index); err != nil {
			return err
		}
		o.Raw = nil
	}
	if s.up.Body, err = w.Finish(); err != nil {
		return err
	}
	s.up.Sum = format.SumSHA256(s.up.Body)
	return nil
}

func (p *Packer) name(s *segment) {
	h := &s.header
	s.up.Key = format.SegmentKey(h.CreatedMs, h.WriterAgent, h.WriterEpoch, format.NewULID(uint64(h.CreatedMs), env.Entropy(p.env.Rand())))
}

func (p *Packer) result(o op, r core.StoreResult) {
	s := o.s
	s.last = r.Outcome
	step := s.up.AfterPut
	if o.kind == opRead {
		step = s.up.AfterRead
	}
	switch step(r) {
	case Done:
		p.settle(s, store.OK)
	case Rename:
		p.name(s)
		p.emit(s.up.Put(p.expect(opPut, s)))
	case Put:
		p.emit(s.up.Put(p.expect(opPut, s)))
	case Read:
		p.emit(s.up.Read(p.expect(opRead, s)))
	case PutLater:
		p.again(opPut, s)
	case ReadLater:
		p.again(opRead, s)
	case Refused:
		p.settle(s, r.Outcome)
	}
}

// again waits before kind is sent once more: exponential from RetryBase,
// capped at RetryMax, with the upper half jittered.
func (p *Packer) again(kind opKind, s *segment) {
	d := p.cfg.RetryBase << min(s.tries, 20)
	if d <= 0 || d > p.cfg.RetryMax {
		d = p.cfg.RetryMax
	}
	s.tries++
	p.after(d/2+time.Duration(p.env.Rand().Int64N(int64(d/2)+1)), kind, s)
}

func (p *Packer) timer(o op) {
	switch o.kind {
	case opLinger:
		if o.s == p.open {
			p.seal()
		}
	case opPut:
		p.emit(o.s.up.Put(p.expect(opPut, o.s)))
	case opRead:
		p.emit(o.s.up.Read(p.expect(opRead, o.s)))
	case opDeadline:
		if !o.s.last.Retryable() {
			o.s.last = store.Ambiguous
		}
		p.settle(o.s, o.s.last)
	}
}

func (p *Packer) settle(s *segment, how store.Outcome) {
	s.settled = true
	for i := range s.offers {
		res := Stored{Outcome: how}
		if how == store.OK {
			res.Key, res.Header, res.At = s.up.Key, slices.Clone(s.up.Body[:s.front]), s.offers[i].at
		}
		p.emit(core.Reply{To: s.offers[i].from, Body: res})
	}
	s.offers, s.up.Body = nil, nil
}
