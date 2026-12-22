// Package offsets keeps consumer group offsets: one hash-linked chain per
// group and partition, whose newest generation is the offset (ADR-036). Any
// agent may write any chain, so nothing here is owned: the create-if-absent
// of a generation decides who committed it.
package offsets

import (
	"bytes"
	"container/list"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultRetryBase = 20 * time.Millisecond
	DefaultRetryMax  = 2 * time.Second
	DefaultDeadline  = 30 * time.Second
	DefaultMaxChains = 4096
	DefaultMaxQueue  = 256
)

var errBrokenChain = errors.New("not the next record of this chain")

type Config struct {
	Cluster, Agent      string
	RetryBase, RetryMax time.Duration
	// Deadline bounds how long one request retries before it is answered
	// Unavailable, or UnknownResult if its commit may have landed.
	Deadline time.Duration
	// MaxChains bounds the chains whose newest generation is remembered.
	MaxChains int
	// MaxQueue bounds the requests waiting for one chain.
	MaxQueue int
}

func (c Config) withDefaults() Config {
	if c.RetryBase <= 0 {
		c.RetryBase = DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(DefaultRetryMax, c.RetryBase)
	}
	if c.Deadline <= 0 {
		c.Deadline = DefaultDeadline
	}
	if c.MaxChains <= 0 {
		c.MaxChains = DefaultMaxChains
	}
	if c.MaxQueue <= 0 {
		c.MaxQueue = DefaultMaxQueue
	}
	return c
}

// Commit creates the chain's next generation.
type Commit struct {
	Chain            format.OffsetChain
	Offset           uint64
	Member, Metadata string
	// On is the generation the member last saw, zero for an empty chain. If
	// it is not the newest, the commit is a conflict. Nil commits on top of
	// whatever is newest.
	On *uint64
}

// Read asks for the newest generation.
type Read struct{ Chain format.OffsetChain }

type Result struct {
	Code core.Code
	// Commit is the record of a commit that landed, and otherwise the newest
	// generation of the chain, nil if it has none.
	Commit *format.OffsetCommit
	Reason string
}

// Machine serves the requests for one chain in arrival order, and those for
// different chains independently of each other.
type Machine struct {
	cfg    Config
	ids    core.IDs
	chains map[format.OffsetChain]*chain
	// idle holds the chains without work, the longest idle one in front.
	idle *list.List
	ops  map[uint64]op
	jobs uint64

	env env.Env
	out []core.Effect
}

type chain struct {
	id format.OffsetChain
	// head is the newest generation seen, nil for none. It never is the
	// answer to "what is newest" before the slot after it was seen empty.
	head  *format.OffsetCommit
	sum   format.Hash
	queue []core.Request
	job   *job
	idle  *list.Element
}

type job struct {
	n uint64
	// reqs is one commit, or the reads that share a look at the chain.
	reqs    []core.Request
	commit  *Commit
	started time.Duration
	tries   int
	// step and missing drive the search for the newest generation: missing
	// is the lowest one seen absent, zero for none yet.
	step, missing uint64
	put           *put
}

type put struct {
	rec  *format.OffsetCommit
	key  string
	body []byte
	sum  format.Hash
	// maybe is set once an attempt may have landed.
	maybe bool
}

type opKind uint8

const (
	// opProbe looks for a newer generation.
	opProbe opKind = iota + 1
	// opBase reads the generation a commit builds on.
	opBase
	// opAfterBase reads what went in the slot a commit wanted.
	opAfterBase
	opPut
	// opSettle reads the slot of a create that found it taken.
	opSettle
)

type op struct {
	kind  opKind
	chain *chain
	job   uint64
	gen   uint64
	retry bool
}

func New(cfg Config) (*Machine, error) {
	cfg = cfg.withDefaults()
	for _, id := range []string{cfg.Cluster, cfg.Agent} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("offsets: %w", err)
		}
	}
	return &Machine{cfg: cfg, chains: map[format.OffsetChain]*chain{}, idle: list.New(), ops: map[uint64]op{}}, nil
}

func (m *Machine) Handle(ev core.Event, e env.Env) []core.Effect {
	m.env, m.out = e, nil
	switch ev := ev.(type) {
	case core.Request:
		m.request(ev)
	case core.StoreResult:
		if o, ok := m.take(ev.ID, false); ok {
			m.result(o, ev)
		}
	case core.TimerFired:
		if o, ok := m.take(ev.ID, true); ok {
			m.issue(o.chain, o.kind, o.gen)
		}
	}
	out := m.out
	m.env, m.out = nil, nil
	return out
}

// take claims the operation id stands for, if its job still runs.
func (m *Machine) take(id uint64, retry bool) (op, bool) {
	o, ok := m.ops[id]
	if !ok || o.retry != retry {
		return op{}, false
	}
	delete(m.ops, id)
	return o, o.chain.job != nil && o.chain.job.n == o.job
}

// Lane keeps store calls for one consumer group from holding up the others.
func (m *Machine) Lane(key string) string {
	rest, _ := strings.CutPrefix(key, "groups/")
	group, _, _ := strings.Cut(rest, "/")
	return group
}

func (m *Machine) emit(eff core.Effect) { m.out = append(m.out, eff) }

func (m *Machine) reply(to core.ClientRef, r Result) { m.emit(core.Reply{To: to, Body: r}) }

// ---- requests --------------------------------------------------------------

func (m *Machine) request(r core.Request) {
	id, err := m.check(r.Body)
	if err != nil {
		m.reply(r.From, Result{Code: core.InvalidRequest, Reason: err.Error()})
		return
	}
	c := m.chains[id]
	if c == nil {
		c = &chain{id: id}
		m.chains[id] = c
	}
	if len(c.queue) >= m.cfg.MaxQueue {
		m.reply(r.From, Result{Code: core.Unavailable, Reason: fmt.Sprintf("%d requests wait for %v already", len(c.queue), id)})
		return
	}
	if c.idle != nil {
		m.idle.Remove(c.idle)
		c.idle = nil
	}
	c.queue = append(c.queue, r)
	if c.job == nil {
		m.next(c)
	}
}

func (m *Machine) check(body any) (format.OffsetChain, error) {
	switch b := body.(type) {
	case Read:
		return b.Chain, b.Chain.Validate()
	case Commit:
		return b.Chain, m.record(&b, nil, format.Hash{}).Validate()
	default:
		return format.OffsetChain{}, fmt.Errorf("offsets takes Commit or Read, not %T", body)
	}
}

// record is c as the generation after head.
func (m *Machine) record(c *Commit, head *format.OffsetCommit, sum format.Hash) *format.OffsetCommit {
	rec := &format.OffsetCommit{
		Format: format.OffsetFormat, Cluster: m.cfg.Cluster, Group: c.Chain.Group, Topic: c.Chain.Topic, Partition: c.Chain.Partition,
		Gen: 1, Offset: c.Offset, Member: c.Member, Metadata: c.Metadata, Agent: m.cfg.Agent, CreatedMs: max(m.env.Wall().UnixMilli(), 0),
	}
	if head != nil {
		rec.Gen, rec.Prev = head.Gen+1, &format.PrevLink{Gen: head.Gen, SHA256: sum}
	}
	return rec
}

// next starts on the chain's queue, or files the chain as idle.
func (m *Machine) next(c *chain) {
	if len(c.queue) == 0 {
		c.queue = nil
		c.idle = m.idle.PushBack(c)
		for m.idle.Len() > 0 && len(m.chains) > m.cfg.MaxChains {
			old := m.idle.Remove(m.idle.Front()).(*chain)
			delete(m.chains, old.id)
		}
		return
	}
	m.jobs++
	j := &job{n: m.jobs, reqs: c.queue[:1:1], started: m.env.Now()}
	c.job, c.queue = j, c.queue[1:]
	b, ok := j.reqs[0].Body.(Commit)
	if !ok {
		for len(c.queue) > 0 {
			if _, read := c.queue[0].Body.(Read); !read {
				break
			}
			j.reqs, c.queue = append(j.reqs, c.queue[0]), c.queue[1:]
		}
		m.search(c)
		return
	}
	j.commit = &b
	switch {
	case b.On == nil || c.gen() > *b.On:
		m.search(c)
	case c.gen() < *b.On:
		m.issue(c, opBase, *b.On)
	default:
		m.build(c)
	}
}

func (m *Machine) answer(c *chain, r Result) {
	for _, q := range c.job.reqs {
		m.reply(q.From, r)
	}
	c.job = nil
	m.next(c)
}

func (c *chain) gen() uint64 {
	if c.head == nil {
		return 0
	}
	return c.head.Gen
}

// ---- finding the newest generation -----------------------------------------

// search steps 1, 2, 4 and so on past the newest generation seen until one is
// missing, then halves the gap. It ends on an empty slot right after the
// head. Generations have no holes, so nothing newer existed at that moment.
func (m *Machine) search(c *chain) {
	j, head := c.job, c.gen()
	switch {
	case j.missing == head+1:
		m.found(c)
	case j.missing > head:
		m.issue(c, opProbe, head+(j.missing-head)/2)
	default:
		j.missing, j.step = 0, max(j.step*2, 1)
		m.issue(c, opProbe, head+j.step)
	}
}

// found goes on with the head known to be the newest generation.
func (m *Machine) found(c *chain) {
	b := c.job.commit
	switch {
	case b == nil:
		m.answer(c, Result{Code: core.OK, Commit: c.head})
	case b.On == nil || *b.On == c.gen():
		if b.holds(c.head) {
			m.answer(c, Result{Code: core.OK, Commit: c.head})
			return
		}
		m.create(c)
	case *b.On > c.gen():
		m.conflict(c, fmt.Sprintf("%v has no generation %d", c.id, *b.On))
	case *b.On+1 == c.gen():
		m.afterBase(c, c.head)
	default:
		m.issue(c, opAfterBase, *b.On+1)
	}
}

// holds reports whether rec is this commit: the same member putting the
// group at the same place.
func (b *Commit) holds(rec *format.OffsetCommit) bool {
	return rec != nil && rec.Offset == b.Offset && rec.Member == b.Member && rec.Metadata == b.Metadata
}

// afterBase answers a commit whose base is not the newest generation by what
// went in the slot it wanted: itself, on an earlier try, or someone else.
func (m *Machine) afterBase(c *chain, rec *format.OffsetCommit) {
	if c.job.commit.holds(rec) {
		m.answer(c, Result{Code: core.OK, Commit: rec})
		return
	}
	m.conflict(c, fmt.Sprintf("%s committed generation %d of %v first", rec.Member, rec.Gen, c.id))
}

func (m *Machine) conflict(c *chain, why string) {
	m.answer(c, Result{Code: core.OffsetConflict, Commit: c.head, Reason: why})
}

// ---- creating a generation -------------------------------------------------

// build commits on the head, which is what the member saw. Whether it still
// is the newest is up to the create. A commit that changes nothing is worth
// a look first, since it needs no write.
func (m *Machine) build(c *chain) {
	if c.job.commit.holds(c.head) {
		m.search(c)
		return
	}
	m.create(c)
}

func (m *Machine) create(c *chain) {
	rec := m.record(c.job.commit, c.head, c.sum)
	body, err := format.EncodeOffsetCommit(rec)
	if err != nil {
		m.answer(c, Result{Code: core.InvalidRequest, Reason: err.Error()})
		return
	}
	c.job.put = &put{rec: rec, key: c.id.Key(rec.Gen), body: body, sum: format.SumSHA256(body)}
	m.issue(c, opPut, rec.Gen)
}

func (m *Machine) result(o op, r core.StoreResult) {
	switch {
	case o.kind == opPut:
		m.putResult(o, r)
	case r.Outcome == store.OK:
		m.present(o, r.Body)
	case r.Outcome == store.NotFound:
		m.absent(o)
	case r.Outcome.Retryable():
		m.again(o, r.Outcome)
	default:
		m.refused(o, r.Outcome)
	}
}

func (m *Machine) putResult(o op, r core.StoreResult) {
	c, p := o.chain, o.chain.job.put
	switch {
	case r.Outcome == store.OK:
		m.landed(c)
	case r.Outcome == store.PreconditionFailed:
		m.issue(c, opSettle, o.gen)
	case r.Outcome.Retryable():
		p.maybe = true
		m.again(o, r.Outcome)
	default:
		m.refused(o, r.Outcome)
	}
}

func (m *Machine) landed(c *chain) {
	p := c.job.put
	c.head, c.sum = p.rec, p.sum
	m.answer(c, Result{Code: core.OK, Commit: p.rec})
}

func (m *Machine) present(o op, raw []byte) {
	c, j := o.chain, o.chain.job
	if o.kind == opSettle && bytes.Equal(raw, j.put.body) {
		m.landed(c)
		return
	}
	rec, err := m.decode(c, o.gen, raw)
	if err != nil {
		m.broken(o, raw, err)
		return
	}
	if o.kind == opAfterBase {
		m.afterBase(c, rec)
		return
	}
	c.head, c.sum = rec, format.SumSHA256(raw)
	switch o.kind {
	case opBase:
		m.build(c)
	case opSettle:
		// Someone else has the slot, so this commit is not in the chain and
		// never will be there. Start over from what is.
		j.put, j.step, j.missing = nil, 0, 0
		m.search(c)
	default:
		m.search(c)
	}
}

func (m *Machine) decode(c *chain, gen uint64, raw []byte) (*format.OffsetCommit, error) {
	rec, err := format.DecodeOffsetCommit(raw)
	switch {
	case err != nil:
		return nil, err
	case rec.Chain() != c.id || rec.Cluster != m.cfg.Cluster || rec.Gen != gen:
		return nil, fmt.Errorf("%w: it names %s %v generation %d", errBrokenChain, rec.Cluster, rec.Chain(), rec.Gen)
	case c.head != nil && c.head.Gen+1 == gen && rec.Prev.SHA256 != c.sum:
		return nil, fmt.Errorf("%w: it does not link to generation %d", errBrokenChain, c.head.Gen)
	}
	return rec, nil
}

func (m *Machine) absent(o op) {
	c, j := o.chain, o.chain.job
	switch o.kind {
	case opProbe:
		j.missing = o.gen
		m.search(c)
	case opBase:
		m.search(c)
	case opAfterBase:
		why := fmt.Sprintf("%s is missing below generation %d", c.id.Key(o.gen), c.gen())
		m.emit(core.Alert{Code: core.AlertImpossible, Reason: why})
		m.gaveUp(c, why)
	case opSettle:
		why := c.id.Key(o.gen) + ": 412 then 404, the store broke read-after-write (C2)"
		m.emit(core.Alert{Code: core.AlertReadAfterWrite, Reason: why})
		j.put.maybe = true
		m.gaveUp(c, why)
	case opPut:
	}
}

// broken refuses to build on a record that cannot be there, and forgets
// the chain so that the next request reads it again.
func (m *Machine) broken(o op, raw []byte, err error) {
	c, key := o.chain, o.chain.id.Key(o.gen)
	why := fmt.Sprintf("%s: %v", key, err)
	m.emit(core.Alert{Code: core.AlertCorruptChain, Reason: why, Objects: []core.Object{{Key: key, Body: raw}}})
	c.head = nil
	if o.kind == opSettle {
		c.job.put.maybe = true
	}
	m.gaveUp(c, why)
}

func (m *Machine) refused(o op, out store.Outcome) {
	why := fmt.Sprintf("%s: %v", o.chain.id.Key(o.gen), out)
	m.emit(core.Alert{Code: core.RefusedBy(out), Reason: why})
	m.gaveUp(o.chain, why)
}

func (m *Machine) gaveUp(c *chain, why string) {
	if p := c.job.put; p != nil && p.maybe {
		m.answer(c, Result{Code: core.UnknownResult, Reason: why + "; the commit may have landed, send it again to find out"})
		return
	}
	m.answer(c, Result{Code: core.Unavailable, Reason: why})
}

// ---- effects ---------------------------------------------------------------

func (m *Machine) track(o op) uint64 {
	id := m.ids.Next()
	m.ops[id] = o
	return id
}

func (m *Machine) issue(c *chain, kind opKind, gen uint64) {
	id := m.track(op{kind: kind, chain: c, job: c.job.n, gen: gen})
	if kind == opPut {
		p := c.job.put
		m.emit(core.StorePut{ID: id, Key: p.key, Body: p.body, Cond: store.IfAbsent(), SHA256: p.sum})
		return
	}
	m.emit(core.StoreGet{ID: id, Key: c.id.Key(gen), Reserved: kind == opSettle})
}

// again repeats o after a pause, a create with the identical bytes.
func (m *Machine) again(o op, out store.Outcome) {
	j := o.chain.job
	if m.env.Now()-j.started >= m.cfg.Deadline {
		m.gaveUp(o.chain, fmt.Sprintf("%s: still %v after %v", o.chain.id.Key(o.gen), out, m.cfg.Deadline))
		return
	}
	d := m.cfg.RetryBase << min(j.tries, 20)
	if d <= 0 || d > m.cfg.RetryMax {
		d = m.cfg.RetryMax
	}
	j.tries++
	o.retry = true
	m.emit(core.SetTimer{ID: m.track(o), After: d/2 + time.Duration(m.env.Rand().Int64N(int64(d/2)+1))})
}
