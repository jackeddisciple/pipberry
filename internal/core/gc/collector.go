package gc

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultParallel = 32
	DefaultTries    = 8
	DefaultStall    = 30 * time.Second
	// DefaultGrace keeps segments a day although the rule needs no clock.
	DefaultGrace = 24 * time.Hour
	// headerRead is enough for a header with a few intents.
	headerRead = 4 << 10
	// maxRereads is how many more times bytes that do not decode are read:
	// they may have been damaged on the way.
	maxRereads = 2
)

type Config struct {
	Cluster string
	// Parallel bounds the segments looked at at once.
	Parallel            int
	ListPage            int
	RetryBase, RetryMax time.Duration
	// Tries is how often a request is sent before what it was for is left to
	// the next run.
	Tries int
	// Stall is how long the store may give no answer about a group.
	Stall time.Duration
	// Producers are the producer rules of topics without a record of theirs.
	Producers producer.Config
	// Stride is the cluster's: which records may have been pruned.
	Stride format.Stride
}

func (c Config) withDefaults() Config {
	if c.Parallel <= 0 {
		c.Parallel = DefaultParallel
	}
	if c.ListPage <= 0 || c.ListPage > store.MaxListKeys {
		c.ListPage = store.MaxListKeys
	}
	if c.RetryBase <= 0 {
		c.RetryBase = recovery.DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(recovery.DefaultRetryMax, c.RetryBase)
	}
	if c.Tries <= 0 {
		c.Tries = DefaultTries
	}
	if c.Stall <= 0 {
		c.Stall = DefaultStall
	}
	return c
}

// Collect asks for one run over seg/. The reply is a Report.
type Collect struct {
	// DryRun decides everything and deletes nothing.
	DryRun bool
	// Grace spares segments made less than this ago.
	Grace time.Duration
}

type Count struct {
	Segments uint64 `json:"segments"`
	Bytes    int64  `json:"bytes"`
}

func (c *Count) add(size int64) {
	c.Segments++
	c.Bytes += size
}

type Requests struct {
	List   uint64 `json:"list"`
	Get    uint64 `json:"get"`
	Delete uint64 `json:"delete"`
}

func (r *Requests) count(eff core.Effect) {
	switch eff.(type) {
	case core.StoreList:
		r.List++
	case core.StoreGet:
		r.Get++
	case core.StoreDelete:
		r.Delete++
	}
}

// Report is what a run found among the segments older than its grace.
type Report struct {
	Code   core.Code `json:"-"`
	Reason string    `json:"reason,omitempty"`
	DryRun bool      `json:"dry_run"`
	Groups uint64    `json:"groups"`
	// Live segments hold records at or above a log start.
	Live Count `json:"live"`
	// Open ones may still be named by a commit under way.
	Open Count `json:"open"`
	// Unreadable ones are kept, like all that could not be decided.
	Unreadable Count `json:"unreadable"`
	Orphans    Count `json:"orphans"`
	Trimmed    Count `json:"trimmed"`
	// Deleted and Failed say how the deletes of the last two went.
	Deleted  uint64   `json:"deleted"`
	Failed   uint64   `json:"failed"`
	Requests Requests `json:"requests"`
}

type Reason string

const (
	// Orphan: no record names it and none ever can.
	Orphan Reason = "orphan"
	// Trimmed: all it holds lies below the log start. That is also said of
	// one whose record may have been pruned, as orphans are far fewer.
	Trimmed    Reason = "trimmed"
	Open       Reason = "open_slot"
	Unreadable Reason = "unreadable"
)

// Goes reports whether a segment is deleted for this reason.
func (r Reason) Goes() bool { return r == Orphan || r == Trimmed }

// Verdict is told to the host for each segment that is not live: once
// deleted, or at once in a dry run and for those kept.
type Verdict struct {
	Key    string
	Bytes  int64
	Why    Reason
	Detail string
	DryRun bool
	// Failed: it should be gone, but the store did not confirm the delete.
	Failed bool
}

type opKind uint8

const (
	opList opKind = iota + 1
	opHeader
	opSlot
	opDelete
	opRules
	opConfirm
	opStall
)

type op struct {
	kind  opKind
	c     *candidate
	g     *group
	topic string
	tries int
	retry bool
}

type item struct {
	key  string
	size int64
}

// candidate is a segment no loaded group is known to need.
type candidate struct {
	item
	read    int64
	bad     int
	h       format.SegmentHeader
	filled  map[format.Intent]bool
	slot    int
	trimmed bool
}

type run struct {
	from    core.ClientRef
	req     Collect
	cutoff  int64
	queue   []item
	after   string
	listing bool
	listed  bool
	active  int
	groups  map[string]*group
	loading []*group
	// live holds the segments the loaded groups need.
	live map[string]bool
	rep  Report
}

// Collector deletes segments nobody needs. It lists seg/ to find them, but
// a segment goes only if the chains prove that no record at or above a log
// start names it and that none ever will. Any number may run at once: they
// hold no lock, and a wrong or late answer only keeps a segment longer.
type Collector struct {
	cfg Config
	ids core.IDs
	ops map[uint64]op
	env env.Env
	out []core.Effect
	run *run
}

func New(cfg Config) (*Collector, error) {
	if err := format.ValidateID(cfg.Cluster); err != nil {
		return nil, fmt.Errorf("gc: %w", err)
	}
	return &Collector{cfg: cfg.withDefaults()}, nil
}

func (c *Collector) Handle(ev core.Event, e env.Env) []core.Effect {
	c.env = e
	switch ev := ev.(type) {
	case core.Request:
		c.request(ev)
	case core.StoreResult:
		c.storeResult(ev)
	case core.TimerFired:
		c.timer(ev)
	case core.Start:
	}
	c.pump()
	out := c.out
	c.env, c.out = nil, nil
	return out
}

func (c *Collector) request(ev core.Request) {
	req, ok := ev.Body.(Collect)
	switch {
	case !ok || req.Grace < 0:
		c.out = append(c.out, core.Reply{To: ev.From, Body: Report{Code: core.InvalidRequest, Reason: fmt.Sprintf("gc: bad request %+v", ev.Body)}})
	case c.run != nil:
		c.out = append(c.out, core.Reply{To: ev.From, Body: Report{Code: core.Unavailable, Reason: "gc: a run is under way"}})
	default:
		c.ops = map[uint64]op{}
		c.run = &run{
			from: ev.From, req: req, cutoff: c.env.Wall().Add(-req.Grace).UnixMilli(),
			groups: map[string]*group{}, live: map[string]bool{}, rep: Report{DryRun: req.DryRun},
		}
	}
}

func (c *Collector) end(code core.Code, why string) {
	r := c.run
	r.rep.Code, r.rep.Reason, r.rep.Groups = code, why, uint64(len(r.groups))
	c.out = append(c.out, core.Reply{To: r.from, Body: r.rep})
	c.run, c.ops = nil, nil
}

func (c *Collector) emit(effects ...core.Effect) {
	for _, eff := range effects {
		c.run.rep.Requests.count(eff)
	}
	c.out = append(c.out, effects...)
}

// pump starts on as many segments as may be looked at at once, and ends the
// run after the last.
func (c *Collector) pump() {
	r := c.run
	if r == nil {
		return
	}
	for r.active < c.cfg.Parallel && len(r.queue) > 0 {
		it := r.queue[0]
		r.queue = r.queue[1:]
		if r.live[it.key] {
			r.rep.Live.add(it.size)
			continue
		}
		r.active++
		c.issue(op{kind: opHeader, c: &candidate{item: it, read: headerRead}})
	}
	switch {
	case len(r.queue) > 0 || r.listing:
	case !r.listed:
		r.listing = true
		c.issue(op{kind: opList})
	case r.active == 0:
		c.end(core.OK, "")
	}
}

func (c *Collector) issue(o op) {
	id := c.ids.Next()
	c.ops[id] = o
	switch o.kind {
	case opList:
		c.emit(core.StoreList{ID: id, Prefix: "seg/", StartAfter: c.run.after, Max: c.cfg.ListPage})
	case opHeader:
		c.emit(core.StoreGet{ID: id, Key: o.c.key, Range: &store.ByteRange{Len: o.c.read}})
	case opSlot:
		in := o.c.h.Intents[o.c.slot]
		c.emit(core.StoreGet{ID: id, Key: format.LogKey(in.CG, in.Gen)})
	case opDelete:
		c.emit(core.StoreDelete{ID: id, Key: o.c.key})
	case opRules:
		c.emit(core.StoreGet{ID: id, Key: format.TopicRevisionKey(o.topic, 1)})
	case opConfirm:
		c.emit(core.StoreGet{ID: id, Key: format.LogKey(o.g.cg, o.g.st.Head())})
	case opStall:
		c.emit(core.SetTimer{ID: id, After: c.cfg.Stall})
	}
}

func (c *Collector) backoff(o op) {
	after := c.cfg.backoff(o.tries, c.env)
	o.tries++
	o.retry = true
	id := c.ids.Next()
	c.ops[id] = o
	c.emit(core.SetTimer{ID: id, After: after})
}

func (c *Collector) timer(ev core.TimerFired) {
	if o, ok := c.ops[ev.ID]; ok {
		delete(c.ops, ev.ID)
		if o.kind == opStall {
			c.stalled(o.g)
			return
		}
		o.retry = false
		c.issue(o)
		return
	}
	c.groupEvent(ev.ID, ev)
}

func (c *Collector) storeResult(res core.StoreResult) {
	o, ok := c.ops[res.ID]
	switch {
	case ok && !o.retry:
		delete(c.ops, res.ID)
	case !ok && c.owner(res.ID) != nil:
	default:
		return
	}
	if res.Outcome == store.Exhausted {
		c.end(core.Unavailable, "gc: the request budget is used up")
		return
	}
	if !ok {
		c.groupEvent(res.ID, res)
		return
	}
	if res.Outcome.Retryable() && o.tries+1 < c.cfg.Tries {
		c.backoff(o)
		return
	}
	switch o.kind {
	case opList:
		c.listResult(res)
	case opHeader:
		c.headerResult(o.c, res)
	case opSlot:
		c.slotResult(o.c, res)
	case opDelete:
		c.deleteResult(o.c, res)
	case opRules:
		c.rulesResult(o.g, res)
	case opConfirm:
		c.confirmResult(o.g, res)
	case opStall:
	}
}

func (c *Collector) listResult(res core.StoreResult) {
	r := c.run
	r.listing = false
	if res.Outcome != store.OK {
		c.end(core.Unavailable, fmt.Sprintf("gc: listing segments: %v", res.Outcome))
		return
	}
	r.listed = !res.Truncated || len(res.Keys) == 0
	for i, key := range res.Keys {
		it := item{key: key, size: res.Sizes[i]}
		r.after = key
		name, err := format.ParseSegmentKey(key)
		if err != nil {
			c.unreadable(it, err.Error())
			continue
		}
		if name.Hour.UnixMilli() > r.cutoff {
			// Keys sort by hour, so everything after it is younger still.
			r.listed = true
			return
		}
		r.queue = append(r.queue, it)
	}
}

func (c *Collector) tell(v Verdict) { c.emit(core.Tell{Body: v}) }

func (c *Collector) unreadable(it item, why string) {
	c.run.rep.Unreadable.add(it.size)
	c.tell(Verdict{Key: it.key, Bytes: it.size, Why: Unreadable, Detail: why, DryRun: c.run.req.DryRun})
}

func (c *Collector) undecided(s *candidate, why string) {
	c.run.active--
	c.unreadable(s.item, why)
}

func (c *Collector) headerResult(s *candidate, res core.StoreResult) {
	switch res.Outcome {
	case store.OK:
	case store.NotFound:
		// Another collector was faster.
		c.run.active--
		return
	default:
		c.undecided(s, fmt.Sprintf("reading its header: %v", res.Outcome))
		return
	}
	h, _, err := format.DecodeSegmentHeader(res.Body)
	if n := int64(format.SegmentHeaderLen(res.Body)); err != nil && n > s.read && n <= res.Size {
		s.read = n
		c.issue(op{kind: opHeader, c: s})
		return
	}
	if err == nil {
		if name, kerr := format.ParseSegmentKey(s.key); kerr != nil || format.SegmentKey(h.CreatedMs, h.WriterAgent, h.WriterEpoch, name.ULID) != s.key {
			err = fmt.Errorf("the header is for %s at epoch %d", h.WriterAgent, h.WriterEpoch)
		}
	}
	switch {
	case err == nil:
	case s.bad < maxRereads:
		s.bad++
		c.issue(op{kind: opHeader, c: s})
		return
	default:
		c.undecided(s, err.Error())
		return
	}
	if h.CreatedMs > c.run.cutoff {
		c.run.active--
		return
	}
	if env.Planted(c.env, env.PlantCollectsForOne) {
		h.Intents = h.Intents[:1]
	}
	s.h, s.filled, s.bad = h, map[format.Intent]bool{}, 0
	c.advance(s)
}

// advance goes on with the next intent slot. A segment stays as soon as one
// is open or cannot be told.
func (c *Collector) advance(s *candidate) {
	r := c.run
	if s.slot < len(s.h.Intents) && !r.live[s.key] {
		in := s.h.Intents[s.slot]
		g := c.group(in.CG)
		switch {
		case !g.done:
			g.waiting = append(g.waiting, s)
			return
		case g.why != "":
			c.undecided(s, g.why)
			return
		case in.Gen <= g.st.Head():
			c.issue(op{kind: opSlot, c: s})
			return
		}
	}
	r.active--
	switch {
	case r.live[s.key]:
		r.rep.Live.add(s.size)
	case !SlotsFilled(s.h, func(in format.Intent) bool { return s.filled[in] }):
		in := s.h.Intents[s.slot]
		r.rep.Open.add(s.size)
		c.tell(Verdict{Key: s.key, Bytes: s.size, Why: Open, Detail: fmt.Sprintf("%s record %d", in.CG, in.Gen), DryRun: r.req.DryRun})
	case r.req.DryRun:
		c.count(s)
		c.tell(Verdict{Key: s.key, Bytes: s.size, Why: s.why(), DryRun: true})
	default:
		c.count(s)
		r.active++
		c.issue(op{kind: opDelete, c: s})
	}
}

func (s *candidate) why() Reason {
	if s.trimmed {
		return Trimmed
	}
	return Orphan
}

func (c *Collector) count(s *candidate) {
	if s.trimmed {
		c.run.rep.Trimmed.add(s.size)
	} else {
		c.run.rep.Orphans.add(s.size)
	}
}

// slotResult checks the record at one intent slot itself, although the
// group's checkpoints already say what it names: a delete is for good.
func (c *Collector) slotResult(s *candidate, res core.StoreResult) {
	in := s.h.Intents[s.slot]
	g := c.run.groups[in.CG]
	switch res.Outcome {
	case store.OK:
	case store.NotFound:
		if m := c.cfg.Stride.Milestone(in.Gen); m > g.st.Head() {
			c.undecided(s, fmt.Sprintf("%s record %d was pruned during the run", in.CG, in.Gen))
			return
		} else if m != 0 {
			// It was pruned, so it held a record. Had it named a live batch, a
			// manifest would have said so.
			s.trimmed, s.filled[in] = true, true
			s.slot++
			c.advance(s)
			return
		}
		why := fmt.Sprintf("%s record %d is missing below the head at %d", in.CG, in.Gen, g.st.Head())
		c.emit(core.Alert{Code: core.AlertCorruptChain, Reason: "gc: " + why})
		c.undecided(s, why)
		return
	default:
		c.undecided(s, fmt.Sprintf("reading %s record %d: %v", in.CG, in.Gen, res.Outcome))
		return
	}
	rec, err := format.DecodeCommit(res.Body)
	if err == nil && (rec.Cluster != c.cfg.Cluster || rec.CG != in.CG || rec.Gen != in.Gen) {
		err = fmt.Errorf("it is for %s/%s generation %d", rec.Cluster, rec.CG, rec.Gen)
	}
	if err != nil {
		if s.bad++; s.bad <= maxRereads {
			c.issue(op{kind: opSlot, c: s})
			return
		}
		c.undecided(s, fmt.Sprintf("%s record %d: %v", in.CG, in.Gen, err))
		return
	}
	for i := range rec.Entries {
		if e := &rec.Entries[i]; slices.ContainsFunc(e.Blocks, func(b format.BlockRef) bool { return b.Segment == s.key }) {
			s.trimmed = true
			if g.needs(e) {
				c.run.live[s.key] = true
			}
		}
	}
	s.filled[in] = true
	s.slot++
	c.advance(s)
}

func (c *Collector) deleteResult(s *candidate, res core.StoreResult) {
	r := c.run
	r.active--
	v := Verdict{Key: s.key, Bytes: s.size, Why: s.why()}
	if res.Outcome == store.OK || res.Outcome == store.NotFound {
		r.rep.Deleted++
	} else {
		r.rep.Failed++
		v.Failed, v.Detail = true, res.Outcome.String()
	}
	c.tell(v)
}

// allCommits has a replay keep every append: one it forgot would look like
// an orphan.
const allCommits = math.MaxInt
