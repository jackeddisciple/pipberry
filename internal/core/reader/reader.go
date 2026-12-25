package reader

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultMaxFetchBytes = 1 << 20
	DefaultParallel      = 32
	DefaultCacheBytes    = 256 << 20
	// DefaultCorruptRetries is how many more times a block that fails its
	// hash is read before the fetch fails: a flipped bit in transit is
	// retried, a corrupt object is reported.
	DefaultCorruptRetries = 2
	DefaultRetryBase      = 20 * time.Millisecond
	DefaultRetryMax       = 2 * time.Second

	DefaultRefreshInterval = 100 * time.Millisecond
	DefaultIdleAfter       = time.Second
	DefaultMaxWait         = 30 * time.Second
)

type Config struct {
	Cluster, CG string
	// Parallel bounds the record GETs in flight during a cold start.
	Parallel int
	// ListPage is the most keys asked of one LIST.
	ListPage int
	// Cache keeps blocks for repeat reads. Nil gives the reader an LRU of
	// DefaultCacheBytes to itself.
	Cache               Cache
	CorruptRetries      int
	RetryBase, RetryMax time.Duration
	// RefreshInterval is how often the head is probed while consumers are
	// active, and how stale a cached-mode answer may be.
	RefreshInterval time.Duration
	// IdleAfter stops background refreshes once no fetch has arrived for
	// this long and none is waiting.
	IdleAfter time.Duration
	// MaxWait caps how long one fetch may long poll.
	MaxWait time.Duration
	// Producers must match the writers' settings: the reader validates
	// every record with the same rules.
	Producers producer.Config
	// NoCheckpoints replays the log from genesis on a cold start.
	NoCheckpoints bool
	// Stride is the cluster's: which records may be pruned.
	Stride format.Stride
}

func (c Config) withDefaults() Config {
	if c.Parallel <= 0 {
		c.Parallel = DefaultParallel
	}
	if c.ListPage <= 0 || c.ListPage > store.MaxListKeys {
		c.ListPage = store.MaxListKeys
	}
	if c.Cache == nil {
		c.Cache = NewLRU(DefaultCacheBytes)
	}
	if c.CorruptRetries <= 0 {
		c.CorruptRetries = DefaultCorruptRetries
	}
	if c.RetryBase <= 0 {
		c.RetryBase = DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(DefaultRetryMax, c.RetryBase)
	}
	if c.RefreshInterval <= 0 {
		c.RefreshInterval = DefaultRefreshInterval
	}
	if c.IdleAfter <= 0 {
		c.IdleAfter = DefaultIdleAfter
	}
	if c.MaxWait <= 0 {
		c.MaxWait = DefaultMaxWait
	}
	c.Producers = c.Producers.WithDefaults()
	return c
}

type Mode uint8

const (
	// Cached answers from a head confirmed within RefreshInterval.
	Cached Mode = iota
	// Fresh confirms the head after the fetch arrived before answering from
	// it, so a fetch issued after an ack observes the acked records.
	Fresh
)

func (m Mode) String() string {
	switch m {
	case Cached:
		return "cached"
	case Fresh:
		return "fresh"
	}
	return fmt.Sprintf("mode(%d)", m)
}

// Fetch asks for committed records of one partition starting at Offset.
type Fetch struct {
	Topic     string
	Partition uint32
	Offset    uint64
	// MaxBytes bounds the block bytes read. At least one block is always
	// read, so a consumer can make progress past a large batch.
	MaxBytes int
	Mode     Mode
	// MaxWait is how long a fetch at the head waits for records before
	// answering empty.
	MaxWait time.Duration
}

func (f Fetch) Ref() format.PartitionRef {
	return format.PartitionRef{Topic: f.Topic, Partition: f.Partition}
}

type Record struct {
	Offset      uint64
	TimestampMs int64
	Key         []byte
	Value       []byte
	Headers     []format.RecordHeader
}

// Result answers a Fetch: a contiguous run of committed records starting at
// the requested offset, possibly empty. HighWatermark is the next offset as
// of the head the answer was built from.
type Result struct {
	Code          core.Code
	Records       []Record
	HighWatermark uint64
	LogStart      uint64
	Reason        string
	// Epoch is the chain's epoch as this reader last validated it: a writer
	// that sees a higher one has been fenced.
	Epoch uint64
	// Trims answer a Retain.
	Trims []format.Trim
	// Waited is how long the fetch was held for records that had yet to come.
	Waited time.Duration
}

// Reach asks whether the partition's log is at least Offset records long,
// from what is known if that is enough and from a fresh head if not. It is
// answered OK or OffsetOutOfRange, with the high watermark and no records.
type Reach struct {
	Ref    format.PartitionRef
	Offset uint64
}

// Acked tells the reader that a writer on the same agent acknowledged
// offsets below Next. It only makes cached fetches that are behind it wait
// for a fresh head; what is served still comes from the chain.
type Acked struct {
	Ref  format.PartitionRef
	Next uint64
}

type AckedResult struct{}

// Rest has the reader let go of the log if nobody asked about it for Idle.
// Whoever asks next has it read again, as after a start.
type Rest struct{ Idle time.Duration }

// Rested says how many appends the reader let go of, none if it could not.
type Rested struct{ Appends int }

// Reader serves one commit group's committed records.
type Reader struct {
	cfg    Config
	ids    core.IDs
	st     *chain.State
	index  map[format.PartitionRef]*partIndex
	halted string

	sync   *syncRun
	runs   uint64
	synced bool
	// load runs while a cold start reads checkpoints. base is the one the
	// state came from. If the log proves it wrong, genesis has the whole log
	// read instead, or below an older checkpoint if the log may be pruned.
	load        *manifest.Run
	base, below uint64
	genesis     bool
	// outruns counts cold starts in a row that found the log pruned past them.
	outruns int
	// passed is a milestone that is known to exist, and so does any before it.
	passed uint64
	// clock orders fetch arrivals against probes: a fetch is fresh once a
	// probe issued after it has found the end of the chain.
	clock        uint64
	confirmedSeq uint64
	confirmedAt  time.Duration
	// confirmedMs is the wall clock's reading of confirmedAt.
	confirmedMs int64

	lastFetch  time.Duration
	refreshing bool
	// asked is when the last request came that needed the log.
	asked time.Duration

	waiting []*fetch
	polls   []*fetch
	// acked is the next offset local writers acknowledged per partition.
	acked map[format.PartitionRef]uint64
	reads map[BlockKey]*blockRead
	cache Cache
	ops   map[uint64]op
	// newest, for a planted bug: how far through seg/ it has looked.
	newest string

	env env.Env
	out []core.Effect
}

type fetch struct {
	from     core.ClientRef
	req      Fetch
	arrived  uint64
	deadline time.Duration
	timed    bool
	done     bool
	// parked is since when it waits for records, and waited how long it did
	// before.
	parked, waited time.Duration
	// reach marks a Reach: it wants to know where the log ends, not a record.
	reach bool
	// retain asks what a policy lets go of instead.
	retain *Retain
	// peeked, for a planted bug: it has been through seg/.
	peeked bool
	// lost is the segment or record it needed that was not there.
	lost string

	plan  []planned
	parts [][]format.Record
	ready int
}

type opKind uint8

const (
	opList opKind = iota + 1
	opRecord
	opProbe
	opBlock
	opRefresh
	opDeadline
	opPeekList
	opPeekGet
	opMilestone
)

type op struct {
	kind  opKind
	run   uint64
	gen   uint64
	read  *blockRead
	fetch *fetch
	timer bool
}

func New(cfg Config) (*Reader, error) {
	cfg = cfg.withDefaults()
	for _, id := range []string{cfg.Cluster, cfg.CG} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("reader: %w", err)
		}
	}
	return &Reader{
		cfg: cfg, st: chain.New(cfg.Producers), index: map[format.PartitionRef]*partIndex{},
		reads: map[BlockKey]*blockRead{}, ops: map[uint64]op{}, cache: cfg.Cache,
		acked: map[format.PartitionRef]uint64{},
	}, nil
}

// Head is the newest generation the reader has validated.
func (r *Reader) Head() uint64 { return r.st.Head() }

func (r *Reader) Handle(ev core.Event, e env.Env) []core.Effect {
	r.env, r.out = e, nil
	switch ev := ev.(type) {
	case core.Request:
		switch b := ev.Body.(type) {
		case Fetch:
			r.fetch(ev.From, b)
		case Reach:
			r.reach(ev.From, b)
		case Retain:
			r.retain(ev.From, b)
		case Acked:
			r.acked[b.Ref] = max(r.acked[b.Ref], b.Next)
			r.emit(core.Reply{To: ev.From, Body: AckedResult{}})
		case Rest:
			r.emit(core.Reply{To: ev.From, Body: Rested{Appends: r.rest(b.Idle)}})
		default:
			r.reply(ev.From, Result{Code: core.InvalidRequest, Reason: fmt.Sprintf("reader takes Fetch, Reach, Retain, Acked or Rest, not %T", ev.Body)})
		}
	case core.StoreResult:
		if o, ok := r.ops[ev.ID]; ok && !o.timer {
			delete(r.ops, ev.ID)
			r.storeResult(o, ev)
		} else if r.load != nil && r.load.Owns(ev.ID) {
			r.loading(ev)
		}
	case core.TimerFired:
		if o, ok := r.ops[ev.ID]; ok && o.timer {
			delete(r.ops, ev.ID)
			r.timerFired(o)
		} else if r.load != nil && r.load.Owns(ev.ID) {
			r.loading(ev)
		}
	case core.Start:
	}
	out := r.out
	r.env, r.out = nil, nil
	return out
}

func (r *Reader) emit(eff core.Effect) { r.out = append(r.out, eff) }

func (r *Reader) reply(to core.ClientRef, res Result) { r.emit(core.Reply{To: to, Body: res}) }

func (r *Reader) setTimer(o op, after time.Duration) {
	o.timer = true
	id := r.ids.Next()
	r.ops[id] = o
	r.emit(core.SetTimer{ID: id, After: after})
}

func (r *Reader) finish(f *fetch, res Result) {
	if f.done {
		return
	}
	f.done = true
	r.unpark(f)
	res.Epoch, res.Waited = r.st.Epoch(), f.waited
	r.reply(f.from, res)
}

func (r *Reader) fail(f *fetch, why string) {
	r.finish(f, Result{Code: core.Unavailable, Reason: why})
}

func (r *Reader) fetch(from core.ClientRef, req Fetch) {
	switch {
	case format.ValidateID(req.Topic) != nil:
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "bad topic"})
		return
	case req.MaxBytes < 0 || req.MaxWait < 0:
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "negative max bytes or max wait"})
		return
	case req.Mode > Fresh:
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "unknown " + req.Mode.String()})
		return
	}
	if req.MaxBytes == 0 {
		req.MaxBytes = DefaultMaxFetchBytes
	}
	req.MaxWait = min(req.MaxWait, r.cfg.MaxWait)
	now := r.env.Now()
	r.lastFetch = now
	r.evaluate(&fetch{from: from, req: req, arrived: r.arrival(), deadline: now + req.MaxWait})
	r.armRefresh()
}

// arrival is the clock's count for a request that needs the log.
func (r *Reader) arrival() uint64 {
	if r.env.Buggify(env.SiteReaderRest) {
		r.letGo()
	}
	r.clock++
	r.asked = r.env.Now()
	return r.clock
}

// reach leaves the refresh timer alone: nobody is reading.
func (r *Reader) reach(from core.ClientRef, b Reach) {
	if format.ValidateID(b.Ref.Topic) != nil {
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "bad topic"})
		return
	}
	r.evaluate(&fetch{from: from, req: Fetch{Topic: b.Ref.Topic, Partition: b.Ref.Partition, Offset: b.Offset, Mode: Fresh}, arrived: r.arrival(), reach: true})
}

// current reports whether the known head may answer f. Committed records
// never change, so only answers that depend on where the chain ends need it.
func (r *Reader) current(f *fetch) bool {
	if r.confirmedSeq > f.arrived {
		return true
	}
	if f.req.Mode != Cached && !env.Planted(r.env, env.PlantSkipsHeadProbe) || !r.synced || r.env.Now()-r.confirmedAt > r.cfg.RefreshInterval {
		return false
	}
	p, _ := r.st.Partition(f.req.Ref())
	return p.Next >= r.acked[f.req.Ref()]
}

// evaluate answers f as far as the reader's knowledge allows, or parks it
// until the next head refresh.
func (r *Reader) evaluate(f *fetch) {
	switch {
	case f.done:
		return
	case r.halted != "":
		r.fail(f, r.halted)
		return
	case !r.synced:
		r.wait(f)
		return
	}
	if f.retain != nil {
		r.evaluateRetain(f)
		return
	}
	p, ok := r.st.Partition(f.req.Ref())
	if ok && f.reach && f.req.Offset <= p.Next {
		r.finish(f, Result{Code: core.OK, HighWatermark: p.Next, LogStart: p.LogStart})
		return
	}
	if ok && f.req.Offset < p.LogStart {
		r.finish(f, Result{Code: core.OffsetOutOfRange, HighWatermark: p.Next, LogStart: p.LogStart, Reason: "below the log start"})
		return
	}
	if f.lost != "" {
		if r.confirmedSeq > f.arrived {
			r.fail(f, "committed "+f.lost+" is missing")
		} else {
			r.wait(f)
		}
		return
	}
	if ok && f.req.Offset < p.Next {
		plan := r.index[f.req.Ref()].blocksFrom(f.req.Offset, f.req.MaxBytes)
		switch {
		case len(plan) == 0:
			r.fail(f, "bug: no indexed block holds a committed offset")
		case plan[len(plan)-1].last+1 < p.Next || r.current(f):
			// A slice that MaxBytes cuts short of the head does not depend on it.
			r.serve(f, plan)
		default:
			r.wait(f)
		}
		return
	}
	switch {
	case !r.current(f), !ok && r.confirmedSeq <= f.arrived:
		// "Not found" is definitive, so a stale head cannot give it.
		r.wait(f)
	case !ok && r.st.Head() == 0:
		// Nor can a chain that has not begun: its genesis is still to come.
		r.fail(f, "group "+r.cfg.CG+" has no chain yet")
	case !ok:
		r.finish(f, Result{Code: core.TopicNotFound, Reason: fmt.Sprintf("%s/%d is not in group %s", f.req.Topic, f.req.Partition, r.cfg.CG)})
	case f.reach:
		r.finish(f, Result{Code: core.OffsetOutOfRange, HighWatermark: p.Next, LogStart: p.LogStart, Reason: fmt.Sprintf("the log ends at offset %d", p.Next)})
	case r.env.Now() < f.deadline:
		r.park(f)
	default:
		r.atEnd(f)
	}
}

// atEnd answers a fetch that found nothing past the offset it asked for.
func (r *Reader) atEnd(f *fetch) {
	p, _ := r.st.Partition(f.req.Ref())
	if !f.peeked && f.req.Offset == p.Next && env.Planted(r.env, env.PlantReadsFromListing) {
		r.peek(f)
		return
	}
	r.finish(f, Result{Code: core.OK, HighWatermark: p.Next, LogStart: p.LogStart})
}

func (r *Reader) wait(f *fetch) {
	r.waiting = append(r.waiting, f)
	r.startSync()
}

// park holds a fetch at the head until records arrive or its wait ends.
func (r *Reader) park(f *fetch) {
	r.polls = append(r.polls, f)
	f.parked = r.env.Now()
	if !f.timed {
		f.timed = true
		r.setTimer(op{kind: opDeadline, fetch: f}, f.deadline-r.env.Now())
	}
	r.armRefresh()
}

func (r *Reader) unpark(f *fetch) {
	if f.parked > 0 {
		f.waited += r.env.Now() - f.parked
		f.parked = 0
	}
}

func (r *Reader) expire(f *fetch) {
	if f.done {
		return
	}
	r.polls = slices.DeleteFunc(r.polls, func(g *fetch) bool { return g == f })
	r.unpark(f)
	if r.halted != "" {
		r.fail(f, r.halted)
		return
	}
	if !r.synced {
		r.wait(f)
		return
	}
	r.atEnd(f)
}

// armRefresh keeps the head refreshing every RefreshInterval while fetches
// arrive or wait, and lets it stop when the reader goes idle.
func (r *Reader) armRefresh() {
	if r.refreshing || r.halted != "" {
		return
	}
	r.refreshing = true
	r.setTimer(op{kind: opRefresh}, r.cfg.RefreshInterval)
}

func (r *Reader) refreshTick() {
	r.refreshing = false
	if len(r.polls) == 0 && r.env.Now()-r.lastFetch >= r.cfg.IdleAfter {
		return
	}
	r.startSync()
	r.armRefresh()
}

// refreshed re-evaluates every parked fetch once a refresh completes.
func (r *Reader) refreshed() {
	parked := slices.Concat(r.waiting, r.polls)
	r.waiting, r.polls = nil, nil
	for _, f := range parked {
		r.unpark(f)
		r.evaluate(f)
	}
}

func (r *Reader) syncFailed(why string) {
	parked := r.waiting
	r.waiting = nil
	for _, f := range parked {
		r.fail(f, why)
	}
}

func (r *Reader) halt(why string) {
	r.halted = why
	r.sync = nil
	r.syncFailed(why)
	for _, f := range r.polls {
		r.fail(f, why)
	}
	r.polls = nil
	for _, k := range core.SortedKeysFunc(r.reads, compareBlockKeys) {
		for _, f := range r.reads[k].waiters {
			r.fail(f, why)
		}
	}
	r.reads = map[BlockKey]*blockRead{}
}

func (r *Reader) backoff(o op, tries *int) {
	d := r.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > r.cfg.RetryMax {
		d = r.cfg.RetryMax
	}
	*tries++
	r.setTimer(o, d/2+time.Duration(r.env.Rand().Int64N(int64(d/2)+1)))
}

// live reports whether o belongs to the sync run in progress: results and
// retries of an abandoned run are dropped.
func (r *Reader) live(o op) bool { return r.sync != nil && r.sync.n == o.run }

func (r *Reader) timerFired(o op) {
	switch o.kind {
	case opRefresh:
		r.refreshTick()
	case opDeadline:
		r.expire(o.fetch)
	case opList:
		if r.live(o) && r.sync.listing {
			r.list()
		}
	case opRecord:
		if r.live(o) {
			r.getRecord(o.gen)
		}
	case opProbe:
		if r.live(o) {
			r.probe()
		}
	case opMilestone:
		if r.live(o) {
			r.milestone()
		}
	case opBlock:
		if r.wanted(o.read) {
			r.getBlocks(o.read)
		}
	case opPeekList, opPeekGet:
	}
}

func (r *Reader) storeResult(o op, res core.StoreResult) {
	switch o.kind {
	case opList:
		if r.live(o) {
			r.listResult(res)
		}
	case opRecord:
		if r.live(o) {
			r.recordResult(o.gen, res)
		}
	case opProbe:
		if r.live(o) {
			r.probeResult(res)
		}
	case opMilestone:
		if r.live(o) {
			r.milestoneResult(res)
		}
	case opBlock:
		r.blockResult(o.read, res)
	case opPeekList:
		r.peekedList(o.fetch, res)
	case opPeekGet:
		r.peekedGet(o.fetch, res)
	case opRefresh, opDeadline:
	}
}
