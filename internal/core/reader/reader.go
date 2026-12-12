package reader

import (
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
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
)

type Config struct {
	Cluster, CG string
	// Parallel bounds the record GETs in flight during a cold start.
	Parallel int
	// ListPage is the most keys asked of one LIST.
	ListPage int
	// CacheBytes bounds decoded blocks kept for repeat reads, charged by
	// encoded size. Negative disables the cache.
	CacheBytes          int64
	CorruptRetries      int
	RetryBase, RetryMax time.Duration
	// Producers must match the writers' settings: the reader validates
	// every record with the same rules.
	Producers producer.Config
}

func (c Config) withDefaults() Config {
	if c.Parallel <= 0 {
		c.Parallel = DefaultParallel
	}
	if c.ListPage <= 0 || c.ListPage > store.MaxListKeys {
		c.ListPage = store.MaxListKeys
	}
	if c.CacheBytes == 0 {
		c.CacheBytes = DefaultCacheBytes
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
	c.Producers = c.Producers.WithDefaults()
	return c
}

// Fetch asks for committed records of one partition starting at Offset.
type Fetch struct {
	Topic     string
	Partition uint32
	Offset    uint64
	// MaxBytes bounds the block bytes read. At least one block is always
	// read, so a consumer can make progress past a large batch.
	MaxBytes int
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
// the requested offset, possibly empty.
type Result struct {
	Code          core.Code
	Records       []Record
	HighWatermark uint64
	LogStart      uint64
	Reason        string
}

// Reader serves one commit group's committed records.
type Reader struct {
	cfg    Config
	ids    core.IDs
	st     *chain.State
	index  map[format.PartitionRef]*partIndex
	halted string

	synced     bool
	sync       *syncRun
	syncStarts uint64
	syncDone   uint64

	waiting []*fetch
	reads   map[blockKey]*blockRead
	cache   *blockCache
	ops     map[uint64]op

	env env.Env
	out []core.Effect
}

type fetch struct {
	from   core.ClientRef
	req    Fetch
	minRun uint64
	done   bool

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
)

type op struct {
	kind  opKind
	gen   uint64
	block blockKey
	retry bool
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
		reads: map[blockKey]*blockRead{}, ops: map[uint64]op{}, cache: newBlockCache(max(cfg.CacheBytes, 0)),
	}, nil
}

// Head is the newest generation the reader has validated.
func (r *Reader) Head() uint64 { return r.st.Head() }

func (r *Reader) Handle(ev core.Event, e env.Env) []core.Effect {
	r.env, r.out = e, nil
	switch ev := ev.(type) {
	case core.Request:
		req, ok := ev.Body.(Fetch)
		if !ok {
			r.reply(ev.From, Result{Code: core.InvalidRequest, Reason: fmt.Sprintf("reader takes Fetch, not %T", ev.Body)})
			break
		}
		r.fetch(ev.From, req)
	case core.StoreResult:
		if o, ok := r.ops[ev.ID]; ok {
			delete(r.ops, ev.ID)
			r.storeResult(o, ev)
		}
	case core.TimerFired:
		if o, ok := r.ops[ev.ID]; ok {
			delete(r.ops, ev.ID)
			r.timer(o)
		}
	case core.Start:
	}
	out := r.out
	r.env, r.out = nil, nil
	return out
}

func (r *Reader) emit(eff core.Effect) { r.out = append(r.out, eff) }

func (r *Reader) reply(to core.ClientRef, res Result) { r.emit(core.Reply{To: to, Body: res}) }

func (r *Reader) finish(f *fetch, res Result) {
	if f.done {
		return
	}
	f.done = true
	r.reply(f.from, res)
}

func (r *Reader) fail(f *fetch, why string) {
	r.finish(f, Result{Code: core.Unavailable, Reason: why})
}

func (r *Reader) fetch(from core.ClientRef, req Fetch) {
	if format.ValidateID(req.Topic) != nil || req.MaxBytes < 0 {
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "bad topic or negative max bytes"})
		return
	}
	if req.MaxBytes == 0 {
		req.MaxBytes = DefaultMaxFetchBytes
	}
	f := &fetch{from: from, req: req, minRun: r.syncStarts + 1}
	r.evaluate(f)
}

// evaluate answers f as far as the reader's knowledge allows, or parks it
// until the next head refresh.
func (r *Reader) evaluate(f *fetch) {
	if r.halted != "" {
		r.fail(f, r.halted)
		return
	}
	if r.syncDone < f.minRun {
		r.wait(f)
		return
	}
	p, ok := r.st.Partition(f.req.Ref())
	switch {
	case !ok:
		r.finish(f, Result{Code: core.TopicNotFound, Reason: fmt.Sprintf("%s/%d is not in group %s", f.req.Topic, f.req.Partition, r.cfg.CG)})
	case f.req.Offset < p.LogStart:
		r.finish(f, Result{Code: core.OffsetOutOfRange, HighWatermark: p.Next, LogStart: p.LogStart, Reason: "below the log start"})
	case f.req.Offset < p.Next:
		r.serve(f)
	default:
		r.finish(f, Result{Code: core.OK, HighWatermark: p.Next, LogStart: p.LogStart})
	}
}

func (r *Reader) wait(f *fetch) {
	r.waiting = append(r.waiting, f)
	r.startSync()
}

// refreshed re-evaluates every parked fetch once a refresh completes.
func (r *Reader) refreshed() {
	parked := r.waiting
	r.waiting = nil
	for _, f := range parked {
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
	for _, br := range r.reads {
		for _, f := range br.waiters {
			r.fail(f, why)
		}
	}
	r.reads = map[blockKey]*blockRead{}
}

func (r *Reader) backoff(o op, tries *int) {
	d := r.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > r.cfg.RetryMax {
		d = r.cfg.RetryMax
	}
	*tries++
	d = d/2 + time.Duration(r.env.Rand().Int64N(int64(d/2)+1))
	o.retry = true
	id := r.ids.Next()
	r.ops[id] = o
	r.emit(core.SetTimer{ID: id, After: d})
}

func (r *Reader) timer(o op) {
	if !o.retry {
		return
	}
	switch o.kind {
	case opList:
		if r.sync != nil {
			r.list()
		}
	case opRecord:
		if r.sync != nil {
			r.getRecord(o.gen)
		}
	case opProbe:
		if r.sync != nil {
			r.probe()
		}
	case opBlock:
		if br := r.reads[o.block]; br != nil {
			r.getBlock(o.block)
		}
	}
}

func (r *Reader) storeResult(o op, res core.StoreResult) {
	switch o.kind {
	case opList:
		r.listResult(res)
	case opRecord:
		r.recordResult(o.gen, res)
	case opProbe:
		r.probeResult(res)
	case opBlock:
		r.blockResult(o.block, res)
	}
}
