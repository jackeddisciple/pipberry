// Package topics keeps the topic catalog: cluster.json and each topic's
// revision chain. Revisions are created once and settled by read-back, as
// commit records are, and a revision is trusted only as a valid successor.
package topics

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultMaxRecordBytes = 1 << 20
	DefaultRetryBase      = 20 * time.Millisecond
	DefaultRetryMax       = 2 * time.Second
	DefaultDeadline       = 30 * time.Second
	DefaultParallel       = 16
)

var ErrBrokenChain = errors.New("topics: revision is not a valid successor")

type Config struct {
	Cluster, Agent string
	// Producers are recorded in every topic created here.
	Producers           producer.Config
	RetryBase, RetryMax time.Duration
	// Deadline bounds how long one request retries before it is answered
	// Unavailable, or Unknown if a create may have landed.
	Deadline time.Duration
	// Parallel bounds topics loaded at once by List.
	Parallel int
	ListPage int
	// PruneStride goes into cluster.json if this catalog creates it.
	PruneStride format.Stride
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
	if c.Parallel <= 0 {
		c.Parallel = DefaultParallel
	}
	if c.ListPage <= 0 || c.ListPage > store.MaxListKeys {
		c.ListPage = store.MaxListKeys
	}
	c.Producers = c.Producers.WithDefaults()
	return c
}

type Outcome uint8

const (
	_ Outcome = iota
	OK
	Exists
	NotFound
	Invalid
	Conflict
	Unavailable
	// Unknown means a create may or may not have landed. Asking again
	// settles it by reading the chain.
	Unknown
)

var outcomeNames = [...]string{OK: "OK", Exists: "EXISTS", NotFound: "NOT_FOUND", Invalid: "INVALID", Conflict: "CONFLICT", Unavailable: "UNAVAILABLE", Unknown: "UNKNOWN"}

func (o Outcome) String() string {
	if o < OK || o > Unknown {
		return fmt.Sprintf("outcome(%d)", o)
	}
	return outcomeNames[o]
}

// Ready is answered OK once cluster.json is settled, or Unavailable if the
// prefix cannot be used.
type Ready struct{}

type Create struct {
	Name                        string
	Partitions, CGSize          uint32
	RetentionMs, RetentionBytes int64
	MaxRecordBytes              uint32
}

// Alter changes the fields that are set. Partitions only grow.
type Alter struct {
	Name                        string
	Partitions                  *uint32
	RetentionMs, RetentionBytes *int64
	MaxRecordBytes              *uint32
	// IfRev, when set, is the revision the change is based on: it goes in
	// revision IfRev+1 or nowhere.
	IfRev uint64
}

type Describe struct{ Name string }

type List struct{}

type Result struct {
	Outcome Outcome
	Topic   *format.TopicRevision
	// Topics answers List, sorted by name. Skipped names topics that are
	// listed but could not be read, with the reason.
	Topics  []*format.TopicRevision
	Skipped []string
	// Changed is set when this request wrote a revision.
	Changed bool
	// Stride answers Ready: what cluster.json says, whoever created it.
	Stride format.Stride
	Reason string
}

type phase uint8

const (
	starting phase = iota
	ready
	halted
)

// Catalog serves the requests for one topic one at a time, in arrival
// order. Topics do not wait for each other, and listings have a line of
// their own, so what a listing reads may change under it.
type Catalog struct {
	cfg   Config
	ids   core.IDs
	phase phase
	why   string
	// stride is the cluster's, once ready.
	stride format.Stride

	boot    *put
	waiters []core.ClientRef
	cache   map[string]*entry
	// early holds requests that came before cluster.json was settled.
	early []core.Request
	lines map[string][]core.Request
	jobs  map[uint64]*job
	begun uint64
	ops   map[uint64]op

	env env.Env
	out []core.Effect
}

type entry struct {
	rev    *format.TopicRevision
	raw    []byte
	broken string
}

type job struct {
	n       uint64
	line    string
	req     core.Request
	started time.Duration

	loaders map[string]*loader
	pending []string
	active  int

	listing   bool
	listAfter string
	listTries int
	names     map[string]bool

	put  *put
	base *baseRead
}

type loader struct {
	name   string
	tries  int
	failed string
}

type baseRead struct {
	key   string
	tries int
}

type put struct {
	key         string
	body        []byte
	sum         [32]byte
	rev         *format.TopicRevision
	tries       int
	maybeLanded bool
}

type opKind uint8

const (
	opBootPut opKind = iota + 1
	opBootRead
	opLoad
	opList
	opPut
	opRead
	opConflictRead
	opBaseRead
)

type op struct {
	kind  opKind
	job   uint64
	name  string
	rev   uint64
	retry bool
}

func New(cfg Config) (*Catalog, error) {
	cfg = cfg.withDefaults()
	for _, id := range []string{cfg.Cluster, cfg.Agent} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("topics: %w", err)
		}
	}
	return &Catalog{cfg: cfg, cache: map[string]*entry{}, lines: map[string][]core.Request{}, jobs: map[uint64]*job{}, ops: map[uint64]op{}}, nil
}

func (c *Catalog) Handle(ev core.Event, e env.Env) []core.Effect {
	c.env, c.out = e, nil
	switch ev := ev.(type) {
	case core.Start:
		c.start()
	case core.Request:
		c.request(ev)
	case core.StoreResult:
		if o, ok := c.ops[ev.ID]; ok && !o.retry {
			delete(c.ops, ev.ID)
			c.storeResult(o, ev)
		}
	case core.TimerFired:
		if o, ok := c.ops[ev.ID]; ok && o.retry {
			delete(c.ops, ev.ID)
			c.retry(o)
		}
	}
	out := c.out
	c.env, c.out = nil, nil
	return out
}

// Lane keeps store calls for one topic from holding up the others.
func (c *Catalog) Lane(key string) string {
	rest, _ := strings.CutPrefix(key, topicsPrefix)
	name, _, _ := strings.Cut(rest, "/")
	return name
}

func (c *Catalog) emit(eff core.Effect) { c.out = append(c.out, eff) }

func (c *Catalog) reply(to core.ClientRef, r Result) { c.emit(core.Reply{To: to, Body: r}) }

func (c *Catalog) wallMs() int64 { return max(c.env.Wall().UnixMilli(), 0) }

// ---- cluster.json ----------------------------------------------------------

func (c *Catalog) start() {
	body, err := format.EncodeClusterInfo(format.NewClusterInfo(c.cfg.Cluster, c.wallMs(), c.cfg.PruneStride))
	if err != nil {
		c.halt("cluster.json: " + err.Error())
		return
	}
	c.boot = &put{key: format.ClusterKey(), body: body, sum: format.SumSHA256(body)}
	c.issue(nil, op{kind: opBootPut})
}

func (c *Catalog) bootResult(o op, r core.StoreResult) {
	switch {
	case o.kind == opBootPut && r.Outcome == store.OK:
		c.becomeReady(c.cfg.PruneStride)
	case o.kind == opBootPut && (r.Outcome == store.PreconditionFailed || r.Outcome == store.Conflict):
		c.issue(nil, op{kind: opBootRead})
	case o.kind == opBootRead && r.Outcome == store.OK:
		info, err := format.DecodeClusterInfo(r.Body)
		switch {
		case err != nil:
			c.halt("cluster.json is unreadable: " + err.Error())
		case info.Cluster != c.cfg.Cluster:
			c.halt(fmt.Sprintf("this prefix belongs to cluster %s, not %s", info.Cluster, c.cfg.Cluster))
		default:
			c.becomeReady(info.PruneStride)
		}
	case o.kind == opBootRead && r.Outcome == store.NotFound:
		c.backoff(op{kind: opBootPut}, &c.boot.tries)
	case r.Outcome.Retryable():
		c.backoff(op{kind: o.kind}, &c.boot.tries)
	default:
		c.halt(fmt.Sprintf("cluster.json: %v", r.Outcome))
	}
}

func (c *Catalog) becomeReady(stride format.Stride) {
	c.phase, c.boot, c.stride = ready, nil, stride
	for _, w := range c.waiters {
		c.reply(w, Result{Outcome: OK, Stride: stride})
	}
	c.waiters = nil
	early := c.early
	c.early = nil
	for _, r := range early {
		c.enqueue(r)
	}
}

func (c *Catalog) halt(why string) {
	c.phase, c.why = halted, why
	refused := Result{Outcome: Unavailable, Reason: why}
	for _, w := range c.waiters {
		c.reply(w, refused)
	}
	c.waiters = nil
	for _, r := range c.early {
		c.reply(r.From, refused)
	}
	c.early = nil
}

// ---- requests --------------------------------------------------------------

func (c *Catalog) request(r core.Request) {
	if _, ok := r.Body.(Ready); ok {
		switch c.phase {
		case starting:
			c.waiters = append(c.waiters, r.From)
		case ready:
			c.reply(r.From, Result{Outcome: OK, Stride: c.stride})
		case halted:
			c.reply(r.From, Result{Outcome: Unavailable, Reason: c.why})
		}
		return
	}
	switch c.phase {
	case starting:
		c.early = append(c.early, r)
	case ready:
		c.enqueue(r)
	case halted:
		c.reply(r.From, Result{Outcome: Unavailable, Reason: c.why})
	}
}

func lineOf(body any) string {
	switch b := body.(type) {
	case Create:
		return b.Name
	case Alter:
		return b.Name
	case Describe:
		return b.Name
	}
	return ""
}

func (c *Catalog) enqueue(r core.Request) {
	line := lineOf(r.Body)
	c.lines[line] = append(c.lines[line], r)
	if len(c.lines[line]) == 1 {
		c.next(line)
	}
}

// next starts the request at the front of a line, which stays there until
// it is answered.
func (c *Catalog) next(line string) {
	c.begun++
	j := &job{n: c.begun, line: line, req: c.lines[line][0], started: c.env.Now(), loaders: map[string]*loader{}}
	c.jobs[j.n] = j
	c.begin(j)
}

func (c *Catalog) answer(j *job, r Result) {
	c.reply(j.req.From, r)
	delete(c.jobs, j.n)
	if c.lines[j.line] = c.lines[j.line][1:]; len(c.lines[j.line]) == 0 {
		delete(c.lines, j.line)
		return
	}
	c.next(j.line)
}

func (c *Catalog) begin(j *job) {
	switch b := j.req.Body.(type) {
	case Create:
		if why := checkCreate(&b); why != "" {
			c.answer(j, Result{Outcome: Invalid, Reason: why})
			return
		}
		j.req.Body = b
		c.load(j, []string{b.Name})
	case Alter:
		c.loadOne(j, b.Name)
	case Describe:
		c.loadOne(j, b.Name)
	case List:
		j.listing, j.names = true, map[string]bool{}
		c.list(j)
	default:
		c.answer(j, Result{Outcome: Invalid, Reason: fmt.Sprintf("topics takes Create, Alter, Describe or List, not %T", b)})
	}
}

func (c *Catalog) loadOne(j *job, name string) {
	if err := format.ValidateTopic(name); err != nil {
		c.answer(j, Result{Outcome: Invalid, Reason: err.Error()})
		return
	}
	c.load(j, []string{name})
}

func checkCreate(b *Create) string {
	if err := format.ValidateTopic(b.Name); err != nil {
		return err.Error()
	}
	if b.CGSize == 0 {
		b.CGSize = 1
	}
	if b.MaxRecordBytes == 0 {
		b.MaxRecordBytes = DefaultMaxRecordBytes
	}
	switch {
	case b.Partitions == 0 || b.Partitions > format.MaxPartitions:
		return fmt.Sprintf("partitions must be 1 to %d", format.MaxPartitions)
	case b.Partitions%b.CGSize != 0:
		return wholeGroups(b.CGSize)
	case b.RetentionMs < 0 || b.RetentionBytes < 0:
		return "retention cannot be negative"
	case b.MaxRecordBytes > format.MaxRecordLimit:
		return fmt.Sprintf("max_record_bytes cannot exceed %d", format.MaxRecordLimit)
	}
	return ""
}

// wholeGroups refuses a number of partitions that leaves the last group with
// fewer than the others. Its genesis would list only those, for good.
func wholeGroups(size uint32) string {
	return fmt.Sprintf("partitions must be a multiple of cg_size, %d", size)
}

// ---- loading ---------------------------------------------------------------

// load probes each topic's next revision until 404, through the cache.
func (c *Catalog) load(j *job, names []string) {
	for _, n := range names {
		if _, dup := j.loaders[n]; !dup {
			j.loaders[n] = &loader{name: n}
			j.pending = append(j.pending, n)
		}
	}
	c.pumpLoads(j)
}

func (c *Catalog) pumpLoads(j *job) {
	for j.active < c.cfg.Parallel && len(j.pending) > 0 {
		name := j.pending[0]
		j.pending = j.pending[1:]
		if e := c.cache[name]; e != nil && e.broken != "" {
			continue
		}
		j.active++
		c.probe(j, name)
	}
	if j.active == 0 && len(j.pending) == 0 {
		c.loaded(j)
	}
}

func (c *Catalog) probe(j *job, name string) {
	rev := uint64(1)
	if e := c.cache[name]; e != nil && e.rev != nil {
		rev = e.rev.Rev + 1
	}
	c.issueKey(op{kind: opLoad, job: j.n, name: name, rev: rev}, format.TopicRevisionKey(name, rev))
}

func (c *Catalog) loadResult(j *job, o op, r core.StoreResult) {
	name := o.name
	l, e := j.loaders[name], c.cache[name]
	switch {
	case r.Outcome == store.OK:
		if e != nil && e.broken != "" {
			break
		}
		// A request in another line may have been here first.
		if e != nil && e.rev.Rev >= o.rev || c.apply(name, r.Body) == nil {
			c.probe(j, name)
			return
		}
	case r.Outcome == store.NotFound:
	case r.Outcome.Retryable() && !c.late(j):
		c.backoff(op{kind: opLoad, job: j.n, name: name}, &l.tries)
		return
	default:
		l.failed = fmt.Sprintf("reading topic %s: %v", name, r.Outcome)
	}
	j.active--
	c.pumpLoads(j)
}

// apply caches raw as the topic's next revision if it is a valid successor,
// and marks the topic broken otherwise.
func (c *Catalog) apply(name string, raw []byte) error {
	prev := c.cache[name]
	rev, err := format.DecodeTopicRevision(raw)
	if err == nil {
		err = c.checkNext(name, prev, rev)
	}
	if err != nil {
		want := uint64(1)
		if prev != nil {
			want = prev.rev.Rev + 1
		}
		why := fmt.Sprintf("topic %s revision %d: %v", name, want, err)
		if prev == nil {
			prev = &entry{}
			c.cache[name] = prev
		}
		prev.broken = why
		return err
	}
	c.cache[name] = &entry{rev: rev, raw: raw}
	return nil
}

func (c *Catalog) checkNext(name string, prev *entry, next *format.TopicRevision) error {
	if next.Topic != name || next.Cluster != c.cfg.Cluster {
		return fmt.Errorf("%w: names %s/%s", ErrBrokenChain, next.Cluster, next.Topic)
	}
	if prev == nil {
		if next.Rev != 1 {
			return fmt.Errorf("%w: first revision is %d", ErrBrokenChain, next.Rev)
		}
		return nil
	}
	p := prev.rev
	switch {
	case next.Rev != p.Rev+1 || next.Prev.SHA256 != format.SumSHA256(prev.raw):
		return fmt.Errorf("%w: does not link to revision %d", ErrBrokenChain, p.Rev)
	case next.TopicID != p.TopicID || next.CGSize != p.CGSize || next.Producers != p.Producers:
		return fmt.Errorf("%w: changes a fixed field", ErrBrokenChain)
	case next.Partitions < p.Partitions:
		return fmt.Errorf("%w: partitions shrink from %d to %d", ErrBrokenChain, p.Partitions, next.Partitions)
	}
	return nil
}

func (c *Catalog) loaded(j *job) {
	if j.listing {
		c.listed(j)
		return
	}
	switch b := j.req.Body.(type) {
	case Create:
		c.loadedCreate(j, b)
	case Alter:
		c.loadedAlter(j, b)
	case Describe:
		if e, r := c.lookup(j, b.Name); e != nil {
			c.answer(j, Result{Outcome: OK, Topic: e.rev})
		} else {
			c.answer(j, r)
		}
	}
}

// lookup returns the loaded topic, or the answer to give when there is none.
func (c *Catalog) lookup(j *job, name string) (*entry, Result) {
	if l := j.loaders[name]; l != nil && l.failed != "" {
		return nil, Result{Outcome: Unavailable, Reason: l.failed}
	}
	e := c.cache[name]
	switch {
	case e == nil:
		return nil, Result{Outcome: NotFound, Reason: "no topic " + name}
	case e.broken != "":
		return nil, Result{Outcome: Unavailable, Reason: e.broken}
	}
	return e, Result{}
}

func sameSpec(r *format.TopicRevision, b Create) bool {
	return r.Partitions == b.Partitions && r.CGSize == b.CGSize && r.RetentionMs == b.RetentionMs &&
		r.RetentionBytes == b.RetentionBytes && r.MaxRecordBytes == b.MaxRecordBytes
}

func (c *Catalog) loadedCreate(j *job, b Create) {
	if l := j.loaders[b.Name]; l.failed != "" {
		c.answer(j, Result{Outcome: Unavailable, Reason: l.failed})
		return
	}
	if e := c.cache[b.Name]; e != nil {
		c.existing(j, e, b)
		return
	}
	ms := c.wallMs()
	c.startPut(j, &format.TopicRevision{
		Format: format.TopicFormat, Cluster: c.cfg.Cluster, Topic: b.Name, TopicID: c.ulid(ms), Rev: 1,
		Agent: c.cfg.Agent, CreatedMs: ms, Partitions: b.Partitions, CGSize: b.CGSize,
		RetentionMs: b.RetentionMs, RetentionBytes: b.RetentionBytes, MaxRecordBytes: b.MaxRecordBytes,
		Producers: format.ProducerRules{Window: uint32(c.cfg.Producers.Window), ExpiryMs: c.cfg.Producers.ExpiryMs},
	})
}

// existing answers a create of a topic that is already there: identical
// settings make the create idempotent, anything else is a clash.
func (c *Catalog) existing(j *job, e *entry, b Create) {
	switch {
	case e.broken != "":
		c.answer(j, Result{Outcome: Unavailable, Reason: e.broken})
	case sameSpec(e.rev, b):
		c.answer(j, Result{Outcome: OK, Topic: e.rev})
	default:
		c.answer(j, Result{Outcome: Exists, Topic: e.rev, Reason: fmt.Sprintf("topic %s exists with other settings", b.Name)})
	}
}

// altered is rev with the fields b sets.
func altered(rev format.TopicRevision, b Alter) format.TopicRevision {
	if b.Partitions != nil {
		rev.Partitions = *b.Partitions
	}
	if b.RetentionMs != nil {
		rev.RetentionMs = *b.RetentionMs
	}
	if b.RetentionBytes != nil {
		rev.RetentionBytes = *b.RetentionBytes
	}
	if b.MaxRecordBytes != nil {
		rev.MaxRecordBytes = *b.MaxRecordBytes
	}
	return rev
}

// baseResult settles an alter whose base revision is behind the head by
// what went in the slot after the base: this change, or another one.
func (c *Catalog) baseResult(j *job, b Alter, r core.StoreResult) {
	head := c.cache[b.Name].rev
	switch {
	case r.Outcome == store.OK:
		rev, err := format.DecodeTopicRevision(r.Body)
		switch {
		case err != nil:
			c.answer(j, Result{Outcome: Unavailable, Reason: fmt.Sprintf("reading %s: %v", j.base.key, err)})
		case altered(*rev, b) == *rev:
			c.answer(j, Result{Outcome: OK, Topic: head})
		default:
			c.answer(j, Result{Outcome: Conflict, Topic: head, Reason: fmt.Sprintf("topic %s changed after revision %d; retry", b.Name, b.IfRev)})
		}
	case r.Outcome.Retryable() && !c.late(j):
		c.backoff(op{kind: opBaseRead, job: j.n}, &j.base.tries)
	default:
		c.answer(j, Result{Outcome: Unavailable, Reason: fmt.Sprintf("reading %s: %v", j.base.key, r.Outcome)})
	}
}

func (c *Catalog) loadedAlter(j *job, b Alter) {
	e, r := c.lookup(j, b.Name)
	if e == nil {
		c.answer(j, r)
		return
	}
	if b.IfRev != 0 && b.IfRev != e.rev.Rev {
		if b.IfRev > e.rev.Rev {
			c.answer(j, Result{Outcome: Conflict, Topic: e.rev, Reason: fmt.Sprintf("topic %s is at revision %d, not %d", b.Name, e.rev.Rev, b.IfRev)})
			return
		}
		j.base = &baseRead{key: format.TopicRevisionKey(b.Name, b.IfRev+1)}
		c.issue(j, op{kind: opBaseRead, job: j.n})
		return
	}
	next := altered(*e.rev, b)
	if next.Partitions < e.rev.Partitions {
		c.answer(j, Result{Outcome: Invalid, Reason: fmt.Sprintf("partitions can only grow, from %d", e.rev.Partitions)})
		return
	}
	if next == *e.rev {
		c.answer(j, Result{Outcome: OK, Topic: e.rev})
		return
	}
	if next.Partitions%next.CGSize != 0 {
		c.answer(j, Result{Outcome: Invalid, Reason: wholeGroups(next.CGSize)})
		return
	}
	next.Rev, next.Prev = e.rev.Rev+1, &format.RevLink{Rev: e.rev.Rev, SHA256: format.SumSHA256(e.raw)}
	next.Agent, next.CreatedMs = c.cfg.Agent, max(c.wallMs(), e.rev.CreatedMs)
	if err := next.Validate(); err != nil {
		c.answer(j, Result{Outcome: Invalid, Reason: err.Error()})
		return
	}
	c.startPut(j, &next)
}

// ---- listing ---------------------------------------------------------------

const topicsPrefix = "topics/"

func (c *Catalog) list(j *job) {
	c.issue(j, op{kind: opList, job: j.n})
}

func (c *Catalog) listResult(j *job, r core.StoreResult) {
	switch {
	case r.Outcome == store.OK:
		for _, key := range r.Keys {
			rest, ok := strings.CutPrefix(key, topicsPrefix)
			name, _, found := strings.Cut(rest, "/")
			if ok && found && format.ValidateTopic(name) == nil {
				j.names[name] = true
			}
		}
		if r.Truncated && len(r.Keys) > 0 {
			j.listAfter = r.Keys[len(r.Keys)-1]
			c.list(j)
			return
		}
		c.load(j, core.SortedKeys(j.names))
	case r.Outcome.Retryable() && !c.late(j):
		c.backoff(op{kind: opList, job: j.n}, &j.listTries)
	default:
		c.answer(j, Result{Outcome: Unavailable, Reason: fmt.Sprintf("listing topics: %v", r.Outcome)})
	}
}

func (c *Catalog) listed(j *job) {
	var res Result
	res.Outcome = OK
	for _, name := range core.SortedKeys(j.names) {
		e, r := c.lookup(j, name)
		switch {
		case e != nil:
			res.Topics = append(res.Topics, e.rev)
		case r.Outcome != NotFound:
			res.Skipped = append(res.Skipped, r.Reason)
		}
	}
	c.answer(j, res)
}

// ---- creating a revision ---------------------------------------------------

func (c *Catalog) startPut(j *job, rev *format.TopicRevision) {
	body, err := format.EncodeTopicRevision(rev)
	if err != nil {
		c.answer(j, Result{Outcome: Invalid, Reason: err.Error()})
		return
	}
	j.put = &put{key: format.TopicRevisionKey(rev.Topic, rev.Rev), body: body, sum: format.SumSHA256(body), rev: rev}
	c.issue(j, op{kind: opPut, job: j.n})
}

func (c *Catalog) putResult(j *job, r core.StoreResult) {
	p := j.put
	switch r.Outcome {
	case store.OK:
		c.landed(j, p)
	case store.PreconditionFailed:
		c.issue(j, op{kind: opRead, job: j.n})
	case store.Conflict:
		p.maybeLanded = true
		c.issue(j, op{kind: opConflictRead, job: j.n})
	case store.Throttled, store.Transient, store.Ambiguous:
		p.maybeLanded = true
		c.retryOrGiveUp(j, opPut)
	case store.NotFound, store.Fatal, store.Exhausted:
		c.gaveUp(j, fmt.Sprintf("creating %s: %v", p.key, r.Outcome))
	}
}

func (c *Catalog) readResult(j *job, r core.StoreResult, afterConflict bool) {
	p := j.put
	switch {
	case r.Outcome == store.OK && bytes.Equal(r.Body, p.body):
		c.landed(j, p)
	case r.Outcome == store.OK:
		c.foreign(j, r.Body)
	case r.Outcome == store.NotFound && afterConflict:
		c.retryOrGiveUp(j, opPut)
	case r.Outcome == store.NotFound:
		p.maybeLanded = true
		c.gaveUp(j, fmt.Sprintf("%s: 412 then 404, the store broke read-after-write (C2)", p.key))
	case r.Outcome.Retryable():
		p.maybeLanded = true
		kind := opRead
		if afterConflict {
			kind = opConflictRead
		}
		c.retryOrGiveUp(j, kind)
	default:
		p.maybeLanded = true
		c.gaveUp(j, fmt.Sprintf("reading back %s: %v", p.key, r.Outcome))
	}
}

func (c *Catalog) landed(j *job, p *put) {
	if c.behind(p.rev) {
		c.cache[p.rev.Topic] = &entry{rev: p.rev, raw: p.body}
	}
	c.answer(j, Result{Outcome: OK, Topic: p.rev, Changed: true})
}

// behind reports whether the cache has yet to see rev's slot: a listing may
// have read it already.
func (c *Catalog) behind(rev *format.TopicRevision) bool {
	e := c.cache[rev.Topic]
	return e == nil || e.broken == "" && e.rev.Rev < rev.Rev
}

// foreign settles a slot someone else filled first.
func (c *Catalog) foreign(j *job, raw []byte) {
	name := j.put.rev.Topic
	if c.behind(j.put.rev) {
		_ = c.apply(name, raw)
	}
	if why := c.cache[name].broken; why != "" {
		c.answer(j, Result{Outcome: Unavailable, Reason: why})
		return
	}
	switch b := j.req.Body.(type) {
	case Create:
		c.existing(j, c.cache[name], b)
		return
	case Alter:
		if rev := c.cache[name].rev; altered(*rev, b) == *rev {
			c.answer(j, Result{Outcome: OK, Topic: rev})
			return
		}
	}
	c.answer(j, Result{Outcome: Conflict, Topic: c.cache[name].rev, Reason: fmt.Sprintf("topic %s changed concurrently; retry", name)})
}

func (c *Catalog) gaveUp(j *job, why string) {
	if j.put.maybeLanded {
		c.answer(j, Result{Outcome: Unknown, Reason: why + "; the revision may have been written, ask again"})
		return
	}
	c.answer(j, Result{Outcome: Unavailable, Reason: why})
}

func (c *Catalog) retryOrGiveUp(j *job, kind opKind) {
	if c.late(j) {
		c.gaveUp(j, fmt.Sprintf("%s still ambiguous after %v", j.put.key, c.cfg.Deadline))
		return
	}
	c.backoff(op{kind: kind, job: j.n}, &j.put.tries)
}

// ---- effects ---------------------------------------------------------------

func (c *Catalog) late(j *job) bool { return c.env.Now()-j.started >= c.cfg.Deadline }

func (c *Catalog) issue(j *job, o op) {
	switch o.kind {
	case opBootPut:
		c.issuePut(o, c.boot)
	case opBootRead:
		c.issueKey(o, c.boot.key)
	case opPut:
		c.issuePut(o, j.put)
	case opRead, opConflictRead:
		c.issueKey(o, j.put.key)
	case opBaseRead:
		c.issueKey(o, j.base.key)
	case opList:
		id := c.ids.Next()
		c.ops[id] = o
		c.emit(core.StoreList{ID: id, Prefix: topicsPrefix, StartAfter: j.listAfter, Max: c.cfg.ListPage})
	case opLoad:
		c.probe(j, o.name)
	}
}

func (c *Catalog) issuePut(o op, p *put) {
	id := c.ids.Next()
	c.ops[id] = o
	c.emit(core.StorePut{ID: id, Key: p.key, Body: p.body, Cond: store.IfAbsent(), SHA256: p.sum})
}

func (c *Catalog) issueKey(o op, key string) {
	id := c.ids.Next()
	c.ops[id] = o
	c.emit(core.StoreGet{ID: id, Key: key})
}

func (c *Catalog) backoff(o op, tries *int) {
	d := c.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > c.cfg.RetryMax {
		d = c.cfg.RetryMax
	}
	*tries++
	o.retry = true
	id := c.ids.Next()
	c.ops[id] = o
	c.emit(core.SetTimer{ID: id, After: d/2 + time.Duration(c.env.Rand().Int64N(int64(d/2)+1))})
}

func (c *Catalog) retry(o op) {
	o.retry = false
	switch {
	case o.kind == opBootPut || o.kind == opBootRead:
		if c.boot != nil {
			c.issue(nil, o)
		}
	case c.jobs[o.job] != nil:
		c.issue(c.jobs[o.job], o)
	}
}

func (c *Catalog) storeResult(o op, r core.StoreResult) {
	if o.kind == opBootPut || o.kind == opBootRead {
		if c.boot != nil {
			c.bootResult(o, r)
		}
		return
	}
	j := c.jobs[o.job]
	if j == nil {
		return
	}
	switch o.kind {
	case opLoad:
		c.loadResult(j, o, r)
	case opList:
		c.listResult(j, r)
	case opPut:
		c.putResult(j, r)
	case opRead, opConflictRead:
		c.readResult(j, r, o.kind == opConflictRead)
	case opBaseRead:
		c.baseResult(j, j.req.Body.(Alter), r)
	case opBootPut, opBootRead:
	}
}

func (c *Catalog) ulid(ms int64) string {
	r := c.env.Rand()
	var entropy [10]byte
	a, b := r.Uint64(), r.Uint64()
	for i := range 8 {
		entropy[i] = byte(a >> (8 * i))
	}
	entropy[8], entropy[9] = byte(b), byte(b>>8)
	return format.NewULID(uint64(ms), entropy)
}
