package writer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultMaxBatchBytes  = 4 << 20
	DefaultMaxBatchDelay  = 250 * time.Millisecond
	DefaultMaxRecordBytes = 1 << 20
	DefaultRetryBase      = 20 * time.Millisecond
	DefaultRetryMax       = 2 * time.Second
	DefaultCommitDeadline = 60 * time.Second
	DefaultRecheckBase    = time.Second
	DefaultRecheckMax     = 30 * time.Second
)

type Config struct {
	Cluster, CG, Agent string
	// Partitions go into genesis when the writer bootstraps a new group.
	Partitions []format.PartitionRef
	// A batch is sealed when it reaches MaxBatchBytes or MaxBatchDelay after
	// its first request, whichever comes first.
	MaxBatchBytes  int
	MaxBatchDelay  time.Duration
	MaxRecordBytes int
	// InlineBytes is how large the blocks of a batch may be to go into the
	// commit record instead of a segment (ADR-016). Zero turns that off, and
	// format.MaxInline is the most it can be.
	InlineBytes int
	// Shared has a packer put the blocks of a batch into one segment with
	// those of the agent's other groups (ADR-040). Such writers all seal on
	// the same ticks, MaxBatchDelay apart.
	Shared bool
	// Retries of ambiguous requests back off exponentially from RetryBase
	// to RetryMax with jitter.
	RetryBase, RetryMax time.Duration
	// CommitDeadline bounds how long a batch waits for a decided outcome.
	// Past it, a batch whose commit was never sent fails with UNAVAILABLE,
	// and one whose commit is still ambiguous gets UNKNOWN_RESULT while the
	// writer turns Uncertain until the chain decides the slot.
	CommitDeadline time.Duration
	// An Uncertain writer re-reads its slot from RecheckBase, backing off
	// to RecheckMax.
	RecheckBase, RecheckMax time.Duration
	// IdleProbe, when set, has a serving writer with nothing in flight GET
	// the slot past its head that often, so a stale owner steps down
	// before a client finds out. Zero turns probing off.
	IdleProbe time.Duration
	// MinDwell is how long an owner serves before it hands off on request,
	// unless the request is forced.
	MinDwell time.Duration
	// The owner writes a checkpoint after CheckpointEvery commits, once
	// they hold CheckpointBlocks blocks, or CheckpointInterval after the
	// first commit since the last one, whichever comes first. Zero turns
	// any of them off.
	CheckpointEvery    uint64
	CheckpointBlocks   int
	CheckpointInterval time.Duration
	// The owner rewrites hint.json after HintEvery commits, or
	// HintInterval after the first commit since it last did. Zero turns
	// either off.
	HintEvery    uint64
	HintInterval time.Duration
	Producers    producer.Config
	// Stride is the cluster's: which records may be pruned.
	Stride format.Stride
}

func (c Config) withDefaults() Config {
	if c.MaxBatchBytes <= 0 {
		c.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if c.MaxBatchDelay <= 0 {
		c.MaxBatchDelay = DefaultMaxBatchDelay
	}
	if c.MaxRecordBytes <= 0 {
		c.MaxRecordBytes = DefaultMaxRecordBytes
	}
	if c.RetryBase <= 0 {
		c.RetryBase = DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(DefaultRetryMax, c.RetryBase)
	}
	if c.CommitDeadline <= 0 {
		c.CommitDeadline = DefaultCommitDeadline
	}
	if c.RecheckBase <= 0 {
		c.RecheckBase = DefaultRecheckBase
	}
	if c.RecheckMax < c.RecheckBase {
		c.RecheckMax = max(DefaultRecheckMax, c.RecheckBase)
	}
	c.InlineBytes = min(max(c.InlineBytes, 0), format.MaxInline)
	c.Producers = c.Producers.WithDefaults()
	return c
}

// Produce appends one producer batch to one partition. Record timestamp
// deltas are relative to the commit's created_ms.
type Produce struct {
	Topic     string
	Partition uint32
	Producer  format.UUID
	Seq       uint64
	Records   []format.Record
}

func (p Produce) Ref() format.PartitionRef {
	return format.PartitionRef{Topic: p.Topic, Partition: p.Partition}
}

// Size approximates the bytes the batch adds to a segment.
func (p Produce) Size() int {
	n := 0
	for i := range p.Records {
		n += RecordSize(&p.Records[i])
	}
	return n
}

func (p Produce) block() format.Block {
	return format.Block{Topic: p.Topic, Partition: p.Partition, Producer: p.Producer, Seq: p.Seq, Records: p.Records}
}

// RecordSize is how a record is measured against the record limit.
func RecordSize(r *format.Record) int {
	n := 16 + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += 4 + len(h.Key) + len(h.Value)
	}
	return n
}

// Result answers a Produce. Offsets are set for COMMITTED and for a
// DUPLICATE inside the dedup window. Owner is the owner hint that comes with
// NOT_OWNER when the chain names one.
type Result struct {
	Code        core.Code
	Offsets     format.OffsetRange
	OutOfWindow bool
	Owner       string
	Reason      string
	// Accepted is when the batch arrived, by the writer's env.Now, and Attempt
	// the last commit tried with it. Both are missing if there was none.
	Accepted time.Duration
	Attempt  *Attempt
}

// Limits sets the record limit from a topic revision, for requests that
// arrive after it. A revision older than one already applied is ignored.
type Limits struct {
	Rev            uint64
	MaxRecordBytes int
}

type LimitsResult struct{}

// Describe asks for the writer's committed state. A writer still creating
// genesis answers once that create resolves.
type Describe struct{}

// Status answers Describe. Owner is who the chain says owns the group.
type Status struct {
	Phase, Reason string
	Owner         string
	Epoch, Head   uint64
	Sealed        bool
	Successor     string
	// Checkpoint is the newest checkpoint generation the writer knows of.
	Checkpoint uint64
	Partitions []PartitionStatus
}

type PartitionStatus struct {
	Ref            format.PartitionRef
	Next, LogStart uint64
}

type phase uint8

const (
	bootstrapping phase = iota + 1
	serving
	// uncertain: a commit outlived its deadline undecided. The writer
	// refuses work until the chain decides that slot.
	uncertain
	// recovering: re-reading the chain, at start or to settle an uncertain
	// slot. Work is refused.
	recovering
	fenced
	halted
	// takingOver: an epoch change is in flight, or waiting to be retried
	// after the owner wrote first. Produce requests wait for the outcome.
	takingOver
	// sealing: a handoff commits what was accepted, then seals.
	sealing
)

func (p phase) String() string {
	switch p {
	case bootstrapping:
		return "bootstrapping"
	case serving:
		return "serving"
	case uncertain:
		return "uncertain"
	case recovering:
		return "recovering"
	case fenced:
		return "fenced"
	case halted:
		return "halted"
	case takingOver:
		return "taking_over"
	case sealing:
		return "sealing"
	default:
		return "invalid"
	}
}

// Writer is the single owner's append path for one commit group: it batches
// produces, uploads a segment naming its slot unless the batch is small enough
// to go inline, creates the next generation and acknowledges only what the
// chain proves is committed.
type Writer struct {
	cfg Config
	// baseBatch is the configured batch size, before a record limit raised it.
	baseBatch int
	limitsRev uint64
	ids       core.IDs
	phase     phase
	why       string
	// owner is the hint sent with NOT_OWNER: who the chain says owns the group.
	owner string
	st    *chain.State
	// lastMs keeps created_ms non-decreasing across this writer's records.
	lastMs int64

	// rec is the recovery run in progress. opening: it is the cold start.
	rec     *recovery.Run
	opening bool

	// checked is when the writer last saw the slot past its head, by its own
	// commit, a probe or a refresh. seen: it has, at least once.
	checked    time.Duration
	seen       bool
	probeTimer uint64
	probeOut   bool
	eagerProbe time.Duration

	// headOK: the head's bytes are this writer's own or were read twice
	// alike, so the next record may link to them.
	headOK      bool
	verifyOut   bool
	verifyTries int
	rereads     int

	// own is the epoch of the genesis or epoch change this writer created.
	// It serves only while that epoch is in effect (ownership.Decide).
	own uint64
	// claim: a TakeOver request wants the group even from a live owner.
	claim bool
	// spare are live agents a claim must not take the group from.
	spare     []string
	claimers  []core.ClientRef
	takeTries int
	// held are produce requests waiting for a takeover or seal to settle.
	held []held
	// doubts are sequence refusals waiting for a read of the slot past the
	// head; covered are those the read in flight, doubtOut, answers.
	doubts, covered []doubt
	doubtOut        uint64
	// since is when this writer's own epoch began.
	since     time.Duration
	successor string
	handoffs  []core.ClientRef
	// trims wait for the pipeline to drain.
	trims []trim

	told  ownership.Holding
	stood Standing

	ck   ckState
	hint hintState

	open     batch
	sealed   *flush // the next slot's batch: uploading, or uploaded and waiting
	inflight *flush // its commit create is being resolved
	pending  map[producer.Key][]*accepted
	ops      map[uint64]op
	// describers wait for genesis to resolve.
	describers []core.ClientRef

	env env.Env
	out []core.Effect
}

type accepted struct {
	from     core.ClientRef
	req      Produce
	key      producer.Key
	at       time.Duration
	joiners  []core.ClientRef
	offsets  format.OffsetRange
	attempt  *Attempt
	answered bool
}

type held struct {
	from core.ClientRef
	req  Produce
}

// doubt is a sequence refusal decided on arrival, sent once confirmed.
type doubt struct {
	held
	d producer.Decision
}

type batch struct {
	reqs  []*accepted
	bytes int
	// encoded is what the blocks of reqs take, inline or in a segment.
	encoded int
	timer   uint64
	due     bool
}

type flush struct {
	kind      format.Kind
	gen       uint64
	createdMs int64
	reqs      []*accepted
	trims     []trim

	// offer is what a packer gets to store.
	offer packer.Offer
	// refs name the blocks of reqs, in the same order.
	refs []format.BlockRef
	// stored: the blocks are where refs say. An inline batch always is, as
	// it has no segment.
	stored, inline bool
	// seg holds the blocks unless they are inline. Of a shared one there is
	// only the key and the header, and nothing before the packer answers.
	seg      packer.Upload
	segTries int

	commit      *format.Commit
	raw         []byte
	sum         [32]byte
	maybeLanded bool
	tries       int

	// deadline is the live deadline timer: the seal's, then the commit's.
	deadline uint64
	// answered: the deadline already gave its clients UNKNOWN_RESULT.
	answered bool
	recheck  uint64
	rechecks int
	// parked: built, but not sent until the head it links to is verified.
	parked bool
	// stalled: its segment is stored but buggify holds the commit back.
	stalled bool
	// placed: the milestone after its slot was missing once the slot held
	// this record, so the slot had never been pruned. gone: the slot refused
	// the record and then read as empty.
	placed, gone bool
	// other is the record found in its slot, until the milestone after it
	// tells whether the slot was pruned.
	other []byte
	// early is the head as it was at sealing, for planted bugs only.
	early *chain.State

	sealedAt, storedAt, sentAt, readAt time.Duration
	creates                            int
	// readOurs: a read found the record in its slot.
	readOurs bool
	outcome  Outcome
}

type opKind uint8

const (
	opSegmentPut opKind = iota + 1
	opSegmentRead
	opCommitPut
	opCommitRead // after a 412
	opConflictRead
	opBudgetRead
	opDelay
	opDeadline
	opRecheck
	opRetake
	opIdle
	opProbe
	opVerify
	opCkptPut
	opCkptRead
	opCkptTick
	opCkptNewest // looks for a checkpoint to link to
	opCkptBase
	opCkptGone // asks whether pruning may have taken one
	opHintPut
	opHintRead
	opHintTick
	opDoubt
	opStall
	opTrimCheck
	opMilestone
	opOffer
)

type op struct {
	kind  opKind
	f     *flush
	ck    *ckWrite
	gen   uint64
	trims []trim
	own   uint64 // the writer's epoch when a trim check was sent
	retry bool   // a backoff timer that reissues kind
}

// New returns a writer that bootstraps the group with a genesis record when
// initial is nil, and otherwise continues from the recovered state.
func New(cfg Config, initial *chain.State) (*Writer, error) {
	cfg = cfg.withDefaults()
	for _, id := range []string{cfg.Cluster, cfg.CG, cfg.Agent} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("writer: %w", err)
		}
	}
	w := &Writer{cfg: cfg, baseBatch: cfg.MaxBatchBytes, pending: map[producer.Key][]*accepted{}, ops: map[uint64]op{}}
	if initial == nil {
		g := &format.Genesis{Owner: cfg.Agent, Partitions: slices.Clone(cfg.Partitions)}
		if err := (&format.Commit{Format: format.CommitFormat, Cluster: cfg.Cluster, CG: cfg.CG, Gen: 1, Kind: format.KindGenesis, Epoch: 1,
			Writer: format.Writer{Agent: cfg.Agent, Attempt: format.NewULID(0, [10]byte{})}, Genesis: g}).Validate(); err != nil {
			return nil, fmt.Errorf("writer: genesis: %w", err)
		}
		w.phase, w.st = bootstrapping, chain.New(cfg.Producers)
		w.ck.delta = chain.Delta{}
		return w, nil
	}
	if initial.Cluster() != cfg.Cluster || initial.CG() != cfg.CG {
		return nil, fmt.Errorf("writer: state is for %s/%s, not %s/%s", initial.Cluster(), initial.CG(), cfg.Cluster, cfg.CG)
	}
	// The caller vouches that this state's epoch is this writer's own.
	if initial.Owner() == cfg.Agent {
		w.own = initial.Epoch()
	}
	w.st, w.headOK = initial.Clone(), true
	w.ck.delta = chain.NewDelta(initial.Head())
	if d := ownership.Decide(w.st, cfg.Agent, w.own, false); d.Action == ownership.Serve {
		w.phase = serving
	} else {
		w.phase, w.why, w.owner = fenced, d.Why, d.Hint
	}
	return w, nil
}

// Alerts carry the writer's own bytes under names that are never bucket keys.
const (
	AttemptObject = "writer/attempt"
	StateObject   = "writer/state"
)

// Recover returns a writer that first rebuilds the group from its chain in
// the store, then creates genesis if the chain is empty, or continues from
// the recovered state. It answers Describe once that is settled.
func Recover(cfg Config) (*Writer, error) {
	w, err := New(cfg, nil)
	if err != nil {
		return nil, err
	}
	w.phase, w.why, w.opening = recovering, "recovering "+cfg.CG, true
	return w, nil
}

// adopt takes st as the committed state and decides from it whether this
// writer may serve. headOK says whether its head is known good.
func (w *Writer) adopt(st *chain.State, headOK bool) {
	w.st, w.headOK = st, headOK
	w.decide()
}

// State returns a copy of the committed state.
func (w *Writer) State() *chain.State { return w.st.Clone() }

// Phase reports bootstrapping, recovering, taking_over, serving, uncertain,
// fenced or halted, with the reason.
func (w *Writer) Phase() (string, string) { return w.phase.String(), w.why }

// Recovery is the run that is reading the chain, or nil.
func (w *Writer) Recovery() *recovery.Run { return w.rec }

func (w *Writer) Handle(ev core.Event, e env.Env) []core.Effect {
	w.env, w.out = e, nil
	switch ev := ev.(type) {
	case core.Start:
		switch {
		case w.opening:
			w.recover(nil)
		case w.phase == bootstrapping:
			w.bootstrap()
		}
	case core.Request:
		switch b := ev.Body.(type) {
		case Produce:
			w.produce(ev.From, b)
		case Describe:
			w.describers = append(w.describers, ev.From)
		case Limits:
			w.limits(b)
			w.emit(core.Reply{To: ev.From, Body: LimitsResult{}})
		case TakeOver:
			w.takeOverRequest(ev.From, b)
		case Observe:
			w.observe(b.Epoch)
		case HandOff:
			w.handOffRequest(ev.From, b)
		case Trim:
			w.trimRequest(ev.From, b)
		default:
			w.reply(ev.From, Result{Code: core.InvalidRequest, Reason: fmt.Sprintf("writer takes Produce, Describe, Limits, TakeOver, HandOff, Trim or Observe, not %T", ev.Body)})
		}
	case core.StoreResult:
		if w.rec != nil && w.rec.Owns(ev.ID) {
			w.recovering(ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opProbe {
			delete(w.ops, ev.ID)
			w.probed(o.gen, ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opVerify {
			delete(w.ops, ev.ID)
			w.verified(o.gen, ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opDoubt {
			delete(w.ops, ev.ID)
			w.doubted(ev.ID, o.gen, ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opTrimCheck {
			delete(w.ops, ev.ID)
			w.trimChecked(o, ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.ck != nil {
			delete(w.ops, ev.ID)
			w.ckptResult(o, ev)
		} else if o, ok := w.ops[ev.ID]; ok && (o.kind == opHintPut || o.kind == opHintRead) {
			delete(w.ops, ev.ID)
			w.hintResult(o, ev)
		} else if o, ok := w.ops[ev.ID]; ok {
			delete(w.ops, ev.ID)
			w.storeResult(o, ev)
		}
	case core.TimerFired:
		if w.rec != nil && w.rec.Owns(ev.ID) {
			w.recovering(ev)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opRetake {
			delete(w.ops, ev.ID)
			w.refresh()
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opIdle {
			delete(w.ops, ev.ID)
			w.idleTick(ev.ID)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opVerify {
			delete(w.ops, ev.ID)
			w.verifyOut = false
			w.resume()
		} else if o, ok := w.ops[ev.ID]; ok && (o.ck != nil || o.kind == opCkptTick) {
			delete(w.ops, ev.ID)
			w.ckptTimer(ev.ID, o)
		} else if o, ok := w.ops[ev.ID]; ok && o.kind == opHintTick {
			delete(w.ops, ev.ID)
			w.hintTick(ev.ID)
		} else if o, ok := w.ops[ev.ID]; ok {
			delete(w.ops, ev.ID)
			w.timer(ev.ID, o)
		}
	case core.Answer:
		o := w.ops[ev.ID]
		delete(w.ops, ev.ID)
		if s, ok := ev.Body.(packer.Stored); ok && w.current(o.f) {
			w.packed(o.f, s)
		}
	}
	if w.phase != bootstrapping && !w.opening {
		for _, to := range w.describers {
			w.emit(core.Reply{To: to, Body: w.status()})
		}
		w.describers = nil
	}
	w.sealIfDrained()
	w.tryTrim()
	w.checkDoubts()
	w.armProbe()
	// One per instant, so an always on site cannot spin on a fast store.
	if w.phase == serving && w.idle() && !w.probeOut && w.env.Now() >= w.eagerProbe && w.env.Buggify(env.SiteIdleProbe) {
		w.eagerProbe = w.env.Now() + 1
		w.probe()
	}
	w.maybeCheckpoint()
	w.maybeHint()
	w.tell()
	w.tellStanding()
	out := w.out
	w.env, w.out = nil, nil
	return out
}

func (w *Writer) status() Status {
	st := Status{Phase: w.phase.String(), Reason: w.why, Owner: w.st.Owner(), Epoch: w.st.Epoch(), Head: w.st.Head(), Sealed: w.st.Sealed(), Successor: w.st.Successor(), Checkpoint: w.ckGen()}
	if w.phase == fenced && w.owner != "" {
		st.Owner = w.owner
	}
	for _, ref := range w.st.Partitions() {
		p, _ := w.st.Partition(ref)
		st.Partitions = append(st.Partitions, PartitionStatus{Ref: ref, Next: p.Next, LogStart: p.LogStart})
	}
	return st
}

func (w *Writer) emit(eff core.Effect) { w.out = append(w.out, eff) }

func (w *Writer) reply(to core.ClientRef, r Result) { w.emit(core.Reply{To: to, Body: r}) }

func (w *Writer) answer(a *accepted, r Result) {
	if a.answered {
		return
	}
	a.answered = true
	r.Accepted, r.Attempt = a.at, a.attempt
	w.reply(a.from, r)
	for _, j := range a.joiners {
		if r.Code == core.Committed {
			r.Code = core.Duplicate
		}
		w.reply(j, r)
	}
}

func (w *Writer) nowMs() int64 { return max(w.env.Wall().UnixMilli(), w.lastMs) }

func (w *Writer) ulid(ms int64) string {
	return format.NewULID(uint64(ms), env.Entropy(w.env.Rand()))
}

func (w *Writer) current(f *flush) bool { return f != nil && (f == w.inflight || f == w.sealed) }

// ---- accept and batch ------------------------------------------------------

func (w *Writer) knows(ref format.PartitionRef) bool {
	if w.phase == bootstrapping {
		return slices.Contains(w.cfg.Partitions, ref)
	}
	_, ok := w.st.Partition(ref)
	return ok
}

func (w *Writer) limits(l Limits) {
	if l.Rev <= w.limitsRev || l.MaxRecordBytes <= 0 {
		return
	}
	w.limitsRev = l.Rev
	w.cfg.MaxRecordBytes = l.MaxRecordBytes
	w.cfg.MaxBatchBytes = max(w.baseBatch, l.MaxRecordBytes)
}

func (w *Writer) validate(p *Produce) (core.Code, string) {
	if format.ValidateID(p.Topic) != nil || p.Producer == (format.UUID{}) {
		return core.InvalidRequest, "bad topic or nil producer id"
	}
	if !w.knows(p.Ref()) {
		return core.TopicNotFound, fmt.Sprintf("%s/%d is not in group %s", p.Topic, p.Partition, w.cfg.CG)
	}
	if len(p.Records) == 0 {
		return core.InvalidRequest, "empty batch"
	}
	for i := range p.Records {
		if RecordSize(&p.Records[i]) > w.cfg.MaxRecordBytes {
			return core.InvalidRequest, fmt.Sprintf("record %d exceeds %d bytes", i, w.cfg.MaxRecordBytes)
		}
	}
	if p.Size() > w.cfg.MaxBatchBytes {
		return core.InvalidRequest, fmt.Sprintf("batch exceeds %d bytes", w.cfg.MaxBatchBytes)
	}
	return 0, ""
}

func verdictResult(d producer.Decision) Result {
	switch d.Verdict {
	case producer.Duplicate:
		return Result{Code: core.Duplicate, Offsets: format.OffsetRange{First: d.Original.First, Last: d.Original.Last}}
	case producer.DuplicateOutOfWindow:
		return Result{Code: core.Duplicate, OutOfWindow: true, Reason: "out_of_window"}
	case producer.UnknownProducer:
		return Result{Code: core.UnknownProducer, Reason: "no live state for this producer; start at sequence 0"}
	default:
		return Result{Code: core.OutOfOrderSequence, Reason: "sequence is not the next one"}
	}
}

func (w *Writer) produce(from core.ClientRef, p Produce) {
	switch w.phase {
	case fenced:
		// A stale view refreshes first, so a successor takes over and a
		// client is redirected to the owner the chain names now.
		if w.rec != nil || (w.stale(w.cfg.RetryBase) && w.refresh()) {
			w.held = append(w.held, held{from: from, req: p})
		} else {
			w.reply(from, w.refusal(core.NotOwner))
		}
		return
	case takingOver, sealing:
		w.held = append(w.held, held{from: from, req: p})
		return
	case halted, uncertain, recovering:
		w.reply(from, Result{Code: core.Unavailable, Reason: w.why})
		return
	case bootstrapping, serving:
	}
	if code, why := w.validate(&p); code != 0 {
		w.reply(from, Result{Code: code, Reason: why})
		return
	}
	k := producer.Key{Part: p.Ref(), ID: p.Producer}
	if queued := w.pending[k]; len(queued) > 0 {
		last := queued[len(queued)-1].req.Seq
		gap := producer.Decision{Verdict: producer.OutOfOrderSequence}
		switch {
		case p.Seq == last+1 && last+1 != 0:
			w.accept(from, p, k)
		case p.Seq > last+1:
			// The queue is as stale as the table, so the gap is a doubt too.
			w.doubts = append(w.doubts, doubt{held{from: from, req: p}, gap})
		default:
			for _, a := range queued {
				if a.req.Seq == p.Seq {
					a.joiners = append(a.joiners, from)
					return
				}
			}
			if d := w.st.Producers().Decide(k, p.Seq, w.nowMs()); d.Verdict == producer.Duplicate || d.Verdict == producer.DuplicateOutOfWindow {
				w.reply(from, verdictResult(d))
				return
			}
			w.doubts = append(w.doubts, doubt{held{from: from, req: p}, gap})
		}
		return
	}
	if d := w.st.Producers().Decide(k, p.Seq, w.nowMs()); d.Verdict != producer.Accept && !w.skipsDedup(d) {
		if d.Verdict == producer.OutOfOrderSequence || d.Verdict == producer.UnknownProducer {
			w.doubts = append(w.doubts, doubt{held{from: from, req: p}, d})
			return
		}
		w.reply(from, verdictResult(d))
		return
	}
	w.accept(from, p, k)
}

func (w *Writer) accept(from core.ClientRef, p Produce, k producer.Key) {
	a := &accepted{from: from, req: p, key: k, at: w.env.Now()}
	w.pending[k] = append(w.pending[k], a)
	if len(w.open.reqs) == 0 {
		w.open.timer = w.ids.Next()
		w.ops[w.open.timer] = op{kind: opDelay}
		delay := w.cfg.MaxBatchDelay
		if w.cfg.Shared {
			delay -= w.env.Now() % delay
		}
		w.emit(core.SetTimer{ID: w.open.timer, After: delay})
	}
	w.open.reqs = append(w.open.reqs, a)
	w.open.bytes += p.Size()
	b := p.block()
	w.open.encoded += b.EncodedSize()
	if w.open.bytes >= w.cfg.MaxBatchBytes || w.env.Buggify(env.SiteTinyBatches) {
		w.open.due = true
	}
	w.trySeal()
}

func (w *Writer) unqueue(a *accepted) {
	q := w.pending[a.key]
	if i := slices.Index(q, a); i >= 0 {
		q = slices.Delete(q, i, i+1)
	}
	if len(q) == 0 {
		delete(w.pending, a.key)
	} else {
		w.pending[a.key] = q
	}
}

// trySeal turns the open batch into the next slot's once it is due and the
// pipeline has room: at most one commit in flight plus one segment uploaded
// ahead of it.
func (w *Writer) trySeal() {
	if (w.phase != serving && w.phase != sealing) || !w.open.due || len(w.open.reqs) == 0 || w.sealed != nil || w.phase == serving && len(w.trims) > 0 {
		return
	}
	gen := w.st.Head() + 1
	if w.inflight != nil {
		if w.open.encoded <= w.cfg.InlineBytes && w.open.bytes < w.cfg.MaxBatchBytes {
			// There is no segment to upload ahead, so it takes more meanwhile.
			return
		}
		gen = w.inflight.gen + 1
	}
	createdMs := w.nowMs()
	w.lastMs = createdMs
	reqs := w.recheck(w.open.reqs, createdMs)
	w.open = batch{}
	if len(reqs) == 0 {
		return
	}
	slices.SortStableFunc(reqs, func(a, b *accepted) int { return producer.ComparePartitions(a.key.Part, b.key.Part) })
	f := &flush{gen: gen, createdMs: createdMs, reqs: reqs, sealedAt: w.env.Now()}
	if err := w.pack(f); err != nil {
		for _, a := range reqs {
			w.unqueue(a)
			w.answer(a, Result{Code: core.InvalidRequest, Reason: err.Error()})
		}
		return
	}
	if env.Planted(w.env, env.PlantOffsetsAtSeal) || env.Planted(w.env, env.PlantLinkAtSeal) {
		f.early = w.st.Clone()
	}
	w.sealed = f
	w.startDeadline(f)
	if f.inline {
		w.blocksStored(f)
		return
	}
	if w.cfg.Shared {
		w.issue(opOffer, f)
		return
	}
	w.issue(opSegmentPut, f)
	if env.Planted(w.env, env.PlantCommitBeforeUpload) {
		w.blocksStored(f)
	}
}

// pack encodes the batches of f, inline if they are small enough and else for
// a segment that names the slot.
func (w *Writer) pack(f *flush) error {
	blocks, size := make([]format.Block, len(f.reqs)), 0
	for i, a := range f.reqs {
		blocks[i] = a.req.block()
		size += blocks[i].EncodedSize()
	}
	f.refs = make([]format.BlockRef, len(blocks))
	f.inline = size <= w.cfg.InlineBytes
	switch {
	case f.inline:
		for i := range blocks {
			raw, sum, err := format.EncodeBlock(&blocks[i])
			if err != nil {
				return err
			}
			f.refs[i] = format.BlockRef{Data: raw, SHA256: sum}
		}
	case w.cfg.Shared:
		raw, index, err := format.EncodeBlocks(blocks)
		if err != nil {
			return err
		}
		f.offer = packer.Offer{Intent: format.Intent{CG: w.cfg.CG, Gen: f.gen}, Epoch: w.st.Epoch(), Raw: raw, Index: index}
	default:
		hdr := format.SegmentHeader{WriterEpoch: w.st.Epoch(), CreatedMs: f.createdMs, WriterAgent: w.cfg.Agent, Intents: []format.Intent{{CG: w.cfg.CG, Gen: f.gen}}}
		body, index, err := format.EncodeSegment(hdr, blocks)
		if err != nil {
			return err
		}
		f.seg = packer.Upload{Key: w.segmentKey(f), Body: body, Sum: format.SumSHA256(body)}
		f.place(index, 0)
	}
	for i, a := range f.reqs {
		f.refs[i].Records, f.refs[i].Producer = uint32(len(a.req.Records)), format.ProducerSeq{ID: a.req.Producer, Seq: a.req.Seq}
	}
	return nil
}

func (w *Writer) segmentKey(f *flush) string {
	return format.SegmentKey(f.createdMs, w.cfg.Agent, w.st.Epoch(), w.ulid(f.createdMs))
}

// place says where in its segment the blocks of f are: index, from at on.
func (f *flush) place(index []format.BlockIndexEntry, at uint64) {
	for i, e := range index {
		r := &f.refs[i]
		r.Segment, r.Range, r.SHA256 = f.seg.Key, format.ByteRange{Offset: at + e.Offset, Length: e.Length}, e.SHA256
	}
}

// startDeadline restarts f's deadline. A batch gets one at sealing and a
// fresh one when its commit is first sent. The timer does not name f, which
// is mostly done long before and would stay in memory until then.
func (w *Writer) startDeadline(f *flush) {
	f.deadline = w.ids.Next()
	w.ops[f.deadline] = op{kind: opDeadline}
	w.emit(core.SetTimer{ID: f.deadline, After: w.cfg.CommitDeadline})
}

// recheck replays the batch's sequences at its commit time on top of the
// commit in flight. Expiry can only reject here, never accept.
func (w *Writer) recheck(reqs []*accepted, createdMs int64) []*accepted {
	table := w.st.Producers()
	if f := w.inflight; f != nil && f.kind == format.KindAppend {
		table = table.Clone()
		s := table.Stage(f.createdMs)
		for _, a := range f.reqs {
			s.Commit(a.key, producer.Batch{Seq: a.req.Seq})
		}
		table.Merge(s)
		table.Expire(f.createdMs)
	}
	s := table.Stage(createdMs)
	kept := reqs[:0:0]
	for _, a := range reqs {
		if d := s.Commit(a.key, producer.Batch{Seq: a.req.Seq}); d.Verdict != producer.Accept && !w.skipsRecheck(d) {
			w.unqueue(a)
			w.answer(a, verdictResult(d))
			continue
		}
		kept = append(kept, a)
	}
	return kept
}

// ---- store effects and retries ---------------------------------------------

func (w *Writer) issue(kind opKind, f *flush) {
	id := w.ids.Next()
	w.ops[id] = op{kind: kind, f: f}
	f.timed(kind, w.env.Now())
	switch kind {
	case opSegmentPut:
		w.emit(f.seg.Put(id))
	case opSegmentRead:
		w.emit(f.seg.Read(id))
	case opOffer:
		w.emit(core.Ask{ID: id, Body: f.offer})
	case opCommitPut:
		w.emit(core.StorePut{ID: id, Key: format.LogKey(w.cfg.CG, f.gen), Body: f.raw, Cond: store.IfAbsent(), SHA256: f.sum, Attempt: f.commit.Writer.Attempt})
	case opCommitRead, opConflictRead, opBudgetRead:
		w.emit(core.StoreGet{ID: id, Key: format.LogKey(w.cfg.CG, f.gen), Reserved: true, Attempt: f.commit.Writer.Attempt})
	case opMilestone:
		w.emit(core.StoreGet{ID: id, Key: format.LogKey(w.cfg.CG, w.cfg.Stride.Milestone(f.gen)), Reserved: true, Attempt: f.commit.Writer.Attempt})
	case opDelay, opDeadline, opRecheck, opRetake, opIdle, opProbe, opVerify, opCkptPut, opCkptRead, opCkptTick, opCkptNewest, opCkptBase, opCkptGone, opHintPut, opHintRead, opHintTick, opDoubt, opStall, opTrimCheck:
	}
}

// backoff waits before reissuing kind: exponential from RetryBase, capped at
// RetryMax, with the upper half jittered.
func (w *Writer) backoff(kind opKind, f *flush, tries *int) {
	if kind == opCommitPut && env.Planted(w.env, env.PlantForgetsRetry) {
		return
	}
	if w.phase == uncertain || w.phase == recovering {
		w.recheckLater(f)
		return
	}
	d := w.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > w.cfg.RetryMax {
		d = w.cfg.RetryMax
	}
	*tries++
	d = d/2 + time.Duration(w.env.Rand().Int64N(int64(d/2)+1))
	id := w.ids.Next()
	w.ops[id] = op{kind: kind, f: f, retry: true}
	w.emit(core.SetTimer{ID: id, After: d})
}

func (w *Writer) timer(id uint64, o op) {
	switch {
	case o.kind == opDelay:
		if id == w.open.timer {
			w.open.due = true
			w.trySeal()
		}
	case o.kind == opDeadline:
		for _, f := range []*flush{w.sealed, w.inflight} {
			if f != nil && f.deadline == id {
				w.deadlinePassed(f)
				return
			}
		}
	case o.kind == opRecheck:
		if w.phase == uncertain && w.inflight == o.f && o.f.recheck == id {
			o.f.recheck = 0
			w.recheckSlot(o.f)
		}
	case o.kind == opStall:
		if w.current(o.f) && o.f.kind == format.KindEpochChange {
			w.startDeadline(o.f)
			w.issue(opCommitPut, o.f)
		} else if w.current(o.f) {
			o.f.stalled = false
			w.tryCommit()
		}
	case o.retry && w.current(o.f) && w.phase != uncertain && w.phase != recovering:
		w.issue(o.kind, o.f)
	}
}

func (w *Writer) storeResult(o op, r core.StoreResult) {
	f := o.f
	if !w.current(f) {
		return
	}
	switch o.kind {
	case opSegmentPut:
		w.uploaded(f, r, f.seg.AfterPut(r), "segment upload failed")
	case opSegmentRead:
		w.uploaded(f, r, f.seg.AfterRead(r), "segment read back after 412")
	case opCommitPut:
		w.commitPut(f, r)
	case opCommitRead, opConflictRead:
		w.commitRead(f, r, o.kind == opConflictRead)
	case opBudgetRead:
		w.budgetRead(f, r)
	case opMilestone:
		w.milestoneRead(f, r)
	case opDelay, opDeadline, opRecheck, opRetake, opIdle, opProbe, opVerify, opCkptPut, opCkptRead, opCkptTick, opCkptNewest, opCkptBase, opCkptGone, opHintPut, opHintRead, opHintTick, opDoubt, opStall, opTrimCheck, opOffer:
	}
}

func (w *Writer) uploaded(f *flush, r core.StoreResult, step packer.Step, refused string) {
	switch step {
	case packer.Done:
		w.blocksStored(f)
	case packer.Rename:
		f.seg.Key = w.segmentKey(f)
		for i := range f.refs {
			f.refs[i].Segment = f.seg.Key
		}
		w.issue(opSegmentPut, f)
	case packer.Put:
		w.issue(opSegmentPut, f)
	case packer.Read:
		w.issue(opSegmentRead, f)
	case packer.PutLater:
		w.backoff(opSegmentPut, f, &f.segTries)
	case packer.ReadLater:
		w.backoff(opSegmentRead, f, &f.segTries)
	case packer.Refused:
		w.stop(core.RefusedBy(r.Outcome), fmt.Sprintf("%s: %v", refused, r.Outcome))
	}
}

// packed takes the packer's answer about the blocks of f.
func (w *Writer) packed(f *flush, s packer.Stored) {
	switch {
	case s.Outcome == store.OK:
		f.seg = packer.Upload{Key: s.Key, Body: s.Header}
		f.place(f.offer.Index, s.At)
		f.offer = packer.Offer{}
		w.blocksStored(f)
	case s.Outcome.Retryable():
		w.deadlinePassed(f)
	default:
		w.stop(core.RefusedBy(s.Outcome), fmt.Sprintf("segment upload failed: %v", s.Outcome))
	}
}

// blocksStored commits f next, unless buggify first holds it back a while to
// widen the window between a segment and its commit.
func (w *Writer) blocksStored(f *flush) {
	f.stored, f.storedAt = true, w.env.Now()
	if w.env.Buggify(env.SiteDelayCommit) {
		f.stalled = true
		id := w.ids.Next()
		w.ops[id] = op{kind: opStall, f: f}
		w.emit(core.SetTimer{ID: id, After: time.Duration(1+w.env.Rand().Int64N(200)) * time.Millisecond})
		return
	}
	w.tryCommit()
}

// ---- commit ----------------------------------------------------------------

func (w *Writer) bootstrap() {
	ms := w.nowMs()
	w.lastMs = ms
	c := &format.Commit{
		Format: format.CommitFormat, Cluster: w.cfg.Cluster, CG: w.cfg.CG, Gen: 1, Kind: format.KindGenesis, Epoch: 1,
		Writer: format.Writer{Agent: w.cfg.Agent, Attempt: w.ulid(ms)}, CreatedMs: ms,
		Genesis: &format.Genesis{Owner: w.cfg.Agent, Partitions: slices.Clone(w.cfg.Partitions)},
	}
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.stop(core.AlertImpossible, "genesis: "+err.Error())
		return
	}
	f := &flush{kind: format.KindGenesis, gen: 1, createdMs: ms, commit: c, raw: raw, sum: format.SumSHA256(raw)}
	w.inflight = f
	w.startDeadline(f)
	w.issue(opCommitPut, f)
}

// tryCommit builds the next generation from the head once its blocks are
// stored and no other commit is in flight. Offsets are assigned only here.
func (w *Writer) tryCommit() {
	f := w.sealed
	if w.inflight != nil || f == nil || !f.stored || f.stalled || !w.linkable() {
		return
	}
	if f.gen != w.st.Head()+1 {
		w.stop(core.AlertImpossible, fmt.Sprintf("bug: batch is for slot %d, head is %d", f.gen, w.st.Head()))
		return
	}
	if err := w.intended(f); err != nil {
		w.stop(core.AlertImpossible, err.Error(), core.Object{Key: f.seg.Key, Body: f.seg.Body})
		return
	}
	c := &format.Commit{
		Format: format.CommitFormat, Cluster: w.cfg.Cluster, CG: w.cfg.CG, Gen: f.gen, Kind: format.KindAppend, Epoch: w.st.Epoch(),
		Writer:    format.Writer{Agent: w.cfg.Agent, Attempt: w.ulid(f.createdMs)},
		Prev:      &format.PrevLink{Gen: w.st.Head(), SHA256: w.st.HeadHash()},
		CreatedMs: f.createdMs,
	}
	if f.inline {
		c.Format = format.InlineCommitFormat
	}
	if env.Planted(w.env, env.PlantLinkAtSeal) {
		c.Prev.SHA256 = f.early.HeadHash()
	}
	if w.own != c.Epoch && env.Planted(w.env, env.PlantWritesBeforeEpoch) {
		c.Epoch++
	}
	base := w.st
	if env.Planted(w.env, env.PlantOffsetsAtSeal) {
		base = f.early
	}
	next := map[format.PartitionRef]uint64{}
	for i, a := range f.reqs {
		ref := a.key.Part
		if _, ok := next[ref]; !ok {
			p, _ := base.Partition(ref)
			next[ref] = p.Next
			if a.offsets.Last > 0 && env.Planted(w.env, env.PlantReusesOffsets) {
				next[ref] = a.offsets.First
			}
			c.Entries = append(c.Entries, format.Entry{Topic: ref.Topic, Partition: ref.Partition, Offsets: format.OffsetRange{First: next[ref]}})
		}
		n := uint64(len(a.req.Records))
		a.offsets = format.OffsetRange{First: next[ref], Last: next[ref] + n - 1}
		next[ref] += n
		e := &c.Entries[len(c.Entries)-1]
		e.Offsets.Last = a.offsets.Last
		e.Blocks = append(e.Blocks, f.refs[i])
	}
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.stop(core.AlertImpossible, "bug: own commit record is invalid: "+err.Error())
		return
	}
	f.kind, f.commit, f.raw, f.sum = format.KindAppend, c, raw, format.SumSHA256(raw)
	w.inflight, w.sealed = f, nil
	w.startDeadline(f)
	w.issue(opCommitPut, f)
	w.trySeal()
}

func (w *Writer) commitPut(f *flush, r core.StoreResult) {
	switch r.Outcome {
	case store.OK:
		w.resolved(f)
	case store.PreconditionFailed:
		w.issue(opCommitRead, f)
	case store.Conflict:
		f.maybeLanded = true
		w.issue(opConflictRead, f)
	case store.Throttled, store.Transient, store.Ambiguous:
		f.maybeLanded = true
		if f.kind == format.KindAppend && env.Planted(w.env, env.PlantAckOnTimeout) {
			w.resolved(f)
			return
		}
		if w.recommits(f) {
			w.issue(opConflictRead, f)
			return
		}
		w.backoff(opCommitPut, f, &f.tries)
	case store.Exhausted:
		if !f.maybeLanded {
			w.failInflight(core.Unavailable, core.AlertBudget, fmt.Sprintf("commit at %d never sent: %v", f.gen, r.Outcome), attempt(f))
			return
		}
		// An earlier attempt may have landed. The budget keeps a reserve
		// for reading it back; nothing new is accepted meanwhile.
		w.stop(core.AlertBudget, fmt.Sprintf("commit at %d cannot be retried: %v", f.gen, r.Outcome), attempt(f))
		w.issue(opBudgetRead, f)
	case store.NotFound, store.Fatal:
		if f.maybeLanded {
			w.failInflight(core.UnknownResult, core.AlertStoreRefused, fmt.Sprintf("commit at %d got %v after an ambiguous attempt", f.gen, r.Outcome), attempt(f))
		} else {
			w.failInflight(core.Unavailable, core.AlertStoreRefused, fmt.Sprintf("commit at %d refused: %v", f.gen, r.Outcome), attempt(f))
		}
	}
}

// commitRead settles the slot by reading it back. The identical bytes mean
// an earlier attempt of ours landed; anything else is decided by the chain.
func (w *Writer) commitRead(f *flush, r core.StoreResult, afterConflict bool) {
	switch {
	case r.Outcome == store.OK && f.maybeLanded && bytes.Equal(r.Body, f.raw) && w.recommits(f):
		w.recommit(f)
	case r.Outcome == store.OK && bytes.Equal(r.Body, f.raw):
		f.readOurs = true
		w.resolved(f)
	case r.Outcome == store.OK:
		w.foreign(f, r.Body)
	case r.Outcome == store.NotFound && afterConflict:
		w.backoff(opCommitPut, f, &f.tries)
	case r.Outcome == store.NotFound && w.cfg.Stride.Milestone(f.gen) != 0 && !f.gone:
		f.gone = true
		w.issue(opMilestone, f)
	case r.Outcome == store.NotFound:
		w.lostWrite(f)
	case r.Outcome.Retryable():
		kind := opCommitRead
		if afterConflict {
			kind = opConflictRead
		}
		w.backoff(kind, f, &f.tries)
	default:
		w.failInflight(core.UnknownResult, core.RefusedBy(r.Outcome), fmt.Sprintf("slot %d read back: %v", f.gen, r.Outcome), attempt(f))
	}
}

func (w *Writer) lostWrite(f *flush) {
	w.failInflight(core.UnknownResult, core.AlertReadAfterWrite, fmt.Sprintf("slot %d: 412 then 404, the store broke read-after-write (C2)", f.gen), attempt(f))
}

// milestoneRead settles what a slot that may have been pruned says about f.
// While the milestone after it is missing, asked for last, no record before
// it was ever deleted. Once it exists the chain is far past f, and only the
// newest checkpoint tells how it went on.
func (w *Writer) milestoneRead(f *flush, r core.StoreResult) {
	switch {
	case r.Outcome == store.NotFound && f.gone:
		w.lostWrite(f)
	case r.Outcome == store.NotFound && f.other != nil:
		w.foreign(f, f.other)
	case r.Outcome == store.NotFound:
		f.placed = true
		w.resolved(f)
	case r.Outcome == store.OK:
		why := fmt.Sprintf("the log went on far past slot %d", f.gen)
		w.unknown(f, why)
		w.inflight = nil
		if w.phase != halted {
			w.outrun(why)
		}
	case r.Outcome.Retryable():
		w.backoff(opMilestone, f, &f.tries)
	default:
		w.failInflight(core.UnknownResult, core.RefusedBy(r.Outcome), fmt.Sprintf("reading the milestone after slot %d: %v", f.gen, r.Outcome), attempt(f))
	}
}

// budgetRead reads back a commit the budget will not let the writer retry.
// Only our bytes or another record decide it; until then it is read again.
func (w *Writer) budgetRead(f *flush, r core.StoreResult) {
	switch {
	case r.Outcome == store.OK && bytes.Equal(r.Body, f.raw):
		f.readOurs = true
		w.resolved(f)
	case r.Outcome == store.OK:
		w.foreign(f, r.Body)
	case r.Outcome == store.NotFound || r.Outcome.Retryable():
		w.backoff(opBudgetRead, f, &f.tries)
	default:
		w.failInflight(core.UnknownResult, core.RefusedBy(r.Outcome), fmt.Sprintf("slot %d cannot be read back: %v", f.gen, r.Outcome), attempt(f))
	}
}

func (w *Writer) foreign(f *flush, body []byte) {
	found := core.Object{Key: format.LogKey(w.cfg.CG, f.gen), Body: body}
	other, err := format.DecodeCommit(body)
	if err != nil {
		w.failInflight(core.UnknownResult, core.AlertCorruptChain, fmt.Sprintf("slot %d holds an unreadable record: %v", f.gen, err), found, attempt(f))
		return
	}
	if f.kind == format.KindGenesis {
		w.foreignGenesis(f, other, found)
		return
	}
	next := w.st.Clone()
	err = next.Apply(other, body)
	if (err != nil || f.maybeLanded) && other.Kind == format.KindEpochChange && f.other == nil && w.cfg.Stride.Milestone(f.gen) != 0 {
		// Ours may have been there and pruned before this one arrived.
		f.other = body
		w.issue(opMilestone, f)
		return
	}
	switch {
	case err == nil && f.kind == format.KindAppend && env.Planted(w.env, env.PlantIgnoresFence):
		w.pressOn(f, next)
	case err == nil && f.kind == format.KindAppend && other.Kind == format.KindEpochChange && env.Planted(w.env, env.PlantReusesOffsets):
		w.reclaim(f, other, next)
	case err == nil && other.Kind == format.KindEpochChange:
		w.lost(f, other, next)
	case err == nil && f.kind == format.KindEpochChange:
		// The owner wrote first, so it is alive: look again after a pause.
		w.settle(f, Fenced)
		w.inflight = nil
		w.st, w.headOK = next, false
		w.ck.saw(other)
		w.retakeLater()
	default:
		why := fmt.Sprintf("impossible: slot %d holds a %s at epoch %d by %s", f.gen, other.Kind, other.Epoch, other.Writer.Agent)
		if err != nil {
			why += ": " + err.Error()
		}
		w.failInflight(core.UnknownResult, core.AlertImpossible, why, found, attempt(f))
	}
}

// foreignGenesis settles a genesis create that found slot 1 taken. A genesis
// an earlier writer of this agent left is adopted like any other: it belongs
// to an earlier incarnation, so this one takes over before serving.
func (w *Writer) foreignGenesis(f *flush, g *format.Commit, found core.Object) {
	st := chain.New(w.cfg.Producers)
	err := st.Apply(g, found.Body)
	switch {
	case err != nil:
	case g.Cluster != w.cfg.Cluster || g.CG != w.cfg.CG:
		err = fmt.Errorf("it is for %s/%s", g.Cluster, g.CG)
	case g.Genesis.Owner == w.cfg.Agent && !slices.Equal(g.Genesis.Partitions, w.cfg.Partitions):
		err = fmt.Errorf("it is ours but for partitions %v", g.Genesis.Partitions)
	}
	if err != nil {
		w.failInflight(core.UnknownResult, core.AlertImpossible, "slot 1 holds a genesis that does not fit: "+err.Error(), found, attempt(f))
		return
	}
	w.settle(f, Fenced)
	w.inflight = nil
	w.ck.delta = chain.Delta{}
	w.ck.delta.Add(g)
	w.adopt(st, false)
}

// lost steps down: an epoch change holds the slot we tried, so nothing we
// sent can ever be committed there.
func (w *Writer) lost(f *flush, other *format.Commit, next *chain.State) {
	w.settle(f, Fenced)
	w.inflight = nil
	w.stepDown(f.gen, other, next, f.reqs)
	w.answerTrims(f.trims, core.NotOwner, fmt.Sprintf("slot %d holds epoch %d", f.gen, other.Epoch))
}

// stepDown hands the group to the epoch change found at gen. A claim is
// given up, as the other agent won the race.
func (w *Writer) stepDown(gen uint64, other *format.Commit, next *chain.State, reqs []*accepted) {
	w.rec, w.claim = nil, false
	w.phase, w.why, w.owner = fenced, fmt.Sprintf("slot %d holds epoch %d by %s", gen, other.Epoch, other.Change.Owner), other.Change.Owner
	w.answerHandoffs(w.ownership(core.NotOwner))
	for _, a := range reqs {
		w.answer(a, w.refusal(core.NotOwner))
	}
	w.failQueued(core.NotOwner)
	w.mark()
	w.ck.saw(other)
	w.adopt(next, false)
}

// resolved applies a record the chain now holds and acknowledges it. An
// epoch change goes by what this writer read, which may be long past: its
// create would succeed in a pruned slot too. An owner's own records cannot,
// as only an epoch change can come between them and those are never pruned.
func (w *Writer) resolved(f *flush) {
	if f.kind == format.KindEpochChange && !f.placed && w.cfg.Stride.Milestone(f.gen) != 0 && !env.Planted(w.env, env.PlantTrustsSlot) {
		w.issue(opMilestone, f)
		return
	}
	if err := w.st.Apply(f.commit, f.raw); err != nil {
		w.failInflight(core.UnknownResult, core.AlertImpossible, "bug: own committed record rejected: "+err.Error(), attempt(f))
		return
	}
	how := Committed
	if f.readOurs {
		how = ReadBackOurs
	}
	w.settle(f, how)
	w.inflight, w.rec, w.headOK = nil, nil, true
	w.ck.add(f.commit)
	w.mark()
	if f.kind != format.KindAppend && f.kind != format.KindTrim {
		w.owned(f)
		if f.kind == format.KindSeal {
			w.answerHandoffs(OwnershipResult{Code: core.OK, Owner: w.st.Successor(), Epoch: w.st.Epoch()})
		}
		w.decide()
		w.trySeal()
		return
	}
	if w.phase == uncertain || w.phase == recovering {
		w.phase, w.why = serving, ""
	}
	for _, a := range f.reqs {
		w.unqueue(a)
		w.answer(a, Result{Code: core.Committed, Offsets: a.offsets})
	}
	w.answerTrims(f.trims, core.OK, "")
	w.tryCommit()
	w.trySeal()
}

// refusal answers a request the writer will not serve, with the owner hint
// when the answer is NOT_OWNER.
func (w *Writer) refusal(code core.Code) Result {
	r := Result{Code: code, Reason: w.why}
	if code == core.NotOwner {
		r.Owner = w.owner
	}
	return r
}

// failInflight gives up on deciding the commit in flight, halts and raises
// the alert.
func (w *Writer) failInflight(code core.Code, alert core.AlertCode, why string, objs ...core.Object) {
	f := w.inflight
	w.inflight = nil
	if f != nil {
		w.settle(f, failedAs(code, alert))
	}
	w.stop(alert, why, objs...)
	if f != nil {
		for _, a := range f.reqs {
			w.answer(a, Result{Code: code, Reason: why})
		}
		w.answerTrims(f.trims, code, why)
	}
}

// stop halts and raises an alert with the evidence and a dump of the
// writer's view.
func (w *Writer) stop(code core.AlertCode, why string, objs ...core.Object) {
	w.halt(why)
	w.alarm(code, why, objs...)
}

func (w *Writer) alarm(code core.AlertCode, why string, objs ...core.Object) {
	w.emit(core.Alert{Code: code, Reason: w.cfg.CG + ": " + why, Objects: append(objs, w.dump())})
}

func (w *Writer) dump() core.Object {
	var sealed uint64
	if w.sealed != nil {
		sealed = w.sealed.gen
	}
	b, err := json.Marshal(struct {
		Cluster  string      `json:"cluster"`
		CG       string      `json:"cg"`
		Agent    string      `json:"agent"`
		Phase    string      `json:"phase"`
		Why      string      `json:"why,omitempty"`
		Head     uint64      `json:"head"`
		HeadHash format.Hash `json:"head_sha256"`
		Epoch    uint64      `json:"epoch"`
		Owner    string      `json:"owner"`
		Sealed   uint64      `json:"sealed_gen,omitempty"`
		Open     int         `json:"open_requests"`
	}{w.cfg.Cluster, w.cfg.CG, w.cfg.Agent, w.phase.String(), w.why, w.st.Head(), w.st.HeadHash(), w.st.Epoch(), w.st.Owner(), sealed, len(w.open.reqs)})
	if err != nil {
		b = []byte(err.Error())
	}
	return core.Object{Key: StateObject, Body: b}
}

func attempt(f *flush) core.Object { return core.Object{Key: AttemptObject, Body: f.raw} }

// intended checks the bytes about to be referenced: a commit at (cg, gen)
// may name a segment only if that segment's intents list (cg, gen).
func (w *Writer) intended(f *flush) error {
	if f.inline {
		return nil
	}
	hdr, _, err := format.DecodeSegmentHeader(f.seg.Body)
	if err != nil {
		return fmt.Errorf("bug: own segment %s: %w", f.seg.Key, err)
	}
	if !slices.Contains(hdr.Intents, format.Intent{CG: w.cfg.CG, Gen: f.gen}) {
		return fmt.Errorf("bug: segment %s intends %v, not %s at %d", f.seg.Key, hdr.Intents, w.cfg.CG, f.gen)
	}
	return nil
}

// halt stops accepting work and fails everything not yet sent in a commit.
// A commit already in flight keeps being resolved.
func (w *Writer) halt(why string) {
	if w.phase != halted && w.phase != fenced {
		w.phase, w.why = halted, why
	}
	w.rec, w.opening = nil, false
	w.failQueued(core.Unavailable)
	w.release()
	w.answerClaimers(core.Unavailable)
	w.answerHandoffs(w.ownership(core.Unavailable))
}

// deadlinePassed answers a batch that outlived its deadline. One whose
// commit was never sent was never committed. One whose commit is still
// ambiguous may have been, so its clients hear UNKNOWN_RESULT and the
// writer stops serving until the slot is decided.
func (w *Writer) deadlinePassed(f *flush) {
	if f == w.inflight && env.Planted(w.env, env.PlantForgetsRetry) {
		return
	}
	if f == w.sealed {
		w.sealed = nil
		for _, a := range f.reqs {
			w.unqueue(a)
			w.answer(a, Result{Code: core.Unavailable, Reason: fmt.Sprintf("segment for slot %d not stored within %v", f.gen, w.cfg.CommitDeadline)})
		}
		w.trySeal()
		return
	}
	why := fmt.Sprintf("commit at %d still ambiguous after %v", f.gen, w.cfg.CommitDeadline)
	switch w.phase {
	case serving, bootstrapping, takingOver, sealing:
	case halted:
		// The halt stands and the commit keeps being retried, but its
		// clients get their answer now.
		w.unknown(f, why)
		return
	default:
		return
	}
	w.phase, w.why = uncertain, why
	w.unknown(f, why)
	w.failQueued(core.Unavailable)
	w.release()
	w.answerClaimers(core.Unavailable)
	w.answerHandoffs(w.ownership(core.Unavailable))
	w.alarm(core.AlertUncertain, why, core.Object{Key: format.LogKey(w.cfg.CG, f.gen), Body: f.raw})
	w.recheckLater(f)
}

func (w *Writer) unknown(f *flush, why string) {
	w.settle(f, Uncertain)
	for _, a := range f.reqs {
		w.unqueue(a)
		w.answer(a, Result{Code: core.UnknownResult, Reason: why})
	}
	w.answerTrims(f.trims, core.UnknownResult, why)
	f.trims, f.answered = nil, true
}

// recheckLater schedules the next look at an uncertain slot, backing off
// from RecheckBase to RecheckMax. One is pending at a time.
func (w *Writer) recheckLater(f *flush) {
	if f.recheck != 0 {
		return
	}
	d := w.cfg.RecheckBase << min(f.rechecks, 20)
	if d <= 0 || d > w.cfg.RecheckMax {
		d = w.cfg.RecheckMax
	}
	f.rechecks++
	f.recheck = w.ids.Next()
	w.ops[f.recheck] = op{kind: opRecheck, f: f}
	w.emit(core.SetTimer{ID: f.recheck, After: d/2 + time.Duration(w.env.Rand().Int64N(int64(d/2)+1))})
}

// recheckSlot re-reads the chain past the head this writer validated, to
// learn whether the uncertain slot has been filled.
func (w *Writer) recheckSlot(f *flush) {
	f.timed(opCommitRead, w.env.Now())
	w.phase = recovering
	w.recover(w.st)
}

func (w *Writer) recover(from *chain.State) {
	cfg := recovery.Config{Cluster: w.cfg.Cluster, CG: w.cfg.CG, RetryBase: w.cfg.RetryBase, RetryMax: w.cfg.RetryMax, Producers: w.cfg.Producers, Stride: w.cfg.Stride}
	if w.inflight != nil {
		cfg.Watch, cfg.Attempt, cfg.Reserved = w.inflight.gen, w.inflight.commit.Writer.Attempt, true
	}
	run, effects := recovery.Start(cfg, from, &w.ids, w.env)
	w.rec = run
	w.out = append(w.out, effects...)
	w.recovered()
}

func (w *Writer) recovering(ev core.Event) {
	w.out = append(w.out, w.rec.Handle(ev, w.env)...)
	w.recovered()
}

// recovered acts on a finished run. At start an empty chain means genesis
// and anything else is adopted. For an uncertain slot, a slot still empty
// gets the identical bytes again, and a filled one hands the writer to
// whatever the chain now says: its own record, a takeover or a seal.
func (w *Writer) recovered() {
	res, done := w.rec.Done()
	if !done {
		return
	}
	w.rec = nil
	if res.Code != core.OK {
		w.halt(res.Reason)
		return
	}
	w.mark()
	f := w.inflight
	// A run from w.st reads nothing at or below its head.
	same := res.State.Head() == w.st.Head() && w.headOK
	w.ckptRecovered(res, w.opening || res.Report.Restarts > 0)
	switch {
	case w.opening:
		w.opening = false
		if res.State.Head() == 0 {
			w.phase = bootstrapping
			w.bootstrap()
			return
		}
		w.adopt(res.State, false)
	case f == nil:
		w.adopt(res.State, same)
	case res.State.Head() < f.gen:
		w.phase = uncertain
		w.issue(opCommitPut, f)
	default:
		w.inflight = nil
		ours := bytes.Equal(res.Watched, f.raw)
		switch {
		case ours:
			w.settle(f, ReadBackOurs)
			w.owned(f)
		case res.Watched != nil:
			w.settle(f, Fenced)
		}
		w.adopt(res.State, ours && res.State.Head() == f.gen)
	}
}

func (w *Writer) failQueued(code core.Code) {
	var queued []*accepted
	if w.sealed != nil {
		queued = append(queued, w.sealed.reqs...)
		w.sealed = nil
	}
	queued = append(queued, w.open.reqs...)
	w.open = batch{}
	for _, a := range queued {
		w.answer(a, w.refusal(code))
	}
	w.pending = map[producer.Key][]*accepted{}
	if w.inflight != nil && !w.inflight.answered {
		for _, a := range w.inflight.reqs {
			w.pending[a.key] = append(w.pending[a.key], a)
		}
	}
}
