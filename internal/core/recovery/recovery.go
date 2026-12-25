package recovery

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultParallel  = 32
	DefaultRetryBase = 20 * time.Millisecond
	DefaultRetryMax  = 2 * time.Second
	// MaxFallbacks is how many checkpoints a run rejects before it replays
	// from genesis.
	MaxFallbacks = 3
	// MaxRestarts is how often a run starts over from the newest checkpoint
	// because records it wanted had been pruned.
	MaxRestarts = 3
)

type Config struct {
	Cluster, CG string
	// Parallel bounds the record GETs in flight.
	Parallel int
	// ListPage is the most keys asked of one LIST.
	ListPage            int
	RetryBase, RetryMax time.Duration
	// Producers must be the topic's producer rules: replay checks every
	// sequence with them.
	Producers producer.Config
	// Watch asks for the stored bytes of this generation, if replay reaches
	// it, so a writer can tell its own record from another's. Attempt is what
	// it calls its own.
	Watch   uint64
	Attempt string
	// NoCheckpoints replays a cold run from genesis.
	NoCheckpoints bool
	// Reserved marks record reads as deciding a write already sent, so a
	// request budget lets them spend its reserve.
	Reserved bool
	// DeltaLimit is how many appends Result.Delta may hold.
	DeltaLimit int
	// Stride is the cluster's. Without it a missing record ends the chain;
	// with it, only if the milestone that lets it be pruned is missing too.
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
		c.RetryBase = DefaultRetryBase
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = max(DefaultRetryMax, c.RetryBase)
	}
	c.Producers = c.Producers.WithDefaults()
	return c
}

func (c Config) validate() error {
	for _, id := range []string{c.Cluster, c.CG} {
		if err := format.ValidateID(id); err != nil {
			return fmt.Errorf("recovery: %w", err)
		}
	}
	return nil
}

type HintUse uint8

const (
	// HintNotRead: the run continued from a state it was given.
	HintNotRead HintUse = iota
	HintMissing
	// HintIgnored: unreadable, unparsable or for another group.
	HintIgnored
	HintUsed
)

func (h HintUse) String() string {
	switch h {
	case HintMissing:
		return "missing"
	case HintIgnored:
		return "ignored"
	case HintUsed:
		return "used"
	default:
		return "not_read"
	}
}

// Report says how a run found the head. It is for logs and tests: the
// state never depends on it.
type Report struct {
	Hint     HintUse
	HintHead uint64
	// Checkpoint is the key replay started after, empty for genesis.
	Checkpoint string
	// Rejected counts checkpoints that failed validation.
	Rejected int
	// Restarts counts how often records the run wanted had been pruned.
	Restarts int
	Lists    int
	Gets     int
	Probes   int
	Applied  int
}

// Result is a finished run. State is the chain's state at the head the run
// confirmed with a 404 probe; head 0 means the group has no genesis yet.
type Result struct {
	Code   core.Code
	State  *chain.State
	Reason string
	// Pruned is set if the run could not go on from where it was told to
	// start, most likely because the log was pruned past it.
	Pruned bool
	Report Report
	// Watched holds the bytes of Config.Watch when replay applied it.
	Watched []byte
	// Checkpoint is the one replay started after, if any.
	Checkpoint *CheckpointRef
	// Delta holds the appends replayed after the start: the checkpoint,
	// genesis or the given state.
	Delta chain.Delta
	// HintETag is the stored hint's ETag, whatever it held, so the next
	// owner can replace it with If-Match. Empty when there was none.
	HintETag string
}

// CheckpointRef names a checkpoint: the next one links to it.
type CheckpointRef struct {
	Key    string
	Gen    uint64
	SHA256 format.Hash
}

type opKind uint8

const (
	opHint opKind = iota + 1
	opCheckpoint
	opCkptGet
	opCkptRecord
	opList
	opRecord
	opProbe
	opHoleCheck
	opMilestone
)

type op struct {
	kind  opKind
	gen   uint64
	key   string
	retry bool
}

// Run is one recovery. A host machine starts it, forwards the events whose
// IDs it owns, and reads Done. Its effects draw IDs from the host's
// allocator, so they never collide with the host's own.
type Run struct {
	cfg Config
	ids *core.IDs
	st  *chain.State
	ops map[uint64]op
	env env.Env
	out []core.Effect

	report Report
	// planning: the hint or a LIST may still extend planEnd.
	planning  bool
	listAfter string
	listTries int
	planEnd   uint64
	// passed is a milestone that is known to exist, and so does any before it.
	passed uint64
	// beyond is the first generation a LIST showed past a gap in its keys.
	beyond   uint64
	next     uint64
	inflight int
	fetched  map[uint64][]byte
	tries    map[uint64]int
	probing  bool
	watched  []byte
	result   *Result

	// The hint and the checkpoint are looked up together; the plan waits
	// for both.
	hintDone  bool
	hintHead  uint64
	hintETag  string
	ckptOpen  bool
	ckptAfter string
	ckpt      *format.Checkpoint
	ckptRaw   []byte
	ckptTries int
	ckptRef   *CheckpointRef
	delta     chain.Delta
	// goneAt is the checkpoint whose record was missing when the run last
	// started over.
	goneAt string
	// unlisted is what refused to list the checkpoints, if anything did.
	unlisted store.Outcome
}

// Start begins a run. With from nil it reads the hint, looks for a
// checkpoint and replays the chain from genesis. With from set, which must
// be a state validated from this chain, it continues with GET probes.
func Start(cfg Config, from *chain.State, ids *core.IDs, e env.Env) (*Run, []core.Effect) {
	cfg = cfg.withDefaults()
	r := &Run{cfg: cfg, ids: ids, st: chain.New(cfg.Producers), ops: map[uint64]op{}, fetched: map[uint64][]byte{}, tries: map[uint64]int{}}
	r.env, r.out = e, nil
	r.delta.Limit = cfg.DeltaLimit
	switch {
	case cfg.validate() != nil:
		r.fail(core.AlertImpossible, cfg.validate().Error(), nil)
	case from == nil:
		r.next = 1
		r.planning, r.ckptOpen = true, !cfg.NoCheckpoints
		r.issue(op{kind: opHint})
		if r.ckptOpen {
			r.issue(op{kind: opCheckpoint})
		}
	case from.Head() > 0 && (from.Cluster() != cfg.Cluster || from.CG() != cfg.CG):
		r.fail(core.AlertImpossible, fmt.Sprintf("recovery: state is for %s/%s, not %s/%s", from.Cluster(), from.CG(), cfg.Cluster, cfg.CG), nil)
	default:
		r.st = from.Clone()
		r.next = r.st.Head() + 1
		r.delta = r.newDelta()
		r.probe()
	}
	return r, r.flush()
}

// Owns reports whether id is an effect or timer of this run.
func (r *Run) Owns(id uint64) bool {
	_, ok := r.ops[id]
	return ok
}

// Done returns the result once the run has finished.
func (r *Run) Done() (*Result, bool) { return r.result, r.result != nil }

// Handle takes a StoreResult or TimerFired the run owns.
func (r *Run) Handle(ev core.Event, e env.Env) []core.Effect {
	r.env, r.out = e, nil
	switch ev := ev.(type) {
	case core.StoreResult:
		if o, ok := r.ops[ev.ID]; ok && !o.retry {
			delete(r.ops, ev.ID)
			if r.result == nil {
				r.storeResult(o, ev)
			}
		}
	case core.TimerFired:
		if o, ok := r.ops[ev.ID]; ok && o.retry {
			delete(r.ops, ev.ID)
			if r.result == nil {
				o.retry = false
				r.issue(o)
			}
		}
	}
	return r.flush()
}

func (r *Run) flush() []core.Effect {
	out := r.out
	r.env, r.out = nil, nil
	return out
}

func (r *Run) emit(eff core.Effect) { r.out = append(r.out, eff) }

func (r *Run) logPrefix() string { return "cg/" + r.cfg.CG + "/log/" }

func (r *Run) issue(o op) {
	id := r.ids.Next()
	r.ops[id] = o
	switch o.kind {
	case opHint:
		r.report.Gets++
		r.emit(core.StoreGet{ID: id, Key: format.HintKey(r.cfg.CG)})
	case opCheckpoint:
		r.report.Lists++
		r.emit(core.StoreList{ID: id, Prefix: "cg/" + r.cfg.CG + "/ckpt/", StartAfter: r.ckptAfter, Max: 1})
	case opCkptGet:
		r.report.Gets++
		r.emit(core.StoreGet{ID: id, Key: o.key})
	case opCkptRecord:
		r.report.Gets++
		r.emit(core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, o.gen)})
	case opList:
		r.report.Lists++
		r.emit(core.StoreList{ID: id, Prefix: r.logPrefix(), StartAfter: r.listAfter, Max: r.cfg.ListPage})
	case opRecord:
		r.report.Gets++
		r.emit(r.record(id, o.gen))
	case opProbe, opHoleCheck, opMilestone:
		r.report.Probes++
		r.emit(r.record(id, o.gen))
	}
}

func (r *Run) record(id, gen uint64) core.StoreGet {
	get := core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, gen), Reserved: r.cfg.Reserved}
	if gen == r.cfg.Watch {
		get.Attempt = r.cfg.Attempt
	}
	return get
}

// backoff reissues o after an exponential, jittered delay.
func (r *Run) backoff(o op, tries *int) {
	d := r.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > r.cfg.RetryMax {
		d = r.cfg.RetryMax
	}
	*tries++
	d = d/2 + time.Duration(r.env.Rand().Int64N(int64(d/2)+1))
	id := r.ids.Next()
	o.retry = true
	r.ops[id] = o
	r.emit(core.SetTimer{ID: id, After: d})
}

func (r *Run) storeResult(o op, res core.StoreResult) {
	switch o.kind {
	case opHint:
		r.hintResult(res)
	case opCheckpoint:
		r.checkpointListed(res)
	case opCkptGet:
		r.checkpointRead(o, res)
	case opCkptRecord:
		r.checkpointChecked(o, res)
	case opList:
		r.listResult(res)
	case opRecord:
		r.recordResult(o.gen, res)
	case opProbe:
		r.probeResult(o.gen, res)
	case opHoleCheck:
		r.holeResult(o.gen, res)
	case opMilestone:
		r.milestoneResult(o.gen, res)
	}
}

// hintResult notes the hint's head. Anything wrong with the hint only
// means listing instead; a retryable error is not worth a wait.
func (r *Run) hintResult(res core.StoreResult) {
	r.hintDone = true
	switch res.Outcome {
	case store.OK:
		r.hintETag = res.ETag
		h, err := format.DecodeHint(res.Body)
		if err == nil && h.Cluster == r.cfg.Cluster && h.CG == r.cfg.CG {
			r.report.Hint, r.report.HintHead = HintUsed, h.HeadAtLeast
			r.hintHead = h.HeadAtLeast
			break
		}
		r.report.Hint = HintIgnored
	case store.NotFound:
		r.report.Hint = HintMissing
	default:
		r.report.Hint = HintIgnored
	}
	r.plan()
}

// plan starts reading records once the start and the hint are known: up to
// the hint's head when it is usable, by listing otherwise.
func (r *Run) plan() {
	if !r.hintDone || r.ckptOpen || r.result != nil {
		return
	}
	if r.report.Hint != HintUsed {
		r.list()
		return
	}
	r.planning, r.planEnd = false, max(r.hintHead, r.st.Head())
	r.pump()
}

// checkpointListed takes the newest checkpoint after ckptAfter. Without one,
// or when the store refuses, replay starts at genesis: that will do as long as
// nothing was pruned.
func (r *Run) checkpointListed(res core.StoreResult) {
	switch {
	case res.Outcome == store.OK:
		for _, key := range res.Keys {
			if cg, _, err := format.ParseCheckpointKey(key); err == nil && cg == r.cfg.CG && key > r.ckptAfter {
				r.issue(op{kind: opCkptGet, key: key})
				return
			}
		}
	case res.Outcome.Retryable():
		r.backoff(op{kind: opCheckpoint}, &r.ckptTries)
		return
	default:
		r.unlisted = res.Outcome
	}
	r.startAt(nil)
}

func (r *Run) checkpointRead(o op, res core.StoreResult) {
	switch {
	case res.Outcome == store.OK:
		ck, err := format.DecodeCheckpoint(res.Body)
		if err == nil && (ck.Cluster != r.cfg.Cluster || ck.CG != r.cfg.CG) {
			err = fmt.Errorf("it is for %s/%s", ck.Cluster, ck.CG)
		}
		if _, gen, kerr := format.ParseCheckpointKey(o.key); err == nil && (kerr != nil || gen != ck.Gen) {
			err = fmt.Errorf("it describes generation %d", ck.Gen)
		}
		if err != nil {
			r.reject(o.key, res.Body, err.Error())
			return
		}
		r.ckpt, r.ckptRaw = ck, res.Body
		r.issue(op{kind: opCkptRecord, gen: ck.Gen, key: o.key})
	case res.Outcome == store.NotFound:
		// Pruned since the listing: the next older one will do.
		r.older(o.key)
	case res.Outcome.Retryable():
		r.backoff(o, &r.ckptTries)
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("reading checkpoint %s: %v", o.key, res.Outcome), nil)
	}
}

// checkpointChecked compares the checkpoint with the record it describes.
// The record's hash ties the checkpoint to this chain, so replay can go on
// from it as if it had applied every record up to it.
func (r *Run) checkpointChecked(o op, res core.StoreResult) {
	ck := r.ckpt
	switch {
	case res.Outcome == store.OK:
		err := Matches(ck, res.Body)
		var st *chain.State
		if err == nil {
			if env.Planted(r.env, env.PlantRecoverySkipsProducers) {
				for i := range ck.Partitions {
					ck.Partitions[i].Producers = nil
				}
			}
			st, err = chain.FromCheckpoint(ck, r.cfg.Producers)
		}
		if err != nil {
			r.reject(o.key, r.ckptRaw, err.Error())
			return
		}
		r.ckptRef = &CheckpointRef{Key: o.key, Gen: ck.Gen, SHA256: format.SumSHA256(r.ckptRaw)}
		r.report.Checkpoint = o.key
		r.startAt(st)
	case res.Outcome == store.NotFound && r.cfg.Stride.Milestone(ck.Gen) != 0 && r.goneAt != o.key:
		// Both may have been pruned since the listing. If it is still the
		// newest one, only its record is missing.
		r.goneAt = o.key
		r.restart(ck.Gen, missing, nil)
	case res.Outcome == store.NotFound:
		r.reject(o.key, r.ckptRaw, fmt.Sprintf("record %d does not exist", ck.Gen))
	case res.Outcome.Retryable():
		r.backoff(o, &r.ckptTries)
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("reading record %d: %v", ck.Gen, res.Outcome), nil)
	}
}

// Matches checks a checkpoint against the stored bytes of the record it
// describes, which is what ties it to its chain.
func Matches(ck *format.Checkpoint, raw []byte) error {
	if format.SumSHA256(raw) != ck.SHA256 {
		return fmt.Errorf("record %d does not hash to %s", ck.Gen, ck.SHA256)
	}
	c, err := format.DecodeCommit(raw)
	switch {
	case err != nil:
		return fmt.Errorf("record %d: %w", ck.Gen, err)
	case c.Cluster != ck.Cluster || c.CG != ck.CG || c.Gen != ck.Gen:
		return fmt.Errorf("record %d is %s/%s generation %d", ck.Gen, c.Cluster, c.CG, c.Gen)
	case c.Epoch != ck.Epoch || c.CreatedMs != ck.CreatedMs:
		return fmt.Errorf("record %d is at epoch %d, created %d", ck.Gen, c.Epoch, c.CreatedMs)
	}
	return nil
}

// reject alerts on a checkpoint that cannot be trusted and tries an older
// one. It never fails the run: genesis is always there to replay from.
func (r *Run) reject(key string, raw []byte, why string) {
	r.report.Rejected++
	r.emit(core.Alert{Code: core.AlertCorruptCheckpoint, Reason: fmt.Sprintf("recovery of %s: checkpoint %s rejected: %s", r.cfg.CG, key, why),
		Objects: []core.Object{{Key: key, Body: raw}}})
	if r.report.Rejected > MaxFallbacks {
		r.startAt(nil)
		return
	}
	r.older(key)
}

func (r *Run) older(key string) {
	r.ckpt, r.ckptRaw, r.ckptAfter = nil, nil, key
	r.issue(op{kind: opCheckpoint})
}

// distrust drops a checkpoint the records after it do not continue: the
// checkpoint or the chain is wrong, and only a replay from further back can
// tell. That is genesis, or an older checkpoint if the log may be pruned.
func (r *Run) distrust(gen uint64, raw []byte, err error) {
	ref := r.ckptRef
	r.report.Rejected++
	r.emit(core.Alert{Code: core.AlertCorruptCheckpoint,
		Reason:  fmt.Sprintf("recovery of %s: record %d does not continue checkpoint %s: %v", r.cfg.CG, gen, ref.Key, err),
		Objects: []core.Object{{Key: format.LogKey(r.cfg.CG, gen), Body: raw}}})
	r.forget()
	if r.cfg.Stride != 0 && r.report.Rejected <= MaxFallbacks {
		r.ckptOpen = true
		r.older(ref.Key)
		return
	}
	r.plan()
}

// forget drops the state and every request in flight.
func (r *Run) forget() {
	r.ops, r.fetched, r.tries = map[uint64]op{}, map[uint64][]byte{}, map[uint64]int{}
	r.inflight, r.probing, r.beyond, r.listAfter, r.listTries = 0, false, 0, "", 0
	r.planning, r.planEnd, r.next = true, 0, 1
	r.st, r.ckptRef, r.watched = chain.New(r.cfg.Producers), nil, nil
	r.delta = r.newDelta()
	r.report.Checkpoint = ""
}

const missing = "is missing although later ones exist"

// restart starts over from the newest checkpoint: record gen was pruned, or
// the one before it was, so the run began too far back.
func (r *Run) restart(gen uint64, why string, objs []core.Object) {
	if r.cfg.NoCheckpoints {
		if why == missing {
			why = "was pruned: the log goes back only to a checkpoint"
		}
		r.result = &Result{Code: core.Unavailable, State: r.st, Report: r.report, Pruned: true, Reason: fmt.Sprintf("record %d %s", gen, why)}
		return
	}
	if r.unlisted.Valid() {
		r.fail(core.RefusedBy(r.unlisted), fmt.Sprintf("record %d %s, and listing the checkpoints was refused: %v", gen, why, r.unlisted), nil)
		return
	}
	if r.report.Restarts++; r.report.Restarts > MaxRestarts {
		r.fail(core.AlertCorruptChain, fmt.Sprintf("record %d %s, whichever checkpoint the log is read from", gen, why), objs)
		return
	}
	r.forget()
	r.ckptOpen, r.ckptAfter, r.ckptTries = true, "", 0
	if !r.hintDone {
		r.issue(op{kind: opHint})
	}
	r.issue(op{kind: opCheckpoint})
}

// startAt fixes where replay begins: after a checkpoint's state, or at
// genesis.
func (r *Run) startAt(st *chain.State) {
	r.ckptOpen, r.ckpt, r.ckptRaw = false, nil, nil
	if st != nil {
		r.st = st
		r.next = st.Head() + 1
		r.delta = r.newDelta()
	}
	r.plan()
}

func (r *Run) newDelta() chain.Delta {
	d := chain.NewDelta(r.st.Head())
	d.Limit = r.cfg.DeltaLimit
	return d
}

func (r *Run) list() {
	r.planning = true
	if r.listAfter == "" && r.st.Head() > 0 {
		r.listAfter = format.LogKey(r.cfg.CG, r.st.Head())
	}
	r.issue(op{kind: opList})
}

// listResult extends the plan by the contiguous run of listed generations.
// LIST is only a hint: a gap ends the plan and probing decides the rest.
func (r *Run) listResult(res core.StoreResult) {
	if !r.planning {
		return
	}
	switch {
	case res.Outcome == store.OK:
		want := max(r.planEnd, r.st.Head()) + 1
		gap := false
		for _, key := range res.Keys {
			cg, gen, err := format.ParseLogKey(key)
			if err != nil || cg != r.cfg.CG || !strings.HasPrefix(key, r.logPrefix()) || gen < want {
				continue
			}
			if gen != want {
				gap = true
				if r.beyond == 0 || gen < r.beyond {
					r.beyond = gen
				}
				break
			}
			r.planEnd = gen
			want++
		}
		if res.Truncated && !gap && len(res.Keys) > 0 {
			r.listAfter = res.Keys[len(res.Keys)-1]
			r.issue(op{kind: opList})
		} else {
			r.planning = false
		}
	case res.Outcome.Retryable():
		r.backoff(op{kind: opList}, &r.listTries)
		return
	default:
		r.planning = false
	}
	r.pump()
}

// pump keeps up to Parallel planned GETs in flight, then probes for the end.
func (r *Run) pump() {
	for r.inflight < r.cfg.Parallel && r.next <= r.planEnd {
		r.issue(op{kind: opRecord, gen: r.next})
		r.next++
		r.inflight++
	}
	if !r.planning && !r.probing && r.inflight == 0 && r.next > r.planEnd {
		r.probe()
	}
}

func (r *Run) recordResult(gen uint64, res core.StoreResult) {
	switch {
	case res.Outcome == store.OK:
		r.inflight--
		r.fetched[gen] = res.Body
		if !r.drain() {
			return
		}
		r.pump()
	case res.Outcome == store.NotFound:
		// The plan was wrong from here on. GETs already sent finish, and
		// probing decides where the chain ends.
		r.inflight--
		r.planning = false
		r.planEnd = min(r.planEnd, gen-1)
		r.pump()
	case res.Outcome.Retryable():
		n := r.tries[gen]
		r.backoff(op{kind: opRecord, gen: gen}, &n)
		r.tries[gen] = n
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("reading record %d: %v", gen, res.Outcome), nil)
	}
}

func (r *Run) probe() {
	r.probing = true
	r.issue(op{kind: opProbe, gen: r.st.Head() + 1})
}

func (r *Run) probeResult(gen uint64, res core.StoreResult) {
	switch {
	case res.Outcome == store.OK:
		r.tries[gen] = 0
		r.fetched[gen] = res.Body
		if r.drain() {
			r.probe()
		}
	case res.Outcome == store.NotFound:
		switch m := r.cfg.Stride.Milestone(gen); {
		case m == 0 || env.Planted(r.env, env.PlantTrustsMissing):
			r.ended(gen)
		case m <= r.passed:
			r.restart(gen, missing, nil)
		default:
			r.issue(op{kind: opMilestone, gen: m})
		}
	case res.Outcome.Retryable():
		n := r.tries[gen]
		r.backoff(op{kind: opProbe, gen: gen}, &n)
		r.tries[gen] = n
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("probing for record %d: %v", gen, res.Outcome), nil)
	}
}

// milestoneResult settles what the 404 before it meant. A record is pruned
// only once the milestone after it exists, so if that is missing, asked for
// after the record was, the record was never written.
func (r *Run) milestoneResult(m uint64, res core.StoreResult) {
	gen := r.st.Head() + 1
	switch {
	case res.Outcome == store.OK:
		// Only a record still missing now was pruned: it may have landed, and
		// the milestone after it, between the two reads.
		r.passed = m
		r.probe()
	case res.Outcome == store.NotFound:
		r.ended(gen)
	case res.Outcome.Retryable():
		n := r.tries[m]
		r.backoff(op{kind: opMilestone, gen: m}, &n)
		r.tries[m] = n
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("reading record %d: %v", m, res.Outcome), nil)
	}
}

// ended finishes the run if gen, which was never written, is where the
// chain ends rather than a hole in it.
func (r *Run) ended(gen uint64) {
	r.probing = false
	if hole := r.lowestFetched(); hole != 0 {
		key := format.LogKey(r.cfg.CG, hole)
		r.fail(core.AlertCorruptChain, fmt.Sprintf("record %d is missing but record %d exists: the chain has a hole", gen, hole),
			[]core.Object{{Key: key, Body: r.fetched[hole]}})
		return
	}
	if r.beyond > gen {
		// The listing named a record past the end: a lagging LIST, or a
		// hole only a GET of that record can tell apart.
		r.probing = true
		r.issue(op{kind: opHoleCheck, gen: r.beyond})
		return
	}
	r.maybeFinish()
}

func (r *Run) holeResult(gen uint64, res core.StoreResult) {
	switch {
	case res.Outcome == store.OK:
		r.fail(core.AlertCorruptChain, fmt.Sprintf("record %d is missing but record %d exists: the chain has a hole", r.st.Head()+1, gen),
			[]core.Object{{Key: format.LogKey(r.cfg.CG, gen), Body: res.Body}})
	case res.Outcome == store.NotFound:
		r.probing = false
		r.maybeFinish()
	case res.Outcome.Retryable():
		n := r.tries[gen]
		r.backoff(op{kind: opHoleCheck, gen: gen}, &n)
		r.tries[gen] = n
	default:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("reading record %d: %v", gen, res.Outcome), nil)
	}
}

func (r *Run) lowestFetched() uint64 {
	low := uint64(0)
	//pipberry:orderless takes the minimum
	for gen := range r.fetched {
		if low == 0 || gen < low {
			low = gen
		}
	}
	return low
}

// drain applies every fetched record that continues the chain, in order.
// It reports false once a record has failed the run.
func (r *Run) drain() bool {
	for {
		gen := r.st.Head() + 1
		raw, ok := r.fetched[gen]
		if !ok {
			return true
		}
		delete(r.fetched, gen)
		c, err := r.st.ApplyBytes(raw)
		if err == nil && gen == 1 && (c.Cluster != r.cfg.Cluster || c.CG != r.cfg.CG) {
			err = fmt.Errorf("record 1 is for %s/%s", c.Cluster, c.CG)
		}
		if err != nil {
			r.unfit(gen, raw, err)
			return false
		}
		r.report.Applied++
		r.delta.Add(c)
		if gen == r.cfg.Watch {
			r.watched = raw
		}
	}
}

// unfit deals with a record that does not continue the state.
func (r *Run) unfit(gen uint64, raw []byte, err error) {
	why := fmt.Sprintf("breaks the chain: %v", err)
	objs := []core.Object{{Key: format.LogKey(r.cfg.CG, gen), Body: raw}}
	switch {
	case r.cfg.Stride != 0 && errors.Is(err, chain.ErrPrevHash) && (r.ckptRef == nil || r.ckptRef.Gen < gen-1):
		// The record before it may be a takeover that arrived after the real
		// one was pruned.
		r.restart(gen, why, objs)
	case r.ckptRef != nil:
		r.distrust(gen, raw, err)
	default:
		r.fail(core.AlertCorruptChain, fmt.Sprintf("record %d %s", gen, why), objs)
	}
}

// maybeFinish ends the run once discovery has confirmed the head and the
// checkpoint lookup is answered.
func (r *Run) maybeFinish() {
	if r.result != nil || r.planning || r.probing || r.inflight > 0 || r.ckptOpen || r.next <= r.planEnd {
		return
	}
	r.result = &Result{Code: core.OK, State: r.st, Report: r.report, Watched: r.watched, Checkpoint: r.ckptRef, Delta: r.delta, HintETag: r.hintETag}
}

// fail stops the run. Recovery never skips a record, so the group stays
// unavailable until an operator has looked at the chain.
func (r *Run) fail(code core.AlertCode, why string, objects []core.Object) {
	r.result = &Result{Code: core.Unavailable, State: r.st, Reason: why, Report: r.report}
	r.emit(core.Alert{Code: code, Reason: "recovery of " + r.cfg.CG + ": " + why, Objects: objects})
}
