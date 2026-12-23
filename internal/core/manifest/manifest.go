package manifest

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultReadAhead = 8
	// MaxRereads is how many more times a checkpoint that does not decode is
	// read: the bytes may have been damaged on the way.
	MaxRereads = 2
	// MaxRestarts is how often a load starts over because a checkpoint it
	// had listed was gone.
	MaxRestarts = 3
)

type Config struct {
	Cluster, CG string
	// ReadAhead bounds the checkpoint GETs in flight.
	ReadAhead           int
	ListPage            int
	RetryBase, RetryMax time.Duration
	Producers           producer.Config
	// Timed loads need to know when each commit was made, which manifests of
	// format 1 do not say.
	Timed bool
	// ListAll lists every checkpoint, not only as many as the load needs.
	ListAll bool
	// Below, when set, leaves out checkpoints of this generation and newer.
	Below uint64
	// Stride is the cluster's: which records may be pruned.
	Stride format.Stride
}

func (c Config) withDefaults() Config {
	if c.ReadAhead <= 0 {
		c.ReadAhead = DefaultReadAhead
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
	c.Producers = c.Producers.WithDefaults()
	return c
}

// Link is a checkpoint a load went through.
type Link struct {
	Gen        uint64
	Checkpoint *format.Checkpoint
}

// Result is a finished load. State is the group's at the newest checkpoint
// whose manifests, and those before it, name every live append up to it. If
// none does, State is empty and the log has to be read from genesis.
type Result struct {
	Code   core.Code
	Reason string
	State  *chain.State
	// Commits are those appends, oldest first. Some may be trimmed.
	Commits []format.ManifestCommit
	// Chain are the checkpoints they came from, newest first.
	Chain []Link
	// Listed are the generations of the checkpoints listed, newest first.
	Listed []uint64
}

type opKind uint8

const (
	opList opKind = iota + 1
	opCheckpoint
	opRecord
)

type op struct {
	kind  opKind
	round int
	at    int // index into listed
	retry bool
}

type read struct {
	ck    *format.Checkpoint
	sum   format.Hash
	raw   []byte
	why   string // set if it cannot be used
	tries int
	bad   int
}

// Run is one load. A host machine starts it, forwards the events whose IDs
// it owns and reads Done, as with recovery.Run.
type Run struct {
	cfg Config
	ids *core.IDs
	ops map[uint64]op
	env env.Env
	out []core.Effect

	// round tells the requests of this pass over the listing from those of
	// one that was given up.
	round     int
	restarts  int
	listed    []uint64
	listAfter string
	listMore  bool
	listing   bool
	tries     int
	reads     map[int]*read
	asked     int // checkpoints asked for so far
	at        int // the next checkpoint to look at

	// The walk so far: base is its newest checkpoint, from where its
	// manifests start, and need the lowest offset they name per partition.
	base    *read
	chain   []Link
	commits [][]format.ManifestCommit
	from    uint64
	prev    *format.PrevLink
	need    map[format.PartitionRef]uint64
	anchor  bool // base is being checked against its record

	result *Result
}

func Start(cfg Config, ids *core.IDs, e env.Env) (*Run, []core.Effect) {
	r := &Run{cfg: cfg.withDefaults(), ids: ids, ops: map[uint64]op{}}
	r.env = e
	if err := errors.Join(format.ValidateID(cfg.Cluster), format.ValidateID(cfg.CG)); err != nil {
		r.fail(core.AlertImpossible, err.Error())
	} else {
		r.begin()
	}
	return r, r.flush()
}

func (r *Run) begin() {
	r.listed, r.listAfter, r.listMore = nil, "", true
	r.rewind(0)
	r.list()
}

// rewind forgets what was read and goes on with checkpoint at of the listing.
func (r *Run) rewind(at int) {
	r.round++
	r.reads, r.at, r.asked, r.anchor, r.listing = map[int]*read{}, at, at, false, false
	r.drop()
}

func (r *Run) Owns(id uint64) bool {
	_, ok := r.ops[id]
	return ok
}

func (r *Run) Done() (*Result, bool) { return r.result, r.result != nil }

// Handle takes a StoreResult or TimerFired the run owns.
func (r *Run) Handle(ev core.Event, e env.Env) []core.Effect {
	r.env = e
	switch ev := ev.(type) {
	case core.StoreResult:
		if o, ok := r.take(ev.ID, false); ok {
			r.storeResult(o, ev)
		}
	case core.TimerFired:
		if o, ok := r.take(ev.ID, true); ok {
			o.retry = false
			r.issue(o)
		}
	}
	return r.flush()
}

func (r *Run) take(id uint64, retry bool) (op, bool) {
	o, ok := r.ops[id]
	if !ok || o.retry != retry {
		return op{}, false
	}
	delete(r.ops, id)
	return o, r.result == nil && o.round == r.round
}

func (r *Run) flush() []core.Effect {
	out := r.out
	r.env, r.out = nil, nil
	return out
}

func (r *Run) prefix() string { return "cg/" + r.cfg.CG + "/ckpt/" }

func (r *Run) issue(o op) {
	id := r.ids.Next()
	o.round = r.round
	r.ops[id] = o
	switch o.kind {
	case opList:
		r.out = append(r.out, core.StoreList{ID: id, Prefix: r.prefix(), StartAfter: r.listAfter, Max: r.cfg.ListPage})
	case opCheckpoint:
		r.out = append(r.out, core.StoreGet{ID: id, Key: format.CheckpointKey(r.cfg.CG, r.listed[o.at])})
	case opRecord:
		r.out = append(r.out, core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, r.base.ck.Gen)})
	}
}

func (r *Run) backoff(o op, tries *int) {
	d := r.cfg.RetryBase << min(*tries, 20)
	if d <= 0 || d > r.cfg.RetryMax {
		d = r.cfg.RetryMax
	}
	*tries++
	id := r.ids.Next()
	o.retry, o.round = true, r.round
	r.ops[id] = o
	r.out = append(r.out, core.SetTimer{ID: id, After: d/2 + time.Duration(r.env.Rand().Int64N(int64(d/2)+1))})
}

func (r *Run) storeResult(o op, res core.StoreResult) {
	tries := &r.tries
	if o.kind == opCheckpoint {
		tries = &r.reads[o.at].tries
	}
	switch {
	case res.Outcome.Retryable():
		r.backoff(o, tries)
	case res.Outcome != store.OK && res.Outcome != store.NotFound:
		r.fail(core.RefusedBy(res.Outcome), fmt.Sprintf("loading checkpoints: %v", res.Outcome))
	case o.kind == opList:
		r.listResult(res)
	case o.kind == opCheckpoint:
		r.checkpointResult(o, res)
	case o.kind == opRecord:
		r.recordResult(res)
	}
}

func (r *Run) list() {
	r.listing, r.tries = true, 0
	r.issue(op{kind: opList})
}

func (r *Run) listResult(res core.StoreResult) {
	r.listing = false
	for _, key := range res.Keys {
		if cg, gen, err := format.ParseCheckpointKey(key); err == nil && cg == r.cfg.CG && (r.cfg.Below == 0 || gen < r.cfg.Below) {
			r.listed = append(r.listed, gen)
		}
	}
	r.listMore = res.Truncated && len(res.Keys) > 0
	if r.listMore {
		r.listAfter = res.Keys[len(res.Keys)-1]
		if r.cfg.ListAll {
			r.list()
			return
		}
	}
	r.walk()
}

func (r *Run) checkpointResult(o op, res core.StoreResult) {
	rd := r.reads[o.at]
	gen := r.listed[o.at]
	if res.Outcome == store.NotFound {
		if r.again() {
			return
		}
		rd.why = "it is gone"
		r.walk()
		return
	}
	ck, err := format.DecodeCheckpoint(res.Body)
	if err == nil && (ck.Cluster != r.cfg.Cluster || ck.CG != r.cfg.CG || ck.Gen != gen) {
		err = fmt.Errorf("it is for %s/%s at generation %d", ck.Cluster, ck.CG, ck.Gen)
	}
	switch {
	case err == nil:
		rd.ck, rd.raw, rd.sum = ck, res.Body, format.SumSHA256(res.Body)
	case rd.bad < MaxRereads:
		rd.bad++
		r.issue(o)
		return
	default:
		rd.raw, rd.why = res.Body, err.Error()
		r.alert(gen, res.Body, rd.why)
	}
	r.walk()
}

// again starts over after something listed was pruned: the newer checkpoints
// go further back now. It gives up after MaxRestarts.
func (r *Run) again() bool {
	if r.restarts++; r.restarts > MaxRestarts {
		return false
	}
	r.begin()
	return true
}

func (r *Run) alert(gen uint64, raw []byte, why string) {
	key := format.CheckpointKey(r.cfg.CG, gen)
	r.out = append(r.out, core.Alert{Code: core.AlertCorruptCheckpoint, Reason: fmt.Sprintf("loading %s: checkpoint %s rejected: %s", r.cfg.CG, key, why),
		Objects: []core.Object{{Key: key, Body: raw}}})
}

// walk looks at every checkpoint that has arrived, in order, and asks for
// more.
func (r *Run) walk() {
	for !r.anchor && r.result == nil {
		if r.at == len(r.listed) {
			switch {
			case r.listMore && !r.listing:
				r.list()
			case r.listMore:
			case r.broken(r.at):
			default:
				r.finish(chain.New(r.cfg.Producers))
			}
			return
		}
		rd := r.reads[r.at]
		if rd == nil || rd.ck == nil && rd.why == "" {
			break
		}
		at := r.at
		delete(r.reads, at)
		r.at++
		switch gen := r.listed[at]; {
		case r.base != nil && gen > r.from:
			// It lies within a manifest already read.
		case r.base != nil && (gen < r.from || rd.why != "" || r.prev != nil && r.prev.SHA256 != rd.sum) && r.broken(at):
			return
		case rd.why != "":
			r.drop()
		default:
			r.step(rd)
		}
	}
	for !r.anchor && r.result == nil && r.asked < min(len(r.listed), r.at+r.cfg.ReadAhead) {
		r.reads[r.asked] = &read{}
		r.issue(op{kind: opCheckpoint, at: r.asked})
		r.asked++
	}
}

// broken goes back, now that the walk cannot go on at checkpoint at, to the
// first one that its last manifest had it pass over. It returns false if
// there is none. The walk always gets further down the listing that way.
func (r *Run) broken(at int) bool {
	if r.base == nil {
		return false
	}
	last := slices.Index(r.listed, r.chain[len(r.chain)-1].Gen)
	if last+1 >= at {
		return false
	}
	r.rewind(last + 1)
	r.walk()
	return true
}

func (r *Run) drop() {
	r.base, r.chain, r.commits, r.prev, r.need, r.from = nil, nil, nil, nil, nil, 0
}

// step continues the walk with the next older checkpoint, or starts it
// there if the newer ones do not reach back to it.
func (r *Run) step(rd *read) {
	ck := rd.ck
	if r.base != nil && (ck.Gen < r.from || r.prev != nil && r.prev.SHA256 != rd.sum) {
		r.drop()
	}
	if r.base == nil {
		r.base, r.need = rd, map[format.PartitionRef]uint64{}
		for i := range ck.Partitions {
			r.need[ck.Partitions[i].Ref()] = ck.Partitions[i].Next
		}
	}
	r.chain = append(r.chain, Link{Gen: ck.Gen, Checkpoint: ck})
	if !r.covered() && !r.absorb(ck) {
		r.drop()
		return
	}
	r.from, r.prev = ck.Manifest.From, ck.Prev
	if r.covered() {
		r.anchor, r.tries = true, 0
		r.issue(op{kind: opRecord})
	}
}

// absorb adds a manifest to the walk. Its entries must end where the ones
// after it begin.
func (r *Run) absorb(ck *format.Checkpoint) bool {
	if r.cfg.Timed && !ck.Timed() {
		return false
	}
	for _, c := range slices.Backward(ck.Manifest.Commits) {
		for i := range c.Entries {
			e := &c.Entries[i]
			if need, ok := r.need[e.Ref()]; !ok || need != e.Offsets.Last+1 {
				return false
			}
			r.need[e.Ref()] = e.Offsets.First
		}
	}
	r.commits = append(r.commits, ck.Manifest.Commits)
	return true
}

func (r *Run) covered() bool {
	ps := r.base.ck.Partitions
	return !slices.ContainsFunc(ps, func(p format.CheckpointPartition) bool { return r.need[p.Ref()] > p.LogStart })
}

func (r *Run) recordResult(res core.StoreResult) {
	ck := r.base.ck
	why := fmt.Sprintf("record %d does not exist", ck.Gen)
	var st *chain.State
	if res.Outcome == store.NotFound && r.cfg.Stride.Milestone(ck.Gen) != 0 && r.again() {
		return
	}
	if res.Outcome == store.OK {
		err := recovery.Matches(ck, res.Body)
		if err == nil {
			st, err = chain.FromCheckpoint(ck, r.cfg.Producers)
		}
		if err == nil {
			r.finish(st)
			return
		}
		why = err.Error()
	}
	r.alert(ck.Gen, r.base.raw, why)
	r.rewind(slices.Index(r.listed, ck.Gen) + 1)
	r.walk()
}

func (r *Run) finish(st *chain.State) {
	res := &Result{Code: core.OK, State: st, Chain: r.chain, Listed: r.listed}
	for _, cs := range slices.Backward(r.commits) {
		res.Commits = append(res.Commits, cs...)
	}
	r.result = res
}

func (r *Run) fail(code core.AlertCode, why string) {
	r.result = &Result{Code: core.Unavailable, Reason: why}
	r.out = append(r.out, core.Alert{Code: code, Reason: "loading " + r.cfg.CG + ": " + why})
}
