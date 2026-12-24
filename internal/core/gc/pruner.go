package gc

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	// DefaultGroups is how many logs are pruned at once.
	DefaultGroups = 4
	// maxRestarts is how often a log is looked at again.
	maxRestarts = 3
)

// Prune asks for one run over the logs of a cluster that allows it. The
// reply is a PruneReport.
type Prune struct {
	// DryRun checks and decides everything and deletes nothing.
	DryRun bool
}

// PruneReport is what a run found below the third newest checkpoints.
type PruneReport struct {
	Code   core.Code `json:"-"`
	Reason string    `json:"reason,omitempty"`
	DryRun bool      `json:"dry_run"`
	Groups uint64    `json:"groups"`
	// Kept logs had records to prune and something about them was off.
	Kept uint64 `json:"kept"`
	// Records and Checkpoints are what nobody needs any more. Deleted and
	// Failed say how the deletes went.
	Records     uint64   `json:"records"`
	Checkpoints uint64   `json:"checkpoints"`
	Deleted     uint64   `json:"deleted"`
	Failed      uint64   `json:"failed"`
	Requests    Requests `json:"requests"`
}

// Pruned is told to the host for each log with something to prune.
type Pruned struct {
	CG string
	// Below is the first generation that stays along with all after it.
	Below                uint64
	Records, Checkpoints uint64
	DryRun               bool
	Failed               uint64
	// Kept is why nothing was deleted, if so.
	Kept string
}

type pruneRun struct {
	from    core.ClientRef
	req     Prune
	after   string
	listing bool
	listed  bool
	logs    []*log
	rep     PruneReport
}

type pruneKind uint8

const (
	askGroups pruneKind = iota + 1
	askCheckpoints
	askRecords
	askRules
	askRecord
	askHeld // a checkpoint
	askDelete
	askStall
)

type pruneOp struct {
	kind  pruneKind
	l     *log
	round int
	gen   uint64
	key   string
	tries int
	retry bool
}

// Pruner deletes the records and checkpoints of a log that nobody needs any
// more: those below the third newest checkpoint, but for genesis, epoch
// changes and milestones. It does so only after it has replayed the log
// through all three and found every live offset from each of them. A log with
// live data in its records is pruned as of the three checkpoints after the
// oldest of those. Any number may run at once.
type Pruner struct {
	cfg Config
	ids core.IDs
	ops map[uint64]pruneOp
	env env.Env
	out []core.Effect
	run *pruneRun
}

func NewPruner(cfg Config) (*Pruner, error) {
	err := format.ValidateID(cfg.Cluster)
	if err == nil && cfg.Stride == 0 {
		err = errors.New("the cluster does not allow pruning")
	}
	if err = errors.Join(err, cfg.Stride.Validate()); err != nil {
		return nil, fmt.Errorf("prune: %w", err)
	}
	return &Pruner{cfg: cfg.withDefaults()}, nil
}

func (p *Pruner) Handle(ev core.Event, e env.Env) []core.Effect {
	p.env = e
	switch ev := ev.(type) {
	case core.Request:
		p.request(ev)
	case core.StoreResult:
		p.storeResult(ev)
	case core.TimerFired:
		p.timer(ev)
	case core.Start:
	}
	p.pump()
	out := p.out
	p.env, p.out = nil, nil
	return out
}

func (p *Pruner) request(ev core.Request) {
	req, ok := ev.Body.(Prune)
	switch {
	case !ok:
		p.out = append(p.out, core.Reply{To: ev.From, Body: PruneReport{Code: core.InvalidRequest, Reason: fmt.Sprintf("prune: bad request %+v", ev.Body)}})
	case p.run != nil:
		p.out = append(p.out, core.Reply{To: ev.From, Body: PruneReport{Code: core.Unavailable, Reason: "prune: a run is under way"}})
	default:
		p.ops = map[uint64]pruneOp{}
		p.run = &pruneRun{from: ev.From, req: req, rep: PruneReport{DryRun: req.DryRun}}
	}
}

func (p *Pruner) end(code core.Code, why string) {
	p.run.rep.Code, p.run.rep.Reason = code, why
	p.out = append(p.out, core.Reply{To: p.run.from, Body: p.run.rep})
	p.run, p.ops = nil, nil
}

func (p *Pruner) emit(effects ...core.Effect) {
	for _, eff := range effects {
		p.run.rep.Requests.count(eff)
	}
	p.out = append(p.out, effects...)
}

func (p *Pruner) alert(code core.AlertCode, l *log, why string) {
	p.emit(core.Alert{Code: code, Reason: "prune: " + l.cg + ": " + why})
}

// pump finds the next logs, keeps those at hand busy and ends the run after
// the last.
func (p *Pruner) pump() {
	if p.run == nil {
		return
	}
	for _, l := range slices.Clone(p.run.logs) {
		p.feed(l)
	}
	r := p.run
	switch {
	case !r.listed && !r.listing && len(r.logs) < DefaultGroups:
		r.listing = true
		p.issue(pruneOp{kind: askGroups})
	case r.listed && len(r.logs) == 0:
		p.end(core.OK, "")
	}
}

func (p *Pruner) issue(o pruneOp) {
	if o.l != nil {
		o.round = o.l.round
		o.l.out++
	}
	id := p.ids.Next()
	p.ops[id] = o
	switch o.kind {
	case askGroups:
		// One key per group: the listing goes on after all others of it.
		p.emit(core.StoreList{ID: id, Prefix: "cg/", StartAfter: p.run.after, Max: 1})
	case askCheckpoints, askRecords:
		p.emit(core.StoreList{ID: id, Prefix: o.key, StartAfter: o.l.after, Max: p.cfg.ListPage})
	case askDelete:
		p.emit(core.StoreDelete{ID: id, Key: o.key})
	case askStall:
		o.l.out--
		p.emit(core.SetTimer{ID: id, After: p.cfg.Stall})
	default:
		p.emit(core.StoreGet{ID: id, Key: o.key})
	}
}

func (p *Pruner) timer(ev core.TimerFired) {
	o, ok := p.ops[ev.ID]
	if !ok {
		p.walkEvent(ev.ID, ev)
		return
	}
	delete(p.ops, ev.ID)
	switch {
	case o.l != nil && (o.l.done || o.round != o.l.round && o.kind != askStall):
	case o.kind != askStall:
		o.retry = false
		if o.l != nil {
			o.l.out--
		}
		p.issue(o)
	case !o.l.moved:
		p.keep(o.l, fmt.Sprintf("no answer for %v", p.cfg.Stall))
	default:
		o.l.moved = false
		p.issue(o)
	}
}

func (p *Pruner) storeResult(res core.StoreResult) {
	o, ok := p.ops[res.ID]
	switch {
	case ok && !o.retry:
		delete(p.ops, res.ID)
	case ok || p.walker(res.ID) == nil:
		return
	}
	switch {
	case res.Outcome == store.Exhausted:
		p.end(core.Unavailable, "prune: the request budget is used up")
		return
	case !ok:
		p.walkEvent(res.ID, res)
		return
	case o.l != nil && (o.l.done || o.round != o.l.round):
		return
	case res.Outcome.Retryable() && o.tries+1 < p.cfg.Tries:
		id := p.ids.Next()
		p.emit(core.SetTimer{ID: id, After: p.cfg.backoff(o.tries, p.env)})
		o.tries++
		o.retry = true
		p.ops[id] = o
		return
	}
	if o.l == nil {
		p.group(res)
		return
	}
	o.l.out--
	o.l.moved = true
	p.logResult(o.l, o, res)
}

// group takes the next group from the listing of cg/.
func (p *Pruner) group(res core.StoreResult) {
	r := p.run
	r.listing = false
	if res.Outcome != store.OK {
		p.end(core.Unavailable, fmt.Sprintf("prune: listing groups: %v", res.Outcome))
		return
	}
	if len(res.Keys) == 0 {
		r.listed = true
		return
	}
	cg, _, _ := strings.Cut(strings.TrimPrefix(res.Keys[0], "cg/"), "/")
	r.after = "cg/" + cg + "/\U0010FFFF"
	if format.ValidateID(cg) != nil {
		return
	}
	r.rep.Groups++
	l := &log{cg: cg, rules: p.cfg.Producers}
	r.logs = append(r.logs, l)
	p.issue(pruneOp{kind: askStall, l: l})
	p.look(l)
}

func (p *Pruner) walker(id uint64) *log {
	if p.run != nil {
		for _, l := range p.run.logs {
			if l.walk != nil && l.walk.Owns(id) {
				return l
			}
		}
	}
	return nil
}

func (p *Pruner) walkEvent(id uint64, ev core.Event) {
	l := p.walker(id)
	if l == nil {
		return
	}
	if res, ok := ev.(core.StoreResult); ok && !res.Outcome.Retryable() {
		l.moved = true
	}
	p.emit(l.walk.Handle(ev, p.env)...)
	p.walked(l)
}

// finish ends the work on a log and says what came of it.
func (p *Pruner) finish(l *log) {
	r := p.run
	r.rep.Records += l.records
	r.rep.Checkpoints += l.checkpoints
	if l.records+l.checkpoints > 0 {
		p.emit(core.Tell{Body: Pruned{CG: l.cg, Below: l.floor, Records: l.records, Checkpoints: l.checkpoints, DryRun: r.req.DryRun, Failed: l.failed}})
	}
	p.drop(l)
}

// keep leaves a log as it is.
func (p *Pruner) keep(l *log, why string) {
	p.run.rep.Kept++
	p.emit(core.Tell{Body: Pruned{CG: l.cg, Below: l.floor, DryRun: p.run.req.DryRun, Kept: why}})
	p.drop(l)
}

func (p *Pruner) drop(l *log) {
	l.done = true
	p.run.logs = slices.DeleteFunc(p.run.logs, func(x *log) bool { return x == l })
}

// again looks at a log from the start: something listed is gone, which
// another run may have pruned, or what was read does not fit together. It
// returns false if that was tried enough.
func (p *Pruner) again(l *log) bool {
	if l.round++; l.round > maxRestarts+l.cuts {
		return false
	}
	p.restart(l, log{})
	return true
}

// restart looks at a log from the start with what is in as.
func (p *Pruner) restart(l *log, as log) {
	as.cg, as.rules, as.round, as.lost, as.cut, as.cuts, as.moved = l.cg, p.cfg.Producers, l.round, l.lost, l.cut, l.cuts, true
	*l = as
	p.look(l)
}

func (p *Pruner) loadWalk(l *log) {
	var effects []core.Effect
	l.walk, effects = manifest.Start(manifest.Config{
		Cluster: p.cfg.Cluster, CG: l.cg, ListPage: p.cfg.ListPage, RetryBase: p.cfg.RetryBase, RetryMax: p.cfg.RetryMax,
		Producers: l.rules, Below: l.anchor + 1, Stride: p.cfg.Stride,
	}, &p.ids, p.env)
	p.emit(effects...)
}

func (p *Pruner) rulesResult(l *log, res core.StoreResult) {
	switch res.Outcome {
	case store.OK:
		rev, err := format.DecodeTopicRevision(res.Body)
		if err != nil {
			p.keep(l, fmt.Sprintf("its topic: %v", err))
			return
		}
		l.rules = producer.Config{Window: int(rev.Producers.Window), ExpiryMs: rev.Producers.ExpiryMs}
	case store.NotFound:
	default:
		p.keep(l, fmt.Sprintf("reading its topic: %v", res.Outcome))
		return
	}
	p.loadWalk(l)
}

func (c Config) backoff(tries int, e env.Env) time.Duration {
	d := c.RetryBase << min(tries, 20)
	if d <= 0 || d > c.RetryMax {
		d = c.RetryMax
	}
	return d/2 + time.Duration(e.Rand().Int64N(int64(d/2)+1))
}
