package writer

import (
	"bytes"
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// ckState is the owner's checkpointing. A checkpoint is derived from the
// chain, so writing one never blocks or changes a commit: it is created if
// absent, retried with the same bytes, and given up when refused.
type ckState struct {
	delta chain.Delta
	// last is the newest checkpoint known to be stored; tried is the
	// newest attempted, so a refusal waits for the next interval.
	last  *recovery.CheckpointRef
	tried uint64
	// other is the newest record that another agent may have written since
	// last was. Whoever had the group then wrote checkpoints too, and in a
	// cluster that prunes last may be gone.
	other uint64
	due   bool
	timer uint64
	out   *ckWrite
}

type ckWrite struct {
	gen   uint64
	key   string
	raw   []byte
	sum   format.Hash
	tries int
	// damaged counts the unreadable answers for a checkpoint to link to.
	damaged int
}

// maxDamaged is how often such a checkpoint is read, as its bytes may have
// been damaged on the way, before the next one links to an older one.
const maxDamaged = 3

// saw takes a record of another agent.
func (k *ckState) saw(c *format.Commit) {
	k.delta.Add(c)
	k.other = max(k.other, c.Gen)
}

func (w *Writer) ckGen() uint64 {
	if w.ck.last == nil {
		return 0
	}
	return w.ck.last.Gen
}

// ckptRecovered takes the checkpoint and the appends a recovery run found.
func (w *Writer) ckptRecovered(res *recovery.Result, cold bool) {
	if !cold {
		w.ck.delta.Extend(res.Delta)
		if head := res.State.Head(); head > w.st.Head() {
			w.ck.other = max(w.ck.other, head)
		}
		return
	}
	w.ck.other = res.State.Head()
	w.ck.delta = res.Delta.Clone()
	w.ck.last = res.Checkpoint
	w.ck.tried = w.ckGen()
	w.hint.etag, w.hint.gen = res.HintETag, res.Report.HintHead
}

func (w *Writer) maybeCheckpoint() {
	if !w.headOK || w.ck.out != nil || (w.phase != serving && w.phase != takingOver) {
		return
	}
	head := w.st.Head()
	since := max(w.ckGen(), w.ck.tried)
	if head <= since {
		return
	}
	// A checkpoint is derived from the chain alone, so buggify may write
	// one at any head, even mid-takeover.
	if w.env.Buggify(env.SiteCkptNow) {
		w.writeCheckpoint()
		return
	}
	if w.phase != serving {
		return
	}
	if w.cfg.CheckpointInterval > 0 && w.ck.timer == 0 && !w.ck.due {
		w.ck.timer = w.ids.Next()
		w.ops[w.ck.timer] = op{kind: opCkptTick}
		w.emit(core.SetTimer{ID: w.ck.timer, After: w.cfg.CheckpointInterval})
	}
	if w.ck.due || (w.cfg.CheckpointEvery > 0 && head-since >= w.cfg.CheckpointEvery) {
		w.writeCheckpoint()
	}
}

func (w *Writer) writeCheckpoint() {
	gen := w.st.Head()
	if w.cfg.Stride != 0 && w.ckGen() < w.ck.other {
		w.ck.out, w.ck.tried, w.ck.due = &ckWrite{gen: gen}, gen, false
		w.ckIssue(opCkptNewest, w.ck.out)
		return
	}
	d := &w.ck.delta
	if d.Through != gen {
		// A record reached the state without passing the delta: the
		// manifest restarts here.
		*d = chain.NewDelta(gen)
	}
	if d.From >= gen {
		return
	}
	var prev *format.PrevLink
	if l := w.ck.last; l != nil && l.Gen == d.From {
		prev = &format.PrevLink{Gen: l.Gen, SHA256: l.SHA256}
	}
	ck := w.st.Checkpoint(d.Manifest(gen), prev)
	if env.Planted(w.env, env.PlantCheckpointSkipsProducers) {
		for i := range ck.Partitions {
			ck.Partitions[i].Producers = nil
		}
	}
	raw, err := format.EncodeCheckpoint(ck)
	if err != nil {
		w.ck.tried, w.ck.due = gen, false
		w.alarm(core.AlertImpossible, fmt.Sprintf("bug: own checkpoint at %d is invalid: %v", gen, err))
		return
	}
	c := &ckWrite{gen: gen, key: format.CheckpointKey(w.cfg.CG, gen), raw: raw, sum: format.SumSHA256(raw)}
	w.ck.out, w.ck.tried, w.ck.due = c, gen, false
	w.ckIssue(opCkptPut, c)
}

func (w *Writer) ckIssue(kind opKind, c *ckWrite) {
	id := w.ids.Next()
	w.ops[id] = op{kind: kind, ck: c}
	switch kind {
	case opCkptPut:
		w.emit(core.StorePut{ID: id, Key: c.key, Body: c.raw, Cond: store.IfAbsent(), SHA256: c.sum})
	case opCkptNewest:
		w.emit(core.StoreList{ID: id, Prefix: "cg/" + w.cfg.CG + "/ckpt/", StartAfter: c.key, Max: 1})
	case opCkptGone:
		w.emit(core.StoreList{ID: id, Prefix: "cg/" + w.cfg.CG + "/ckpt/", Max: format.PruneKeep})
	default:
		w.emit(core.StoreGet{ID: id, Key: c.key})
	}
}

// newest takes the next older key of a listing that starts at the newest
// checkpoint. One older than the records this writer has seen is no use.
func (w *Writer) newest(c *ckWrite, keys []string) {
	if len(keys) == 0 {
		w.rebase(c, nil)
		return
	}
	c.key, c.damaged = keys[0], 0
	switch _, gen, err := format.ParseCheckpointKey(c.key); {
	case err != nil || gen > w.st.Head():
		w.ckIssue(opCkptNewest, c)
	case w.ck.last != nil && w.ck.last.Gen == gen:
		w.rebase(c, w.ck.last)
	case gen < w.ck.delta.From:
		w.rebase(c, nil)
	default:
		w.ckIssue(opCkptBase, c)
	}
}

func (w *Writer) baseRead(c *ckWrite, r core.StoreResult) {
	ck, err := format.DecodeCheckpoint(r.Body)
	if r.Outcome != store.OK || err != nil || ck.Cluster != w.cfg.Cluster || ck.CG != w.cfg.CG || format.CheckpointKey(ck.CG, ck.Gen) != c.key {
		kind := opCkptNewest
		if c.damaged++; r.Outcome == store.OK && c.damaged < maxDamaged {
			kind = opCkptBase
		}
		w.ckIssue(kind, c)
		return
	}
	w.rebase(c, &recovery.CheckpointRef{Key: c.key, Gen: ck.Gen, SHA256: format.SumSHA256(r.Body)})
}

// rebase has the next checkpoint go on from the newest one that is stored.
func (w *Writer) rebase(c *ckWrite, to *recovery.CheckpointRef) {
	w.ck.out, w.ck.last = nil, to
	if w.ck.other <= c.gen {
		w.ck.other = 0
	}
	if to != nil {
		w.ck.delta.Advance(to.Gen)
	}
	if w.headOK && (w.phase == serving || w.phase == takingOver) {
		w.writeCheckpoint()
	}
}

func (w *Writer) ckptTimer(id uint64, o op) {
	switch {
	case o.kind == opCkptTick:
		if id == w.ck.timer {
			w.ck.timer, w.ck.due = 0, true
		}
	case o.retry && o.ck == w.ck.out:
		w.ckIssue(o.kind, o.ck)
	}
}

func (w *Writer) ckptResult(o op, r core.StoreResult) {
	c := o.ck
	if c != w.ck.out {
		return
	}
	switch {
	case r.Outcome == store.OK && o.kind == opCkptNewest:
		w.newest(c, r.Keys)
	case r.Outcome == store.OK && o.kind == opCkptBase, r.Outcome == store.NotFound && o.kind == opCkptBase:
		w.baseRead(c, r)
	case r.Outcome == store.OK && o.kind == opCkptGone:
		w.gone(c, r.Keys)
	case r.Outcome == store.OK && o.kind == opCkptPut:
		w.stored(c, c.sum)
	case r.Outcome == store.OK:
		w.found(c, r.Body)
	case r.Outcome == store.PreconditionFailed && o.kind == opCkptPut:
		w.ckIssue(opCkptRead, c)
	case r.Outcome.Retryable():
		d := w.cfg.RetryBase << min(c.tries, 20)
		if d <= 0 || d > w.cfg.RetryMax {
			d = w.cfg.RetryMax
		}
		c.tries++
		id := w.ids.Next()
		w.ops[id] = op{kind: o.kind, ck: c, retry: true}
		w.emit(core.SetTimer{ID: id, After: d/2 + time.Duration(w.env.Rand().Int64N(int64(d/2)+1))})
	case r.Outcome == store.NotFound && o.kind == opCkptRead && w.cfg.Stride != 0:
		w.ckIssue(opCkptGone, c)
	case r.Outcome == store.NotFound && o.kind == opCkptRead:
		w.gone(c, nil)
	case r.Outcome == store.Exhausted:
		// The group itself raises the budget alert when it matters.
		w.ck.out = nil
	default:
		w.ck.out = nil
		w.alarm(core.AlertStoreRefused, fmt.Sprintf("checkpoint %d refused: %v", c.gen, r.Outcome))
	}
}

// gone settles a 412 on a checkpoint that then reads 404, given the newest
// ones. Pruning may have taken it, but never one of the PruneKeep newest.
func (w *Writer) gone(c *ckWrite, keys []string) {
	w.ck.out = nil
	if len(keys) == format.PruneKeep {
		if _, oldest, err := format.ParseCheckpointKey(keys[len(keys)-1]); err == nil && oldest > c.gen {
			return
		}
	}
	w.alarm(core.AlertReadAfterWrite, fmt.Sprintf("checkpoint %d: 412 then 404 (C2)", c.gen))
}

// found settles a 412 on a checkpoint. A checkpoint is derived, so another
// writer's for the same record is as good as ours, and the next one links
// to it. Anything else there is damage nobody may overwrite: the next one
// then covers what this one would have.
func (w *Writer) found(c *ckWrite, body []byte) {
	if bytes.Equal(body, c.raw) {
		w.stored(c, c.sum)
		return
	}
	ours, _ := format.DecodeCheckpoint(c.raw)
	theirs, err := format.DecodeCheckpoint(body)
	if err == nil && theirs.Gen == ours.Gen && theirs.SHA256 == ours.SHA256 && theirs.Cluster == ours.Cluster && theirs.CG == ours.CG {
		w.stored(c, format.SumSHA256(body))
		return
	}
	if c.damaged++; c.damaged < maxDamaged {
		w.ckIssue(opCkptRead, c)
		return
	}
	w.ck.out = nil
	w.alarm(core.AlertCorruptCheckpoint, fmt.Sprintf("checkpoint %d holds other bytes that do not describe record %d", c.gen, c.gen),
		core.Object{Key: c.key, Body: body})
}

func (w *Writer) stored(c *ckWrite, sum format.Hash) {
	w.ck.out = nil
	w.ck.last = &recovery.CheckpointRef{Key: c.key, Gen: c.gen, SHA256: sum}
	w.ck.delta.Advance(c.gen)
}
