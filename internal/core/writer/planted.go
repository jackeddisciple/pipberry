package writer

import (
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// What planted bugs do instead of the right thing. Only a build tagged
// planted gets here.

// pressOn is PlantIgnoresFence: the same append again, one slot later.
func (w *Writer) pressOn(f *flush, head *chain.State) {
	c := *f.commit
	c.Gen, c.Prev = head.Head()+1, &format.PrevLink{Gen: head.Head(), SHA256: head.HeadHash()}
	raw, err := format.EncodeCommit(&c)
	if err != nil {
		w.stop(core.AlertImpossible, err.Error())
		return
	}
	f.gen, f.commit, f.raw, f.sum = c.Gen, &c, raw, format.SumSHA256(raw)
	w.issue(opCommitPut, f)
}

// recommit is PlantRecommitsOnTimeout: the slot is full, by whom nobody
// asks, so the batch goes in the next one.
func (w *Writer) recommit(f *flush) {
	if err := w.st.Apply(f.commit, f.raw); err != nil {
		w.stop(core.AlertImpossible, err.Error())
		return
	}
	w.inflight, w.headOK = nil, true
	w.ck.delta.Add(f.commit)
	w.requeue(f)
	w.trySeal()
}

// reclaim is PlantReusesOffsets: the batch that lost its slot goes back in
// line, offsets and all, for when this writer has the group again.
func (w *Writer) reclaim(f *flush, other *format.Commit, next *chain.State) {
	w.inflight, w.rec, w.claim, w.spare = nil, nil, true, nil
	w.requeue(f)
	w.mark()
	w.ck.delta.Add(other)
	w.adopt(next, false)
}

func (w *Writer) requeue(f *flush) {
	reqs := slices.Clone(f.reqs)
	if w.sealed != nil {
		reqs = append(reqs, w.sealed.reqs...)
		w.sealed = nil
	}
	w.open.reqs = append(reqs, w.open.reqs...)
	w.open.due = true
}

func (w *Writer) recommits(f *flush) bool {
	return f.kind == format.KindAppend && w.phase == serving && env.Planted(w.env, env.PlantRecommitsOnTimeout)
}

func (w *Writer) skipsDedup(d producer.Decision) bool {
	return env.Planted(w.env, env.PlantSkipsDedup) && d.Verdict == producer.Duplicate
}

func (w *Writer) skipsRecheck(d producer.Decision) bool {
	return w.skipsDedup(d) || env.Planted(w.env, env.PlantRecommitsOnTimeout) && d.Verdict == producer.Duplicate
}
