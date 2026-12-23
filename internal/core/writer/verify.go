package writer

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// MaxRereads bounds how often a head that reads differently twice sends
// the writer back to recovery before it halts.
const MaxRereads = 8

// linkable reports whether the next record may link to the head. A head
// this writer read rather than wrote is read again first: a bit flipped
// on the read it came from would otherwise be sealed into the chain by
// the next record's prev hash, where no later link can catch it.
func (w *Writer) linkable() bool {
	if w.headOK || w.st.Head() == 0 {
		return true
	}
	if !w.verifyOut {
		w.verifyOut = true
		gen := w.st.Head()
		id := w.ids.Next()
		w.ops[id] = op{kind: opVerify, gen: gen}
		w.emit(core.StoreGet{ID: id, Key: format.LogKey(w.cfg.CG, gen)})
	}
	return false
}

func (w *Writer) verified(gen uint64, r core.StoreResult) {
	w.verifyOut = false
	if gen != w.st.Head() || w.headOK || w.phase == halted {
		w.resume()
		return
	}
	key := format.LogKey(w.cfg.CG, gen)
	switch {
	case r.Outcome == store.OK && format.SumSHA256(r.Body) == w.st.HeadHash():
		w.headOK, w.verifyTries, w.rereads = true, 0, 0
		w.resume()
	case r.Outcome == store.OK:
		w.rereads++
		if w.rereads > MaxRereads {
			w.stop(core.AlertCorruptChain, fmt.Sprintf("record %d reads differently every time", gen), core.Object{Key: key, Body: r.Body})
			return
		}
		w.startOver("the head read differently twice")
	case r.Outcome.Retryable():
		d := w.cfg.RetryBase << min(w.verifyTries, 20)
		if d <= 0 || d > w.cfg.RetryMax {
			d = w.cfg.RetryMax
		}
		w.verifyTries++
		w.verifyOut = true
		id := w.ids.Next()
		w.ops[id] = op{kind: opVerify, gen: gen}
		w.emit(core.SetTimer{ID: id, After: d/2 + time.Duration(w.env.Rand().Int64N(int64(d/2)+1))})
	case r.Outcome == store.NotFound && w.cfg.Stride.Milestone(gen) != 0 && w.rereads < MaxRereads:
		w.rereads++
		w.outrun(fmt.Sprintf("record %d was pruned", gen))
	case r.Outcome == store.NotFound:
		w.stop(core.AlertReadAfterWrite, fmt.Sprintf("record %d was read, then answered 404 (C2)", gen))
	default:
		w.stop(core.RefusedBy(r.Outcome), fmt.Sprintf("reading record %d again: %v", gen, r.Outcome))
	}
}

// resume sends what waited for the head to be verified.
func (w *Writer) resume() {
	if f := w.inflight; f != nil && f.parked && w.linkable() {
		f.parked = false
		w.startDeadline(f)
		w.issue(opCommitPut, f)
	}
	w.tryCommit()
}

// startOver recovers the chain from its newest checkpoint, or its start:
// what this writer holds is damaged or too old to go on from.
func (w *Writer) startOver(why string) {
	if f := w.inflight; f != nil && f.parked {
		w.inflight = nil
		w.answerTrims(f.trims, core.Unavailable, why)
	}
	w.answerHandoffs(OwnershipResult{Code: core.Unavailable, Owner: w.cfg.Agent, Epoch: w.st.Epoch(), Reason: why})
	w.phase, w.why, w.opening = recovering, why, true
	w.recover(nil)
}

// outrun starts over on a chain that went on so far without this writer that
// it was pruned meanwhile. What is queued was meant for a slot long taken.
func (w *Writer) outrun(why string) {
	w.why = why
	w.failQueued(core.Unavailable)
	w.startOver(why)
}

// checkDoubts confirms the refusals the producer table gives. They rest on
// this writer's view, which a takeover may have passed: a client that
// moved its sequence on at the new owner must hear NOT_OWNER here, never
// OUT_OF_ORDER_SEQUENCE. So the slot past the head is read first, after
// they arrived. A writer that leaves serving answers them as produces.
func (w *Writer) checkDoubts() {
	if w.phase != serving && w.phase != bootstrapping {
		ds := slices.Concat(w.covered, w.doubts)
		w.covered, w.doubts, w.doubtOut = nil, nil, 0
		for _, d := range ds {
			w.produce(d.from, d.req)
		}
		return
	}
	if w.phase != serving || w.doubtOut != 0 || len(w.doubts) == 0 || w.inflight != nil {
		return
	}
	gen := w.st.Head() + 1
	w.doubtOut = w.ids.Next()
	w.ops[w.doubtOut] = op{kind: opDoubt, gen: gen}
	w.covered, w.doubts = w.doubts, nil
	w.emit(core.StoreGet{ID: w.doubtOut, Key: format.LogKey(w.cfg.CG, gen)})
}

func (w *Writer) doubted(id, gen uint64, r core.StoreResult) {
	if id != w.doubtOut {
		return
	}
	covered := w.covered
	w.covered, w.doubtOut = nil, 0
	switch {
	case w.phase != serving || gen != w.st.Head()+1:
		w.doubts = append(covered, w.doubts...)
	case r.Outcome == store.NotFound:
		w.mark()
		for _, d := range covered {
			w.reply(d.from, verdictResult(d.d))
		}
	case r.Outcome == store.OK && w.inflight != nil:
		// Our commit, or one it will lose to: its resolution decides.
		w.doubts = append(covered, w.doubts...)
	case r.Outcome == store.OK:
		w.doubts = append(covered, w.doubts...)
		w.stranger(gen, r.Body)
	default:
		for _, d := range covered {
			w.reply(d.from, Result{Code: core.Unavailable, Reason: fmt.Sprintf("confirming producer state: %v", r.Outcome)})
		}
	}
}
