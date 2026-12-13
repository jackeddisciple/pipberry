package writer

import (
	"fmt"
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
		w.reread()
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

// reread recovers the chain from the start: one of the two reads of the
// head was damaged and only the chain can say which.
func (w *Writer) reread() {
	if f := w.inflight; f != nil && f.parked {
		w.inflight = nil
	}
	w.answerHandoffs(OwnershipResult{Code: core.Unavailable, Owner: w.cfg.Agent, Epoch: w.st.Epoch(), Reason: "the head read differently twice"})
	w.phase, w.why, w.opening = recovering, "the head read differently twice", true
	w.recover(nil)
}
