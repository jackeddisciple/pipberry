package writer

import (
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// TakeOver asks the writer to own the group: it writes an epoch change at
// the next slot unless its own epoch is already in effect. It fences a live
// owner, so it is for operators and liveness, never for routing.
type TakeOver struct{}

// OwnershipResult answers TakeOver: OK once this writer serves, NOT_OWNER
// with the winner when another agent's epoch change took the slot first,
// UNAVAILABLE when the writer halted or the outcome is still undecided.
type OwnershipResult struct {
	Code   core.Code
	Owner  string
	Epoch  uint64
	Reason string
}

// decide applies the ownership rules to the committed state.
func (w *Writer) decide() {
	d := ownership.Decide(w.st, w.cfg.Agent, w.own, w.claim)
	switch d.Action {
	case ownership.Serve:
		w.phase, w.why, w.owner, w.claim, w.takeTries = serving, "", "", false, 0
		w.answerClaimers(core.OK)
		w.release()
	case ownership.TakeOver:
		w.takeOver(d.Reason, d.Why)
	default:
		w.phase, w.why, w.owner = fenced, d.Why, d.Hint
		w.failQueued(core.NotOwner)
		w.answerClaimers(core.NotOwner)
		w.release()
	}
}

// owned records what this writer's own record, now in the chain, makes it.
func (w *Writer) owned(f *flush) {
	if f.kind == format.KindGenesis || f.kind == format.KindEpochChange {
		w.own = f.commit.Epoch
	}
}

func (w *Writer) takeOver(reason format.ChangeReason, why string) {
	if w.inflight != nil {
		w.stop(core.AlertImpossible, fmt.Sprintf("bug: takeover with slot %d in flight", w.inflight.gen))
		return
	}
	ms := w.nowMs()
	w.lastMs = ms
	c := ownership.EpochChange(w.st, w.cfg.Agent, reason, w.ulid(ms), ms)
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.stop(core.AlertImpossible, "bug: own epoch change is invalid: "+err.Error())
		return
	}
	w.phase, w.why = takingOver, fmt.Sprintf("taking over at epoch %d: %s", c.Epoch, why)
	f := &flush{kind: format.KindEpochChange, gen: c.Gen, createdMs: ms, commit: c, raw: raw, sum: format.SumSHA256(raw)}
	w.inflight = f
	w.startDeadline(f)
	w.issue(opCommitPut, f)
}

// retakeLater backs off after the owner filled the slot a takeover wanted,
// then reads the chain again and decides afresh.
func (w *Writer) retakeLater() {
	d := w.cfg.RetryBase << min(w.takeTries, 20)
	if d <= 0 || d > w.cfg.RetryMax {
		d = w.cfg.RetryMax
	}
	w.takeTries++
	id := w.ids.Next()
	w.ops[id] = op{kind: opRetake}
	w.emit(core.SetTimer{ID: id, After: d/2 + time.Duration(w.env.Rand().Int64N(int64(d/2)+1))})
}

// refresh re-reads the chain past the head to learn whether ownership
// moved. One runs at a time, and only while nothing is in flight.
func (w *Writer) refresh() {
	if w.rec != nil || w.inflight != nil || w.phase == halted {
		return
	}
	w.refreshing = true
	w.recover(w.st)
}

func (w *Writer) takeOverRequest(from core.ClientRef) {
	switch w.phase {
	case halted:
		w.emit(core.Reply{To: from, Body: w.ownership(core.Unavailable)})
	case serving:
		w.emit(core.Reply{To: from, Body: w.ownership(core.OK)})
	default:
		w.claim = true
		w.claimers = append(w.claimers, from)
		if w.phase == fenced {
			w.refresh()
		}
	}
}

func (w *Writer) ownership(code core.Code) OwnershipResult {
	r := OwnershipResult{Code: code, Owner: w.st.Owner(), Epoch: w.st.Epoch()}
	if code != core.OK {
		r.Reason = w.why
	}
	if code == core.NotOwner {
		r.Owner = w.owner
	}
	return r
}

func (w *Writer) answerClaimers(code core.Code) {
	for _, to := range w.claimers {
		w.emit(core.Reply{To: to, Body: w.ownership(code)})
	}
	w.claimers = nil
}

// release answers the produce requests held for a takeover: served now,
// or refused with what the chain says.
func (w *Writer) release() {
	hs := w.held
	w.held = nil
	for _, h := range hs {
		switch w.phase {
		case serving:
			w.produce(h.from, h.req)
		case fenced:
			w.reply(h.from, w.refusal(core.NotOwner))
		default:
			w.reply(h.from, Result{Code: core.Unavailable, Reason: w.why})
		}
	}
}
