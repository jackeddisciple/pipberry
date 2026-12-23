package writer

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// TakeOver asks the writer to own the group: it writes an epoch change at
// the next slot unless its own epoch is already in effect. It fences a live
// owner, so it is for operators and liveness, never for routing.
type TakeOver struct {
	// Spare are agents known to be alive: one that owns the group by the
	// time the chain is read keeps it, unless it sealed it.
	Spare []string
}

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
	claim := w.claim && (w.st.Sealed() || !slices.Contains(w.spare, w.st.Owner()))
	d := ownership.Decide(w.st, w.cfg.Agent, w.own, claim)
	if env.Planted(w.env, env.PlantServesUnclaimed) && !w.st.Sealed() {
		d.Action = ownership.Serve
	}
	switch d.Action {
	case ownership.Serve:
		w.phase, w.why, w.owner, w.claim, w.takeTries = serving, "", "", false, 0
		w.answerClaimers(core.OK)
		w.release()
		w.tryCommit()
	case ownership.TakeOver:
		if len(w.held) > 0 && env.Planted(w.env, env.PlantWritesBeforeEpoch) {
			w.phase, w.why = serving, ""
			w.release()
			return
		}
		w.takeOver(d.Reason, d.Why)
	default:
		w.phase, w.why, w.owner, w.claim = fenced, d.Why, d.Hint, false
		w.failQueued(core.NotOwner)
		w.answerClaimers(core.NotOwner)
		w.release()
	}
}

// owned records what this writer's own record, now in the chain, makes it.
func (w *Writer) owned(f *flush) {
	if f.kind == format.KindGenesis || f.kind == format.KindEpochChange {
		w.own, w.since = f.commit.Epoch, w.env.Now()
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
	if w.own > 0 && env.Planted(w.env, env.PlantEpochFromMemory) {
		c.Epoch, c.Change.From = w.own+1, w.own
	}
	w.phase, w.why = takingOver, fmt.Sprintf("taking over at epoch %d: %s", c.Epoch, why)
	w.control(c)
}

// control sends a record that carries no data: an epoch change or a seal.
func (w *Writer) control(c *format.Commit) {
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.stop(core.AlertImpossible, fmt.Sprintf("bug: own %s is invalid: %v", c.Kind, err))
		return
	}
	f := &flush{kind: c.Kind, gen: c.Gen, createdMs: c.CreatedMs, commit: c, raw: raw, sum: format.SumSHA256(raw)}
	w.inflight = f
	if !w.linkable() {
		f.parked = true
		return
	}
	w.send(f)
}

// send sends a control record whose link is known to be good.
func (w *Writer) send(f *flush) {
	if f.kind == format.KindEpochChange && w.env.Buggify(env.SiteSlowTakeover) {
		id := w.ids.Next()
		w.ops[id] = op{kind: opStall, f: f}
		w.emit(core.SetTimer{ID: id, After: time.Duration(1+w.env.Rand().Int64N(5000)) * time.Millisecond})
		return
	}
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
// moved. One runs at a time, and only while nothing is in flight. It
// reports whether a run is still going.
func (w *Writer) refresh() bool {
	if w.rec == nil && w.inflight == nil && w.phase != halted {
		w.recover(w.st)
	}
	return w.rec != nil
}

// tell reports a change of who owns the group, once the chain has begun. It
// goes ahead of the answers of the same step: whoever hears one of those
// finds the host informed.
func (w *Writer) tell() {
	if w.st.Head() == 0 {
		return
	}
	h := ownership.Holding{CG: w.cfg.CG, Owner: w.st.Owner(), Epoch: w.st.Epoch(), Sealed: w.st.Sealed(), Successor: w.st.Successor()}
	h.Serving = h.Owner == w.cfg.Agent && h.Epoch == w.own && !h.Sealed && w.phase != halted
	if h != w.told {
		w.told = h
		w.out = slices.Insert(w.out, 0, core.Effect(core.Tell{Body: h}))
	}
}

func (w *Writer) takeOverRequest(from core.ClientRef, t TakeOver) {
	switch w.phase {
	case halted, sealing:
		w.emit(core.Reply{To: from, Body: w.ownership(core.Unavailable)})
	case serving:
		w.emit(core.Reply{To: from, Body: w.ownership(core.OK)})
	default:
		if !w.claim || len(t.Spare) == 0 {
			w.spare = t.Spare
		}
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

// Observe tells the writer that a reader validated the chain at Epoch. A
// higher epoch than the writer's means it may have been fenced, so it
// looks at once. It is a notice and gets no reply.
type Observe struct {
	Epoch uint64
}

func (w *Writer) observe(epoch uint64) {
	if epoch <= w.st.Epoch() {
		return
	}
	switch w.phase {
	case serving:
		w.probe()
	case fenced:
		w.refresh()
	case bootstrapping, recovering, takingOver, sealing, uncertain, halted:
		// Each already writes or reads the chain, or has stopped.
	}
}

func (w *Writer) mark() { w.checked, w.seen = w.env.Now(), true }

func (w *Writer) stale(d time.Duration) bool { return !w.seen || w.env.Now()-w.checked >= d }

func (w *Writer) idle() bool {
	return w.inflight == nil && w.sealed == nil && len(w.open.reqs) == 0 && w.rec == nil
}

func (w *Writer) armProbe() {
	if w.cfg.IdleProbe <= 0 || w.probeTimer != 0 || w.phase != serving {
		return
	}
	after := w.cfg.IdleProbe
	if el := w.env.Now() - w.checked; w.seen && el < after {
		after -= el
	}
	w.probeTimer = w.ids.Next()
	w.ops[w.probeTimer] = op{kind: opIdle}
	w.emit(core.SetTimer{ID: w.probeTimer, After: after})
}

func (w *Writer) idleTick(id uint64) {
	if id != w.probeTimer {
		return
	}
	w.probeTimer = 0
	if w.stale(w.cfg.IdleProbe) {
		w.probe()
	}
}

// probe reads the slot past the head. Only an idle serving writer needs
// to: a commit in flight learns the same from its own create.
func (w *Writer) probe() {
	if w.phase != serving || !w.idle() || w.probeOut {
		return
	}
	w.probeOut = true
	gen := w.st.Head() + 1
	id := w.ids.Next()
	w.ops[id] = op{kind: opProbe, gen: gen}
	w.emit(core.StoreGet{ID: id, Key: format.LogKey(w.cfg.CG, gen)})
}

func (w *Writer) probed(gen uint64, r core.StoreResult) {
	w.probeOut = false
	if w.phase != serving || !w.idle() || gen != w.st.Head()+1 {
		return
	}
	switch r.Outcome {
	case store.NotFound:
		w.mark()
	case store.OK:
		w.stranger(gen, r.Body)
	default:
		// The next tick asks again.
	}
}

// stranger settles a record a probe found past the head of a serving
// writer. Only an epoch change by another agent can be there.
func (w *Writer) stranger(gen uint64, body []byte) {
	found := core.Object{Key: format.LogKey(w.cfg.CG, gen), Body: body}
	other, err := format.DecodeCommit(body)
	if err != nil {
		w.stop(core.AlertCorruptChain, fmt.Sprintf("slot %d holds an unreadable record: %v", gen, err), found)
		return
	}
	next := w.st.Clone()
	if err := next.Apply(other, body); err != nil || other.Kind != format.KindEpochChange {
		why := fmt.Sprintf("impossible: serving at epoch %d, slot %d holds a %s at epoch %d by %s", w.st.Epoch(), gen, other.Kind, other.Epoch, other.Writer.Agent)
		if err != nil {
			why += ": " + err.Error()
		}
		w.stop(core.AlertImpossible, why, found)
		return
	}
	w.stepDown(gen, other, next, nil)
}

// HandOff asks the owner to stop: it commits what it accepted, holds what
// comes after and seals the group for Successor, or for any agent when
// that is empty. Force skips MinDwell, for shutdown and operators.
type HandOff struct {
	Successor string
	Force     bool
}

func (w *Writer) handOffRequest(from core.ClientRef, h HandOff) {
	switch w.phase {
	case serving:
	case sealing:
		w.handoffs = append(w.handoffs, from)
		return
	case fenced:
		w.emit(core.Reply{To: from, Body: w.ownership(core.NotOwner)})
		return
	case bootstrapping, recovering, takingOver, uncertain, halted:
		w.emit(core.Reply{To: from, Body: w.ownership(core.Unavailable)})
		return
	}
	if h.Successor != "" && (h.Successor == w.cfg.Agent || format.ValidateID(h.Successor) != nil) {
		w.emit(core.Reply{To: from, Body: OwnershipResult{Code: core.InvalidRequest, Owner: w.cfg.Agent, Epoch: w.st.Epoch(), Reason: fmt.Sprintf("successor %q is not another agent", h.Successor)}})
		return
	}
	if dwelt := w.env.Now() - w.since; !h.Force && dwelt < w.cfg.MinDwell {
		w.emit(core.Reply{To: from, Body: OwnershipResult{Code: core.Unavailable, Owner: w.cfg.Agent, Epoch: w.st.Epoch(), Reason: fmt.Sprintf("owner for %v of the %v minimum", dwelt, w.cfg.MinDwell)}})
		return
	}
	w.phase, w.successor = sealing, h.Successor
	w.why = "handing off to any agent"
	if h.Successor != "" {
		w.why = "handing off to " + h.Successor
	}
	w.handoffs = append(w.handoffs, from)
	w.open.due = true
	w.trySeal()
}

// sealIfDrained writes the seal once everything accepted before the
// handoff is committed or answered.
func (w *Writer) sealIfDrained() {
	if w.phase != sealing || w.inflight != nil || w.sealed != nil || len(w.open.reqs) > 0 {
		return
	}
	ms := w.nowMs()
	w.lastMs = ms
	w.control(ownership.Seal(w.st, w.cfg.Agent, w.successor, w.ulid(ms), ms))
}

func (w *Writer) answerHandoffs(r OwnershipResult) {
	for _, to := range w.handoffs {
		w.emit(core.Reply{To: to, Body: r})
	}
	w.handoffs = nil
}
