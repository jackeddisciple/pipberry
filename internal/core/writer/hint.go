package writer

import (
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// hintState keeps hint.json near the head for the next recovery. The hint
// is advisory (ADR-013): a write that fails is dropped until the next
// interval, and nothing waits for one.
type hintState struct {
	// etag is the stored hint's, empty when it is unknown or absent.
	etag string
	// gen is the head the stored hint names, as far as this writer knows.
	gen     uint64
	due     bool
	timer   uint64
	out     *hintWrite
	retried bool
}

type hintWrite struct {
	gen uint64
	raw []byte
}

func (w *Writer) maybeHint() {
	if w.phase != serving || w.hint.out != nil || (w.cfg.HintEvery == 0 && w.cfg.HintInterval <= 0) {
		return
	}
	head := w.st.Head()
	if head <= w.hint.gen {
		return
	}
	if w.cfg.HintInterval > 0 && w.hint.timer == 0 && !w.hint.due {
		w.hint.timer = w.ids.Next()
		w.ops[w.hint.timer] = op{kind: opHintTick}
		w.emit(core.SetTimer{ID: w.hint.timer, After: w.cfg.HintInterval})
	}
	if !w.hint.due && (w.cfg.HintEvery == 0 || head-w.hint.gen < w.cfg.HintEvery) {
		return
	}
	raw, err := format.EncodeHint(&format.Hint{
		Format: format.HintFormat, Cluster: w.cfg.Cluster, CG: w.cfg.CG, HeadAtLeast: head,
		LatestCkpt: w.ckGen(), Epoch: w.st.Epoch(), Owner: w.cfg.Agent, UpdatedMs: w.nowMs(),
	})
	if err != nil {
		w.hint.gen, w.hint.due = head, false
		return
	}
	w.hint.out, w.hint.due, w.hint.retried = &hintWrite{gen: head, raw: raw}, false, false
	w.hintPut()
}

func (w *Writer) hintPut() {
	if w.env.Buggify(env.SiteHintFail) {
		w.hint.etag, w.hint.gen, w.hint.out = "", w.hint.out.gen, nil
		return
	}
	cond := store.IfAbsent()
	if w.hint.etag != "" {
		cond = store.IfMatch(w.hint.etag)
	}
	id := w.ids.Next()
	w.ops[id] = op{kind: opHintPut}
	w.emit(core.StorePut{ID: id, Key: format.HintKey(w.cfg.CG), Body: w.hint.out.raw, Cond: cond, SHA256: format.SumSHA256(w.hint.out.raw)})
}

func (w *Writer) hintTick(id uint64) {
	if id == w.hint.timer {
		w.hint.timer, w.hint.due = 0, true
	}
}

// hintResult settles a hint write. A 412 means the hint changed under us:
// it is read once, and replaced only if it names an older head.
func (w *Writer) hintResult(o op, r core.StoreResult) {
	h := w.hint.out
	if h == nil {
		return
	}
	switch {
	case o.kind == opHintPut && r.Outcome == store.OK:
		w.hint.etag, w.hint.gen, w.hint.out = r.ETag, h.gen, nil
	case o.kind == opHintPut && r.Outcome == store.PreconditionFailed && !w.hint.retried:
		w.hint.retried = true
		id := w.ids.Next()
		w.ops[id] = op{kind: opHintRead}
		w.emit(core.StoreGet{ID: id, Key: format.HintKey(w.cfg.CG)})
	case o.kind == opHintRead && r.Outcome == store.OK:
		w.hint.etag = r.ETag
		if other, err := format.DecodeHint(r.Body); err == nil && other.Cluster == w.cfg.Cluster && other.CG == w.cfg.CG && other.HeadAtLeast >= h.gen {
			w.hint.gen, w.hint.out = other.HeadAtLeast, nil
			return
		}
		w.hintPut()
	case o.kind == opHintRead && r.Outcome == store.NotFound:
		w.hint.etag = ""
		w.hintPut()
	default:
		// Advisory: drop it, and learn the ETag again next time.
		w.hint.etag, w.hint.gen, w.hint.out = "", h.gen, nil
	}
}
