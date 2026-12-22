package writer

import (
	"fmt"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Trim asks the owner to drop a partition's records below Before: all it
// has, when that is past the end of the log. The log start never goes back.
type Trim struct {
	Topic     string
	Partition uint32
	Before    uint64
}

// TrimResult answers a Trim. LogStart is set with OK, Owner with NOT_OWNER.
type TrimResult struct {
	Code     core.Code
	LogStart uint64
	Owner    string
	Reason   string
}

type trim struct {
	from   core.ClientRef
	ref    format.PartitionRef
	before uint64
}

func (w *Writer) trimRequest(from core.ClientRef, b Trim) {
	t := trim{from: from, ref: format.PartitionRef{Topic: b.Topic, Partition: b.Partition}, before: b.Before}
	if _, ok := w.st.Partition(t.ref); !ok && w.phase == serving {
		w.emit(core.Reply{To: from, Body: TrimResult{Code: core.TopicNotFound, Reason: fmt.Sprintf("%s/%d is not in group %s", b.Topic, b.Partition, w.cfg.CG)}})
		return
	}
	w.trims = append(w.trims, t)
}

// tryTrim commits the trims that wait as one record. It needs an empty
// pipeline, as a batch uploaded ahead names the slot it would take, so no
// batch is sealed while one waits.
func (w *Writer) tryTrim() {
	if len(w.trims) == 0 {
		return
	}
	if w.phase != serving {
		ts := w.trims
		w.trims = nil
		code := core.Unavailable
		if w.phase == fenced {
			code = core.NotOwner
		}
		w.answerTrims(ts, code, w.why)
		return
	}
	if w.inflight != nil || w.sealed != nil {
		return
	}
	ts := w.trims
	w.trims = nil
	starts := map[format.PartitionRef]uint64{}
	for _, t := range ts {
		p, _ := w.st.Partition(t.ref)
		start := t.before
		if !env.Planted(w.env, env.PlantTrimsPastEnd) {
			start = min(start, p.Next)
		}
		if start > max(p.LogStart, starts[t.ref]) {
			starts[t.ref] = start
		}
	}
	if len(starts) == 0 {
		w.checkTrims(ts)
		w.trySeal()
		return
	}
	ms := w.nowMs()
	w.lastMs = ms
	c := &format.Commit{
		Format: format.CommitFormat, Cluster: w.cfg.Cluster, CG: w.cfg.CG, Gen: w.st.Head() + 1, Kind: format.KindTrim, Epoch: w.st.Epoch(),
		Writer:    format.Writer{Agent: w.cfg.Agent, Attempt: w.ulid(ms)},
		Prev:      &format.PrevLink{Gen: w.st.Head(), SHA256: w.st.HeadHash()},
		CreatedMs: ms,
	}
	for _, ref := range w.st.Partitions() {
		if start, ok := starts[ref]; ok {
			c.Trims = append(c.Trims, format.Trim{Topic: ref.Topic, Partition: ref.Partition, LogStart: start})
		}
	}
	w.control(c)
	if f := w.inflight; f != nil {
		f.trims = ts
	}
	w.trySeal()
}

// checkTrims confirms trims that leave nothing to do, as checkDoubts does
// refusals: an owner that was replaced knows neither what the log holds now
// nor where it starts.
func (w *Writer) checkTrims(ts []trim) {
	gen := w.st.Head() + 1
	id := w.ids.Next()
	w.ops[id] = op{kind: opTrimCheck, gen: gen, trims: ts, own: w.own}
	w.emit(core.StoreGet{ID: id, Key: format.LogKey(w.cfg.CG, gen)})
}

func (w *Writer) trimChecked(o op, r core.StoreResult) {
	owner := w.phase == serving && w.own == o.own
	switch {
	case owner && (o.gen <= w.st.Head() || r.Outcome == store.NotFound):
		// The slot was empty after they came, or this writer filled it.
		w.answerTrims(o.trims, core.OK, "")
	case owner && r.Outcome != store.OK:
		w.answerTrims(o.trims, core.Unavailable, fmt.Sprintf("confirming the log start: %v", r.Outcome))
	default:
		w.trims = append(o.trims, w.trims...)
		if owner && w.inflight == nil {
			w.stranger(o.gen, r.Body)
		}
	}
}

func (w *Writer) answerTrims(ts []trim, code core.Code, why string) {
	for _, t := range ts {
		r := TrimResult{Code: code, Reason: why}
		switch code {
		case core.OK:
			p, _ := w.st.Partition(t.ref)
			r.LogStart = p.LogStart
		case core.NotOwner:
			r.Owner = w.owner
		default:
		}
		w.emit(core.Reply{To: t.from, Body: r})
	}
}
