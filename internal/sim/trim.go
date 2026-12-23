package sim

import (
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// TrimConfig has the operator trim partitions during the active phase,
// wherever it likes.
type TrimConfig struct {
	// Every bounds the gap between trims. Zero turns them off.
	Every [2]time.Duration
	// Keep is about how many records a trim leaves. Some ask for more than
	// there is.
	Keep int
}

func (c TrimConfig) On() bool { return c.Every[1] > 0 }

func (w *World) trims() {
	cfg := w.cfg.Operator.Trim
	s := w.e.Stream("operator/trim")
	for at := s.Between(cfg.Every[0], cfg.Every[1]); at < w.cfg.Active; at += s.Between(cfg.Every[0], cfg.Every[1]) {
		w.During(at, func() {
			var refs []format.PartitionRef
			for _, t := range w.topics() {
				for p := range t.Partitions {
					refs = append(refs, format.PartitionRef{Topic: t.Name, Partition: p})
				}
			}
			ref := refs[s.IntN(len(refs))]
			_, end := w.watch.l.extent(ref)
			n := uint64(s.IntN(cfg.Keep + 1))
			before := end - min(end, n)
			if s.IntN(4) == 0 {
				before = end + n
			}
			if owner := w.Owner(w.groupOf(ref)); owner != nil {
				w.operator.Trim(owner.Name(), ref, before)
			}
		})
	}
}

// Trim asks agent to trim, and checks an OK against the chain.
func (o *Operator) Trim(agent string, ref format.PartitionRef, before uint64) {
	o.n++
	_, had := o.w.watch.l.extent(ref)
	o.w.watch.allow(ref, before)
	o.w.call(o.name, agent, writer.Trim{Topic: ref.Topic, Partition: ref.Partition, Before: before}, func(_ uint64, from string, body any) {
		res := body.(writer.TrimResult)
		o.w.tr.Line(o.name, "trim").S("agent", from).S("part", partName(ref)).S("code", res.Code.String()).U("before", before).U("start", res.LogStart).End()
		start, _ := o.w.watch.l.extent(ref)
		if res.Code == core.OK && !o.w.watch.brokenAt(ref) && (res.LogStart > start || res.LogStart < min(before, had)) {
			o.w.violate("INV-02", fmt.Sprintf("%s says %v starts at %d after a trim below %d of %d, the chain says %d", from, ref, res.LogStart, before, had, start))
		}
	}, func(uint64) {})
}

// extent is where ref's log starts and ends by the records that landed.
func (l *ledger) extent(ref format.PartitionRef) (start, end uint64) {
	return l.starts[ref], uint64(len(l.logs[ref]))
}

// skipped moves a client on to the log start when it asked for a record
// that was trimmed. It reports false if there was no such trim.
func (w *World) skipped(client, agent string, ref format.PartitionRef, next *uint64, res *reader.Result) bool {
	if start, _ := w.watch.l.extent(ref); res.Code != core.OffsetOutOfRange || res.LogStart <= *next || res.LogStart > start {
		return false
	}
	w.tr.Line(client, "client.skip").S("agent", agent).S("part", partName(ref)).U("from", *next).U("to", res.LogStart).End()
	*next = res.LogStart
	return true
}
