package reader

import (
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Retain asks which trims a retention policy calls for now. Zero turns a
// rule off. The answer is OK with Trims, or Unavailable.
//
// Age is this node's wall clock against the clock of whoever committed, so
// a trim comes early or late by as much as the two differ (ADR-038).
type Retain struct {
	Ms, Bytes int64
}

func (r *Reader) retain(from core.ClientRef, p Retain) {
	if p.Ms < 0 || p.Bytes < 0 {
		r.reply(from, Result{Code: core.InvalidRequest, Reason: "negative retention"})
		return
	}
	r.clock++
	r.evaluate(&fetch{from: from, arrived: r.clock, retain: &p})
}

func (r *Reader) evaluateRetain(f *fetch) {
	trims, unseen := r.expired(*f.retain)
	// Old commits stay old, so a head that lags matters only when sizes
	// count, some would go or some may be old that this reader never saw.
	if (f.retain.Bytes > 0 || trims != nil || unseen) && r.confirmedSeq <= f.arrived {
		r.wait(f)
		return
	}
	r.finish(f, Result{Code: core.OK, Trims: trims})
}

// expired also tells whether commits past the known head may be too old. They
// are younger than the last look at it, and none goes before one that stays.
func (r *Reader) expired(p Retain) (out []format.Trim, unseen bool) {
	cutoff := r.env.Wall().UnixMilli() - p.Ms
	for _, ref := range r.st.Partitions() {
		pi := r.index[ref]
		if pi == nil || len(pi.extents) == 0 {
			unseen = unseen || p.Ms > 0 && r.confirmedMs < cutoff
			continue
		}
		n := 0
		if p.Bytes > 0 {
			var kept int64
			for n = len(pi.extents); n > 0; n-- {
				kept += pi.extents[n-1].bytes()
				if kept > p.Bytes && n < len(pi.extents) {
					break
				}
			}
		}
		if p.Ms > 0 {
			for n < len(pi.extents) && pi.extents[n].createdMs < cutoff {
				n++
			}
		}
		if n > 0 {
			out = append(out, format.Trim{Topic: ref.Topic, Partition: ref.Partition, LogStart: pi.extents[n-1].last + 1})
		}
	}
	return out, unseen
}

func (e *extent) bytes() (n int64) {
	for i := range e.blocks {
		n += int64(e.blocks[i].ref.Range.Length)
	}
	return n
}
