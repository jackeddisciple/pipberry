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
	trims := r.expired(*f.retain)
	// Old commits stay old, so a head that lags matters only when sizes
	// count or some would go.
	if (f.retain.Bytes > 0 || trims != nil) && r.confirmedSeq <= f.arrived {
		r.wait(f)
		return
	}
	r.finish(f, Result{Code: core.OK, Trims: trims})
}

func (r *Reader) expired(p Retain) []format.Trim {
	var out []format.Trim
	cutoff := r.env.Wall().UnixMilli() - p.Ms
	for _, ref := range r.st.Partitions() {
		pi := r.index[ref]
		if pi == nil {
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
	return out
}

func (e *extent) bytes() (n int64) {
	for i := range e.blocks {
		n += int64(e.blocks[i].ref.Range.Length)
	}
	return n
}
