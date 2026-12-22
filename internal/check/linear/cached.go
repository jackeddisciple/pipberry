package linear

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// cached checks reads that may be stale. Each must still see a prefix of
// the one log: the record every other client knows at each offset, sent
// before it was read, and an end no further than what was sent. How stale
// they were is measured, not judged.
func (p *Partition) cached(all []*history.Op) {
	r := newRules(all)
	var reads []*history.Op
	for _, o := range all {
		switch {
		case o.Outcome != history.OK:
		case o.Kind == history.Append && !o.FirstUnknown, o.Kind == history.Read && o.Fresh:
			r.learn(o)
		case o.Kind == history.Read:
			reads = append(reads, o)
		}
	}
	p.Cached = len(reads)
	slices.SortStableFunc(reads, func(a, b *history.Op) int { return cmp.Compare(a.Return.Event, b.Return.Event) })
	late := newLateness(r.appends)
	for _, o := range reads {
		if stale := late.of(o); stale > 0 && o.SawEnd() {
			p.Stale++
			p.Stalest = max(p.Stalest, stale)
		}
		why := r.broken(o)
		if why == "" {
			r.learn(o)
			continue
		}
		p.Findings = append(p.Findings, Finding{Invariant: "INV-04", Op: o, Detail: fmt.Sprintf("%s, a cached read of %s/%d from %s: %s", o.Client, o.Ref.Topic, o.Ref.Partition, o.Agent, why)})
		if p.Verdict == Linearizable {
			p.Verdict = Violated
		}
	}
}
