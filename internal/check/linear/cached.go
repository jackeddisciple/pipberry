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
	type source struct {
		hash uint64
		op   *history.Op
	}
	known := map[uint64]source{}
	learn := func(o *history.Op) {
		for i, h := range o.Records {
			off := o.First + uint64(i)
			if _, ok := known[off]; !ok {
				known[off] = source{hash: h, op: o}
			}
		}
	}
	sent := map[uint64]uint64{}
	var appends, reads []*history.Op
	for _, o := range all {
		switch {
		case o.Kind == history.Append:
			appends = append(appends, o)
			for _, h := range o.Records {
				if _, ok := sent[h]; !ok {
					sent[h] = o.Call.Event
				}
			}
			if o.Outcome == history.OK && !o.FirstUnknown {
				learn(o)
			}
		case o.Outcome == history.OK && o.Fresh:
			learn(o)
		case o.Outcome == history.OK:
			reads = append(reads, o)
		}
	}
	p.Cached = len(reads)
	fail := func(o *history.Op, f string, args ...any) {
		p.Findings = append(p.Findings, Finding{Invariant: "INV-04", Op: o, Detail: fmt.Sprintf("%s, a cached read of %s/%d from %s: ", o.Client, o.Ref.Topic, o.Ref.Partition, o.Agent) + fmt.Sprintf(f, args...)})
		if p.Verdict == Linearizable {
			p.Verdict = Violated
		}
	}
	slices.SortStableFunc(reads, func(a, b *history.Op) int { return cmp.Compare(a.Return.Event, b.Return.Event) })
	late := newLateness(appends)
	next, total := 0, uint64(0)
read:
	for _, o := range reads {
		for ; next < len(appends) && appends[next].Call.Event <= o.Return.Event; next++ {
			total += uint64(len(appends[next].Records))
		}
		if stale := late.of(o); stale > 0 && o.SawEnd() {
			p.Stale++
			p.Stalest = max(p.Stalest, stale)
		}
		for i, h := range o.Records {
			off := o.First + uint64(i)
			if at, ok := sent[h]; !ok || at > o.Return.Event {
				fail(o, "offset %d holds a record nobody had sent", off)
				continue read
			}
			if k, ok := known[off]; ok && k.hash != h {
				if k.op.Kind == history.Append {
					fail(o, "offset %d is not the record %s was told is there", off, k.op.Client)
				} else {
					fail(o, "offset %d is not the record %s read there", off, k.op.Client)
				}
				continue read
			}
		}
		if o.End > total {
			fail(o, "the log ends at %d, when only %d records had been sent", o.End, total)
			continue
		}
		learn(o)
	}
}
