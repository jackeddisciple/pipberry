package linear

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// rules judge an answer by what had been sent when it came, and by what one
// other answer says of the same offset. They need no search, whose cost
// explodes with every append nobody answered.
type rules struct {
	appends []*history.Op
	next    int
	// total is how many records had been sent, sent when each first was.
	total uint64
	sent  map[uint64]uint64
	known map[uint64]source
}

type source struct {
	hash uint64
	op   *history.Op
}

// newRules takes a history in the order of its calls.
func newRules(ops []*history.Op) *rules {
	r := &rules{sent: map[uint64]uint64{}, known: map[uint64]source{}}
	for _, o := range ops {
		if o.Kind != history.Append || o.Outcome == history.Failed {
			continue
		}
		r.appends = append(r.appends, o)
		for _, h := range o.Records {
			if _, ok := r.sent[h]; !ok {
				r.sent[h] = o.Call.Event
			}
		}
	}
	return r
}

// learn takes an answer's records as what the log holds at their offsets.
func (r *rules) learn(o *history.Op) {
	for i, h := range o.Records {
		off := o.First + uint64(i)
		if _, ok := r.known[off]; !ok {
			r.known[off] = source{hash: h, op: o}
		}
	}
}

// broken says why an answer cannot be true, if a rule shows it. Answers must
// be asked about in the order they came.
func (r *rules) broken(o *history.Op) string {
	for ; r.next < len(r.appends) && r.appends[r.next].Call.Event <= o.Return.Event; r.next++ {
		r.total += uint64(len(r.appends[r.next].Records))
	}
	for i, h := range o.Records {
		off := o.First + uint64(i)
		if at, ok := r.sent[h]; !ok || at > o.Return.Event {
			return fmt.Sprintf("offset %d holds a record nobody had sent", off)
		}
		if k, ok := r.known[off]; ok && k.hash != h {
			if k.op.Kind == history.Append {
				return fmt.Sprintf("offset %d is not the record %s was told is there", off, k.op.Client)
			}
			return fmt.Sprintf("offset %d is not the record %s read there", off, k.op.Client)
		}
	}
	if end := reached(o); end > r.total {
		return fmt.Sprintf("the log ends at %d, when only %d records had been sent", end, r.total)
	}
	return ""
}

// reached is how long the log had grown, by an answer's own account.
func reached(o *history.Op) uint64 {
	if o.Kind == history.Append {
		return o.Next()
	}
	return o.End
}

// refuted finds the first answer in a history that must be linearizable
// which a rule breaks, or which forgets an end somebody was told before it
// was asked for.
func refuted(ops []*history.Op) (*history.Op, string) {
	r := newRules(ops)
	var answered []*history.Op
	for _, o := range ops {
		if o.Outcome == history.OK && !o.FirstUnknown {
			answered = append(answered, o)
		}
	}
	slices.SortStableFunc(answered, func(a, b *history.Op) int { return cmp.Compare(a.Return.Event, b.Return.Event) })
	// longest[i] is the answer among the first i+1 that reached furthest.
	longest := make([]*history.Op, len(answered))
	for i, o := range answered {
		if longest[i] = o; i > 0 && reached(longest[i-1]) >= reached(o) {
			longest[i] = longest[i-1]
		}
		if o.Kind == history.Append || o.SawEnd() {
			before, _ := slices.BinarySearchFunc(answered[:i], o.Call.Event, func(a *history.Op, call uint64) int { return cmp.Compare(a.Return.Event, call) })
			at := o.End
			if o.Kind == history.Append {
				at = o.First
			}
			if before > 0 && reached(longest[before-1]) > at {
				most := longest[before-1]
				return o, fmt.Sprintf("%s %s, after %s %s", o.Client, told(o, true), most.Client, told(most, false))
			}
		}
		if why := r.broken(o); why != "" {
			return o, fmt.Sprintf("%s %s by %s, but %s", o.Client, told(o, true), o.Agent, why)
		}
		r.learn(o)
	}
	return nil, ""
}

// told is what an answer said, naming the partition or leaving it out.
func told(o *history.Op, named bool) string {
	ref := fmt.Sprintf("%s/%d", o.Ref.Topic, o.Ref.Partition)
	switch {
	case o.Kind == history.Read && named:
		return fmt.Sprintf("was told %s ends at %d", ref, o.End)
	case o.Kind == history.Read:
		return fmt.Sprintf("was told it ends at %d", o.End)
	case o.FirstUnknown:
		return "was told its batch is in " + ref
	case named:
		return fmt.Sprintf("was given offsets %d..%d of %s", o.First, o.Next()-1, ref)
	default:
		return fmt.Sprintf("was given offsets %d..%d", o.First, o.Next()-1)
	}
}
