// Package history is what the clients of a log asked and heard, in order.
// Checks over it judge a run from the outside, knowing nothing of how the
// answers came about.
package history

import (
	"cmp"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/format"
)

type Kind uint8

const (
	_ Kind = iota
	Append
	Read
)

func (k Kind) String() string {
	switch k {
	case Append:
		return "append"
	case Read:
		return "read"
	default:
		return "invalid"
	}
}

type Outcome uint8

const (
	// Pending operations never got an answer that settles them. A pending
	// append may have happened at any time since its call, or not at all.
	Pending Outcome = iota
	OK
	// Failed operations are known to have had no effect.
	Failed
)

func (o Outcome) String() string {
	switch o {
	case Pending:
		return "pending"
	case OK:
		return "ok"
	case Failed:
		return "failed"
	default:
		return "invalid"
	}
}

// Point is a moment of the run. Events order points; At is for reports.
type Point struct {
	Event uint64
	At    time.Duration
}

// Op is one operation as its client saw it. An append spans every retry of
// its batch, from the first send to the answer that settled it.
type Op struct {
	Client, Agent string
	Ref           format.PartitionRef
	Kind          Kind
	Outcome       Outcome
	Call, Return  Point
	// Records are the hashes of the records appended or read.
	Records []uint64
	// First is the offset a read asked for, or an append was given. An
	// append's is unknown if its answer was a duplicate past the window.
	First        uint64
	FirstUnknown bool
	Duplicate    bool
	// End is the end of the log a read was told of. Fresh reads must be
	// linearizable, cached ones may be stale.
	End   uint64
	Fresh bool
}

// Next is the offset after the operation's last record.
func (o *Op) Next() uint64 { return o.First + uint64(len(o.Records)) }

// SawEnd reports whether a read's answer depends on where the log ends: it
// reached the end, or found nothing. A run that a size limit cut short does
// not, and the end it names is only one the log had already reached.
func (o *Op) SawEnd() bool { return len(o.Records) == 0 || o.Next() >= o.End }

const (
	fnvOffset = 14695981039346656037
	fnvPrime  = 1099511628211
)

// Hash identifies a record by its key and value.
func Hash(key, value []byte) uint64 {
	h := uint64(fnvOffset)
	n := uint64(len(key))
	for range 8 {
		h = (h ^ n&0xff) * fnvPrime
		n >>= 8
	}
	for _, b := range [2][]byte{key, value} {
		for _, c := range b {
			h = (h ^ uint64(c)) * fnvPrime
		}
	}
	return h
}

// Partition is one partition's operations, in the order they were called.
type Partition struct {
	Ref format.PartitionRef
	Ops []*Op
}

// Split divides a history by partition, sorted. Each is checked by itself:
// a history is linearizable exactly when all its partitions are.
func Split(ops []*Op) []Partition {
	at := map[format.PartitionRef]int{}
	var out []Partition
	for _, o := range ops {
		i, ok := at[o.Ref]
		if !ok {
			i = len(out)
			at[o.Ref] = i
			out = append(out, Partition{Ref: o.Ref})
		}
		out[i].Ops = append(out[i].Ops, o)
	}
	slices.SortFunc(out, func(a, b Partition) int {
		return cmp.Or(cmp.Compare(a.Ref.Topic, b.Ref.Topic), cmp.Compare(a.Ref.Partition, b.Ref.Partition))
	})
	for _, p := range out {
		slices.SortStableFunc(p.Ops, func(a, b *Op) int { return cmp.Compare(a.Call.Event, b.Call.Event) })
	}
	return out
}

// Until is the history as it stood just after event e: later operations are
// gone, and those not yet answered are pending.
func Until(ops []*Op, e uint64) []*Op {
	var out []*Op
	for _, o := range ops {
		if o.Call.Event > e {
			continue
		}
		if o.Outcome != Pending && o.Return.Event > e {
			cut := &Op{Client: o.Client, Ref: o.Ref, Kind: o.Kind, Call: o.Call, Fresh: o.Fresh}
			if o.Kind == Append {
				cut.Records = o.Records
			} else {
				cut.First = o.First
			}
			o = cut
		}
		out = append(out, o)
	}
	return out
}
