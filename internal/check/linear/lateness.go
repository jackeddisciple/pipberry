package linear

import (
	"cmp"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// lateness answers how stale a read was: how long before its call a client
// had already been told of a record past the end the read saw.
type lateness struct {
	next []uint64
	// first[i] is the earliest ack among the appends that reach next[i] or
	// further.
	first []history.Point
}

func newLateness(appends []*history.Op) lateness {
	var acked []*history.Op
	for _, o := range appends {
		if o.Outcome == history.OK && !o.FirstUnknown {
			acked = append(acked, o)
		}
	}
	slices.SortFunc(acked, func(a, b *history.Op) int { return cmp.Compare(a.Next(), b.Next()) })
	l := lateness{next: make([]uint64, len(acked)), first: make([]history.Point, len(acked))}
	for i := len(acked) - 1; i >= 0; i-- {
		l.next[i], l.first[i] = acked[i].Next(), acked[i].Return
		if i+1 < len(acked) && l.first[i+1].Event < l.first[i].Event {
			l.first[i] = l.first[i+1]
		}
	}
	return l
}

func (l lateness) of(read *history.Op) time.Duration {
	i, _ := slices.BinarySearch(l.next, read.End+1)
	if i == len(l.next) || l.first[i].Event >= read.Call.Event {
		return 0
	}
	return read.Call.At - l.first[i].At
}
