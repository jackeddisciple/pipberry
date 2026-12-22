package linear

import (
	"slices"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// step is an operation with what the whole history says of where it landed.
// Without that, a search tries every place for every append nobody answered.
type step struct {
	op *history.Op
	// placed appends landed at first: they were told so, or a read saw them.
	placed bool
	first  uint64
	// unseen is set for an append whose place nobody knows and whose records
	// nobody read. It fits only between what others know, and which of them
	// fills a hole makes no difference, so its records count as blanks.
	unseen *seen
}

// seen is what all the answers say of the log: the offsets whose records are
// known, and the furthest end.
type seen struct {
	taken map[uint64]bool
	top   uint64
}

func (s *seen) take(first uint64, n int) {
	for i := range uint64(n) {
		s.taken[first+i] = true
	}
	s.top = max(s.top, first+uint64(n))
}

func (s *seen) free(first uint64, n int) bool {
	for i := range uint64(n) {
		if s.taken[first+i] {
			return false
		}
	}
	return true
}

// hole is the longest run of unknown offsets below the furthest end. One
// that reaches it has no limit, as a batch may run past.
func (s *seen) hole() (longest uint64, open bool) {
	offs := make([]uint64, 0, len(s.taken))
	for off := range s.taken {
		offs = append(offs, off)
	}
	slices.Sort(offs)
	next := uint64(0)
	for _, off := range offs {
		longest = max(longest, off-next)
		next = off + 1
	}
	return longest, next < s.top
}

func steps(ops []*history.Op) []step {
	type slot struct {
		op *history.Op
		i  uint64
	}
	// Equal records of two appends cannot tell which of them was read.
	owner := map[uint64]slot{}
	for _, o := range ops {
		if o.Kind != history.Append {
			continue
		}
		for i, h := range o.Records {
			if _, twice := owner[h]; twice {
				owner[h] = slot{}
			} else {
				owner[h] = slot{op: o, i: uint64(i)}
			}
		}
	}
	firsts := map[*history.Op]uint64{}
	known := &seen{taken: map[uint64]bool{}}
	for _, o := range ops {
		switch {
		case o.Outcome != history.OK:
		case o.Kind == history.Append && !o.FirstUnknown:
			firsts[o] = o.First
		case o.Kind == history.Read:
			known.top = max(known.top, o.End)
			known.take(o.First, len(o.Records))
			for i, h := range o.Records {
				s, off := owner[h], o.First+uint64(i)
				if _, ok := firsts[s.op]; s.op != nil && !ok && off >= s.i {
					firsts[s.op] = off - s.i
				}
			}
		}
	}
	for o, first := range firsts {
		known.take(first, len(o.Records))
	}
	longest, open := known.hole()
	out := make([]step, 0, len(ops))
	for _, o := range ops {
		s := step{op: o}
		if o.Kind == history.Append {
			s.first, s.placed = firsts[o]
			own := !slices.ContainsFunc(o.Records, func(h uint64) bool { return owner[h].op == nil })
			if !s.placed && own {
				s.unseen = known
				if o.Outcome == history.Pending && !open && uint64(len(o.Records)) > longest {
					continue
				}
			}
		}
		out = append(out, s)
	}
	return out
}
