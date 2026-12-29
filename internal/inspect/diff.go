package inspect

import (
	"bufio"
	"fmt"
	"io"
	"time"
)

// Pair is an entry both timelines have, or one that only A or B has.
type Pair struct {
	A, B *Entry
}

func (p Pair) Same() bool { return p.A != nil && p.B != nil }

// Diff aligns two timelines on their entries' keys, so a run that only took
// other times, or drew other IDs, compares equal.
func Diff(a, b *Timeline) []Pair {
	ids := map[string]int{}
	var out []Pair
	align(number(a, ids), number(b, ids), 0, 0, func(i, j int) {
		var p Pair
		if i >= 0 {
			p.A = &a.Entries[i]
		}
		if j >= 0 {
			p.B = &b.Entries[j]
		}
		out = append(out, p)
	})
	return out
}

// number gives entries with the same key the same number.
func number(t *Timeline, ids map[string]int) []int {
	out := make([]int, len(t.Entries))
	for i := range t.Entries {
		k := t.Entries[i].Key()
		id, ok := ids[k]
		if !ok {
			id = len(ids)
			ids[k] = id
		}
		out[i] = id
	}
	return out
}

// stretches is the same for all entries at once, as runs of matches: where
// they start in either timeline, and how long they are. Routine entries are
// aligned last, between those that Diff aligns without them.
func stretches(a, b *Timeline) [][3]int {
	ids := map[string]int{}
	allA, allB := number(a, ids), number(b, ids)
	pick := func(t *Timeline, all []int) (at, keys []int) {
		for i := range t.Entries {
			if !t.Entries[i].Detail {
				at, keys = append(at, i), append(keys, all[i])
			}
		}
		return at, keys
	}
	atA, keysA := pick(a, allA)
	atB, keysB := pick(b, allB)
	var out [][3]int
	match := func(i, j int) {
		if n := len(out); n > 0 && out[n-1][0]+out[n-1][2] == i && out[n-1][1]+out[n-1][2] == j {
			out[n-1][2]++
			return
		}
		out = append(out, [3]int{i, j, 1})
	}
	doneA, doneB := 0, 0
	upTo := func(endA, endB int) {
		align(allA[doneA:endA], allB[doneB:endB], doneA, doneB, func(i, j int) {
			if i >= 0 && j >= 0 {
				match(i, j)
			}
		})
	}
	align(keysA, keysB, 0, 0, func(i, j int) {
		if i >= 0 && j >= 0 {
			upTo(atA[i], atB[j])
			match(atA[i], atB[j])
			doneA, doneB = atA[i]+1, atB[j]+1
		}
	})
	upTo(len(allA), len(allB))
	return out
}

// align emits a shortest edit script from a to b in order: both indexes for
// a match, -1 for the side that has none. It is Myers' algorithm in linear
// space: find the middle of a best path, and recurse on either side.
func align(a, b []int, ai, bi int, emit func(i, j int)) {
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		emit(ai, bi)
		a, b, ai, bi = a[1:], b[1:], ai+1, bi+1
	}
	tail := 0
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a, b = a[:len(a)-1], b[:len(b)-1]
		tail++
	}
	if len(a) == 0 || len(b) == 0 {
		for i := range a {
			emit(ai+i, -1)
		}
		for j := range b {
			emit(-1, bi+j)
		}
	} else {
		x, y, u, v := middle(a, b)
		align(a[:x], b[:y], ai, bi, emit)
		for i := range u - x {
			emit(ai+x+i, bi+y+i)
		}
		align(a[u:], b[v:], ai+u, bi+v, emit)
	}
	for i := range tail {
		emit(ai+len(a)+i, bi+len(b)+i)
	}
}

// middle finds the run of matches, perhaps empty, from (x, y) to (u, v) in
// the middle of a shortest path from the start of both to their ends. a and
// b must differ at both ends.
func middle(a, b []int) (x, y, u, v int) {
	n, m := len(a), len(b)
	delta, most := n-m, (n+m+1)/2
	fwd, back := make([]int, 2*most+3), make([]int, 2*most+3)
	at := most + 1
	step := func(v []int, d, k int) int {
		if k == -d || k != d && v[at+k-1] < v[at+k+1] {
			return v[at+k+1]
		}
		return v[at+k-1] + 1
	}
	for d := 0; ; d++ {
		for k := -d; k <= d; k += 2 {
			x0 := step(fwd, d, k)
			x, y := x0, x0-k
			for x < n && y < m && a[x] == b[y] {
				x, y = x+1, y+1
			}
			fwd[at+k] = x
			if r := delta - k; delta%2 != 0 && r > -d && r < d && x <= n && y <= m && x+back[at+r] >= n {
				return x0, x0 - k, x, y
			}
		}
		for k := -d; k <= d; k += 2 {
			x0 := step(back, d, k)
			x, y := x0, x0-k
			for x < n && y < m && a[n-1-x] == b[m-1-y] {
				x, y = x+1, y+1
			}
			back[at+k] = x
			if r := delta - k; delta%2 == 0 && r >= -d && r <= d && x <= n && y <= m && x+fwd[at+r] >= n {
				return n - x, m - y, n - x0, m - x0 + k
			}
		}
	}
}

// context is how many matches show around each difference.
const context = 3

// DiffText prints where two timelines part: matches fold away except next
// to a difference.
func DiffText(out io.Writer, nameA, nameB string, pairs []Pair) error {
	w := bufio.NewWriter(out)
	same, onlyA, onlyB := Count(pairs)
	fmt.Fprintf(w, "%-11s %s\n%-11s %s\n", "a", nameA, "b", nameB)
	fmt.Fprintf(w, "%-11s %d in both, %d only in a, %d only in b\n", "entries", same, onlyA, onlyB)
	if onlyA+onlyB == 0 {
		fmt.Fprintln(w, "result      the same run")
		return w.Flush()
	}
	near := make([]bool, len(pairs))
	wide := 0
	for i, p := range pairs {
		if p.Same() {
			continue
		}
		for j := max(0, i-context); j <= min(len(pairs)-1, i+context); j++ {
			near[j] = true
		}
	}
	for i, p := range pairs {
		if near[i] {
			wide = max(wide, len(p.either().Lane))
		}
	}
	fmt.Fprintf(w, "\n%12s %12s\n", "a", "b")
	stamp := func(e *Entry) string {
		if e == nil {
			return ""
		}
		return seconds(e.At)
	}
	for i := 0; i < len(pairs); {
		if !near[i] {
			from := i
			for i < len(pairs) && !near[i] {
				i++
			}
			fmt.Fprintf(w, "%25s   %d the same\n", "…", i-from)
			continue
		}
		p := pairs[i]
		sign := " "
		switch {
		case p.B == nil:
			sign = "-"
		case p.A == nil:
			sign = "+"
		}
		e := p.either()
		fmt.Fprintf(w, "%12s %12s %s %s %-*s  %s\n", stamp(p.A), stamp(p.B), sign, markOf(e.Class), wide, e.Lane, e.Text)
		i++
	}
	return w.Flush()
}

func (p Pair) either() *Entry {
	if p.A != nil {
		return p.A
	}
	return p.B
}

// Count says how many entries both have, and how many only one does.
func Count(pairs []Pair) (same, onlyA, onlyB int) {
	for _, p := range pairs {
		switch {
		case p.Same():
			same++
		case p.A != nil:
			onlyA++
		default:
			onlyB++
		}
	}
	return same, onlyA, onlyB
}

// Parted is when the timelines first differ, if they do.
func Parted(pairs []Pair) (time.Duration, bool) {
	for _, p := range pairs {
		if !p.Same() {
			return p.either().At, true
		}
	}
	return 0, false
}
