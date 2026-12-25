package soak

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

var small = Stream{Topic: "t", Partitions: 1, Writers: 3, Min: 1, Max: 40}

func judge() (*partition, *[]string) {
	var said []string
	return newPartition(small, 0, func(format string, args ...any) { said = append(said, fmt.Sprintf(format, args...)) }), &said
}

func TestWhatTheJudgeFinds(t *testing.T) {
	v := func(w int, n uint64) []byte { return small.value(0, w, n) }
	for _, tc := range []struct {
		name string
		do   func(p *partition)
		want string
	}{
		{"nothing, in any order of news", func(p *partition) {
			p.acked(0, 0, 0)
			p.read(0, v(0, 0))
			p.read(1, v(1, 0))
			p.acked(1, 0, 1)
			p.refused(0, 1)
			p.acked(0, 2, 2)
			p.read(2, v(0, 2))
			p.finish(3)
		}, ""},
		{"nothing if what was unclear lands once, now or later", func(p *partition) {
			p.unclear(0, 0)
			p.unclear(0, 1)
			p.acked(0, 2, 0)
			p.read(0, v(0, 2))
			p.read(1, v(0, 0))
			p.finish(2)
		}, ""},
		{"nothing if a reader comes back to what it had not committed", func(p *partition) {
			for n := range uint64(5) {
				p.acked(0, n, n)
				p.read(n, v(0, n))
			}
			p.commit(3)
			p.resume(3)
			p.read(3, v(0, 3))
			p.read(4, v(0, 4))
			p.finish(5)
		}, ""},
		{"a lost record at the end", func(p *partition) { p.acked(0, 0, 0); p.finish(0) }, "t/0: record 0 of writer 0 was acknowledged at offset 0 and is not there"},
		{"a lost record in between", func(p *partition) {
			p.acked(0, 0, 0)
			p.acked(0, 1, 1)
			p.read(0, v(0, 1))
		}, "record 0 of writer 0 was acknowledged at offset 0 and is not there"},
		{"a lost record that is acknowledged late", func(p *partition) {
			p.read(0, v(1, 0))
			p.acked(0, 0, 0)
		}, "record 0 of writer 0 was acknowledged at offset 0 and is not there"},
		{"one that moved", func(p *partition) { p.acked(0, 0, 1); p.read(0, v(0, 0)) }, "record 0 of writer 0 was acknowledged at offset 1 and is at 0"},
		{"one that moved before it was acknowledged", func(p *partition) { p.read(0, v(0, 0)); p.acked(0, 0, 7) }, "acknowledged at offset 7 and is at 0"},
		{"one that is there twice", func(p *partition) {
			p.acked(0, 0, 0)
			p.read(0, v(0, 0))
			p.read(1, v(0, 0))
		}, "record 0 of writer 0 is at offset 1 after record 0"},
		{"one that is unclear and there twice", func(p *partition) {
			p.unclear(0, 0)
			p.read(0, v(0, 0))
			p.read(1, v(0, 0))
		}, "record 0 of writer 0 is at offset 1 and was refused, or is there twice"},
		{"two in the wrong order", func(p *partition) { p.read(0, v(0, 1)); p.read(1, v(0, 0)) }, "record 0 of writer 0 is at offset 1 after record 1"},
		{"one that was refused", func(p *partition) { p.refused(0, 0); p.read(0, v(0, 0)) }, "is at offset 0 and was refused"},
		{"one that is refused after it was read", func(p *partition) { p.read(0, v(0, 0)); p.refused(0, 0) }, "is at offset 0 and was refused"},
		{"one that changed", func(p *partition) { p.read(0, append(v(0, 0), 'x')) }, "offset 0 holds something nobody sent"},
		{"one of another partition", func(p *partition) { p.read(0, small.value(1, 0, 0)) }, "offset 0 holds something nobody sent"},
		{"an offset that is missing", func(p *partition) { p.read(0, v(0, 0)); p.read(2, v(0, 1)) }, "a reader came from offset 1 to 2"},
		{"a reader that never got to the end", func(p *partition) { p.finish(4) }, "a reader got to offset 0 of 4"},
		{"a record its writer never heard of", func(p *partition) { p.read(0, v(0, 0)); p.finish(1) }, "record 0 of writer 0 is at offset 0 and its writer never heard of it"},
		{"a group that lost its offset", func(p *partition) {
			for n := range uint64(3) {
				p.read(n, v(0, n))
			}
			p.commit(2)
			p.resume(1)
		}, "the group had committed offset 2 and is back at 1"},
		{"a group ahead of itself", func(p *partition) { p.resume(3) }, "the group is at offset 3 and had read up to 0"},
		{"history that changed", func(p *partition) {
			p.read(0, v(0, 0))
			p.read(1, v(1, 0))
			p.resume(0)
			p.read(0, v(1, 0))
		}, "offset 0 held record 0 of writer 0 and now holds record 0 of writer 1"},
	} {
		p, said := judge()
		tc.do(p)
		switch got := strings.Join(*said, "\n"); {
		case tc.want == "" && got != "":
			t.Errorf("%s: %s", tc.name, got)
		case !strings.Contains(got, tc.want):
			t.Errorf("%s: said %q, not %q", tc.name, got, tc.want)
		}
	}
}

func TestAnotherReaderFindsTheSame(t *testing.T) {
	p, said := judge()
	log := make([][]byte, 3*blockSize+7)
	for i := range log {
		log[i] = small.value(0, i%3, uint64(i/3))
		p.read(uint64(i), log[i])
	}
	from := func(start int, log [][]byte) {
		l := p.look()
		for i := start; i < len(log); i++ {
			l.read(uint64(i), uint64(start), log[i])
		}
	}
	from(0, log)
	from(blockSize/2, log)
	if len(*said) > 0 {
		t.Fatal(*said)
	}
	at := 2*blockSize + 5
	log[at], log[at+1] = log[at+1], log[at]
	from(0, log)
	if len(*said) != 1 || !strings.Contains((*said)[0], "offsets 2048 to 3071 are not what they were") {
		t.Fatal(*said)
	}
	*said = nil
	l := p.look()
	l.read(5, 5, log[5])
	l.read(9, 9, log[9]) // Retention was faster.
	l.read(11, 9, log[11])
	if len(*said) != 1 || !strings.Contains((*said)[0], "a reader came from offset 10 to 11") {
		t.Fatal(*said)
	}
}

// sent is a record in a log that is as it should be, and what its writer was
// told about it.
type sent struct {
	writer int
	n      uint64
	told   string
}

// play has a judge watch a log. Outcomes arrive before or after records are
// read, as they do.
func play(t *rapid.T, p *partition, log []sent, outcomes [][]sent, at func(sent) uint64) {
	next := make([]int, len(outcomes))
	tell := func(w int) {
		s := outcomes[w][next[w]]
		next[w]++
		switch s.told {
		case "acked":
			p.acked(w, s.n, at(s))
		case "unclear", "unclear and gone":
			p.unclear(w, s.n)
		default:
			p.refused(w, s.n)
		}
	}
	for i := 0; i < len(log); {
		if w := rapid.IntRange(-1, len(outcomes)-1).Draw(t, "news"); w >= 0 {
			if next[w] < len(outcomes[w]) {
				tell(w)
			}
			continue
		}
		if back := rapid.IntRange(0, 9).Draw(t, "back"); back < i && back > 7 {
			p.resume(uint64(i - back + 5))
			for j := i - back + 5; j < i; j++ {
				p.read(uint64(j), small.value(0, log[j].writer, log[j].n))
			}
		}
		// A writer goes on after an unclear outcome only once it knows of it.
		for w, n := log[i].writer, log[i].n; slices.ContainsFunc(outcomes[w][next[w]:max(next[w], int(n))], func(s sent) bool { return strings.HasPrefix(s.told, "unclear") }); {
			tell(w)
		}
		p.read(uint64(i), small.value(0, log[i].writer, log[i].n))
		i++
	}
	for w := range outcomes {
		for next[w] < len(outcomes[w]) {
			tell(w)
		}
	}
	p.finish(uint64(len(log)))
}

func TestAnyHonestLogPassesAndNoOther(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var log []sent
		outcomes := make([][]sent, small.Writers)
		for range rapid.IntRange(1, 30).Draw(t, "records") {
			w := rapid.IntRange(0, small.Writers-1).Draw(t, "writer")
			s := sent{w, uint64(len(outcomes[w])), rapid.SampledFrom([]string{"acked", "acked", "acked", "unclear", "unclear and gone", "refused"}).Draw(t, "told")}
			outcomes[w] = append(outcomes[w], s)
			if s.told == "acked" || s.told == "unclear" {
				log = append(log, s)
			}
		}
		for _, s := range slices.Clone(log) {
			// What is unclear may land long after its writer went on.
			if s.told == "unclear" && rapid.Bool().Draw(t, "late") {
				i := slices.Index(log, s)
				log = append(slices.Delete(log, i, i+1), s)
			}
		}
		where := map[sent]uint64{}
		for i, s := range log {
			where[s] = uint64(i)
		}
		at := func(s sent) uint64 { return where[s] }
		p, said := judge()
		play(t, p, log, outcomes, at)
		if len(*said) > 0 {
			t.Fatalf("an honest log: %q", *said)
		}

		acked := slices.DeleteFunc(slices.Clone(log), func(s sent) bool { return s.told != "acked" })
		if len(acked) == 0 {
			return
		}
		victim := rapid.SampledFrom(acked).Draw(t, "victim")
		i := slices.Index(log, victim)
		how := rapid.SampledFrom([]string{"lost", "doubled", "moved"}).Draw(t, "how")
		broken := slices.Clone(log)
		switch how {
		case "lost":
			broken = slices.Delete(broken, i, i+1)
		case "doubled":
			broken = append(broken, victim)
		case "moved":
			j := rapid.IntRange(0, len(log)-1).Draw(t, "to")
			if i == j {
				return
			}
			broken[i], broken[j] = broken[j], broken[i]
		}
		p, said = judge()
		play(t, p, broken, outcomes, at)
		if len(*said) == 0 {
			t.Fatalf("%v was %s in %v and nobody noticed", victim, how, log)
		}
	})
}
