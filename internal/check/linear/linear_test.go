package linear

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/format"
)

var orders = format.PartitionRef{Topic: "orders"}

// op builds an operation by hand. Records are letters, events double as
// milliseconds, and a zero return leaves it pending.
func op(kind history.Kind, client string, call, ret uint64, first uint64, records string) *history.Op {
	at := func(e uint64) history.Point {
		return history.Point{Event: e, At: time.Duration(e) * time.Millisecond}
	}
	o := &history.Op{Client: client, Agent: "agent-a", Ref: orders, Kind: kind, Call: at(call), First: first}
	for _, r := range records {
		o.Records = append(o.Records, history.Hash(nil, []byte(string(r))))
	}
	if ret != 0 {
		o.Outcome, o.Return = history.OK, at(ret)
	}
	return o
}

func appends(client string, call, ret, first uint64, records string) *history.Op {
	return op(history.Append, client, call, ret, first, records)
}

func reads(client string, call, ret, first uint64, records string, end uint64) *history.Op {
	o := op(history.Read, client, call, ret, first, records)
	o.End, o.Fresh = end, true
	return o
}

func cached(o *history.Op) *history.Op    { o.Fresh = false; return o }
func failed(o *history.Op) *history.Op    { o.Outcome = history.Failed; return o }
func duplicate(o *history.Op) *history.Op { o.Duplicate = true; return o }
func windowed(o *history.Op) *history.Op  { o.Duplicate, o.FirstUnknown = true, true; return o }

func TestGoodHistories(t *testing.T) {
	for name, ops := range map[string][]*history.Op{
		"empty":                    {},
		"one after another":        {appends("p", 1, 2, 0, "ab"), appends("p", 3, 4, 2, "c"), reads("c", 5, 6, 0, "abc", 3)},
		"concurrent appends":       {appends("p", 1, 9, 1, "a"), appends("q", 2, 8, 0, "b"), reads("c", 10, 11, 0, "ba", 2)},
		"a short read":             {appends("p", 1, 2, 0, "abc"), reads("c", 3, 4, 1, "b", 3)},
		"a short read, old end":    {appends("p", 1, 2, 0, "ab"), appends("p", 3, 4, 2, "c"), reads("c", 5, 6, 0, "a", 2)},
		"a read past the end":      {appends("p", 1, 2, 0, "a"), reads("c", 3, 4, 7, "", 1)},
		"overlap, read before":     {appends("p", 1, 9, 0, "a"), reads("c", 2, 3, 0, "", 0)},
		"overlap, read after":      {appends("p", 1, 9, 0, "a"), reads("c", 2, 3, 0, "a", 1)},
		"pending and landed":       {appends("p", 1, 0, 0, "a"), reads("c", 2, 3, 0, "a", 1)},
		"pending and lost":         {appends("p", 1, 0, 0, "a"), appends("q", 2, 3, 0, "b"), reads("c", 4, 5, 0, "b", 1)},
		"pending and landed late":  {appends("p", 1, 0, 0, "a"), reads("c", 2, 3, 0, "", 0), appends("q", 4, 5, 0, "b"), reads("c", 6, 7, 0, "ba", 2)},
		"two pending, one landed":  {appends("p", 1, 0, 0, "a"), appends("q", 2, 0, 0, "b"), reads("c", 3, 4, 0, "b", 1)},
		"a duplicate at its place": {duplicate(appends("p", 1, 8, 0, "a")), appends("q", 2, 9, 1, "b"), reads("c", 3, 4, 0, "a", 1)},
		"a duplicate past the window": {windowed(appends("p", 1, 8, 0, "a")), appends("q", 2, 3, 0, "b"),
			reads("c", 9, 10, 0, "ba", 2)},
		"a refused append":        {failed(appends("p", 1, 2, 0, "a")), reads("c", 3, 4, 0, "", 0)},
		"a refused read":          {appends("p", 1, 2, 0, "a"), failed(reads("c", 3, 4, 0, "", 0))},
		"an unanswered read":      {appends("p", 1, 2, 0, "a"), reads("c", 3, 0, 0, "", 0)},
		"a stale cached read":     {appends("p", 1, 2, 0, "a"), appends("p", 3, 4, 1, "b"), cached(reads("c", 9, 10, 0, "a", 1))},
		"cached reads going back": {appends("p", 1, 2, 0, "ab"), cached(reads("c", 3, 4, 0, "ab", 2)), cached(reads("c", 5, 6, 0, "a", 1))},
	} {
		rep := Check(ops, DefaultBudget)
		if len(rep.Findings()) != 0 || rep.Inconclusive() != 0 {
			t.Errorf("%s: %+v", name, rep)
		}
	}
}

func TestBadHistories(t *testing.T) {
	for name, tt := range map[string]struct {
		ops  []*history.Op
		inv  string
		at   int
		want string
	}{
		"a fresh read misses an ack": {[]*history.Op{appends("p", 1, 2, 0, "a"), reads("c", 3, 4, 0, "", 0)},
			"INV-03", 1, "was told orders/0 ends at 0, after p was given offsets 0..0"},
		"a fresh read goes back": {[]*history.Op{appends("p", 1, 0, 0, "a"), reads("c", 2, 3, 0, "a", 1), reads("d", 4, 5, 0, "", 0)},
			"INV-03", 2, "after c was told it ends at 1"},
		"one offset twice": {[]*history.Op{appends("p", 1, 2, 0, "a"), appends("q", 3, 4, 0, "b")},
			"INV-03", 1, "q was given offsets 0..0 of orders/0, after p was given offsets 0..0"},
		"one offset twice at once": {[]*history.Op{appends("p", 1, 8, 0, "a"), appends("q", 2, 9, 0, "b")},
			"INV-03", 1, "offset 0 is not the record p was told is there"},
		"offsets against real time": {[]*history.Op{appends("p", 1, 2, 1, "a"), appends("q", 3, 4, 0, "b")},
			"INV-03", 0, "ends at 2, when only 1 records had been sent"},
		"a gap": {[]*history.Op{appends("p", 1, 2, 0, "a"), appends("p", 3, 4, 2, "b")},
			"INV-03", 1, "ends at 3, when only 2 records had been sent"},
		"records swapped": {[]*history.Op{appends("p", 1, 2, 0, "a"), appends("p", 3, 4, 1, "b"), reads("c", 5, 6, 0, "ba", 2)},
			"INV-03", 2, "offset 0 is not the record p was told is there"},
		"a refused append is read": {[]*history.Op{failed(appends("p", 1, 2, 0, "a")), reads("c", 3, 4, 0, "a", 1)},
			"INV-03", 1, "nobody had sent"},
		"a batch lands twice": {[]*history.Op{appends("p", 1, 0, 0, "a"), reads("c", 2, 3, 0, "aa", 2)},
			"INV-03", 1, "ends at 2, when only 1 records had been sent"},
		"a batch lands twice, with room": {[]*history.Op{appends("p", 1, 0, 0, "a"), appends("q", 2, 0, 0, "b"), reads("c", 3, 4, 0, "aa", 2)},
			"INV-03", 2, "no order"},
		"half a batch": {[]*history.Op{appends("p", 1, 0, 0, "ab"), reads("c", 2, 3, 0, "a", 1)},
			"INV-03", 1, "no order"},
		"a duplicate given new offsets": {[]*history.Op{duplicate(appends("p", 1, 8, 1, "a")), appends("q", 2, 3, 1, "b"), reads("c", 4, 5, 0, "ab", 2)},
			"INV-03", 0, "offset 1 is not the record q was told is there"},
		"read before it was sent": {[]*history.Op{reads("c", 1, 2, 0, "a", 1), appends("p", 3, 4, 0, "a")},
			"INV-03", 0, "nobody had sent"},
		"records past the end": {[]*history.Op{appends("p", 1, 2, 0, "ab"), reads("c", 3, 4, 0, "abc", 2)},
			"INV-03", 1, "nobody had sent"},
		"a short read of an end to come": {[]*history.Op{appends("p", 1, 2, 0, "ab"), reads("c", 3, 4, 0, "a", 3)},
			"INV-03", 1, "ends at 3, when only 2 records had been sent"},
		"a cached read of another record": {[]*history.Op{appends("p", 1, 2, 0, "a"), appends("p", 3, 4, 1, "b"), cached(reads("c", 5, 6, 0, "b", 1))},
			"INV-04", 2, "not the record p was told is there"},
		"cached reads that disagree": {[]*history.Op{appends("p", 1, 0, 0, "a"), appends("q", 2, 0, 0, "b"), cached(reads("c", 3, 4, 0, "a", 1)), cached(reads("d", 5, 6, 0, "b", 1))},
			"INV-04", 3, "not the record c read there"},
		"a cached read of nothing sent": {[]*history.Op{appends("p", 1, 2, 0, "a"), cached(reads("c", 3, 4, 0, "ax", 2))},
			"INV-04", 1, "nobody had sent"},
		"a cached read of a refused append": {[]*history.Op{failed(appends("p", 1, 2, 0, "a")), cached(reads("c", 3, 4, 0, "a", 1))},
			"INV-04", 1, "nobody had sent"},
		"a cached read from the future": {[]*history.Op{cached(reads("c", 1, 2, 0, "a", 1)), appends("p", 3, 4, 0, "a")},
			"INV-04", 0, "nobody had sent"},
		"a cached end past everything": {[]*history.Op{appends("p", 1, 2, 0, "a"), cached(reads("c", 3, 4, 0, "a", 5))},
			"INV-04", 1, "ends at 5, when only 1 records had been sent"},
	} {
		got := Check(tt.ops, DefaultBudget).Findings()
		if len(got) != 1 || got[0].Invariant != tt.inv || got[0].Op != tt.ops[tt.at] || !strings.Contains(got[0].Detail, tt.want) {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

func TestPartitionsAreCheckedApart(t *testing.T) {
	bad := []*history.Op{appends("p", 1, 2, 0, "a"), reads("c", 3, 4, 0, "", 0)}
	other := format.PartitionRef{Topic: "orders", Partition: 1}
	good := []*history.Op{appends("q", 1, 2, 0, "a"), reads("d", 3, 4, 0, "a", 1)}
	for _, o := range good {
		o.Ref = other
	}
	rep := Check(append(good, bad...), DefaultBudget)
	if len(rep.Partitions) != 2 || rep.Partitions[0].Verdict != Violated || rep.Partitions[1].Verdict != Linearizable {
		t.Fatalf("%+v", rep)
	}
}

func TestStalenessIsMeasuredFromTheFirstMissedAck(t *testing.T) {
	ops := []*history.Op{
		appends("p", 1, 10, 0, "a"), appends("p", 11, 20, 1, "b"), appends("p", 21, 30, 2, "c"),
		cached(reads("c", 25, 26, 0, "ab", 2)),
		cached(reads("c", 50, 51, 0, "a", 1)),
		cached(reads("c", 60, 61, 0, "abc", 3)),
		cached(reads("c", 70, 71, 0, "a", 2)),
	}
	p := Check(ops, DefaultBudget).Partitions[0]
	if p.Cached != 4 || p.Stale != 1 || p.Stalest != 30*time.Millisecond {
		t.Fatalf("%+v", p)
	}
}

// hard is a history no order explains, whose every order must be tried:
// appends with unknown offsets, all at once, and a read of one of them twice.
func hard(n int) []*history.Op {
	var ops []*history.Op
	for i := range n {
		o := windowed(appends(fmt.Sprintf("p%d", i), uint64(i+1), 1000, 0, ""))
		o.Records = []uint64{uint64(i + 1)}
		ops = append(ops, o)
	}
	r := reads("c", 2000, 2001, uint64(n-2), "", uint64(n))
	r.Records = []uint64{1, 1}
	return append(ops, r)
}

// What one other answer contradicts needs no search, so appends nobody
// answered, which make a search explode, cannot hide it.
func TestAContradictionIsFoundWithoutASearch(t *testing.T) {
	var lost []*history.Op
	for i := range uint64(40) {
		o := appends(fmt.Sprintf("p%d", i), i+1, 0, 0, "")
		o.Records = []uint64{i + 1}
		lost = append(lost, o)
	}
	for name, last := range map[string][]*history.Op{
		"a forgotten ack":   {appends("p", 100, 101, 0, "ab"), reads("c", 102, 103, 0, "", 1)},
		"an unknown record": {reads("c", 102, 103, 0, "z", 1)},
		"an offset reused":  {appends("p", 100, 103, 5, "a"), appends("q", 101, 104, 5, "b")},
		"too long a log":    {reads("c", 102, 103, 50, "", 41)},
	} {
		p := Check(append(slices.Clone(lost), last...), Budget{Ops: 1}).Partitions[0]
		if p.Verdict != Violated || len(p.Findings) != 1 || p.Findings[0].Op != last[len(last)-1] {
			t.Errorf("%s: %+v", name, p)
		}
	}
}

func TestACheckOutOfTimeIsInconclusiveNotAPass(t *testing.T) {
	start := time.Now()
	rep := Check(hard(40), Budget{Ops: 2000, Time: 50 * time.Millisecond})
	p := rep.Partitions[0]
	if p.Verdict != Inconclusive || rep.Inconclusive() != 1 || len(rep.Findings()) != 0 || !strings.Contains(p.Reason, "50ms") {
		t.Fatalf("%+v", p)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("a 50ms budget took %v", took)
	}
	if got := Check(hard(6), DefaultBudget).Findings(); len(got) != 1 {
		t.Fatalf("the same history, small: %+v", got)
	}
}

// long is a sequential history of n operations, every other one a read.
func long(n int) []*history.Op {
	var ops []*history.Op
	var log []uint64
	for i := range uint64(n) {
		if i%2 == 0 {
			o := appends("p", 2*i+1, 2*i+2, uint64(len(log)), "xy")
			o.Records = []uint64{2 * i, 2*i + 1}
			log = append(log, o.Records...)
			ops = append(ops, o)
			continue
		}
		o := reads("c", 2*i+1, 2*i+2, uint64(len(log))/2, "", uint64(len(log)))
		o.Records = log[o.First:]
		ops = append(ops, o)
	}
	return ops
}

func TestHistoriesPastTheBudgetAreCheckedInPart(t *testing.T) {
	b := Budget{Ops: 100, Time: 10 * time.Second}
	ops := long(300)
	p := Check(ops, b).Partitions[0]
	if p.Verdict != Inconclusive || p.Ops != 300 || p.Checked != 100 || !strings.Contains(p.Reason, "100 of 300") {
		t.Fatalf("%+v", p)
	}
	ops[51].End--
	if got := Check(ops, b).Findings(); len(got) != 1 || got[0].Op != ops[51] {
		t.Fatalf("a violation inside the budget: %+v", got)
	}
	ops[51].End++
	ops[251].End--
	if got := Check(ops, b).Findings(); len(got) != 1 || got[0].Op != ops[251] {
		t.Fatalf("a contradiction past it: %+v", got)
	}
}

func TestAFullBudgetOfOperationsFitsTheTime(t *testing.T) {
	p := Check(long(DefaultBudget.Ops), DefaultBudget).Partitions[0]
	if p.Verdict != Linearizable || p.Checked != DefaultBudget.Ops {
		t.Fatalf("%+v", p)
	}
}

// drawn is a history made from a real log: every operation takes effect at
// one point between its call and return, except appends that never do.
func drawn(t *rapid.T, most int) []*history.Op {
	var ops []*history.Op
	var log []uint64
	next := uint64(1)
	n := rapid.IntRange(1, most).Draw(t, "ops")
	for i := range n {
		// Points are 100 events apart, so stretching a call or a return by up
		// to 250 overlaps it with its neighbors.
		at := uint64(1000 + 100*i)
		before, after := uint64(rapid.IntRange(1, 250).Draw(t, "before")), uint64(rapid.IntRange(1, 250).Draw(t, "after"))
		o := &history.Op{Client: fmt.Sprintf("c%d", i), Agent: "agent-a", Ref: orders, Call: history.Point{Event: at - before}, Return: history.Point{Event: at + after}, Outcome: history.OK}
		if rapid.Bool().Draw(t, "append") {
			o.Kind, o.First = history.Append, uint64(len(log))
			for range rapid.IntRange(1, 3).Draw(t, "records") {
				o.Records = append(o.Records, next)
				next++
			}
			switch rapid.IntRange(0, 5).Draw(t, "fate") {
			case 0:
				o.Outcome, o.First, o.Return = history.Pending, 0, history.Point{}
				log = append(log, o.Records...)
			case 1:
				o.Outcome, o.First, o.Return = history.Pending, 0, history.Point{}
			case 2:
				o.Outcome, o.First = history.Failed, 0
			default:
				log = append(log, o.Records...)
			}
		} else {
			o.Kind, o.Fresh, o.End = history.Read, true, uint64(len(log))
			o.First = uint64(rapid.IntRange(0, len(log)).Draw(t, "from"))
			o.Records = append(o.Records, log[o.First:min(int(o.First)+rapid.IntRange(0, 5).Draw(t, "n"), len(log))]...)
		}
		ops = append(ops, o)
	}
	// Histories are recorded call by call.
	slices.SortStableFunc(ops, func(a, b *history.Op) int { return cmp.Compare(a.Call.Event, b.Call.Event) })
	return ops
}

func TestRealLogsAreAlwaysLinearizable(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		if rep := Check(drawn(t, 40), DefaultBudget); len(rep.Findings()) != 0 || rep.Inconclusive() != 0 {
			t.Fatalf("%+v", rep)
		}
	})
}

// A last read that forgets or invents a record is always caught, and blamed.
func TestATamperedReadIsAlwaysCaught(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ops := drawn(t, 40)
		log := uint64(0)
		for _, o := range ops {
			if o.Kind == history.Append && o.Outcome == history.OK {
				log = max(log, o.Next())
			}
		}
		// An honest reader would hear an end at or past every ack.
		r := reads("last", 100_000, 100_001, 0, "", 0)
		switch how := rapid.SampledFrom([]string{"forgets", "invents"}).Draw(t, "how"); {
		case how == "forgets" && log > 0:
			r.End = log - 1
		default:
			r.First, r.Records, r.End = log, []uint64{1 << 60}, log+1
		}
		got := Check(append(ops, r), DefaultBudget).Findings()
		if len(got) != 1 || got[0].Op != r {
			t.Fatalf("%+v", got)
		}
	})
}

// plain is the search without what other operations say of an append.
func plain(ops []*history.Op) porcupine.CheckResult {
	var all []step
	for _, o := range ops {
		all = append(all, step{op: o, placed: o.Kind == history.Append && o.Outcome == history.OK && !o.FirstUnknown, first: o.First})
	}
	return order(all, 10*time.Second)
}

// Neither the rules that need no search, nor what the search is told of
// where appends landed, may change what a plain search finds.
func TestShortcutsAgreeWithAPlainSearch(t *testing.T) {
	blamed, legal := 0, 0
	rapid.Check(t, func(t *rapid.T) {
		ops := drawn(t, 10)
		o := rapid.SampledFrom(ops).Draw(t, "op")
		by := uint64(rapid.IntRange(1, 2).Draw(t, "by"))
		switch rapid.IntRange(0, 5).Draw(t, "how") {
		case 5:
			o.FirstUnknown = o.Kind == history.Append
		case 0:
			o.First += by
		case 1:
			o.First -= min(by, o.First)
		case 2:
			o.End += by
		case 3:
			o.End -= min(by, o.End)
		default:
			if len(o.Records) > 0 {
				o.Records = slices.Clone(o.Records)
				o.Records[0] += by
			}
		}
		ops = settled(ops)
		want := plain(ops)
		if got := search(ops, 10*time.Second); got != want {
			t.Fatalf("the search says %v, a plain one %v", got, want)
		}
		if bad, why := refuted(ops); bad != nil {
			blamed++
			if want != porcupine.Illegal {
				t.Fatalf("%s, but a plain search says %v", why, want)
			}
		} else if want == porcupine.Ok {
			legal++
		}
	})
	if blamed == 0 || legal == 0 {
		t.Fatalf("%d histories broke a rule and %d were legal", blamed, legal)
	}
}

func BenchmarkCheckAFullBudget(b *testing.B) {
	ops := long(DefaultBudget.Ops)
	for b.Loop() {
		Check(ops, DefaultBudget)
	}
}
