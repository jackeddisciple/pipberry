package gc

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

var p1 = format.PartitionRef{Topic: "orders", Partition: 1}

// liveInline are the records of a full log with inline data that is live by
// the log starts of generation at.
func liveInline(t *testing.T, full map[string][]byte, at uint64) []uint64 {
	t.Helper()
	st := chain.New(producer.Config{})
	var recs []*format.Commit
	for gen := uint64(1); gen <= at && full[format.LogKey(cg, gen)] != nil; gen++ {
		c, err := st.ApplyBytes(full[format.LogKey(cg, gen)])
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, c)
	}
	var out []uint64
	for _, c := range recs {
		if slices.ContainsFunc(c.Entries, func(e format.Entry) bool {
			p, _ := st.Partition(e.Ref())
			return e.Blocks[0].IsInline() && e.Offsets.Last >= p.LogStart
		}) {
			out = append(out, c.Gen)
		}
	}
	return out
}

// allowedInline is allowed for a log with inline data: nothing goes from the
// oldest record on that holds some a reader may still ask for.
func allowedInline(t *testing.T, full, left map[string][]byte) (records []uint64, pin uint64) {
	records, anchor := allowed(t, left)
	if live := liveInline(t, full, anchor); len(live) > 0 {
		pin = live[0]
		records = slices.DeleteFunc(records, func(gen uint64) bool { return gen >= pin })
	}
	return records, pin
}

// kept checks that all live inline data is where it was.
func kept(t *testing.T, full, left map[string][]byte) {
	t.Helper()
	for _, gen := range liveInline(t, full, 1<<62) {
		if key := format.LogKey(cg, gen); !bytes.Equal(full[key], left[key]) {
			t.Fatalf("record %d with live inline data is gone", gen)
		}
	}
}

// mirror adds what is new in b to full. A slot that was filled keeps its
// record, as only a late takeover can land there once that was pruned.
func mirror(full, b map[string][]byte) {
	for key, raw := range b {
		if full[key] == nil {
			full[key] = raw
		}
	}
}

func TestInlineDataKeepsItsRecords(t *testing.T) {
	w := newInlineWorld(t, format.MaxInline, p0)
	w.append(9)
	w.owned("agent-b")
	w.append(30)
	w.trim(25)
	w.append(40)
	full := w.s.Snapshot()
	gone, pin := allowedInline(t, full, full)
	if len(gone) < 15 || pin == 0 {
		t.Fatalf("%d records can go below %d", len(gone), pin)
	}
	dry, _ := w.prune(nil, Prune{DryRun: true})
	r, told := w.prune(nil, Prune{})
	left := w.s.Snapshot()
	want := slices.DeleteFunc(gensOf(full, "log"), func(gen uint64) bool { return slices.Contains(gone, gen) })
	if !slices.Equal(gensOf(left, "log"), want) {
		t.Fatalf("left %v, want %v", gensOf(left, "log"), want)
	}
	if r.Code != core.OK || r.Kept+r.Failed != 0 || r.Records != uint64(len(gone)) || dry.Records != r.Records || dry.Checkpoints != r.Checkpoints || len(told) != 1 || told[0].Below != pin {
		t.Fatalf("got %+v, told %+v, dry %+v", r, told, dry)
	}
	kept(t, full, left)
	w.same(full, left)

	// With the oldest record in use there is nothing to do, and that takes no
	// replay to see.
	if again, told := w.prune(nil, Prune{}); again.Records+again.Checkpoints+again.Kept != 0 || len(told) != 0 || again.Requests.Get > 3 || again.Requests.List > 4 {
		t.Fatalf("again: %+v %+v", again, told)
	}

	// Trimmed to its end, the log is one like any other.
	w.trim(1 << 40)
	w.append(12)
	w.trim(1 << 40)
	for range 12 {
		w.trim(0)
		w.append(1)
		w.trim(1 << 40)
	}
	full2 := w.s.Snapshot()
	mirror(full, full2)
	gone, _ = allowedInline(t, full, full2)
	if r, _ = w.prune(nil, Prune{}); r.Records != uint64(len(gone)) || len(gone) < 40 || r.Kept != 0 {
		t.Fatalf("after the trims: %+v, want %d records", r, len(gone))
	}
	w.same(full, w.s.Snapshot())
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// What a run costs goes by what it deletes, not by how much inline data the
// log holds.
func TestLiveInlineDataIsNotReplayed(t *testing.T) {
	reads := func(live int) (records int) {
		w := newInlineWorld(t, format.MaxInline, p0)
		w.append(60)
		w.trim(50)
		w.append(live)
		w.d.OnHandle = func(e coretest.Entry) {
			for _, eff := range e.Effects {
				if g, ok := eff.(core.StoreGet); ok && strings.HasPrefix(g.Key, "cg/"+cg+"/log/") {
					records++
				}
			}
		}
		if r, _ := w.prune(nil, Prune{}); r.Kept != 0 || r.Records < 40 {
			t.Fatalf("%d live: %+v", live, r)
		}
		return records
	}
	if few, many := reads(20), reads(400); few != many || few > 60+3*4 {
		t.Fatalf("%d records read with 20 live ones and %d with 400", few, many)
	}
}

// A run that starts where another one stopped, at a milestone with live data,
// has records marked to go before it learns that they come after that.
func TestAPrunedLogKeepsWhatFollowsLiveInlineData(t *testing.T) {
	w := newWorldOf(t, 20, 150, p0)
	full := map[string][]byte{}
	for gen := uint64(2); gen <= 62; gen++ {
		value := []byte("v")
		if gen < stride || gen == stride+1 {
			value = bytes.Repeat(value, 200)
		}
		if r := w.await(w.d.Call("w", writer.Produce{Topic: p0.Topic, Producer: prodA, Seq: gen - 2, Records: []format.Record{{Value: value}}})).(writer.Result); r.Code != core.Committed {
			t.Fatalf("append: %+v", r)
		}
	}
	w.d.RunUntilIdle(time.Second)
	mirror(full, w.s.Snapshot())
	for run, want := range []uint64{stride - 2, 0} {
		if r, told := w.prune(nil, Prune{}); r.Records != want || r.Kept+r.Failed != 0 {
			t.Errorf("run %d: %+v, told %+v, want %d records", run+1, r, told, want)
		}
		kept(t, full, w.s.Snapshot())
	}
	w.same(full, w.s.Snapshot())
}

// Pruned while batches went to segments, the log goes on being pruned when
// they go inline, and once more when they no longer do.
func TestPruningAcrossAChangeOfThreshold(t *testing.T) {
	w := newInlineWorld(t, 0, p0)
	w.append(1)
	full := map[string][]byte{}
	step := func(inline int, agent string) {
		w.inline = inline
		w.owned(agent)
		for range 3 {
			w.append(25)
			w.trim(w.seq - 15)
			w.append(7)
			before := w.s.Snapshot()
			mirror(full, before)
			gone, _ := allowedInline(t, full, before)
			r, told := w.prune(nil, Prune{})
			if r.Kept+r.Failed != 0 || r.Records != uint64(len(gone)) {
				t.Fatalf("%s: %+v, want %d records, told %+v", agent, r, len(gone), told)
			}
			kept(t, full, w.s.Snapshot())
			w.same(full, w.s.Snapshot())
		}
	}
	step(0, "agent-b")
	step(format.MaxInline, "agent-c")
	step(0, "agent-d")
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// Two partitions with trims of their own, batches of either kind, takeovers,
// runs that die: whatever happens, live data stays and what may go does.
func TestRandomLogsWithInlineDataArePrunedRight(t *testing.T) {
	var pruned, pinned atomic.Int64
	t.Run("seeds", func(t *testing.T) {
		for seed := range uint64(200) {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				records, below := randomPrunes(t, rand.New(rand.NewPCG(seed, 0x3917)))
				pruned.Add(int64(records))
				pinned.Add(int64(below))
			})
		}
	})
	if pruned.Load() < 1000 || pinned.Load() < 20 {
		t.Fatalf("%d records pruned, %d times below live inline data", pruned.Load(), pinned.Load())
	}
}

// randomPrunes returns how many records went, and how many runs had to stop
// below live inline data.
func randomPrunes(t *testing.T, r *rand.Rand) (pruned, pinned int) {
	// Checkpoints are further apart than milestones, as they are in practice,
	// or closer together.
	w := newWorldOf(t, []uint64{4, 11, 20}[r.IntN(3)], []int{120, 200, format.MaxInline}[r.IntN(3)], p0, p1)
	full, seq := map[string][]byte{}, map[format.PartitionRef]uint64{}
	for round := range 6 {
		for range 5 + r.IntN(30) {
			ref := w.parts[r.IntN(2)]
			rec := format.Record{Value: bytes.Repeat([]byte("v"), r.IntN(150))}
			if res := w.await(w.d.Call("w", writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: prodA, Seq: seq[ref], Records: []format.Record{rec}})).(writer.Result); res.Code != core.Committed {
				t.Fatalf("append: %+v", res)
			}
			seq[ref]++
			if r.IntN(12) == 0 {
				ref := w.parts[r.IntN(2)]
				w.await(w.d.Call("w", writer.Trim{Topic: ref.Topic, Partition: ref.Partition, Before: uint64(r.IntN(int(seq[ref] + 1)))}))
			}
		}
		if r.IntN(3) == 0 {
			w.owned(fmt.Sprintf("agent-%d", round))
		}
		w.d.RunUntilIdle(time.Second)
		before := w.s.Snapshot()
		mirror(full, before)
		if r.IntN(3) == 0 {
			w.dies(r)
			kept(t, full, w.s.Snapshot())
			w.same(full, w.s.Snapshot())
		}
		res, told := w.prune(func(c *Config) { c.Parallel = 1 + r.IntN(40) }, Prune{})
		if res.Code != core.OK || res.Failed+res.Kept != 0 {
			t.Fatalf("round %d: %+v, told %+v", round, res, told)
		}
		left := w.s.Snapshot()
		kept(t, full, left)
		w.same(full, left)
		gone, pin := allowedInline(t, full, before)
		if still := slices.DeleteFunc(gone, func(gen uint64) bool { return left[format.LogKey(cg, gen)] == nil }); len(still) > 0 {
			t.Fatalf("round %d: records %v below %d could go, told %+v", round, still, pin, told)
		}
		pruned += int(res.Records)
		if again, told := w.prune(nil, Prune{}); again.Records != 0 || again.Kept+again.Failed != 0 {
			t.Fatalf("round %d: another run at once has %+v to do, told %+v", round, again, told)
		}
		kept(t, full, w.s.Snapshot())
		if pin == 0 {
			continue
		}
		if res.Records > 0 {
			pinned++
		}
		// A reader may still start at any checkpoint after the oldest live data.
		cks := gensOf(left, "ckpt")
		cks = cks[max(slices.IndexFunc(cks, func(ck uint64) bool { return ck >= pin }), 0):]
		for _, ck := range cks[:min(len(cks), format.PruneKeep)] {
			if res := w.commits(left, ck+1); res.Code != core.OK || res.State.Head() != ck {
				t.Fatalf("round %d: checkpoint %d does not lead back to all that was live, which starts at %d", round, ck, pin)
			}
		}
	}
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
	return pruned, pinned
}

// dies starts a run and kills it somewhere on the way.
func (w *world) dies(r *rand.Rand) {
	w.t.Helper()
	m, err := NewPruner(Config{Cluster: cluster, Stride: stride, Parallel: 16})
	if err != nil {
		w.t.Fatal(err)
	}
	w.n++
	name := fmt.Sprintf("dies%d", w.n)
	w.d.Add(name, m, uint64(w.n))
	w.d.Call(name, Prune{})
	for range r.IntN(400) {
		if !w.d.Step() {
			w.d.Advance(time.Millisecond)
		}
	}
	w.d.Crash(name, func(core.Effect) bool { return r.IntN(2) == 0 })
	w.d.RunUntilIdle(time.Second)
}

// Segments of commits next to inline ones are collected as ever.
func TestTheCollectorPassesOverInlineBlocks(t *testing.T) {
	w := newInlineWorld(t, 90, p0)
	for i := range 40 {
		value := bytes.Repeat([]byte("x"), 100*(i%2))
		r := w.await(w.d.Call("w", writer.Produce{Topic: p0.Topic, Producer: prodA, Seq: w.seq, Records: []format.Record{{Value: value}}}))
		if r.(writer.Result).Code != core.Committed {
			t.Fatalf("append: %+v", r)
		}
		w.seq++
	}
	w.d.RunUntilIdle(time.Second)
	if n := len(w.segments()); n != 20 {
		t.Fatalf("%d segments", n)
	}
	w.trim(20)
	r, _ := w.collect(nil, Collect{})
	if r.Code != core.OK || r.Trimmed.Segments != 10 || r.Live.Segments != 10 || r.Deleted != 10 || len(w.segments()) != 10 {
		t.Fatalf("got %+v", r)
	}
}
