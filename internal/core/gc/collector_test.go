package gc

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const (
	cluster = "c1"
	cg      = "orders.g0"
)

var (
	p0    = format.PartitionRef{Topic: "orders", Partition: 0}
	prodA = format.UUID{0x01, 0x93, 6: 0x70, 8: 0x80, 15: 0xa}
)

type world struct {
	t     *testing.T
	d     *coretest.Driver
	s     *memory.Store
	clock *env.Manual
	seq   uint64
	n     int
	told  []Verdict
	// parts are what a writer of this world serves, inline is its threshold and
	// every how many records there are to a checkpoint.
	parts  []format.PartitionRef
	inline int
	every  uint64
}

// newWorld has a writer that checkpoints every 4 records.
func newWorld(t *testing.T) *world { return newInlineWorld(t, 0, p0) }

func newInlineWorld(t *testing.T, inline int, parts ...format.PartitionRef) *world {
	return newWorldOf(t, 4, inline, parts...)
}

func newWorldOf(t *testing.T, every uint64, inline int, parts ...format.PartitionRef) *world {
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	w := &world{t: t, d: coretest.New(s, clock, 1), s: s, clock: clock, parts: parts, inline: inline, every: every}
	w.d.OnTell = func(_ string, body any) {
		if v, ok := body.(Verdict); ok {
			w.told = append(w.told, v)
		}
	}
	wr, err := writer.New(writer.Config{Cluster: cluster, CG: cg, Agent: "agent-a", Partitions: parts, MaxBatchDelay: time.Millisecond, CheckpointEvery: every, InlineBytes: inline}, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.d.Add("w", wr, 1)
	w.d.Start("w")
	return w
}

func (w *world) await(ref core.ClientRef) any {
	w.t.Helper()
	for range 100_000 {
		if r, ok := w.d.Reply(ref); ok {
			return r
		}
		if w.d.Queued() > 0 {
			w.d.Step()
			continue
		}
		w.d.Advance(time.Millisecond)
	}
	w.t.Fatal("no reply")
	return nil
}

func (w *world) append(n int) {
	w.t.Helper()
	for range n {
		r := w.await(w.d.Call("w", writer.Produce{Topic: p0.Topic, Producer: prodA, Seq: w.seq, Records: []format.Record{{Value: fmt.Appendf(nil, "v%d", w.seq)}}}))
		if r.(writer.Result).Code != core.Committed {
			w.t.Fatalf("append: %+v", r)
		}
		w.seq++
	}
	w.d.RunUntilIdle(time.Second)
}

func (w *world) trim(before uint64) {
	w.t.Helper()
	if r := w.await(w.d.Call("w", writer.Trim{Topic: p0.Topic, Before: before})); r.(writer.TrimResult).Code != core.OK {
		w.t.Fatalf("trim: %+v", r)
	}
	w.d.RunUntilIdle(time.Second)
}

// orphan uploads a segment that no record will name.
func (w *world) orphan(intents ...format.Intent) string {
	w.t.Helper()
	w.n++
	ms := w.clock.Wall().UnixMilli()
	body, _, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: 1, CreatedMs: ms, WriterAgent: "agent-b", Intents: intents},
		[]format.Block{{Topic: "orders", Producer: prodA, Seq: 1, Records: []format.Record{{Value: []byte("lost")}}}})
	if err != nil {
		w.t.Fatal(err)
	}
	key := format.SegmentKey(ms, "agent-b", 1, format.NewULID(uint64(ms), [10]byte{9, byte(w.n >> 8), byte(w.n)}))
	w.put(key, body)
	return key
}

func (w *world) put(key string, body []byte) {
	w.s.Put(context.Background(), store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()})
}

func (w *world) segments() []string {
	return slices.Sorted(func(yield func(string) bool) {
		for k := range maps.Keys(w.s.Snapshot()) {
			if strings.HasPrefix(k, "seg/") && !yield(k) {
				return
			}
		}
	})
}

// named maps each segment to the record that names it.
func (w *world) named() map[string]uint64 {
	out := map[string]uint64{}
	b := w.s.Snapshot()
	for gen := uint64(1); b[format.LogKey(cg, gen)] != nil; gen++ {
		c, err := format.DecodeCommit(b[format.LogKey(cg, gen)])
		if err != nil {
			w.t.Fatal(err)
		}
		for _, e := range c.Entries {
			for _, blk := range e.Blocks {
				out[blk.Segment] = gen
			}
		}
	}
	return out
}

func (w *world) collect(change func(*Config), req Collect) (Report, store.Usage) {
	w.t.Helper()
	cfg := Config{Cluster: cluster}
	if change != nil {
		change(&cfg)
	}
	w.n++
	name := fmt.Sprintf("gc%d", w.n)
	c, err := New(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Add(name, c, uint64(w.n))
	w.told = nil
	before := w.s.Usage()
	r := w.await(w.d.Call(name, req)).(Report)
	return r, w.s.Usage().Sub(before)
}

func TestACollectionTakesOrphansAndTrimmedSegments(t *testing.T) {
	w := newWorld(t)
	w.append(20)
	head := uint64(21)
	filled := []string{w.orphan(format.Intent{CG: cg, Gen: 3}), w.orphan(format.Intent{CG: cg, Gen: 9}, format.Intent{CG: cg, Gen: 10})}
	open := []string{
		w.orphan(format.Intent{CG: cg, Gen: head + 9}), w.orphan(format.Intent{CG: cg, Gen: 4}, format.Intent{CG: cg, Gen: head + 9}),
		w.orphan(format.Intent{CG: "ghosts.g0", Gen: 1}),
	}
	w.trim(8)
	w.append(4)
	var want, gone []string
	for seg, gen := range w.named() {
		// Record g holds offset g-2.
		if gen-2 < 8 {
			gone = append(gone, seg)
		} else {
			want = append(want, seg)
		}
	}
	want = append(want, open...)
	slices.Sort(want)
	all := w.segments()

	dry, _ := w.collect(nil, Collect{DryRun: true})
	if !slices.Equal(w.segments(), all) {
		t.Fatal("a dry run deleted something")
	}
	why := map[string]Reason{}
	for _, v := range w.told {
		if v.Bytes <= 0 || !v.DryRun {
			t.Fatalf("got %+v", v)
		}
		why[v.Key] = v.Why
	}
	if len(why) != 10+len(open) {
		t.Fatalf("a dry run told of %d segments", len(why))
	}
	for _, seg := range open {
		if why[seg] != Open || why[seg].Goes() {
			t.Fatalf("%s goes as %q", seg, why[seg])
		}
	}
	for _, seg := range filled {
		if why[seg] != Orphan {
			t.Fatalf("%s goes as %q", seg, why[seg])
		}
	}
	for _, seg := range gone {
		if why[seg] != Trimmed {
			t.Fatalf("%s goes as %q", seg, why[seg])
		}
	}

	got, _ := w.collect(nil, Collect{})
	if !slices.Equal(w.segments(), want) {
		t.Fatalf("left\n%v, want\n%v", w.segments(), want)
	}
	if got.Code != core.OK || got.Orphans.Segments != 2 || got.Trimmed.Segments != 8 || got.Open.Segments != 3 || got.Live.Segments != 16 || got.Deleted != 10 || got.Groups != 2 || got.Orphans.Bytes <= 0 {
		t.Fatalf("got %+v", got)
	}
	dry.DryRun, dry.Deleted, dry.Requests = false, got.Deleted, got.Requests
	if dry != got {
		t.Fatalf("the dry run said\n%+v, the real one\n%+v", dry, got)
	}
	if again, _ := w.collect(nil, Collect{}); again.Deleted != 0 || again.Orphans.Segments+again.Trimmed.Segments != 0 {
		t.Fatalf("a second run took more: %+v", again)
	}
}

func TestLiveSegmentsCostNothingButTheListing(t *testing.T) {
	w := newWorld(t)
	w.append(200)
	ckpts := 0
	for k := range w.s.Snapshot() {
		if strings.Contains(k, "/ckpt/") {
			ckpts++
		}
	}
	r, used := w.collect(func(c *Config) { c.Parallel = 1 }, Collect{})
	// One header to learn of the group, its checkpoints and the record they
	// end at, and two GETs for each segment they do not name yet.
	if r.Live.Segments != 200 || used.List != 2 || used.Get > uint64(1+ckpts+1+2*4) || used.Delete != 0 {
		t.Fatalf("%+v used %v with %d checkpoints", r, used, ckpts)
	}
	if r.Requests != (Requests{List: used.List, Get: used.Get}) {
		t.Fatalf("reported %+v, used %v", r.Requests, used)
	}
}

func TestYoungSegmentsAreLeftAlone(t *testing.T) {
	w := newWorld(t)
	w.append(5)
	old := w.orphan(format.Intent{CG: cg, Gen: 1})
	w.d.Advance(3 * time.Hour)
	for range 10 {
		w.orphan(format.Intent{CG: cg, Gen: 1})
	}
	r, used := w.collect(func(c *Config) { c.ListPage = 3 }, Collect{Grace: 2 * time.Hour})
	if r.Deleted != 1 || slices.Contains(w.segments(), old) || len(w.segments()) != 15 {
		t.Fatalf("got %+v, left %v", r, w.segments())
	}
	// Six old ones, then the listing ends at the first hour that is too
	// young. One more finds the group's checkpoint.
	if used.List != 3+1 {
		t.Fatalf("used %v", used)
	}
}

// A record no checkpoint covers yet still protects its segment.
func TestARecordAfterTheCheckpointKeepsItsSegment(t *testing.T) {
	w := newWorld(t)
	w.append(2)
	if r, _ := w.collect(nil, Collect{}); r.Live.Segments != 2 || r.Deleted != 0 || len(w.segments()) != 2 {
		t.Fatalf("got %+v", r)
	}
}

func TestAHeaderLongerThanTheFirstRead(t *testing.T) {
	w := newWorld(t)
	w.append(5)
	intents := []format.Intent{{CG: cg, Gen: 1}}
	long := strings.Repeat("g", 120)
	for i := range 60 {
		intents = append(intents, format.Intent{CG: fmt.Sprintf("%s%02d", long, i), Gen: 1})
	}
	seg := w.orphan(intents...)
	if r, _ := w.collect(nil, Collect{}); r.Open.Segments != 1 || r.Unreadable.Segments != 0 || !slices.Contains(w.segments(), seg) {
		t.Fatalf("got %+v", r)
	}
}

func TestWhatCannotBeReadIsKept(t *testing.T) {
	w := newWorld(t)
	w.append(9)
	bad := w.orphan(format.Intent{CG: cg, Gen: 3})
	w.put(bad, []byte("not a segment"))
	w.put("seg/readme.txt", []byte("hello"))
	r, _ := w.collect(nil, Collect{})
	if r.Code != core.OK || r.Unreadable.Segments != 2 || r.Deleted != 0 || len(w.segments()) != 11 {
		t.Fatalf("got %+v", r)
	}
}

// No later hash holds the last record to what it should be, so one bit wrong
// on the way could move a log start past live records.
func TestAHeadDamagedOnTheWayDeletesNothingLive(t *testing.T) {
	w := newWorld(t)
	w.append(13)
	w.trim(1)
	key := format.LogKey(cg, 15)
	head := w.s.Snapshot()[key]
	damaged := bytes.Replace(head, []byte(`"log_start":1`), []byte(`"log_start":3`), 1)
	if bytes.Equal(damaged, head) {
		t.Fatalf("no trim: %s", head)
	}
	hit := false
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if g, ok := eff.(core.StoreGet); !ok || node == "w" || g.Key != key || hit {
			return store.Result{}, false
		}
		hit = true
		return store.Result{Outcome: store.OK, Body: damaged, Size: int64(len(damaged))}, true
	}
	if r, _ := w.collect(nil, Collect{}); !hit || r.Code != core.OK || r.Deleted != 0 || r.Unreadable.Segments != 13 {
		t.Fatalf("hit %v, got %+v", hit, r)
	}
	if r, _ := w.collect(nil, Collect{}); r.Deleted != 1 || r.Live.Segments != 12 {
		t.Fatalf("the next run: %+v", r)
	}
}

// The store lost a record in the middle of a chain. Whatever is wrong with
// it, deleting makes it worse.
func TestAHoleInAChainKeepsItsSegments(t *testing.T) {
	w := newWorld(t)
	w.append(9)
	seg := w.orphan(format.Intent{CG: cg, Gen: 3})
	w.s.Delete(context.Background(), format.LogKey(cg, 3))
	r, _ := w.collect(nil, Collect{})
	if r.Deleted != 0 || !slices.Contains(w.segments(), seg) {
		t.Fatalf("got %+v", r)
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptChain {
		t.Fatalf("alerts %v", a)
	}
}

func TestStoreErrorsAreRetriedOrLeaveTheSegment(t *testing.T) {
	kinds := map[string]func(core.Effect) bool{
		"list seg": func(e core.Effect) bool { l, ok := e.(core.StoreList); return ok && l.Prefix == "seg/" },
		"header": func(e core.Effect) bool {
			g, ok := e.(core.StoreGet)
			return ok && strings.HasPrefix(g.Key, "seg/") && strings.Contains(g.Key, "agent-b")
		},
		"slot": func(e core.Effect) bool {
			g, ok := e.(core.StoreGet)
			return ok && g.Key == format.LogKey(cg, 3)
		},
		"group":  func(e core.Effect) bool { l, ok := e.(core.StoreList); return ok && strings.HasPrefix(l.Prefix, "cg/") },
		"delete": func(e core.Effect) bool { _, ok := e.(core.StoreDelete); return ok },
	}
	for name, is := range kinds {
		for _, outcome := range []store.Outcome{store.Transient, store.Ambiguous, store.Fatal} {
			for _, forever := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%v/%v", name, outcome, forever), func(t *testing.T) {
					w := newWorld(t)
					w.append(9)
					seg := w.orphan(format.Intent{CG: cg, Gen: 3})
					n := 0
					w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
						if node == "w" || !is(eff) || n >= 2 && !forever {
							return store.Result{}, false
						}
						n++
						return store.Result{Outcome: outcome}, true
					}
					r, _ := w.collect(nil, Collect{})
					kept := slices.Contains(w.segments(), seg)
					if outcome != store.Fatal && !forever {
						if kept || r.Code != core.OK || r.Deleted != 1 {
							t.Fatalf("an error that passes: %+v", r)
						}
						return
					}
					if !kept || r.Deleted != 0 {
						t.Fatalf("got %+v", r)
					}
					switch name {
					case "list seg":
						if r.Code != core.Unavailable || r.Reason == "" {
							t.Fatalf("got %+v", r)
						}
					case "delete":
						if r.Failed != 1 || r.Orphans.Segments != 1 {
							t.Fatalf("got %+v", r)
						}
					default:
						if r.Code != core.OK || r.Unreadable.Segments == 0 {
							t.Fatalf("got %+v", r)
						}
					}
				})
			}
		}
	}
}

func TestABudgetThatRunsOutEndsTheRun(t *testing.T) {
	w := newWorld(t)
	w.append(9)
	w.orphan(format.Intent{CG: cg, Gen: 3})
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		_, get := eff.(core.StoreGet)
		return store.Result{Outcome: store.Exhausted}, node != "w" && get
	}
	if r, _ := w.collect(nil, Collect{}); r.Code != core.Unavailable || !strings.Contains(r.Reason, "budget") {
		t.Fatalf("got %+v", r)
	}
}

// Two collectors on one bucket, their requests interleaved at random,
// delete what one would and trip over nothing.
func TestTwoCollectorsAtOnce(t *testing.T) {
	for seed := range uint64(50) {
		w := newWorld(t)
		w.append(12)
		for gen := range uint64(8) {
			w.orphan(format.Intent{CG: cg, Gen: gen + 1})
		}
		w.trim(6)
		w.append(4)
		var refs []core.ClientRef
		for i := range uint64(2) {
			c, err := New(Config{Cluster: cluster, Parallel: 3})
			if err != nil {
				t.Fatal(err)
			}
			name := fmt.Sprintf("gc%d", i)
			w.d.Add(name, c, seed*2+i)
			refs = append(refs, w.d.Call(name, Collect{}))
		}
		var deleted uint64
		for _, ref := range refs {
			r := w.await(ref).(Report)
			if r.Code != core.OK || r.Failed != 0 || r.Unreadable.Segments != 0 {
				t.Fatalf("seed %d: %+v", seed, r)
			}
			deleted += r.Deleted
		}
		if left := len(w.segments()); left != 10 || deleted < 14 || len(w.d.Alerts()) != 0 {
			t.Fatalf("seed %d: %d left, %d deletes, alerts %v", seed, left, deleted, w.d.Alerts())
		}
	}
}

func TestBadRequests(t *testing.T) {
	if _, err := New(Config{Cluster: "bad id"}); err == nil {
		t.Fatal("accepted a bad cluster id")
	}
	w := newWorld(t)
	w.append(5)
	c, err := New(Config{Cluster: cluster})
	if err != nil {
		t.Fatal(err)
	}
	w.d.Add("gc", c, 1)
	if r := w.await(w.d.Call("gc", "collect")).(Report); r.Code != core.InvalidRequest {
		t.Fatalf("got %+v", r)
	}
	if r := w.await(w.d.Call("gc", Collect{Grace: -1})).(Report); r.Code != core.InvalidRequest {
		t.Fatalf("got %+v", r)
	}
	first, second := w.d.Call("gc", Collect{}), w.d.Call("gc", Collect{})
	if r := w.await(second).(Report); r.Code != core.Unavailable {
		t.Fatalf("a second run at the same time: %+v", r)
	}
	if r := w.await(first).(Report); r.Code != core.OK {
		t.Fatalf("got %+v", r)
	}
	if r := w.await(w.d.Call("gc", Collect{})).(Report); r.Code != core.OK || r.Live.Segments != 5 {
		t.Fatalf("a run after the first: %+v", r)
	}
}
