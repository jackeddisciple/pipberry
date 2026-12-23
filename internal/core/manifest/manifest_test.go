package manifest_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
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
	p1    = format.PartitionRef{Topic: "orders", Partition: 1}
	prodA = format.UUID{0x01, 0x93, 6: 0x70, 8: 0x80, 15: 0xa}
)

// host runs one manifest.Run as a machine.
type host struct {
	cfg  manifest.Config
	ids  core.IDs
	run  *manifest.Run
	from core.ClientRef
}

func (h *host) Handle(ev core.Event, e env.Env) []core.Effect {
	var out []core.Effect
	switch ev := ev.(type) {
	case core.Request:
		h.from = ev.From
		h.run, out = manifest.Start(h.cfg, &h.ids, e)
	case core.StoreResult:
		out = h.run.Handle(ev, e)
	case core.TimerFired:
		out = h.run.Handle(ev, e)
	case core.Start:
		return nil
	}
	if res, ok := h.run.Done(); ok && h.from != 0 {
		out = append(out, core.Reply{To: h.from, Body: *res})
		h.from = 0
	}
	return out
}

type world struct {
	t     *testing.T
	d     *coretest.Driver
	s     *memory.Store
	seq   map[format.PartitionRef]uint64
	loads int
}

// newWorld has a writer that checkpoints every 4 records.
func newWorld(t *testing.T) *world {
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	w := &world{t: t, d: coretest.New(s, clock, 1), s: s, seq: map[format.PartitionRef]uint64{}}
	wr, err := writer.New(writer.Config{Cluster: cluster, CG: cg, Agent: "agent-a", Partitions: []format.PartitionRef{p0, p1}, MaxBatchDelay: time.Millisecond, CheckpointEvery: 4}, nil)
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

func (w *world) append(ref format.PartitionRef, n int) {
	w.t.Helper()
	for range n {
		w.d.Advance(10 * time.Millisecond)
		r := w.await(w.d.Call("w", writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: prodA, Seq: w.seq[ref], Records: []format.Record{{Value: fmt.Appendf(nil, "v%d", w.seq[ref])}}}))
		if r.(writer.Result).Code != core.Committed {
			w.t.Fatalf("append: %+v", r)
		}
		w.seq[ref]++
	}
	w.d.RunUntilIdle(time.Second)
}

func (w *world) trim(ref format.PartitionRef, before uint64) {
	w.t.Helper()
	if r := w.await(w.d.Call("w", writer.Trim{Topic: ref.Topic, Partition: ref.Partition, Before: before})); r.(writer.TrimResult).Code != core.OK {
		w.t.Fatalf("trim: %+v", r)
	}
	w.d.RunUntilIdle(time.Second)
}

func (w *world) load(change func(*manifest.Config)) (manifest.Result, store.Usage) {
	w.t.Helper()
	cfg := manifest.Config{Cluster: cluster, CG: cg, Timed: true}
	if change != nil {
		change(&cfg)
	}
	w.loads++
	name := fmt.Sprintf("m%d", w.loads)
	w.d.Add(name, &host{cfg: cfg}, 9)
	before := w.s.Usage()
	res := w.await(w.d.Call(name, struct{}{})).(manifest.Result)
	return res, w.s.Usage().Sub(before)
}

func (w *world) checkpoints() []string {
	var out []string
	for key := range w.s.Snapshot() {
		if strings.Contains(key, "/ckpt/") {
			out = append(out, key)
		}
	}
	slices.Sort(out)
	return out
}

func (w *world) put(key string, body []byte) {
	w.s.Put(context.Background(), store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()})
}

func (w *world) edit(key string, change func(*format.Checkpoint)) {
	w.t.Helper()
	ck, err := format.DecodeCheckpoint(w.s.Snapshot()[key])
	if err != nil {
		w.t.Fatal(err)
	}
	change(ck)
	raw, err := format.EncodeCheckpoint(ck)
	if err != nil {
		w.t.Fatal(err)
	}
	w.put(key, raw)
}

// verify replays the log and requires that a load continued from its state
// ends where the chain does, and that its commits are the appends at or
// below that state that hold live offsets, and none that never happened.
func (w *world) verify(res manifest.Result) {
	w.t.Helper()
	if res.Code != core.OK {
		w.t.Fatalf("load: %s", res.Reason)
	}
	b := w.s.Snapshot()
	full, cont := chain.New(producer.Config{}.WithDefaults()), res.State.Clone()
	base := cont.Head()
	var want []format.ManifestCommit
	for gen := uint64(1); b[format.LogKey(cg, gen)] != nil; gen++ {
		c, err := full.ApplyBytes(b[format.LogKey(cg, gen)])
		if err != nil {
			w.t.Fatal(err)
		}
		if gen > base {
			if _, err := cont.ApplyBytes(b[format.LogKey(cg, gen)]); err != nil {
				w.t.Fatalf("record %d does not continue the load at %d: %v", gen, base, err)
			}
		} else if c.Kind == format.KindAppend {
			want = append(want, format.ManifestCommit{Gen: gen, CreatedMs: c.CreatedMs, Entries: c.Entries})
		}
	}
	for _, ref := range full.Partitions() {
		a, _ := full.Partition(ref)
		if z, _ := cont.Partition(ref); a != z {
			w.t.Fatalf("%v is %+v, replay says %+v", ref, z, a)
		}
	}
	if len(res.Commits) == 0 {
		want = slices.DeleteFunc(want, func(c format.ManifestCommit) bool { return !live(full, c) })
	} else {
		want = want[slices.IndexFunc(want, func(c format.ManifestCommit) bool { return c.Gen == res.Commits[0].Gen }):]
	}
	if diff := cmp.Diff(want, res.Commits); diff != "" {
		w.t.Fatalf("commits (-chain +load):\n%s", diff)
	}
}

func live(st *chain.State, c format.ManifestCommit) bool {
	return slices.ContainsFunc(c.Entries, func(e format.Entry) bool {
		p, _ := st.Partition(e.Ref())
		return e.Offsets.Last >= p.LogStart
	})
}

func TestALoadReadsCheckpointsInsteadOfTheLog(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 40)
	n := len(w.checkpoints())
	res, used := w.load(nil)
	w.verify(res)
	if n < 9 || used.List != 1 || used.Get != uint64(n)+1 {
		t.Fatalf("%d checkpoints, used %v", n, used)
	}
}

func TestALoadStopsAtTheLogStart(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 20)
	w.append(p1, 2)
	w.append(p0, 60)
	w.trim(p0, 78)
	w.append(p0, 4)
	res, _ := w.load(func(c *manifest.Config) { c.ReadAhead = 1 })
	w.verify(res)
	// p1 still holds what it got after 20 commits, so the walk goes there
	// and no further.
	if first := res.Commits[0].Gen; first < 15 || first > 22 {
		t.Fatalf("the load starts at commit %d", first)
	}
	w.trim(p1, 2)
	w.append(p0, 4)
	res, used := w.load(func(c *manifest.Config) { c.ReadAhead = 1 })
	w.verify(res)
	if used.Get > 5 {
		t.Fatalf("a load of a short log used %v", used)
	}
}

func TestAGroupWithoutCheckpointsStartsAtGenesis(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 1)
	res, used := w.load(nil)
	w.verify(res)
	if res.State.Head() != 0 || res.Commits != nil || used.List != 1 || used.Get != 0 {
		t.Fatalf("head %d, used %v", res.State.Head(), used)
	}
}

func TestAGapStartsFromTheOlderCheckpoint(t *testing.T) {
	for name, breaks := range map[string]func(w *world, keys []string){
		"missing":     func(w *world, keys []string) { w.s.Delete(context.Background(), keys[1]) },
		"unreadable":  func(w *world, keys []string) { w.put(keys[1], []byte(`{}`)) },
		"other bytes": func(w *world, keys []string) { w.edit(keys[1], func(ck *format.Checkpoint) { ck.Prev = nil }) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.append(p0, 20)
			keys := w.checkpoints()
			breaks(w, keys)
			_, want, _ := format.ParseCheckpointKey(keys[2])
			if name == "other bytes" {
				// It is whole, only not the one the newest links to.
				_, want, _ = format.ParseCheckpointKey(keys[1])
			}
			res, _ := w.load(nil)
			w.verify(res)
			if res.State.Head() != want {
				t.Fatalf("the load starts at %d, not at %d", res.State.Head(), want)
			}
		})
	}
}

func TestACheckpointThatDoesNotFitItsRecordIsPassedOver(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 20)
	keys := w.checkpoints()
	w.edit(keys[0], func(ck *format.Checkpoint) { ck.SHA256[0]++ })
	res, _ := w.load(nil)
	w.verify(res)
	if _, want, _ := format.ParseCheckpointKey(keys[1]); res.State.Head() != want {
		t.Fatalf("the load starts at %d, not at %d", res.State.Head(), want)
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptCheckpoint {
		t.Fatalf("alerts %v", a)
	}
}

func TestManifestsWithoutTimesOnlyServeThoseWhoNeedNone(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 20)
	for _, key := range slices.Backward(w.checkpoints()) {
		w.edit(key, func(ck *format.Checkpoint) {
			ck.Format = 1
			for i := range ck.Manifest.Commits {
				ck.Manifest.Commits[i].CreatedMs = 0
			}
			if ck.Prev != nil {
				ck.Prev.SHA256 = format.SumSHA256(w.s.Snapshot()[format.CheckpointKey(cg, ck.Prev.Gen)])
			}
		})
	}
	res, _ := w.load(nil)
	w.verify(res)
	if res.State.Head() != 0 {
		t.Fatalf("a load that needs times starts at %d", res.State.Head())
	}
	res, _ = w.load(func(c *manifest.Config) { c.Timed = false })
	if res.State.Head() == 0 || len(res.Commits) == 0 {
		t.Fatalf("a load that needs no times starts at %d", res.State.Head())
	}
	// Nothing live is in them, so nothing about them is needed.
	w.trim(p0, 20)
	w.append(p1, 4)
	res, _ = w.load(nil)
	w.verify(res)
	if res.State.Head() == 0 {
		t.Fatal("a trimmed log still needs the old manifests")
	}
}

func TestLongListingsArePagedOnlyAsFarAsNeeded(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 40)
	n := len(w.checkpoints())
	res, used := w.load(func(c *manifest.Config) { c.ListPage = 3 })
	w.verify(res)
	if used.List != uint64(n+2)/3 {
		t.Fatalf("%d checkpoints took %v", n, used)
	}
	w.trim(p0, 40)
	w.append(p0, 4)
	if res, used = w.load(func(c *manifest.Config) { c.ListPage, c.ReadAhead = 3, 1 }); used.List != 1 {
		t.Fatalf("a short log took %v", used)
	}
	w.verify(res)
	if res, _ = w.load(func(c *manifest.Config) { c.ListPage, c.ListAll = 3, true }); len(res.Listed) != len(w.checkpoints()) {
		t.Fatalf("listed %v", res.Listed)
	}
}

// Chain pruning may take a checkpoint away between the listing and the read.
func TestAPrunedCheckpointStartsTheLoadOver(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 40)
	gone := false
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if g, ok := eff.(core.StoreGet); ok && node != "w" && strings.Contains(g.Key, "/ckpt/") && !gone {
			gone = true
			return store.Result{Outcome: store.NotFound}, true
		}
		return store.Result{}, false
	}
	res, used := w.load(nil)
	w.verify(res)
	if used.List != 2 {
		t.Fatalf("used %v", used)
	}
}

func TestStoreErrors(t *testing.T) {
	for _, op := range []string{"list", "ckpt", "record"} {
		for _, outcome := range []store.Outcome{store.Transient, store.Fatal} {
			t.Run(op+"/"+outcome.String(), func(t *testing.T) {
				w := newWorld(t)
				w.append(p0, 20)
				failed := 0
				w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
					if node == "w" || failed > 2 {
						return store.Result{}, false
					}
					hit := false
					switch e := eff.(type) {
					case core.StoreList:
						hit = op == "list"
					case core.StoreGet:
						hit = op == "ckpt" && strings.Contains(e.Key, "/ckpt/") || op == "record" && strings.Contains(e.Key, "/log/")
					}
					if hit {
						failed++
					}
					return store.Result{Outcome: outcome}, hit
				}
				res, _ := w.load(nil)
				if outcome == store.Fatal {
					if res.Code != core.Unavailable || res.Reason == "" {
						t.Fatalf("got %+v", res)
					}
					return
				}
				w.verify(res)
				if res.State.Head() == 0 {
					t.Fatal("transient errors cost the checkpoints")
				}
			})
		}
	}
}

func TestADamagedReadIsReadAgain(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 20)
	flips := 0
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if g, ok := eff.(core.StoreGet); ok && node != "w" && strings.Contains(g.Key, "/ckpt/") && flips < 2 {
			flips++
			return store.Result{Outcome: store.OK, Body: []byte(`{"format":2}`)}, true
		}
		return store.Result{}, false
	}
	res, _ := w.load(func(c *manifest.Config) { c.ReadAhead = 1 })
	w.verify(res)
	if _, want, _ := format.ParseCheckpointKey(w.checkpoints()[0]); res.State.Head() != want || len(w.d.Alerts()) != 0 {
		t.Fatalf("the load starts at %d, not at %d; alerts %v", res.State.Head(), want, w.d.Alerts())
	}
}

func TestBadIDsFailTheLoad(t *testing.T) {
	w := newWorld(t)
	if res, _ := w.load(func(c *manifest.Config) { c.CG = "bad cg" }); res.Code != core.Unavailable {
		t.Fatalf("got %+v", res)
	}
}

// The record a checkpoint describes may be pruned between the two reads,
// but by then there are newer checkpoints.
func TestAPrunedRecordStartsTheLoadOver(t *testing.T) {
	for _, stride := range []format.Stride{0, 7} {
		w := newWorld(t)
		w.append(p0, 40)
		gone := false
		w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
			if g, ok := eff.(core.StoreGet); ok && node != "w" && strings.Contains(g.Key, "/log/") && !gone {
				gone = true
				return store.Result{Outcome: store.NotFound}, true
			}
			return store.Result{}, false
		}
		res, used := w.load(func(c *manifest.Config) { c.Stride = stride })
		w.verify(res)
		if again := used.List == 2; again != (stride != 0) || (len(w.d.Alerts()) == 0) != again {
			t.Fatalf("stride %d: used %v, alerts %v", stride, used, w.d.Alerts())
		}
	}
}

func TestALoadBelowACheckpointLeavesItOut(t *testing.T) {
	w := newWorld(t)
	w.append(p0, 40)
	all, _ := w.load(nil)
	res, _ := w.load(func(c *manifest.Config) { c.Below = all.State.Head() })
	w.verify(res)
	if res.State.Head() >= all.State.Head() || res.State.Head() != all.Chain[1].Gen {
		t.Fatalf("loaded %d, the newest is %d", res.State.Head(), all.State.Head())
	}
}

// A manifest may span checkpoints written meanwhile. If the one it links to
// cannot be used, those it spans still lead back, and in a pruned log they
// are all there is.
func TestAChainThatBreaksOffGoesBackToWhatItSkipped(t *testing.T) {
	bad := func(i int) func(*world, []string) {
		return func(w *world, keys []string) { w.put(keys[i], []byte(`{}`)) }
	}
	for name, tc := range map[string]struct {
		from   uint64 // what the newest links to; there are checkpoints at 4, 8, 12 and so on
		other  bool   // it does so by other bytes
		breaks func(w *world, keys []string)
		skips  int // checkpoints passed over
	}{
		"nothing wrong":                {from: 4},
		"a skipped one is unreadable":  {from: 4, breaks: bad(2)},
		"other bytes":                  {from: 4, other: true, skips: 1},
		"one that is gone":             {from: 6, skips: 1},
		"one that is gone, one is bad": {from: 6, breaks: bad(1), skips: 2},
		"one older than all":           {from: 2, skips: 1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.append(p0, 32)
			keys := w.checkpoints()
			sums, all := map[uint64]format.Hash{}, []format.ManifestCommit(nil)
			for _, key := range slices.Backward(keys) {
				raw := w.s.Snapshot()[key]
				ck, err := format.DecodeCheckpoint(raw)
				if err != nil {
					t.Fatal(err)
				}
				sums[ck.Gen] = format.SumSHA256(raw)
				all = append(all, ck.Manifest.Commits...)
			}
			w.edit(keys[0], func(ck *format.Checkpoint) {
				sum := sums[tc.from]
				if tc.other || sum == (format.Hash{}) {
					sum[0]++
				}
				ck.Prev = &format.PrevLink{Gen: tc.from, SHA256: sum}
				ck.Manifest = format.Manifest{From: tc.from, Commits: slices.DeleteFunc(all, func(c format.ManifestCommit) bool { return c.Gen <= tc.from })}
			})
			if tc.breaks != nil {
				tc.breaks(w, keys)
			}
			res, _ := w.load(nil)
			if _, want, _ := format.ParseCheckpointKey(keys[tc.skips]); res.State.Head() != want {
				t.Fatalf("the load starts at %d, not at %d", res.State.Head(), want)
			}
			w.verify(res)
		})
	}
}
