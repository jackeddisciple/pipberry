package gc

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const stride = 8

// prune runs a pruner to its end.
func (w *world) prune(change func(*Config), req Prune) (PruneReport, []Pruned) {
	w.t.Helper()
	cfg := Config{Cluster: cluster, Stride: stride}
	if change != nil {
		change(&cfg)
	}
	w.n++
	name := fmt.Sprintf("prune%d", w.n)
	m, err := NewPruner(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	var told []Pruned
	before := w.d.OnTell
	w.d.OnTell = func(node string, body any) {
		if v, ok := body.(Pruned); ok && node == name {
			told = append(told, v)
		}
	}
	w.d.Add(name, m, uint64(w.n))
	r := w.await(w.d.Call(name, req)).(PruneReport)
	w.d.OnTell = before
	return r, told
}

// owned replaces the writer by one of another agent that takes over.
func (w *world) owned(agent string) {
	w.t.Helper()
	wr, err := writer.Recover(writer.Config{Cluster: cluster, CG: cg, Agent: agent, Partitions: w.parts, MaxBatchDelay: time.Millisecond, CheckpointEvery: w.every, Stride: stride, InlineBytes: w.inline})
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Crash("w", func(core.Effect) bool { return true })
	w.d.Add("w", wr, 7)
	w.d.Start("w")
	if r := w.await(w.d.Call("w", writer.TakeOver{})).(writer.OwnershipResult); r.Code != core.OK {
		w.t.Fatalf("takeover: %+v", r)
	}
}

// hosted runs one load to its end and replies with what it found.
type hosted struct {
	ids    core.IDs
	from   core.ClientRef
	start  func(*core.IDs, env.Env) []core.Effect
	handle func(core.Event, env.Env) []core.Effect
	done   func() (any, bool)
	over   bool
}

func (h *hosted) Handle(ev core.Event, e env.Env) []core.Effect {
	var out []core.Effect
	if req, ok := ev.(core.Request); ok {
		h.from, out = req.From, h.start(&h.ids, e)
	} else {
		out = h.handle(ev, e)
	}
	if r, ok := h.done(); ok && !h.over {
		h.over = true
		out = append(out, core.Reply{To: h.from, Body: r})
	}
	return out
}

// read runs a load over a copy of a bucket.
func read(t *testing.T, b map[string][]byte, h *hosted) any {
	t.Helper()
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	for _, key := range slices.Sorted(maps.Keys(b)) {
		s.Put(t.Context(), store.PutRequest{Key: key, Body: b[key], Cond: store.Unconditional()})
	}
	w := &world{t: t, d: coretest.New(s, clock, 1), s: s, clock: clock}
	w.d.Add("h", h, 1)
	return w.await(w.d.Call("h", nil))
}

// state is what an agent recovers from a bucket.
func (w *world) state(b map[string][]byte) *chain.State {
	w.t.Helper()
	var run *recovery.Run
	h := &hosted{
		start: func(ids *core.IDs, e env.Env) (out []core.Effect) {
			run, out = recovery.Start(recovery.Config{Cluster: cluster, CG: cg, Stride: stride}, nil, ids, e)
			return out
		},
		handle: func(ev core.Event, e env.Env) []core.Effect { return run.Handle(ev, e) },
		done:   func() (any, bool) { return run.Done() },
	}
	r := read(w.t, b, h).(*recovery.Result)
	if r.Code != core.OK {
		w.t.Fatalf("recovery: %+v", r)
	}
	return r.State
}

// commits are the live appends a reader finds in a bucket.
func (w *world) commits(b map[string][]byte, below uint64) *manifest.Result {
	w.t.Helper()
	var run *manifest.Run
	return read(w.t, b, &hosted{
		start: func(ids *core.IDs, e env.Env) (out []core.Effect) {
			run, out = manifest.Start(manifest.Config{Cluster: cluster, CG: cg, Stride: stride, Below: below}, ids, e)
			return out
		},
		handle: func(ev core.Event, e env.Env) []core.Effect { return run.Handle(ev, e) },
		done:   func() (any, bool) { return run.Done() },
	}).(*manifest.Result)
}

// history is a log by three owners with trims in it.
func history(t *testing.T) *world { return historyWith(t, 0) }

func historyWith(t *testing.T, inline int) *world {
	w := newInlineWorld(t, inline, p0)
	w.append(9)
	w.owned("agent-b")
	w.append(20)
	w.trim(6)
	w.append(5)
	w.owned("agent-c")
	w.trim(12)
	w.append(30)
	return w
}

func gensOf(b map[string][]byte, kind string) []uint64 {
	var out []uint64
	for key := range b {
		if !strings.HasPrefix(key, "cg/"+cg+"/"+kind+"/") {
			continue
		}
		_, gen, err := format.ParseLogKey(key)
		if kind == "ckpt" {
			_, gen, err = format.ParseCheckpointKey(key)
		}
		if err == nil {
			out = append(out, gen)
		}
	}
	slices.Sort(out)
	return out
}

func kindOf(t *testing.T, raw []byte) format.Kind {
	t.Helper()
	c, err := format.DecodeCommit(raw)
	if err != nil {
		t.Fatal(err)
	}
	return c.Kind
}

// allowed is what a log may lose, by its bucket before.
func allowed(t *testing.T, b map[string][]byte) (records []uint64, anchor uint64) {
	cks := gensOf(b, "ckpt")
	if len(cks) < format.PruneKeep {
		return nil, 0
	}
	anchor = cks[len(cks)-format.PruneKeep]
	for _, gen := range gensOf(b, "log") {
		if m := format.Stride(stride).Milestone(gen); m != 0 && m <= anchor && kindOf(t, b[format.LogKey(cg, gen)]) != format.KindEpochChange {
			records = append(records, gen)
		}
	}
	return records, anchor
}

// same checks that agents and readers get from a pruned log what they got
// before, wherever among the newest checkpoints they start.
func (w *world) same(full, left map[string][]byte) {
	w.t.Helper()
	a, b := w.state(full), w.state(left)
	if a.Head() != b.Head() || a.HeadHash() != b.HeadHash() || digest(w.t, a) != digest(w.t, b) {
		w.t.Fatalf("recovers to %d, before to %d", b.Head(), a.Head())
	}
	cks := gensOf(full, "ckpt")
	for i := range min(format.PruneKeep, len(cks)) {
		below := cks[len(cks)-1-i] + 1
		x, y := w.commits(full, below), w.commits(left, below)
		if x.Code != core.OK || y.Code != core.OK || x.State.Head() != y.State.Head() || !slices.EqualFunc(x.Commits, y.Commits, func(a, b format.ManifestCommit) bool { return a.Gen == b.Gen }) {
			w.t.Fatalf("below %d a reader starts at %d with %d appends, before at %d with %d", below, y.State.Head(), len(y.Commits), x.State.Head(), len(x.Commits))
		}
	}
}

func digest(t *testing.T, st *chain.State) format.Hash {
	t.Helper()
	ck := st.Checkpoint(format.Manifest{From: st.Head() - 1}, nil)
	if _, err := format.EncodeCheckpoint(ck); err != nil {
		t.Fatal(err)
	}
	return ck.Digest
}

func TestPruningTakesEverythingItMayAndNothingElse(t *testing.T) {
	t.Parallel()
	w := history(t)
	full := w.s.Snapshot()
	gone, anchor := allowed(t, full)
	if len(gone) < 20 {
		t.Fatalf("only %d records can go", len(gone))
	}

	dry, told := w.prune(nil, Prune{DryRun: true})
	if !maps.EqualFunc(w.s.Snapshot(), full, bytes.Equal) {
		t.Fatal("a dry run deleted something")
	}
	if len(told) != 1 || !told[0].DryRun || told[0].Records != uint64(len(gone)) {
		t.Fatalf("told %+v", told)
	}

	var order []string
	w.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if d, ok := eff.(core.StoreDelete); ok {
				order = append(order, d.Key)
			}
		}
	}
	got, _ := w.prune(nil, Prune{})
	w.d.OnHandle = nil
	left := w.s.Snapshot()
	for i, key := range order {
		if i < len(gone) && key != format.LogKey(cg, gone[i]) || i >= len(gone) && !strings.Contains(key, "/ckpt/") {
			t.Fatalf("delete %d is of %s", i, key)
		}
	}
	want := slices.DeleteFunc(gensOf(full, "log"), func(gen uint64) bool { return slices.Contains(gone, gen) })
	if !slices.Equal(gensOf(left, "log"), want) {
		t.Fatalf("left %v, want %v", gensOf(left, "log"), want)
	}
	if got.Code != core.OK || got.Records != uint64(len(gone)) || got.Deleted != got.Records+got.Checkpoints || got.Checkpoints == 0 || got.Groups != 1 || got.Kept != 0 || got.Failed != 0 {
		t.Fatalf("got %+v", got)
	}
	if dry.Records != got.Records || dry.Checkpoints != got.Checkpoints || dry.Requests.Delete != 0 {
		t.Fatalf("the dry run said\n%+v, the real one\n%+v", dry, got)
	}
	for key := range full {
		if left[key] == nil && !strings.Contains(key, "/log/") && !strings.Contains(key, "/ckpt/") {
			t.Fatalf("%s is gone", key)
		}
	}
	w.same(full, left)

	// The next run has nothing to do, and finds out without a replay.
	again, told := w.prune(nil, Prune{})
	if len(told) != 0 || again.Deleted != 0 || again.Requests.Get > 4 || again.Requests.List > 4 {
		t.Fatalf("again: %+v %+v", again, told)
	}
	w.append(40)
	full = w.s.Snapshot()
	gone, anchor2 := allowed(t, full)
	if got, _ = w.prune(nil, Prune{}); got.Records != uint64(len(gone)) || len(gone) < 30 || anchor2 <= anchor || got.Deleted != got.Records+got.Checkpoints {
		t.Fatalf("later: %+v, want %d records", got, len(gone))
	}
	w.same(full, w.s.Snapshot())
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

func TestThereMayBeNothingToPrune(t *testing.T) {
	for _, n := range []int{1, 5, 9, 11} {
		w := newWorld(t)
		w.append(n)
		full := w.s.Snapshot()
		if r, told := w.prune(nil, Prune{}); r.Code != core.OK || r.Deleted+r.Records+r.Kept != 0 || len(told) != 0 || r.Requests.Get != 0 {
			t.Fatalf("%d appends: %+v", n, r)
		}
		if !maps.EqualFunc(w.s.Snapshot(), full, bytes.Equal) {
			t.Fatalf("%d appends: something changed", n)
		}
	}
	w := newWorld(t)
	w.d.RunUntilIdle(time.Second)
	if r, _ := w.prune(nil, Prune{}); r.Code != core.OK {
		t.Fatalf("got %+v", r)
	}
	if _, err := NewPruner(Config{Cluster: cluster}); err == nil {
		t.Fatal("a cluster that does not allow it was pruned")
	}
	if _, err := NewPruner(Config{Cluster: cluster, Stride: 1}); err == nil {
		t.Fatal("a bad stride was taken")
	}
}

// Whenever a run dies, whatever it had sent may still land. The next one
// finishes the work.
func TestARunThatDiesIsFinishedByTheNext(t *testing.T) {
	for _, inline := range []int{0, format.MaxInline} {
		t.Run(fmt.Sprint(inline), func(t *testing.T) {
			t.Parallel()
			finishedByTheNext(t, inline)
		})
	}
}

func finishedByTheNext(t *testing.T, inline int) {
	full := historyWith(t, inline).s.Snapshot()
	gone, _ := allowedInline(t, full, full)
	want := slices.DeleteFunc(gensOf(full, "log"), func(gen uint64) bool { return slices.Contains(gone, gen) })
	for step := 0; ; step += 5 {
		w := newWorld(t)
		w.d.Crash("w", func(core.Effect) bool { return false })
		for _, key := range slices.Sorted(maps.Keys(full)) {
			w.put(key, full[key])
		}
		m, err := NewPruner(Config{Cluster: cluster, Stride: stride, Parallel: 16})
		if err != nil {
			t.Fatal(err)
		}
		w.d.Add("dies", m, uint64(step))
		ref := w.d.Call("dies", Prune{})
		n, over := 0, false
		for range step {
			if _, over = w.d.Reply(ref); over {
				break
			}
			if !w.d.Step() {
				w.d.Advance(time.Millisecond)
			}
		}
		if over {
			if step < 60 {
				t.Fatalf("over after %d steps", step)
			}
			return
		}
		w.d.Crash("dies", func(core.Effect) bool { n++; return (n+step)%2 == 0 })
		w.d.RunUntilIdle(time.Second)
		w.same(full, w.s.Snapshot())
		if r, _ := w.prune(nil, Prune{}); r.Code != core.OK || r.Kept+r.Failed != 0 {
			t.Fatalf("died after %d steps, then %+v", step, r)
		}
		if left := gensOf(w.s.Snapshot(), "log"); !slices.Equal(left, want) {
			t.Fatalf("died after %d steps: left %v, want %v", step, left, want)
		}
		if len(w.d.Alerts()) != 0 {
			t.Fatalf("alerts %v", w.d.Alerts())
		}
	}
}

// However many requests a run may send, it leaves at most so many records
// behind among younger ones that are gone that the next one, which may send
// just one at a time, does not take them for the remains of a damaged log.
func TestWhatABusierRunLeavesIsNoDamage(t *testing.T) {
	full := history(t).s.Snapshot()
	gone, _ := allowed(t, full)
	for _, parallel := range []int{4, DefaultParallel, 64, 1 << 12} {
		w := newWorld(t)
		w.d.Crash("w", func(core.Effect) bool { return false })
		for _, key := range slices.Sorted(maps.Keys(full)) {
			w.put(key, full[key])
		}
		m, err := NewPruner(Config{Cluster: cluster, Stride: stride, Parallel: parallel})
		if err != nil {
			t.Fatal(err)
		}
		w.d.Add("busy", m, 1)
		w.d.Call("busy", Prune{})
		var deletes []core.Effect
		for len(deletes) == 0 {
			w.d.Step()
			deletes = slices.DeleteFunc(w.d.Pending(), func(e core.Effect) bool { _, is := e.(core.StoreDelete); return !is })
		}
		if want := min(max(parallel/DefaultGroups, 1), unfinished); len(deletes) != want {
			t.Fatalf("parallel %d: %d deletes under way, want %d", parallel, len(deletes), want)
		}
		w.d.Crash("busy", func(e core.Effect) bool { return e == deletes[len(deletes)-1] })
		w.d.RunUntilIdle(time.Second)
		if left := gensOf(w.s.Snapshot(), "log"); len(left) != len(gensOf(full, "log"))-1 || slices.Contains(left, gone[len(deletes)-1]) {
			t.Fatalf("parallel %d: left %v", parallel, left)
		}
		r, told := w.prune(func(c *Config) { c.Parallel = 1 }, Prune{})
		if a := w.d.Alerts(); r.Code != core.OK || r.Kept+r.Failed != 0 || r.Records != uint64(len(gone)-1) || len(a) != 0 {
			t.Fatalf("after a run with parallel %d: %+v, told %+v, alerts %v", parallel, r, told, a)
		}
	}
}

func reseal(t *testing.T, raw []byte, change func(*format.Checkpoint)) []byte {
	t.Helper()
	ck, err := format.DecodeCheckpoint(raw)
	if err != nil {
		t.Fatal(err)
	}
	change(ck)
	out, err := format.EncodeCheckpoint(ck)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// A log in which anything is off keeps all it has: old records are what it
// could be repaired from.
func TestALogThatIsOffIsLeftAlone(t *testing.T) {
	full := history(t).s.Snapshot()
	cks := gensOf(full, "ckpt")
	newest, second, third := cks[len(cks)-1], cks[len(cks)-2], cks[len(cks)-3]
	bump := func(ck *format.Checkpoint) {
		ck.Partitions[0].Producers[0].LastWriteMs++
	}
	unlink := func(ck *format.Checkpoint) { ck.Prev = nil }
	drop := func(gen uint64) func(map[string][]byte) {
		return func(b map[string][]byte) { delete(b, format.LogKey(cg, gen)) }
	}
	on := func(gen uint64, change func(*format.Checkpoint)) func(map[string][]byte) {
		return func(b map[string][]byte) {
			key := format.CheckpointKey(cg, gen)
			b[key] = reseal(t, b[key], change)
		}
	}
	for name, c := range map[string]struct {
		breaks func(map[string][]byte)
		alert  core.AlertCode
	}{
		"the newest checkpoint lies":        {on(newest, bump), core.AlertCorruptCheckpoint},
		"the second lies":                   {on(second, bump), core.AlertCorruptCheckpoint},
		"the third lies":                    {on(third, bump), core.AlertCorruptCheckpoint},
		"the third leads nowhere":           {on(third, unlink), core.AlertCorruptCheckpoint},
		"the second leads nowhere":          {on(second, unlink), ""},
		"the newest leads nowhere":          {on(newest, unlink), ""},
		"the newest is cut":                 {func(b map[string][]byte) { b[format.CheckpointKey(cg, newest)] = []byte("{}") }, core.AlertCorruptCheckpoint},
		"a manifest on the way lies":        {on(gensNear(cks, third), func(ck *format.Checkpoint) { ck.Manifest.Commits[0].CreatedMs++ }), ""},
		"genesis is missing":                {drop(1), core.AlertCorruptChain},
		"an old record is missing":          {drop(46), core.AlertCorruptChain},
		"a record that has to stay is gone": {drop(third - 1), core.AlertCorruptChain},
		"the record of the third is gone":   {drop(third), core.AlertCorruptChain},
		"a record after it is gone":         {drop(second + 1), core.AlertCorruptChain},
		"an old record changed": {func(b map[string][]byte) {
			b[format.LogKey(cg, 20)] = b[format.LogKey(cg, 21)]
		}, core.AlertCorruptChain},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.d.Crash("w", func(core.Effect) bool { return false })
			b := maps.Clone(full)
			c.breaks(b)
			for key, raw := range b {
				w.put(key, raw)
			}
			r, told := w.prune(func(c *Config) { c.Parallel = 8 }, Prune{})
			if r.Code != core.OK || r.Kept != 1 || r.Deleted+r.Records+r.Checkpoints != 0 || len(told) != 1 || told[0].Kept == "" {
				t.Fatalf("got %+v %+v", r, told)
			}
			if !maps.EqualFunc(w.s.Snapshot(), b, bytes.Equal) {
				t.Fatal("something is gone")
			}
			a := w.d.Alerts()
			if c.alert == "" {
				if len(a) != 0 {
					t.Fatalf("alerts %v", a)
				}
			} else if !slices.ContainsFunc(a, func(a coretest.NodeAlert) bool { return a.Code == c.alert }) {
				t.Fatalf("alerts %v, told %+v", a, told)
			}
		})
	}
}

// gensNear is the checkpoint before gen.
func gensNear(cks []uint64, gen uint64) uint64 { return cks[slices.Index(cks, gen)-1] }

// Records a stopped run left, and creates that landed late, go with the next
// run. Epoch changes stay whoever wrote them.
func TestStragglersGoWithTheNextRun(t *testing.T) {
	t.Parallel()
	w := history(t)
	full := w.s.Snapshot()
	w.prune(nil, Prune{})
	left := w.s.Snapshot()
	gone, _ := allowed(t, full)
	for _, gen := range []uint64{gone[2], gone[len(gone)-2]} {
		w.put(format.LogKey(cg, gen), full[format.LogKey(cg, gen)])
	}
	late := &format.Commit{}
	*late = *mustCommit(t, full[format.LogKey(cg, gone[5])])
	late.Kind, late.Entries, late.Epoch = format.KindEpochChange, nil, late.Epoch+1
	late.Change = &format.EpochChange{From: late.Epoch - 1, Owner: late.Writer.Agent, Reason: format.ReasonTakeover}
	raw, err := format.EncodeCommit(late)
	if err != nil {
		t.Fatal(err)
	}
	w.put(format.LogKey(cg, gone[5]), raw)
	r, _ := w.prune(nil, Prune{})
	left[format.LogKey(cg, gone[5])] = raw
	if r.Records != 2 || r.Deleted != 2 || !maps.EqualFunc(w.s.Snapshot(), left, bytes.Equal) {
		t.Fatalf("got %+v, %v left", r, gensOf(w.s.Snapshot(), "log"))
	}
	w.append(20)
	full = w.s.Snapshot()
	if r, _ = w.prune(nil, Prune{}); r.Kept != 0 || r.Records == 0 {
		t.Fatalf("got %+v", r)
	}
	w.same(full, w.s.Snapshot())
}

func mustCommit(t *testing.T, raw []byte) *format.Commit {
	t.Helper()
	c, err := format.DecodeCommit(raw)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestStoreErrorsAreRetriedOrLeaveTheLog(t *testing.T) {
	full := history(t).s.Snapshot()
	cks := gensOf(full, "ckpt")
	third := cks[len(cks)-3]
	get := func(key string) func(core.Effect) bool {
		return func(e core.Effect) bool { g, ok := e.(core.StoreGet); return ok && g.Key == key }
	}
	list := func(prefix string) func(core.Effect) bool {
		return func(e core.Effect) bool { l, ok := e.(core.StoreList); return ok && l.Prefix == prefix }
	}
	for name, is := range map[string]func(core.Effect) bool{
		"groups": list("cg/"), "checkpoints": list("cg/" + cg + "/ckpt/"), "records": list("cg/" + cg + "/log/"),
		"rules": get(format.TopicRevisionKey("orders", 1)), "record": get(format.LogKey(cg, 20)),
		"newest": get(format.CheckpointKey(cg, cks[len(cks)-1])), "third": get(format.CheckpointKey(cg, third)),
		"delete": func(e core.Effect) bool { _, ok := e.(core.StoreDelete); return ok },
	} {
		for _, outcome := range []store.Outcome{store.Transient, store.Ambiguous, store.Fatal} {
			for _, forever := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%v/%v", name, outcome, forever), func(t *testing.T) {
					t.Parallel()
					w := history(t)
					n := 0
					w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
						if node == "w" || !is(eff) || n >= 2 && !forever {
							return store.Result{}, false
						}
						n++
						return store.Result{Outcome: outcome}, true
					}
					r, _ := w.prune(nil, Prune{})
					w.d.Intercept = nil
					if outcome != store.Fatal && !forever {
						if r.Code != core.OK || r.Kept+r.Failed != 0 || r.Deleted == 0 {
							t.Fatalf("an error that passes: %+v", r)
						}
						return
					}
					switch name {
					case "groups":
						if r.Code != core.Unavailable || r.Reason == "" {
							t.Fatalf("got %+v", r)
						}
					case "delete":
						if r.Code != core.OK || r.Failed == 0 || r.Failed > 8 || forever && r.Deleted != 0 {
							t.Fatalf("got %+v", r)
						}
					default:
						if r.Code != core.OK || r.Kept != 1 || r.Deleted != 0 {
							t.Fatalf("got %+v", r)
						}
					}
					w.same(full, w.s.Snapshot())
					if r, _ := w.prune(nil, Prune{}); r.Kept+r.Failed != 0 {
						t.Fatalf("the next run: %+v", r)
					}
				})
			}
		}
	}
}

// One bad read does not stop a run, and is no reason to ring a bell.
func TestADamagedReadIsReadAgain(t *testing.T) {
	t.Parallel()
	full := history(t).s.Snapshot()
	cks := gensOf(full, "ckpt")
	for _, key := range []string{format.LogKey(cg, 5), format.LogKey(cg, 23), format.CheckpointKey(cg, cks[len(cks)-1]), format.CheckpointKey(cg, cks[len(cks)-3])} {
		w := history(t)
		hit := false
		w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
			g, ok := eff.(core.StoreGet)
			if node == "w" || !ok || g.Key != key || hit {
				return store.Result{}, false
			}
			hit = true
			raw := bytes.Clone(full[key])
			raw[len(raw)/2] ^= 1
			return store.Result{Outcome: store.OK, Body: raw, Size: int64(len(raw))}, true
		}
		r, _ := w.prune(nil, Prune{})
		if !hit || r.Kept != 0 || r.Deleted == 0 || len(w.d.Alerts()) != 0 {
			t.Fatalf("%s: %+v, alerts %v", key, r, w.d.Alerts())
		}
	}
}

func TestAPruneThatRunsOutOfBudgetEnds(t *testing.T) {
	t.Parallel()
	w := history(t)
	full := w.s.Snapshot()
	for n := range 40 {
		seen := 0
		w.d.Intercept = func(node string, _ core.Effect) (store.Result, bool) {
			if node == "w" {
				return store.Result{}, false
			}
			seen++
			return store.Result{Outcome: store.Exhausted}, seen > n
		}
		if r, _ := w.prune(nil, Prune{}); r.Code != core.Unavailable || !strings.Contains(r.Reason, "budget") {
			t.Fatalf("after %d requests: %+v", n, r)
		}
	}
	w.d.Intercept = nil
	w.same(full, w.s.Snapshot())
}

// Two pruners and a collector work on a log while its owner writes on, their
// requests interleaved at random.
func TestEverythingAtOnce(t *testing.T) {
	for seed := range uint64(60) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			everythingAtOnce(t, seed)
		})
	}
}

func everythingAtOnce(t *testing.T, seed uint64) {
	inline := 0
	if seed >= 40 {
		inline = format.MaxInline
	}
	w := historyWith(t, inline)
	w.d.Shuffle = true
	mirror := w.s.Snapshot()
	w.orphan(format.Intent{CG: cg, Gen: 3}, format.Intent{CG: cg, Gen: 30})
	w.orphan(format.Intent{CG: cg, Gen: 1000})
	var refs []core.ClientRef
	for i := range uint64(2) {
		m, err := NewPruner(Config{Cluster: cluster, Stride: stride, Parallel: 8})
		if err != nil {
			t.Fatal(err)
		}
		w.d.Add(fmt.Sprintf("p%d", i), m, seed*3+i)
		refs = append(refs, w.d.Call(fmt.Sprintf("p%d", i), Prune{}))
	}
	c, err := New(Config{Cluster: cluster, Stride: stride, Parallel: 3})
	if err != nil {
		t.Fatal(err)
	}
	w.d.Add("gc", c, seed*3+2)
	refs = append(refs, w.d.Call("gc", Collect{}))
	w.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && strings.HasPrefix(p.Key, "cg/") && !strings.HasSuffix(p.Key, "hint.json") {
				mirror[p.Key] = p.Body
			}
		}
	}
	w.append(int(seed % 20))
	for i, ref := range refs {
		switch r := w.await(ref).(type) {
		case PruneReport:
			if r.Code != core.OK || r.Failed != 0 {
				t.Fatalf("seed %d: pruner %d: %+v", seed, i, r)
			}
		case Report:
			if r.Code != core.OK || r.Failed != 0 || r.Orphans.Segments != 1 || r.Open.Segments != 1 {
				t.Fatalf("seed %d: %+v", seed, r)
			}
		}
	}
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("seed %d: alerts %v", seed, a)
	}
	w.same(mirror, w.s.Snapshot())
	if r, _ := w.prune(nil, Prune{}); r.Kept+r.Failed != 0 {
		t.Fatalf("seed %d: the next run: %+v", seed, r)
	}
	w.same(mirror, w.s.Snapshot())
	kept(t, mirror, w.s.Snapshot())
	w.append(3)
}

// With the slots of a segment pruned, the milestone says they were filled.
func TestASegmentWhoseSlotsWerePrunedCanGo(t *testing.T) {
	w := history(t)
	w.prune(nil, Prune{})
	left := gensOf(w.s.Snapshot(), "log")
	seg := w.orphan(format.Intent{CG: cg, Gen: 3}, format.Intent{CG: cg, Gen: 17})
	if slices.Contains(left, 3) || slices.Contains(left, 17) {
		t.Fatalf("left %v", left)
	}
	live := w.commits(w.s.Snapshot(), 0)
	r, _ := w.collect(func(c *Config) { c.Stride = stride }, Collect{})
	if r.Code != core.OK || r.Unreadable.Segments != 0 || r.Orphans.Segments != 0 || slices.Contains(w.segments(), seg) || len(w.d.Alerts()) != 0 {
		t.Fatalf("got %+v, alerts %v", r, w.d.Alerts())
	}
	st, _ := live.State.Partition(p0)
	b := w.s.Snapshot()
	for _, c := range live.Commits {
		for _, e := range c.Entries {
			for _, ref := range e.Blocks {
				if e.Offsets.Last >= st.LogStart && b[ref.Segment] == nil {
					t.Fatalf("a live segment of record %d is gone", c.Gen)
				}
			}
		}
	}
	// Not told of the stride, it takes the gap for damage and keeps them.
	seg = w.orphan(format.Intent{CG: cg, Gen: 3})
	if r, _ := w.collect(nil, Collect{}); r.Deleted != 0 || !slices.Contains(w.segments(), seg) {
		t.Fatalf("got %+v", r)
	}
}

// A collector that knows the log may be pruned looks again at a record that
// does not fit, and still reports it if that changes nothing.
func TestABrokenRecordInAPrunableLogIsReportedByTheCollector(t *testing.T) {
	w := history(t)
	st := w.commits(w.s.Snapshot(), 0).State
	key := format.LogKey(cg, st.Head())
	c, err := format.DecodeCommit(w.s.Snapshot()[key])
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range slices.Sorted(maps.Keys(w.s.Snapshot())) {
		if _, gen, err := format.ParseCheckpointKey(k); err == nil && gen == st.Head() {
			w.s.Delete(t.Context(), k)
		}
	}
	c.Prev.SHA256[0]++
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	w.put(key, raw)
	seg := w.orphan(format.Intent{CG: cg, Gen: 3})
	r, _ := w.collect(func(c *Config) { c.Stride = stride }, Collect{})
	if r.Deleted != 0 || !slices.Contains(w.segments(), seg) {
		t.Fatalf("got %+v", r)
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptChain || !strings.Contains(a[0].Reason, "breaks the chain") {
		t.Fatalf("alerts %v", a)
	}
}

func TestManyLogsAreFoundOneByOne(t *testing.T) {
	w := history(t)
	b := w.s.Snapshot()
	const n = 11
	for i := range n {
		other := fmt.Sprintf("topic-%02d.g0", i)
		for key, raw := range b {
			if strings.HasPrefix(key, "cg/"+cg+"/") {
				w.put("cg/"+other+strings.TrimPrefix(key, "cg/"+cg), raw)
			}
		}
	}
	w.put("cg/stray", nil)
	w.put("cg/not a group/log/x", nil)
	// The copies say they are of another group, so only one can be pruned.
	r, told := w.prune(nil, Prune{})
	if r.Code != core.OK || r.Groups != n+2 || r.Kept != n || r.Deleted == 0 || len(told) != n+1 {
		t.Fatalf("got %+v, told %d", r, len(told))
	}
}

func TestOnePruneAtATime(t *testing.T) {
	w := history(t)
	m, err := NewPruner(Config{Cluster: cluster, Stride: stride})
	if err != nil {
		t.Fatal(err)
	}
	w.d.Add("p", m, 1)
	first, second, junk := w.d.Call("p", Prune{}), w.d.Call("p", Prune{}), w.d.Call("p", Collect{})
	if r := w.await(second).(PruneReport); r.Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	if r := w.await(junk).(PruneReport); r.Code != core.InvalidRequest {
		t.Fatalf("got %+v", r)
	}
	if r := w.await(first).(PruneReport); r.Code != core.OK || r.Deleted == 0 {
		t.Fatalf("got %+v", r)
	}
}

// A store that stops answering about a log does not hold up a run for good.
func TestASilentStoreLeavesTheLog(t *testing.T) {
	w := history(t)
	cks := gensOf(w.s.Snapshot(), "ckpt")
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		g, ok := eff.(core.StoreGet)
		return store.Result{Outcome: store.Transient}, node != "w" && ok && g.Key == format.CheckpointKey(cg, cks[len(cks)-3])
	}
	start := w.clock.Now()
	r, told := w.prune(func(c *Config) { c.Stall = time.Second }, Prune{})
	if r.Code != core.OK || r.Kept != 1 || len(told) != 1 || w.clock.Now()-start > 10*time.Second {
		t.Fatalf("got %+v %+v after %v", r, told, w.clock.Now()-start)
	}
}

// Takeovers that came late sit in slots an earlier run emptied, right before
// records that stay. They are not part of the log, so pruning goes on.
func TestLateTakeoversDoNotStopLaterRuns(t *testing.T) {
	tight := func(c *Config) { c.Stride = 2 }
	w := history(t)
	full := w.s.Snapshot()
	first, _ := w.prune(tight, Prune{})
	st, last := chain.New(producer.Config{}), uint64(0)
	left := gensOf(w.s.Snapshot(), "log")
	late := 0
	for gen := uint64(1); full[format.LogKey(cg, gen)] != nil; gen++ {
		if !slices.Contains(left, gen) && slices.Contains(left, gen+1) {
			coretest.Zombie(t, w.s, st, "agent-z")
			late++
		}
		if _, err := st.ApplyBytes(full[format.LogKey(cg, gen)]); err != nil {
			t.Fatal(err)
		}
		last = gen
	}
	w.append(40)
	r, told := w.prune(tight, Prune{})
	if first.Records == 0 || late < 3 || r.Code != core.OK || r.Kept != 0 || r.Records < 10 {
		t.Fatalf("%d late takeovers, then %+v, told %+v", late, r, told)
	}
	for _, gen := range gensOf(w.s.Snapshot(), "log") {
		if gen < last-stride && gen%2 != 0 && gen != 1 {
			if c, err := format.DecodeCommit(w.s.Snapshot()[format.LogKey(cg, gen)]); err != nil || c.Kind != format.KindEpochChange {
				t.Fatalf("record %d is still there: %v", gen, err)
			}
		}
	}
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// That holds for a run that has looked again too often to do so once more.
func TestARunOnItsLastLookLeavesALogToAnother(t *testing.T) {
	w := history(t)
	gone, _ := allowed(t, w.s.Snapshot())
	damaged, last := 0, gone[len(gone)/2]
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		get, ok := eff.(core.StoreGet)
		if !ok || !strings.HasPrefix(node, "prune") {
			return store.Result{}, false
		}
		_, gen, err := format.ParseLogKey(get.Key)
		switch {
		case err != nil || !slices.Contains(gone, gen):
		case damaged < maxRestarts:
			damaged++
			return store.Result{Outcome: store.OK, Body: []byte("{}")}, true
		case gen == last:
			for _, g := range gone[:len(gone)/2+1] {
				w.s.Delete(t.Context(), format.LogKey(cg, g))
			}
		}
		return store.Result{}, false
	}
	r, told := w.prune(func(c *Config) { c.Parallel = 1 }, Prune{})
	if damaged != maxRestarts || r.Kept != 1 || r.Deleted != 0 || !strings.Contains(told[0].Kept, "another run") {
		t.Fatalf("after %d damaged reads: %+v, told %+v", damaged, r, told)
	}
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// Another run may see newer checkpoints and prune what this one was going to
// leave. If it was no other run, the next one says so.
func TestARecordPastTheFloorMayGoToARunThatSeesMore(t *testing.T) {
	w := history(t)
	_, anchor := allowed(t, w.s.Snapshot())
	for _, last := range []uint64{anchor - 1, anchor + 1} {
		w := history(t)
		damaged := 0
		w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
			get, ok := eff.(core.StoreGet)
			if _, gen, err := format.ParseLogKey(get.Key); !ok || err != nil || !strings.HasPrefix(node, "prune") {
				return store.Result{}, false
			} else if damaged < maxRestarts {
				damaged++
				return store.Result{Outcome: store.OK, Body: []byte("{}")}, true
			} else if gen == last {
				w.s.Delete(t.Context(), get.Key)
			}
			return store.Result{}, false
		}
		r, told := w.prune(nil, Prune{})
		if a := w.d.Alerts(); damaged != maxRestarts || r.Kept != 1 || r.Deleted != 0 || !strings.Contains(told[0].Kept, "another run") || len(a) != 0 {
			t.Fatalf("record %d of %d: after %d damaged reads %+v, told %+v, alerts %v", last, anchor, damaged, r, told, a)
		}
		r, _ = w.prune(nil, Prune{})
		if a := w.d.Alerts(); r.Kept != 1 || r.Deleted != 0 || len(a) != 1 || a[0].Code != core.AlertCorruptChain {
			t.Fatalf("record %d of %d is really gone: %+v, alerts %v", last, anchor, r, a)
		}
	}
}

// Another run that deletes just ahead of this one is no damage: this one
// leaves the log to it. A record that is listed again and again and cannot
// be read is.
func TestARunLeavesALogToTheOneAheadOfIt(t *testing.T) {
	for name, ahead := range map[string]bool{"another run": true, "a store that lists what it lost": false} {
		t.Run(name, func(t *testing.T) {
			w := history(t)
			gone, _ := allowed(t, w.s.Snapshot())
			w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
				get, ok := eff.(core.StoreGet)
				if !ok || !strings.HasPrefix(node, "prune") {
					return store.Result{}, false
				}
				if _, gen, err := format.ParseLogKey(get.Key); err != nil || !slices.Contains(gone, gen) || gen > gone[len(gone)-1]-stride {
					return store.Result{}, false
				}
				if ahead {
					w.s.Delete(t.Context(), get.Key)
				}
				return store.Result{Outcome: store.NotFound}, true
			}
			r, told := w.prune(func(c *Config) { c.Parallel = 1 }, Prune{})
			if r.Code != core.OK || r.Kept != 1 || r.Deleted != 0 || len(told) != 1 {
				t.Fatalf("got %+v, told %+v", r, told)
			}
			if al := w.d.Alerts(); ahead != (len(al) == 0) || ahead != strings.Contains(told[0].Kept, "another run") {
				t.Fatalf("alerts %v, told %+v", al, told)
			}
		})
	}
}
