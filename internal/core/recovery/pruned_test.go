package recovery_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const stride = 8

func prunable() recovery.Config {
	c := config()
	c.Stride = stride
	return c
}

// owners grows the chain by n appends under each of owners writers, so it
// holds epoch changes too.
func (w *world) owners(owners, n int) {
	w.t.Helper()
	for i := range owners {
		cfg := writerConfig()
		cfg.Agent = fmt.Sprintf("agent-%d", i)
		cfg.CheckpointEvery = 1 << 40
		var from *chain.State
		if i > 0 {
			r := w.recover(config())
			ok(w.t, r)
			from = r.State
		}
		wr, err := writer.New(cfg, from)
		if err != nil {
			w.t.Fatal(err)
		}
		name := w.node(wr)
		w.d.Start(name)
		if from != nil {
			w.await(w.d.Call(name, writer.TakeOver{}))
		}
		w.grow(name, n)
	}
}

func (w *world) gens() []uint64 {
	var out []uint64
	for key := range w.s.Snapshot() {
		if _, gen, err := format.ParseLogKey(key); err == nil {
			out = append(out, gen)
		}
	}
	slices.Sort(out)
	return out
}

// Recovery cannot tell a pruned chain from a full one, and neither can an
// agent that comes back with any state the chain ever had.
func TestAPrunedChainRecoversLikeTheFullOne(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(4, 22)
	head := w.gens()[len(w.gens())-1]
	writeCheckpoints(t, w.s, 18, 41, 57, 80)
	model, full := w.model(), w.recover(prunable())
	ok(t, full)

	states := []*chain.State{nil}
	st := chain.New(producer.Config{})
	for gen := uint64(1); gen <= head; gen++ {
		if _, err := st.ApplyBytes(w.s.Snapshot()[format.LogKey(cg, gen)]); err != nil {
			t.Fatal(err)
		}
		states = append(states, st.Clone())
	}
	gone := coretest.Prune(t, w.s, cg, stride, 41)
	if want := []uint64{1, 8, 16, 24, 32, 40, 41}; len(gone) < 25 || slices.ContainsFunc(want, func(g uint64) bool { return slices.Contains(gone, g) }) {
		t.Fatalf("pruned %v", gone)
	}

	for _, hinted := range []bool{false, true} {
		if hinted {
			w.hint(format.Hint{HeadAtLeast: 70})
		}
		r := w.recover(prunable())
		ok(t, r)
		sameState(t, model, r.State)
		if r.Checkpoint.Gen != 80 || r.Report.Restarts != 0 || r.Report.Applied != full.Report.Applied || !cmp.Equal(r.Delta, full.Delta) {
			t.Fatalf("checkpoint %+v, report %+v, before %+v", r.Checkpoint, r.Report, full.Report)
		}
	}
	for gen, from := range states[1:] {
		r := w.warm(prunable(), from)
		ok(t, r)
		sameState(t, model, r.State)
		if stale := gone[len(gone)-1] >= uint64(gen)+2; (r.Report.Restarts > 0) != stale {
			t.Fatalf("from %d: %d restarts", gen+1, r.Report.Restarts)
		}
	}
	if n := len(w.d.Alerts()); n != 0 {
		t.Fatalf("%d alerts: %v", n, w.d.Alerts())
	}
}

// warm runs one recovery from a state, as a writer that looks again does.
func (w *world) warm(cfg recovery.Config, from *chain.State) recovery.Result {
	w.t.Helper()
	m := &resumed{cfg: cfg, from: from}
	return w.await(w.d.Call(w.node(m), recovery.Recover{})).(recovery.Result)
}

func TestARunFromBelowThePrunedPartSaysSo(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(2, 30)
	writeCheckpoints(t, w.s, 20, 40, 60)
	st := chain.New(producer.Config{})
	for gen := uint64(1); gen <= 5; gen++ {
		if _, err := st.ApplyBytes(w.s.Snapshot()[format.LogKey(cg, gen)]); err != nil {
			t.Fatal(err)
		}
	}
	coretest.Prune(t, w.s, cg, stride, 20)
	cfg := prunable()
	cfg.NoCheckpoints = true
	for _, r := range []recovery.Result{w.recover(cfg), w.warm(cfg, st)} {
		if r.Code != core.Unavailable || !r.Pruned || !strings.Contains(r.Reason, "was pruned") {
			t.Fatalf("got %+v", r)
		}
	}
	if n := len(w.d.Alerts()); n != 0 {
		t.Fatalf("%d alerts", n)
	}
}

// A takeover sent long ago lands in a slot that was pruned since. Whoever
// still holds a state from then sees it follow the state, and has to find
// out that the chain went another way.
func TestAZombieEpochChangeIsNotTheChain(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(3, 25)
	writeCheckpoints(t, w.s, 20, 45, 70)
	model := w.model()
	st := chain.New(producer.Config{})
	for gen := uint64(1); gen <= 10; gen++ {
		if _, err := st.ApplyBytes(w.s.Snapshot()[format.LogKey(cg, gen)]); err != nil {
			t.Fatal(err)
		}
	}
	coretest.Prune(t, w.s, cg, stride, 20)
	zombie := &format.Commit{Format: format.CommitFormat, Cluster: cluster, CG: cg, Gen: 11, Kind: format.KindEpochChange, Epoch: 2,
		Writer: format.Writer{Agent: "agent-z", Attempt: format.NewULID(5, [10]byte{1})}, Prev: &format.PrevLink{Gen: 10, SHA256: st.HeadHash()}, CreatedMs: 5,
		Change: &format.EpochChange{From: 1, Owner: "agent-z", Reason: format.ReasonTakeover}}
	raw, err := format.EncodeCommit(zombie)
	if err != nil {
		t.Fatal(err)
	}
	if r := w.s.Put(t.Context(), store.PutRequest{Key: format.LogKey(cg, 11), Body: raw, Cond: store.IfAbsent()}); r.Outcome != store.OK {
		t.Fatal("the slot was not pruned")
	}
	cfg := prunable()
	cfg.Watch = 11
	r := w.warm(cfg, st)
	ok(t, r)
	sameState(t, model, r.State)
	if r.Report.Restarts != 1 || r.Watched != nil {
		t.Fatalf("watched %s, report %+v", r.Watched, r.Report)
	}
}

func TestACheckpointPrunedWithItsRecordSendsTheRunBackToTheNewest(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(2, 40)
	raws := writeCheckpoints(t, w.s, 20, 35, 50, 70)
	for _, gen := range []uint64{35, 50, 70} {
		w.s.Delete(t.Context(), format.CheckpointKey(cg, gen))
	}
	model := w.model()
	w.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
		if g, isGet := e.(core.StoreGet); isGet && g.Key == format.LogKey(cg, 20) {
			w.d.Intercept = nil
			for _, gen := range []uint64{35, 50, 70} {
				w.put(format.CheckpointKey(cg, gen), raws[gen])
			}
			coretest.Prune(t, w.s, cg, stride, 35)
		}
		return store.Result{}, false
	}
	r := w.recover(prunable())
	ok(t, r)
	sameState(t, model, r.State)
	if r.Checkpoint.Gen != 70 || r.Report.Restarts != 1 || r.Report.Rejected != 0 || len(w.d.Alerts()) != 0 {
		t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
	}
}

// What a missing record means is told by the milestone after it, but a hole
// stays a hole.
func TestHolesInAPrunableChainAreFound(t *testing.T) {
	for name, c := range map[string]struct {
		missing uint64
		why     string
	}{
		"before a milestone": {67, "record 67 is missing although later ones exist"},
		"after the last one": {74, "record 74 is missing but record 75 exists"},
		"a milestone":        {72, "record 72 is missing but record 73 exists"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.seed(77)
			writeCheckpoints(t, w.s, 20, 40, 60)
			coretest.Prune(t, w.s, cg, stride, 20)
			w.s.Delete(t.Context(), format.LogKey(cg, c.missing))
			r := w.recover(prunable())
			if r.Code != core.Unavailable || r.Pruned || !strings.Contains(r.Reason, c.why) {
				t.Fatalf("got %s: %s", r.Code, r.Reason)
			}
			if al := w.d.Alerts(); len(al) != 1 || al[0].Code != core.AlertCorruptChain {
				t.Fatalf("alerts %v", al)
			}
		})
	}
}

// The newest checkpoints may be bad: the log after the oldest one kept is
// whole, so any of the three will do.
func TestABadCheckpointOnAPrunedChainFallsBackToAnOlderOne(t *testing.T) {
	for name, damage := range map[string]func(*format.Checkpoint){
		"does not match its record": func(ck *format.Checkpoint) { ck.Epoch++ },
		"not continued by the log":  func(ck *format.Checkpoint) { ck.Partitions[0].Next++ },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.seed(80)
			raws := writeCheckpoints(t, w.s, 20, 40, 60)
			model := w.model()
			coretest.Prune(t, w.s, cg, stride, 20)
			for _, gen := range []uint64{40, 60} {
				w.put(format.CheckpointKey(cg, gen), reencode(t, raws[gen], damage))
			}
			r := w.recover(prunable())
			ok(t, r)
			sameState(t, model, r.State)
			if r.Checkpoint.Gen != 20 || r.Report.Rejected != 2 || len(corruptAlerts(t, w)) != 2 {
				t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
			}
		})
	}
}

func TestMilestoneReadsRetryAndRefuse(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(10)
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 16), Times: 3, Fault: memory.Fault{Reject: store.Ambiguous}})
	r := w.recover(prunable())
	ok(t, r)
	sameState(t, w.model(), r.State)
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 16), Fault: memory.Fault{Reject: store.Fatal}})
	if r := w.recover(prunable()); r.Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
}

// Without checkpoints a run can only try from genesis. If that is no use
// because the log was pruned, it is the refusal that stopped it: nothing is
// wrong with the log.
func TestARefusedListingIsNoDamageToAPrunedChain(t *testing.T) {
	for refusal, code := range map[store.Outcome]core.AlertCode{store.Exhausted: core.AlertBudget, store.Fatal: core.AlertStoreRefused} {
		t.Run(refusal.String(), func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.owners(2, 40)
			writeCheckpoints(t, w.s, 20, 40, 60)
			model := w.model()
			w.s.Inject(memory.Rule{Op: store.OpList, Prefix: "cg/" + cg + "/ckpt/", Fault: memory.Fault{Reject: refusal}})
			r := w.recover(prunable())
			ok(t, r)
			sameState(t, model, r.State)
			if al := w.d.Alerts(); len(al) != 0 {
				t.Fatalf("nothing is pruned yet: %v", al)
			}
			coretest.Prune(t, w.s, cg, stride, 20)
			r = w.recover(prunable())
			if r.Code != core.Unavailable || !strings.Contains(r.Reason, refusal.String()) {
				t.Fatalf("got %s: %s", r.Code, r.Reason)
			}
			if al := w.d.Alerts(); len(al) != 1 || al[0].Code != code {
				t.Fatalf("alerts %v", al)
			}
		})
	}
}

// resumed answers Recover with a run from a state it was given.
type resumed struct {
	cfg  recovery.Config
	from *chain.State
	ids  core.IDs
	run  *recovery.Run
	to   core.ClientRef
}

func (m *resumed) Handle(ev core.Event, e env.Env) []core.Effect {
	var out []core.Effect
	if req, ok := ev.(core.Request); ok {
		m.to = req.From
		m.run, out = recovery.Start(m.cfg, m.from, &m.ids, e)
	} else {
		out = m.run.Handle(ev, e)
	}
	if r, done := m.run.Done(); done {
		out = append(out, core.Reply{To: m.to, Body: *r})
	}
	return out
}

// Two records landed between the read of one and that of its milestone, so
// nothing was pruned and the run goes on where it was.
func TestAMilestoneThatCameInBetweenChangesNothing(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(7)
	b := w.s.Snapshot()
	for gen := uint64(7); gen <= 8; gen++ {
		w.s.Delete(t.Context(), format.LogKey(cg, gen))
	}
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if e, ok := eff.(core.StoreGet); ok && e.Key == format.LogKey(cg, 8) {
			for gen := uint64(7); gen <= 8; gen++ {
				w.s.Put(t.Context(), store.PutRequest{Key: format.LogKey(cg, gen), Body: b[format.LogKey(cg, gen)]})
			}
		}
		return store.Result{}, false
	}
	r := w.recover(prunable())
	ok(t, r)
	if r.State.Head() != 8 || r.Report.Restarts != 0 {
		t.Fatalf("recovered to %d with %d restarts", r.State.Head(), r.Report.Restarts)
	}
}

// A takeover that arrived late sits in a pruned slot and links to the record
// before it. The next kept record tells that it is not part of the chain.
func TestALateTakeoverInAPrunedSlotIsNotFollowed(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(3, 24)
	writeCheckpoints(t, w.s, 18, 41, 57, 70)
	b, model := w.s.Snapshot(), w.model()
	st := chain.New(producer.Config{})
	states := []*chain.State{st.Clone()}
	for gen := uint64(1); gen <= 41; gen++ {
		if _, err := st.ApplyBytes(b[format.LogKey(cg, gen)]); err != nil {
			t.Fatal(err)
		}
		states = append(states, st.Clone())
	}
	gone := coretest.Prune(t, w.s, cg, stride, 41)
	for _, gen := range gone {
		late := coretest.Zombie(t, w.s, states[gen-1], "agent-z")
		two := false
		if slices.Contains(gone, gen+1) {
			coretest.Zombie(t, w.s, late, "agent-y")
			two = true
		}
		for name, from := range map[string]*chain.State{"before it": states[gen-1], "from it": late} {
			r := w.warm(prunable(), from)
			ok(t, r)
			sameState(t, model, r.State)
			if r.Checkpoint == nil || r.Checkpoint.Gen != 70 || r.Report.Restarts != 1 {
				t.Fatalf("slot %d, %s: checkpoint %+v, report %+v", gen, name, r.Checkpoint, r.Report)
			}
		}
		w.s.Delete(t.Context(), format.LogKey(cg, gen))
		if two {
			w.s.Delete(t.Context(), format.LogKey(cg, gen+1))
		}
	}
	if a := w.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// Above what was pruned there is nothing to excuse a record that does not fit.
func TestABrokenLinkInAPrunableChainIsStillReported(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.owners(1, 30)
	writeCheckpoints(t, w.s, 20)
	key := format.LogKey(cg, 25)
	c, err := format.DecodeCommit(w.s.Snapshot()[key])
	if err != nil {
		t.Fatal(err)
	}
	c.Prev.SHA256[0]++
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	w.put(key, raw)
	r := w.recover(prunable())
	if r.Code == core.OK || !strings.Contains(r.Reason, "record 25 breaks the chain") {
		t.Fatalf("got %+v", r)
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertCorruptChain {
		t.Fatalf("alerts %v", a)
	}
}
