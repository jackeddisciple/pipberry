package sim

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// prunedLog is what the GC took from one group's log and what came since.
type prunedLog struct {
	// gone holds each deleted record, and what a late create put there, or
	// nil.
	gone map[uint64][]byte
	// asked are the records whose delete was sent, landed or not.
	asked map[uint64]bool
	// ckpts are the generations of every checkpoint that landed.
	ckpts []uint64
}

func (o *watcher) prunedLog(cg string) *prunedLog {
	p := o.pruned[cg]
	if p == nil {
		p = &prunedLog{gone: map[uint64][]byte{}, asked: map[uint64]bool{}}
		o.pruned[cg] = p
	}
	return p
}

// late reports whether a create landed where a record was pruned. The slot
// was filled before, so the record is in no log.
func (o *watcher) late(cg string, gen uint64, body []byte) bool {
	p := o.pruned[cg]
	if p == nil {
		return false
	}
	if _, gone := p.gone[gen]; !gone {
		return false
	}
	p.gone[gen] = body
	o.w.tr.Line("store", "late").S("cg", cg).U("gen", gen).End()
	return true
}

// asking sees each key as a delete of it is sent.
func (o *watcher) asking(key string) {
	if cg, gen, err := format.ParseLogKey(key); err == nil {
		o.prunedLog(cg).asked[gen] = true
	}
}

// LeftBehind reports whether pruning is rid of the record in this slot: its
// delete was sent and never landed, or it did and a create that had been on
// its way for that long filled the slot again. Nobody takes either for the
// log.
func (w *World) LeftBehind(cg string, gen uint64) bool {
	p := w.watch.pruned[cg]
	if p == nil {
		return false
	}
	late, gone := p.gone[gen]
	return late != nil || p.asked[gen] && !gone
}

// misled reports whether st ends in a takeover that came too late. It fences
// whoever finds it in the slot they tried, until they read on.
func (p *prunedLog) misled(st *chain.State) bool {
	return p != nil && p.gone[st.Head()] != nil && format.SumSHA256(p.gone[st.Head()]) == st.HeadHash()
}

// anchor is the third newest checkpoint of cg, which a deleter must have
// seen or an older one.
func (p *prunedLog) anchor() uint64 {
	if len(p.ckpts) < format.PruneKeep {
		return 0
	}
	return p.ckpts[len(p.ckpts)-format.PruneKeep]
}

func (p *prunedLog) landed(gen uint64) {
	if i, ok := slices.BinarySearch(p.ckpts, gen); !ok {
		p.ckpts = slices.Insert(p.ckpts, i, gen)
	}
}

// pruning is INV-08 as the delete of a record lands: what the rest of the log
// is proved by stays.
func (o *watcher) pruning(cg string, gen uint64) {
	p, g := o.prunedLog(cg), o.l.groups[cg]
	if g == nil || g.broken || gen > uint64(len(g.recs)) {
		return
	}
	if _, gone := p.gone[gen]; gone {
		p.gone[gen] = nil
		return
	}
	why, m := "", o.w.cfg.Stride.Milestone(gen)
	switch c := g.recs[gen-1]; {
	case m == 0:
		why = "which every chain keeps"
	case c.Kind == format.KindEpochChange:
		why = "which began an epoch"
	case m > p.anchor():
		why = fmt.Sprintf("whose milestone %d is past the third newest checkpoint %d", m, p.anchor())
	}
	if why != "" {
		o.l.breaks(g, "INV-08", "%s record %d deleted, %s", cg, gen, why)
	} else if e := liveInline(g.recs[gen-1], o.l.starts); e != nil {
		o.w.violate("INV-10", fmt.Sprintf("%s record %d deleted while it holds %s up to %d", cg, gen, partName(e.Ref()), e.Offsets.Last))
	}
	p.gone[gen] = nil
}

// liveInline is an entry whose records are in c itself and still in the log.
func liveInline(c *format.Commit, starts map[format.PartitionRef]uint64) *format.Entry {
	for i := range c.Entries {
		if e := &c.Entries[i]; e.Blocks[0].IsInline() && e.Offsets.Last >= starts[e.Ref()] {
			return e
		}
	}
	return nil
}

func (o *watcher) droppingCheckpoint(cg string, gen uint64) {
	if a := o.prunedLog(cg).anchor(); gen >= a {
		o.w.violate("INV-12", fmt.Sprintf("%s checkpoint %d deleted, one of the three newest from %d on", cg, gen, a))
	}
}

// records reports whether the bucket holds g's records as they landed but for
// those that were pruned, and nothing else but creates that came too late.
func (c *checker) records(g *groupLedger) bool {
	left, p := 0, c.w.watch.pruned[g.cg]
	for i, raw := range g.raws {
		if p != nil {
			if late, gone := p.gone[uint64(i)+1]; gone {
				raw = late
			}
		}
		got, ok := c.b[format.LogKey(g.cg, uint64(i)+1)]
		if ok != (raw != nil) || !bytes.Equal(got, raw) {
			return false
		}
		if ok {
			left++
		}
	}
	return left == len(c.logs[g.cg])
}

// load hosts one recovery or one replay of the manifests and replies with
// what it found.
type load struct {
	ids    core.IDs
	from   core.ClientRef
	start  func(*core.IDs, env.Env) []core.Effect
	handle func(core.Event, env.Env) []core.Effect
	result func() (any, bool)
	over   bool
}

func (l *load) Handle(ev core.Event, e env.Env) []core.Effect {
	if l.over {
		return nil
	}
	var out []core.Effect
	if req, ok := ev.(core.Request); ok {
		l.from, out = req.From, l.start(&l.ids, e)
	} else {
		out = l.handle(ev, e)
	}
	if r, ok := l.result(); ok {
		l.over = true
		out = append(out, core.Reply{To: l.from, Body: r})
	}
	return out
}

func (c *checker) load(cg string, l *load) any {
	clock := env.NewManual(c.w.cfg.Seed)
	s := memory.New(memory.Config{Clock: clock})
	for _, key := range slices.Concat(c.logs[cg], c.ckpts[cg]) {
		s.Put(context.Background(), store.PutRequest{Key: key, Body: c.b[key], Cond: store.Unconditional()})
	}
	d := coretest.New(s, clock, 1)
	d.Add("load", l, 1)
	ref := d.Call("load", nil)
	d.RunUntilIdle(time.Hour)
	r, _ := d.Reply(ref)
	return r
}

// survives is INV-11 for a log that was pruned: whoever comes to it now
// recovers the state that its records gave, and finds every commit that can
// be read.
func (c *checker) survives(l *ledger, g *groupLedger) {
	cfg, head := c.w.cfg, uint64(len(g.recs))
	var rec *recovery.Run
	r, _ := c.load(g.cg, &load{
		start: func(ids *core.IDs, e env.Env) (out []core.Effect) {
			rec, out = recovery.Start(recovery.Config{Cluster: cfg.Cluster, CG: g.cg, Producers: cfg.Writer.Producers, Stride: cfg.Stride}, nil, ids, e)
			return out
		},
		handle: func(ev core.Event, e env.Env) []core.Effect { return rec.Handle(ev, e) },
		result: func() (any, bool) { return rec.Done() },
	}).(*recovery.Result)
	switch {
	case r == nil:
		c.fail("INV-11", "%s was pruned and no recovery of it ends", g.cg)
		return
	case r.Code != core.OK || r.State.Head() != head:
		c.fail("INV-11", "%s was pruned and recovers to %v at %d, not %d: %s", g.cg, r.Code, r.State.Head(), head, r.Reason)
		return
	}
	if why := l.agrees(g.cg, head, "the pruned "+g.cg, coretest.ModelState(r.State)); why != "" {
		c.fail("INV-11", "%s", why)
	}
	var walk *manifest.Run
	m, _ := c.load(g.cg, &load{
		start: func(ids *core.IDs, e env.Env) (out []core.Effect) {
			walk, out = manifest.Start(manifest.Config{Cluster: cfg.Cluster, CG: g.cg, Producers: cfg.Writer.Producers, Stride: cfg.Stride}, ids, e)
			return out
		},
		handle: func(ev core.Event, e env.Env) []core.Effect { return walk.Handle(ev, e) },
		result: func() (any, bool) { return walk.Done() },
	}).(*manifest.Result)
	if m == nil || m.State == nil {
		c.fail("INV-11", "%s was pruned and its manifests lead nowhere: %+v", g.cg, m)
		return
	}
	for _, gen := range core.SortedKeys(c.w.watch.pruned[g.cg].gone) {
		if gen > m.State.Head() {
			c.fail("INV-11", "%s was pruned and its manifests lead only to %d, but record %d is gone", g.cg, m.State.Head(), gen)
			return
		}
	}
	found := map[uint64]bool{}
	for _, mc := range m.Commits {
		found[mc.Gen] = true
	}
	for _, rec := range g.recs[:m.State.Head()] {
		for i := range rec.Entries {
			if e := &rec.Entries[i]; e.Offsets.Last >= l.starts[e.Ref()] && !found[rec.Gen] {
				c.fail("INV-11", "%s was pruned and nothing leads to record %d, which holds %v up to %d", g.cg, rec.Gen, e.Ref(), e.Offsets.Last)
				return
			}
		}
	}
}
