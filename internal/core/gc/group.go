package gc

import (
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// group is a commit group as the run found it, at a head no older than the
// run. Later records can only name segments at slots above that head, and
// trims only let more go, so a run never needs to look again.
type group struct {
	cg    string
	rules producer.Config
	base  *manifest.Run
	tail  *recovery.Run
	from  manifest.Result
	st    *chain.State
	delta chain.Delta
	// moved: the store answered since the last look.
	moved bool
	done  bool
	// why is set if the group could not be loaded.
	why     string
	waiting []*candidate
	// loads counts how often it was loaded, because the records after its
	// checkpoint were pruned meanwhile.
	loads int
}

// needs reports whether e holds a record at or above the log start.
func (g *group) needs(e *format.Entry) bool {
	p, ok := g.st.Partition(e.Ref())
	return !ok || e.Offsets.Last >= p.LogStart
}

// group returns cg's, and starts loading it the first time.
func (c *Collector) group(cg string) *group {
	r := c.run
	if g := r.groups[cg]; g != nil {
		return g
	}
	g := &group{cg: cg, rules: c.cfg.Producers}
	r.groups[cg] = g
	r.loading = append(r.loading, g)
	c.issue(op{kind: opStall, g: g})
	if topic, _, err := format.ParseGroupID(cg); err == nil {
		c.issue(op{kind: opRules, g: g, topic: topic})
	} else {
		c.load(g)
	}
	return g
}

// rulesResult takes the producer rules replay checks sequences with. They
// never change after the first revision.
func (c *Collector) rulesResult(g *group, res core.StoreResult) {
	if g.done {
		return
	}
	g.moved = true
	switch res.Outcome {
	case store.OK:
		rev, err := format.DecodeTopicRevision(res.Body)
		if err != nil {
			c.settle(g, fmt.Sprintf("the topic of %s: %v", g.cg, err))
			return
		}
		g.rules = producer.Config{Window: int(rev.Producers.Window), ExpiryMs: rev.Producers.ExpiryMs}
	case store.NotFound:
	default:
		c.settle(g, fmt.Sprintf("reading the topic of %s: %v", g.cg, res.Outcome))
		return
	}
	c.load(g)
}

func (c *Collector) load(g *group) {
	var effects []core.Effect
	g.base, effects = manifest.Start(manifest.Config{
		Cluster: c.cfg.Cluster, CG: g.cg, ListPage: c.cfg.ListPage, RetryBase: c.cfg.RetryBase, RetryMax: c.cfg.RetryMax, Producers: g.rules,
		Stride: c.cfg.Stride,
	}, &c.ids, c.env)
	c.emit(effects...)
}

func (c *Collector) owner(id uint64) *group {
	if c.run == nil {
		return nil
	}
	for _, g := range c.run.loading {
		if g.tail != nil && g.tail.Owns(id) || g.tail == nil && g.base != nil && g.base.Owns(id) {
			return g
		}
	}
	return nil
}

// groupEvent hands an event to the load it belongs to: checkpoints first,
// then the records after them.
func (c *Collector) groupEvent(id uint64, ev core.Event) {
	g := c.owner(id)
	if g == nil {
		return
	}
	if res, ok := ev.(core.StoreResult); ok && !res.Outcome.Retryable() {
		g.moved = true
	}
	if g.tail == nil {
		c.emit(g.base.Handle(ev, c.env)...)
		res, ok := g.base.Done()
		if !ok {
			return
		}
		if res.Code != core.OK {
			c.settle(g, res.Reason)
			return
		}
		g.from = *res
		var from *chain.State
		if res.State.Head() > 0 {
			from = res.State
		}
		var effects []core.Effect
		g.tail, effects = recovery.Start(recovery.Config{
			Cluster: c.cfg.Cluster, CG: g.cg, ListPage: c.cfg.ListPage, RetryBase: c.cfg.RetryBase, RetryMax: c.cfg.RetryMax, Producers: g.rules,
			NoCheckpoints: true, DeltaLimit: allCommits, Stride: c.cfg.Stride,
		}, from, &c.ids, c.env)
		c.emit(effects...)
	} else {
		c.emit(g.tail.Handle(ev, c.env)...)
	}
	if res, ok := g.tail.Done(); ok {
		if g.loads++; res.Pruned && g.loads <= maxRestarts {
			g.tail = nil
			c.load(g)
			return
		}
		if res.Pruned {
			c.emit(core.Alert{Code: core.AlertCorruptChain, Reason: "gc: " + g.cg + ": " + res.Reason})
		}
		if res.Code != core.OK {
			c.settle(g, res.Reason)
			return
		}
		g.st, g.delta = res.State, res.Delta
		if g.st.Head() == 0 {
			c.settle(g, "")
			return
		}
		c.issue(op{kind: opConfirm, g: g})
	}
}

// confirmResult is the second read of the head. A hash in what follows ties
// down every record before it, but nothing follows the head, and one wrong
// bit in a log start would cost live segments.
func (c *Collector) confirmResult(g *group, res core.StoreResult) {
	switch {
	case g.done:
	case res.Outcome != store.OK:
		c.settle(g, fmt.Sprintf("reading %s record %d again: %v", g.cg, g.st.Head(), res.Outcome))
	case format.SumSHA256(res.Body) != g.st.HeadHash():
		c.settle(g, fmt.Sprintf("two reads of %s record %d differ", g.cg, g.st.Head()))
	default:
		c.settle(g, "")
	}
}

func (c *Collector) stalled(g *group) {
	switch {
	case g.done:
	case !g.moved:
		c.settle(g, fmt.Sprintf("no answer about %s for %v", g.cg, c.cfg.Stall))
	default:
		g.moved = false
		c.issue(op{kind: opStall, g: g})
	}
}

// settle ends a group's load and takes up the segments that wait for it.
func (c *Collector) settle(g *group, why string) {
	g.done, g.why = true, why
	c.run.loading = slices.DeleteFunc(c.run.loading, func(x *group) bool { return x == g })
	if why == "" {
		for _, commits := range [][]format.ManifestCommit{g.from.Commits, g.delta.Commits} {
			for i := range commits {
				for j := range commits[i].Entries {
					if e := &commits[i].Entries[j]; g.needs(e) {
						for _, b := range e.Blocks {
							if !b.IsInline() {
								c.run.live[b.Segment] = true
							}
						}
					}
				}
			}
		}
	}
	waiting := g.waiting
	g.waiting, g.base, g.tail, g.from, g.delta = nil, nil, nil, manifest.Result{}, chain.Delta{}
	for _, s := range waiting {
		c.advance(s)
	}
}
