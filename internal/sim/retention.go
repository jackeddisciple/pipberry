package sim

import (
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// RetentionConfig has agents trim the groups they own every Every during
// the active phase: the config's topics by Age and Bytes, the admin's by
// their newest revision. Zero turns each off.
type RetentionConfig struct {
	Every, Age time.Duration
	Bytes      int64
}

// retention checks the agent's groups every so often, as the server does.
func (a *Agent) retention() {
	every := a.w.cfg.Retention.Every
	if every <= 0 || a.w.quiet {
		return
	}
	a.p.Timer(every, func() {
		if a.w.quiet {
			return
		}
		open := map[string][]*group{}
		for _, cg := range core.SortedKeys(a.groups) {
			if name, _, err := format.ParseGroupID(cg); err == nil && a.groups[cg].writer != nil {
				open[name] = append(open[name], a.groups[cg])
			}
		}
		for _, name := range core.SortedKeys(open) {
			a.policy(name, func(p reader.Retain) {
				if p == (reader.Retain{}) {
					return
				}
				for _, g := range open[name] {
					a.retain(g, p)
				}
			})
		}
		a.retention()
	})
}

// policy asks the catalog again each time, as the server does.
func (a *Agent) policy(name string, fn func(reader.Retain)) {
	for _, t := range a.w.cfg.Topics {
		if t.Name == name {
			r := a.w.cfg.Retention
			fn(reader.Retain{Ms: r.Age.Milliseconds(), Bytes: r.Bytes})
			return
		}
	}
	newest := a.w.watch.revs[name]
	a.p.Hosted("catalog").Call(topics.Describe{Name: name}, func(b any) {
		res := b.(topics.Result)
		if res.Outcome != topics.OK {
			return
		}
		if res.Topic.Rev < newest {
			a.w.violate("INV-02", fmt.Sprintf("%s trims %s by revision %d, long after revision %d", a.p.name, name, res.Topic.Rev, newest))
		}
		fn(reader.Retain{Ms: res.Topic.RetentionMs, Bytes: res.Topic.RetentionBytes})
	})
}

func (a *Agent) retain(g *group, p reader.Retain) {
	g.writer.Call(writer.Describe{}, func(b any) {
		if b.(writer.Status).Phase != "serving" {
			return
		}
		g.reader.Call(p, func(b any) {
			res := b.(reader.Result)
			if res.Code != core.OK {
				return
			}
			a.w.watch.retained(a.p.name, a.p.clock.Wall().UnixMilli(), p, res.Trims)
			for _, t := range res.Trims {
				g.writer.Call(writer.Trim{Topic: t.Topic, Partition: t.Partition, Before: t.LogStart}, func(b any) {
					tr := b.(writer.TrimResult)
					a.p.line("retention").S("part", partName(t.Ref())).S("code", tr.Code.String()).U("before", t.LogStart).U("start", tr.LogStart).End()
				})
			}
		})
	})
}

// retained is INV-02 as an owner decides what its policy lets go of: whole
// commits, all of them too old, or together with those after them too big.
func (o *watcher) retained(agent string, wallMs int64, p reader.Retain, trims []format.Trim) {
	for _, t := range trims {
		if why := o.unjustified(t, wallMs, p); why != "" && !o.brokenAt(t.Ref()) {
			o.w.violate("INV-02", fmt.Sprintf("%s trims %s below %d by a retention of %d ms and %d bytes: %s", agent, partName(t.Ref()), t.LogStart, p.Ms, p.Bytes, why))
		}
		o.allow(t.Ref(), t.LogStart)
	}
}

func (o *watcher) unjustified(t format.Trim, wallMs int64, p reader.Retain) string {
	whole, old, last := false, p.Ms > 0, true
	var size, kept int64
	g := o.l.groups[o.w.groupOf(t.Ref())]
	if g == nil {
		return "it has no log"
	}
	for i := len(g.recs) - 1; i >= 0; i-- {
		for _, e := range g.recs[i].Entries {
			if e.Ref() != t.Ref() {
				continue
			}
			for _, b := range e.Blocks {
				size += int64(b.Range.Length)
			}
			if e.Offsets.Last >= t.LogStart {
				last = false
				continue
			}
			if !whole {
				whole, kept = e.Offsets.Last+1 == t.LogStart, size
			}
			old = old && g.recs[i].CreatedMs < wallMs-p.Ms
		}
	}
	switch {
	case !whole:
		return "that is within a commit"
	case old, p.Bytes > 0 && !last && kept > p.Bytes:
		return ""
	}
	return "neither calls for it"
}

func (o *watcher) allow(ref format.PartitionRef, before uint64) {
	o.allowed[ref] = max(o.allowed[ref], before)
}

// trimmed is INV-02 as a trim lands: somebody asked for it.
func (o *watcher) trimmed(c *format.Commit) {
	for _, t := range c.Trims {
		if t.LogStart > o.allowed[t.Ref()] {
			o.w.violate("INV-02", fmt.Sprintf("%s record %d trims %s below %d, the most asked for is %d", c.CG, c.Gen, partName(t.Ref()), t.LogStart, o.allowed[t.Ref()]))
		}
	}
}
