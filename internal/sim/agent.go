package sim

import (
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
)

// Topic is laid out as the topic catalog would: partitions grouped into
// commit groups of CGSize.
type Topic struct {
	Name       string
	Partitions uint32
	CGSize     uint32
}

func (t Topic) group(p uint32) string { return format.GroupID(t.Name, p, t.CGSize) }

func (t Topic) members(p uint32) []format.PartitionRef {
	size := max(t.CGSize, 1)
	var refs []format.PartitionRef
	for q := p / size * size; q < p/size*size+size && q < t.Partitions; q++ {
		refs = append(refs, format.PartitionRef{Topic: t.Name, Partition: q})
	}
	return refs
}

// Ownership asks an agent to take over a partition's group, or to hand it
// off, as the CLI's partition takeover and handoff do.
type Ownership struct {
	Topic     string
	Partition uint32
	Body      any // writer.TakeOver or writer.HandOff
}

// DefaultGroupBytes caps unanswered produce bytes per group, as the
// runtime does.
const DefaultGroupBytes = 64 << 20

// Agent is the simulated pipberry agent: the same glue as the server's
// agent around the same writer and reader machines. Groups open on first
// use; a writer that halts while opening is dropped so the next request
// opens it again; a commit wakes the local reader before the client hears
// back; a read that saw a newer epoch nudges the local writer.
type Agent struct {
	w      *World
	p      *Process
	groups map[string]*group
	// eager opens every group at boot, as the agent that created the topic.
	eager bool
}

type group struct {
	cg      string
	writer  *Hosted
	reader  *Hosted
	opening bool
	waiting []func(*group)
	bytes   int64
}

func newAgent(w *World, name string, eager bool) *Agent {
	a := &Agent{w: w, p: NewProcess(w.s, name), eager: eager}
	a.p.Wire(Wiring{Store: w.st, Trace: w.tr, Entropy: w.e, Budget: w.cfg.Budget, Buggify: w.buggify, Alert: w.alert, Cost: w.cfg.Cost})
	a.p.Boot(a.boot)
	return a
}

func (a *Agent) Name() string      { return a.p.name }
func (a *Agent) Process() *Process { return a.p }
func (a *Agent) Groups() []string  { return core.SortedKeys(a.groups) }

// Writer is the group's writer machine on this agent, if open.
func (a *Agent) Writer(cg string) *writer.Writer {
	if g := a.groups[cg]; g != nil && g.writer != nil && g.writer.Live() {
		return g.writer.Machine().(*writer.Writer)
	}
	return nil
}

func (a *Agent) boot() {
	a.groups = map[string]*group{}
	if !a.eager {
		return
	}
	for _, t := range a.w.cfg.Topics {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			a.withGroup(t, p, func(*group) {})
		}
	}
}

func (a *Agent) topic(name string, p uint32) (Topic, bool) {
	for _, t := range a.w.cfg.Topics {
		if t.Name == name && p < t.Partitions {
			return t, true
		}
	}
	return Topic{}, false
}

// withGroup runs fn with the open group serving (t, p), opening it first.
func (a *Agent) withGroup(t Topic, p uint32, fn func(*group)) {
	cg := t.group(p)
	g := a.groups[cg]
	switch {
	case g == nil:
		g = &group{cg: cg, opening: true, waiting: []func(*group){fn}}
		a.groups[cg] = g
		a.start(g, t, p)
	case g.opening:
		g.waiting = append(g.waiting, fn)
	default:
		fn(g)
	}
}

func (a *Agent) start(g *group, t Topic, p uint32) {
	wc := a.w.cfg.Writer
	wc.Cluster, wc.CG, wc.Agent, wc.Partitions = a.w.cfg.Cluster, g.cg, a.p.name, t.members(p)
	wr, err := writer.Recover(wc)
	if err != nil {
		panic(err)
	}
	if g.reader = a.p.Hosted("reader/" + g.cg); g.reader == nil {
		rc := a.w.cfg.Reader
		rc.Cluster, rc.CG = a.w.cfg.Cluster, g.cg
		rd, err := reader.New(rc)
		if err != nil {
			panic(err)
		}
		g.reader = a.p.Host("reader/"+g.cg, rd)
	}
	g.writer = a.p.Host("writer/"+g.cg, wr)
	g.writer.Call(writer.Describe{}, func(b any) {
		st := b.(writer.Status)
		a.p.line("group.open").S("cg", g.cg).S("phase", st.Phase).U("head", st.Head).U("epoch", st.Epoch).S("owner", st.Owner).End()
		if st.Phase == "halted" {
			a.p.Unhost("writer/" + g.cg)
			g.writer = nil
			delete(a.groups, g.cg)
		}
		g.opening = false
		waiting := g.waiting
		g.waiting = nil
		for _, fn := range waiting {
			fn(g)
		}
	})
}

// receive takes a client's request off the network.
func (a *Agent) receive(from string, call uint64, body any) {
	a.p.Deliver(func() {
		reply := func(res any) { a.w.reply(a.p.name, from, call, res) }
		switch b := body.(type) {
		case writer.Produce:
			a.produce(b, reply)
		case reader.Fetch:
			a.fetch(b, reply)
		case Ownership:
			a.ownership(b, reply)
		}
	})
}

func (a *Agent) produce(req writer.Produce, reply func(any)) {
	t, ok := a.topic(req.Topic, req.Partition)
	if !ok {
		reply(writer.Result{Code: core.TopicNotFound, Reason: "no such partition"})
		return
	}
	a.withGroup(t, req.Partition, func(g *group) {
		if g.writer == nil {
			reply(writer.Result{Code: core.Unavailable, Reason: "group did not open"})
			return
		}
		size := int64(req.Size() + runtime.RequestOverhead)
		limit := a.groupBytes()
		if a.w.buggify(a.p.name, env.SiteSmallMailbox) {
			limit = min(limit, env.SmallMailbox)
		}
		if g.bytes+size > limit {
			reply(writer.Result{Code: core.Unavailable, Reason: "write buffer full"})
			return
		}
		g.bytes += size
		g.writer.Call(req, func(b any) {
			g.bytes -= size
			res := b.(writer.Result)
			if res.Code == core.Committed || res.Code == core.Duplicate && !res.OutOfWindow {
				g.reader.Call(reader.Acked{Ref: req.Ref(), Next: res.Offsets.Last + 1}, func(any) { reply(res) })
				return
			}
			reply(res)
		})
	})
}

func (a *Agent) groupBytes() int64 {
	if a.w.cfg.MaxGroupBytes > 0 {
		return a.w.cfg.MaxGroupBytes
	}
	return DefaultGroupBytes
}

func (a *Agent) fetch(f reader.Fetch, reply func(any)) {
	t, ok := a.topic(f.Topic, f.Partition)
	if !ok {
		reply(reader.Result{Code: core.TopicNotFound, Reason: "no such partition"})
		return
	}
	a.withGroup(t, f.Partition, func(g *group) {
		g.reader.Call(f, func(b any) {
			res := b.(reader.Result)
			if res.Epoch > 0 && g.writer != nil {
				g.writer.Notify(writer.Observe{Epoch: res.Epoch})
			}
			reply(res)
		})
	})
}

func (a *Agent) ownership(o Ownership, reply func(any)) {
	t, ok := a.topic(o.Topic, o.Partition)
	if !ok {
		reply(writer.OwnershipResult{Code: core.TopicNotFound})
		return
	}
	a.withGroup(t, o.Partition, func(g *group) {
		if g.writer == nil {
			reply(writer.OwnershipResult{Code: core.Unavailable, Reason: "group did not open"})
			return
		}
		g.writer.Call(o.Body, reply)
	})
}
