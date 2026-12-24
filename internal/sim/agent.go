package sim

import (
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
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
	// known are topic revisions the catalog answered, for topics the admin
	// made; the config's topics need none.
	known map[string]*format.TopicRevision
	// eager opens every group at boot, as the agent that created the topic.
	eager bool
	// busy is how many groups have appends in hand.
	busy int
	// cache is what the readers of all groups share, as in a real agent.
	cache reader.Cache
}

type group struct {
	cg      string
	writer  *Hosted
	reader  *Hosted
	opening bool
	waiting []func(*group)
	bytes   int64
	appends int
}

func newAgent(w *World, name string, eager bool) *Agent {
	a := &Agent{w: w, p: NewProcess(w.s, name), eager: eager}
	a.p.Wire(Wiring{Tell: a.told, Route: func(any) string { return "packer" }, Store: w.st, Trace: w.tr, Entropy: w.e, Budget: w.cfg.Budget, Buggify: w.buggify, Alert: w.alert, Cost: w.cfg.Cost, Plant: env.Plant(w.cfg.Plant)})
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
	a.groups, a.known, a.busy, a.cache = map[string]*group{}, map[string]*format.TopicRevision{}, 0, reader.NewLRU(reader.DefaultCacheBytes)
	if err := a.w.admitted(); err != nil && a.w.cfg.Plant != PlantAdmitsAnyStore {
		a.p.line("store.unsupported").Q("why", err.Error()).End()
		a.p.Crash()
		return
	}
	if a.w.cfg.Admin.On() {
		cat, err := topics.New(topics.Config{Cluster: a.w.cfg.Cluster, Agent: a.p.name, Producers: a.w.cfg.Writer.Producers})
		if err != nil {
			panic(err)
		}
		a.p.Host("catalog", cat)
	}
	if a.w.cfg.LivenessOn() {
		lc := a.w.cfg.Liveness
		lc.Cluster, lc.Agent = a.w.cfg.Cluster, a.p.name
		m, err := liveness.New(lc)
		if err != nil {
			panic(err)
		}
		a.p.Host("liveness", m)
	}
	if wc := a.w.cfg.Writer; wc.Shared {
		p, err := packer.New(packer.Config{Agent: a.p.name, Linger: a.w.cfg.Linger, RetryBase: wc.RetryBase, RetryMax: wc.RetryMax, Deadline: wc.CommitDeadline})
		if err != nil {
			panic(err)
		}
		a.p.Host("packer", p)
	}
	a.retention()
	if !a.eager {
		return
	}
	for _, t := range a.w.cfg.Topics {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			a.withGroup(t, p, func(*group) {})
		}
	}
}

func topicOf(rev *format.TopicRevision) Topic {
	return Topic{Name: rev.Topic, Partitions: rev.Partitions, CGSize: rev.CGSize}
}

// resolve finds the topic holding partition p, as the server does: the
// config's topics, then revisions this agent was told of, then a fresh
// Describe from its catalog. fn hears OK, TopicNotFound or Unavailable.
func (a *Agent) resolve(name string, p uint32, fn func(Topic, core.Code)) {
	for _, t := range a.w.cfg.Topics {
		if t.Name == name {
			if p < t.Partitions {
				fn(t, core.OK)
				return
			}
			fn(Topic{}, core.TopicNotFound)
			return
		}
	}
	if rev := a.known[name]; rev != nil && p < rev.Partitions {
		fn(topicOf(rev), core.OK)
		return
	}
	cat := a.p.Hosted("catalog")
	if cat == nil {
		fn(Topic{}, core.TopicNotFound)
		return
	}
	cat.Call(topics.Describe{Name: name}, func(b any) {
		res := b.(topics.Result)
		a.remember(res.Topic)
		switch rev := a.known[name]; {
		case rev != nil && p < rev.Partitions:
			fn(topicOf(rev), core.OK)
		case res.Outcome == topics.OK || res.Outcome == topics.NotFound:
			fn(Topic{}, core.TopicNotFound)
		default:
			fn(Topic{}, core.Unavailable)
		}
	})
}

func (a *Agent) remember(rev *format.TopicRevision) {
	if rev != nil && (a.known[rev.Topic] == nil || a.known[rev.Topic].Rev < rev.Rev) {
		a.known[rev.Topic] = rev
	}
}

// admin passes a request to the catalog. A topic it settles has every
// group opened before the answer goes back, as CreateTopic does.
func (a *Agent) admin(req AdminRequest, reply func(any)) {
	cat := a.p.Hosted("catalog")
	if cat == nil {
		reply(topics.Result{Outcome: topics.Unavailable, Reason: "no catalog"})
		return
	}
	cat.Call(req.Body, func(b any) {
		res := b.(topics.Result)
		a.remember(res.Topic)
		if res.Outcome != topics.OK || res.Topic == nil {
			reply(res)
			return
		}
		t := topicOf(res.Topic)
		left := 1
		done := func(*group) {
			if left--; left == 0 {
				reply(res)
			}
		}
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			left++
			a.withGroup(t, p, done)
		}
		done(nil)
	})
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
	g.reader = a.reader(g.cg)
	g.writer = a.p.Host("writer/"+g.cg, wr)
	g.writer.after = a.w.watch.recoveries(a.p.name, g.cg, wr)
	g.writer.Call(writer.Describe{}, func(b any) {
		st := b.(writer.Status)
		a.p.line("group.open").S("cg", g.cg).S("phase", st.Phase).U("head", st.Head).U("epoch", st.Epoch).S("owner", st.Owner).End()
		a.w.watch.opened(a.p.name, g.cg, wr)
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

// reader is the group's reader, which outlives a writer that did not open.
func (a *Agent) reader(cg string) *Hosted {
	if h := a.p.Hosted("reader/" + cg); h != nil {
		return h
	}
	rc := a.w.cfg.Reader
	rc.Cluster, rc.CG, rc.Cache = a.w.cfg.Cluster, cg, a.cache
	rd, err := reader.New(rc)
	if err != nil {
		panic(err)
	}
	return a.p.Host("reader/"+cg, rd)
}

// offsets keeps consumer offsets. It is hosted on first use, so that runs
// without consumer groups spend nothing on it.
func (a *Agent) offsets() *Hosted {
	if h := a.p.Hosted("offsets"); h != nil {
		return h
	}
	m, err := offsets.New(offsets.Config{Cluster: a.w.cfg.Cluster, Agent: a.p.name})
	if err != nil {
		panic(err)
	}
	return a.p.Host("offsets", m)
}

// receive takes a client's request off the network.
func (a *Agent) receive(from string, call uint64, body any) {
	a.p.Deliver(func() {
		reply := func(res any) { a.w.reply(a.p.name, from, call, res) }
		switch b := body.(type) {
		case writer.Produce:
			a.produce(b, reply)
		case reader.Fetch:
			a.fetch(from, b, reply)
		case Ownership:
			a.ownership(b, reply)
		case writer.Trim:
			a.trim(b, reply)
		case AdminRequest:
			a.admin(b, reply)
		case offsets.Commit:
			a.commitOffset(b, reply)
		case offsets.Read:
			a.offsets().Call(b, reply)
		}
	})
}

// commitOffset checks that the log reaches the offset before it commits it,
// as the server does.
func (a *Agent) commitOffset(c offsets.Commit, reply func(any)) {
	ref := format.PartitionRef{Topic: c.Chain.Topic, Partition: c.Chain.Partition}
	a.resolve(ref.Topic, ref.Partition, func(t Topic, code core.Code) {
		switch {
		case code != core.OK:
			reply(offsets.Result{Code: code, Reason: "no such partition"})
		case c.Offset == 0 || a.w.cfg.Plant == PlantOffsetsPastLog:
			a.offsets().Call(c, reply)
		default:
			a.reader(t.group(ref.Partition)).Call(reader.Reach{Ref: ref, Offset: c.Offset}, func(b any) {
				if res := b.(reader.Result); res.Code != core.OK {
					reply(offsets.Result{Code: res.Code, Reason: res.Reason})
					return
				}
				a.offsets().Call(c, reply)
			})
		}
	})
}

func (a *Agent) produce(req writer.Produce, reply func(any)) {
	a.resolve(req.Topic, req.Partition, func(t Topic, code core.Code) {
		if code != core.OK {
			reply(writer.Result{Code: code, Reason: "no such partition"})
			return
		}
		a.produceTo(t, req, reply)
	})
}

// produceTo appends, or says who to ask instead. As in the server, an agent
// that is asked for a group that belongs to it takes it over first.
func (a *Agent) produceTo(t Topic, req writer.Produce, reply func(any)) {
	a.append(t, req, func(b any) {
		res, live := b.(writer.Result), a.p.Hosted("liveness")
		if res.Code != core.NotOwner || live == nil {
			reply(res)
			return
		}
		live.Call(liveness.Locate{CG: t.group(req.Partition), Owner: res.Owner}, func(b any) {
			at := b.(liveness.Location)
			res.Owner = at.Agent
			if !at.Self || a.w.cfg.Plant == PlantSkipsFailover {
				reply(res)
				return
			}
			a.ownership(Ownership{Topic: req.Topic, Partition: req.Partition, Body: writer.TakeOver{Spare: at.Spare}}, func(b any) {
				switch own := b.(writer.OwnershipResult); own.Code {
				case core.OK:
					a.append(t, req, reply)
					return
				case core.NotOwner:
					res.Owner = own.Owner
				default:
				}
				reply(res)
			})
		})
	})
}

func (a *Agent) append(t Topic, req writer.Produce, done func(any)) {
	reply := func(res writer.Result) {
		a.w.appended(res)
		done(res)
	}
	if !a.canSettle(1) {
		reply(writer.Result{Code: core.Unavailable, Reason: store.ReasonBudget})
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
		busy := a.busy
		if g.appends == 0 {
			busy++
		}
		if !a.canSettle(busy) {
			reply(writer.Result{Code: core.Unavailable, Reason: store.ReasonBudget})
			return
		}
		a.busy = busy
		g.appends++
		g.bytes += size
		g.writer.Call(req, func(b any) {
			g.bytes -= size
			if g.appends--; g.appends == 0 {
				a.busy--
			}
			res := b.(writer.Result)
			if res.Code == core.Committed || res.Code == core.Duplicate && !res.OutOfWindow {
				g.reader.Call(reader.Acked{Ref: req.Ref(), Next: res.Offsets.Last + 1}, func(any) { reply(res) })
				return
			}
			reply(res)
		})
	})
}

// canSettle is the server's rule: appends are refused while what is left
// of the budget still settles those in hand, in this many groups.
func (a *Agent) canSettle(groups int) bool {
	return a.w.cfg.Overcommit || a.p.CanSettle(groups)
}

func (a *Agent) groupBytes() int64 {
	if a.w.cfg.MaxGroupBytes > 0 {
		return a.w.cfg.MaxGroupBytes
	}
	return DefaultGroupBytes
}

func (a *Agent) fetch(from string, f reader.Fetch, reply func(any)) {
	a.resolve(f.Topic, f.Partition, func(t Topic, code core.Code) {
		if code != core.OK {
			reply(reader.Result{Code: code, Reason: "no such partition"})
			return
		}
		a.withGroup(t, f.Partition, func(g *group) {
			g.reader.Call(f, func(b any) {
				res := b.(reader.Result)
				if res.Epoch > 0 && g.writer != nil {
					g.writer.Notify(writer.Observe{Epoch: res.Epoch})
				}
				a.w.watch.served(from, a.p.name, f, &res)
				reply(res)
			})
		})
	})
}

// told is what the server does with what its machines tell it.
func (a *Agent) told(_ string, body any) {
	switch b := body.(type) {
	case ownership.Holding:
		if live := a.p.Hosted("liveness"); live != nil {
			live.Notify(b)
		}
	case liveness.Order:
		l := a.p.line("order").S("action", b.Action.String()).S("cg", b.CG)
		if b.Successor != "" {
			l = l.S("to", b.Successor)
		}
		l.End()
		a.p.Deliver(func() { a.carryOut(b) })
	}
}

func (a *Agent) carryOut(o liveness.Order) {
	live := a.p.Hosted("liveness")
	report := func(code core.Code, owner string) {
		if o.Action == liveness.Take || o.Action == liveness.Hand {
			live.Notify(liveness.Done{CG: o.CG, Code: code, Owner: owner})
		}
	}
	name, index, err := format.ParseGroupID(o.CG)
	if err != nil {
		panic(err)
	}
	a.resolve(name, 0, func(t Topic, code core.Code) {
		if code != core.OK {
			report(core.Unavailable, "")
			return
		}
		p := index * max(t.CGSize, 1)
		move := func(body any) {
			a.ownership(Ownership{Topic: name, Partition: p, Body: body}, func(b any) {
				res := b.(writer.OwnershipResult)
				report(res.Code, res.Owner)
			})
		}
		switch o.Action {
		case liveness.Open:
			a.withGroup(t, p, func(*group) {})
		case liveness.Check:
			a.withGroup(t, p, func(g *group) {
				if g.writer != nil {
					g.writer.Notify(writer.Observe{Epoch: o.Epoch})
				}
			})
		case liveness.Take:
			if a.w.cfg.Plant != PlantSkipsFailover {
				move(writer.TakeOver{Spare: o.Spare})
			}
		case liveness.Hand:
			a.w.handed[o.CG] = a.Name()
			move(writer.HandOff{Successor: o.Successor, Force: o.Force})
		}
	})
}

// knows reports whether the agent is up and has heard of the group.
func (a *Agent) knows(cg string) bool {
	live := a.p.Hosted("liveness")
	return live != nil && live.Machine().(*liveness.Machine).Knows(cg)
}

// leave hands the agent's groups over and runs fn once none are left.
func (a *Agent) leave(fn func()) {
	if live := a.p.Hosted("liveness"); live != nil {
		live.Call(liveness.Leave{}, func(any) { fn() })
	}
}

func (a *Agent) trim(t writer.Trim, reply func(any)) {
	a.resolve(t.Topic, t.Partition, func(topic Topic, code core.Code) {
		if code != core.OK {
			reply(writer.TrimResult{Code: code})
			return
		}
		a.withGroup(topic, t.Partition, func(g *group) {
			if g.writer == nil {
				reply(writer.TrimResult{Code: core.Unavailable, Reason: "group did not open"})
				return
			}
			g.writer.Call(t, reply)
		})
	})
}

func (a *Agent) ownership(o Ownership, reply func(any)) {
	a.resolve(o.Topic, o.Partition, func(t Topic, code core.Code) {
		if code != core.OK {
			reply(writer.OwnershipResult{Code: code})
			return
		}
		a.withGroup(t, o.Partition, func(g *group) {
			if g.writer == nil {
				reply(writer.OwnershipResult{Code: core.Unavailable, Reason: "group did not open"})
				return
			}
			g.writer.Call(o.Body, reply)
		})
	})
}
