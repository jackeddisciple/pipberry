// Package coretest runs core machines against a store on a manual clock,
// one effect at a time, so every run depends only on its inputs and seed.
package coretest

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Entry is one Handle call: the event and the effects it returned.
type Entry struct {
	Node    string
	Event   core.Event
	Effects []core.Effect
}

// Driver hosts named machines that share a store and a clock. Store effects
// queue up and run one per Step, in FIFO order or, with Shuffle, in a seeded
// random order. Timers fire only when the clock is advanced.
type Driver struct {
	// Intercept, when set, may answer a store effect in place of the store.
	Intercept func(node string, eff core.Effect) (store.Result, bool)
	// Record keeps every Handle call in Log.
	Record bool
	// Shuffle completes queued store effects in a seeded random order.
	Shuffle bool
	// OnHandle, when set, sees every Handle call once its effects are queued.
	OnHandle func(Entry)
	// OnTell, when set, gets what machines tell their host.
	OnTell func(node string, body any)
	// Route names the machine that takes what another one asks. Asks and
	// their answers queue up with the store effects.
	Route func(body any) string

	store   store.Store
	clock   *env.Manual
	rand    *rand.Rand
	nodes   map[string]*node
	queue   []queued
	timers  []timer
	seq     uint64
	refs    core.ClientRef
	open    map[core.ClientRef]string
	asks    map[core.ClientRef]ask
	replies map[core.ClientRef]any
	log     []Entry
	alerts  []NodeAlert
	// paused nodes keep their queued effects and timers, and the events
	// sent to them, until Resume.
	paused map[string][]core.Event
}

// NodeAlert is an Alert and the machine that raised it.
type NodeAlert struct {
	Node string
	core.Alert
}

type node struct {
	m   core.Machine
	env env.Env
}

// queued is a store effect of a node, or an event on its way to it. It keeps
// the node itself, so a crashed machine's requests never answer a new machine
// under the same name.
type queued struct {
	node string
	n    *node
	eff  core.Effect
	ev   core.Event
}

// ask is who gets the reply to a request that another machine made.
type ask struct {
	node string
	n    *node
	id   uint64
}

type timer struct {
	at   time.Duration
	seq  uint64
	node string
	id   uint64
}

func New(s store.Store, clock *env.Manual, seed uint64) *Driver {
	return &Driver{
		store: s, clock: clock, rand: env.NewManual(seed).Rand(),
		nodes: map[string]*node{}, open: map[core.ClientRef]string{}, replies: map[core.ClientRef]any{}, asks: map[core.ClientRef]ask{},
		paused: map[string][]core.Event{},
	}
}

// nodeEnv shares the driver's clock but gives each node its own stream.
type nodeEnv struct {
	clock *env.Manual
	rand  *rand.Rand
}

func (e nodeEnv) Now() time.Duration       { return e.clock.Now() }
func (e nodeEnv) Wall() time.Time          { return e.clock.Wall() }
func (e nodeEnv) Rand() *rand.Rand         { return e.rand }
func (e nodeEnv) Buggify(site string) bool { return e.clock.Buggify(site) }

// Add hosts m under name with its own random stream.
func (d *Driver) Add(name string, m core.Machine, seed uint64) {
	if _, dup := d.nodes[name]; dup {
		panic("coretest: node " + name + " added twice")
	}
	d.nodes[name] = &node{m: m, env: nodeEnv{clock: d.clock, rand: env.NewManual(seed).Rand()}}
}

func (d *Driver) Store() store.Store  { return d.store }
func (d *Driver) Clock() *env.Manual  { return d.clock }
func (d *Driver) Log() []Entry        { return d.log }
func (d *Driver) Alerts() []NodeAlert { return d.alerts }
func (d *Driver) Queued() int         { return len(d.queue) }
func (d *Driver) Timers() int         { return len(d.timers) }

// Pending returns the queued store effects in queue order.
func (d *Driver) Pending() []core.Effect {
	var out []core.Effect
	for _, q := range d.queue {
		if q.eff != nil {
			out = append(out, q.eff)
		}
	}
	return out
}

// Outstanding counts requests that have no reply yet.
func (d *Driver) Outstanding() int { return len(d.open) }

func (d *Driver) Start(name string) { d.Send(name, core.Start{}) }

// Send delivers ev to the named machine right away.
func (d *Driver) Send(name string, ev core.Event) {
	n, ok := d.nodes[name]
	if !ok {
		panic("coretest: no node " + name)
	}
	if inbox, frozen := d.paused[name]; frozen {
		d.paused[name] = append(inbox, ev)
		return
	}
	effects := n.m.Handle(ev, n.env)
	if d.Record {
		d.log = append(d.log, Entry{Node: name, Event: ev, Effects: effects})
	}
	for _, eff := range effects {
		switch e := eff.(type) {
		case core.StorePut, core.StoreGet, core.StoreList, core.StoreDelete:
			d.queue = append(d.queue, queued{node: name, n: n, eff: e})
		case core.SetTimer:
			if e.After < 0 {
				panic(fmt.Sprintf("coretest: %s set a negative timer", name))
			}
			d.seq++
			d.timers = append(d.timers, timer{at: d.clock.Now() + e.After, seq: d.seq, node: name, id: e.ID})
		case core.Reply:
			if d.open[e.To] != name {
				panic(fmt.Sprintf("coretest: %s replied to client %d, which it does not owe a reply", name, e.To))
			}
			delete(d.open, e.To)
			if a, ok := d.asks[e.To]; ok {
				delete(d.asks, e.To)
				d.queue = append(d.queue, queued{node: a.node, n: a.n, ev: core.Answer{ID: a.id, Body: e.Body}})
			} else {
				d.replies[e.To] = e.Body
			}
		case core.Alert:
			d.alerts = append(d.alerts, NodeAlert{Node: name, Alert: e})
		case core.Tell:
			if d.OnTell != nil {
				d.OnTell(name, e.Body)
			}
		case core.Ask:
			to := d.Route(e.Body)
			if d.nodes[to] == nil {
				break
			}
			d.refs++
			d.open[d.refs], d.asks[d.refs] = to, ask{node: name, n: n, id: e.ID}
			d.queue = append(d.queue, queued{node: to, n: d.nodes[to], ev: core.Request{From: d.refs, Body: e.Body}})
		default:
			panic(fmt.Sprintf("coretest: %s returned unknown effect %T", name, eff))
		}
	}
	if d.OnHandle != nil {
		d.OnHandle(Entry{Node: name, Event: ev, Effects: effects})
	}
}

// Call sends a client request and returns the ref its reply will carry.
func (d *Driver) Call(name string, body any) core.ClientRef {
	d.refs++
	ref := d.refs
	d.open[ref] = name
	d.Send(name, core.Request{From: ref, Body: body})
	return ref
}

func (d *Driver) Reply(ref core.ClientRef) (any, bool) {
	r, ok := d.replies[ref]
	return r, ok
}

// Pause freezes the named machine as a stopped process: the store effects
// it queued are not sent, its timers do not fire and events sent to it wait.
// Resume delivers them in order; timers that came due meanwhile fire late.
func (d *Driver) Pause(name string) {
	if _, ok := d.nodes[name]; !ok {
		panic("coretest: no node " + name)
	}
	if _, frozen := d.paused[name]; !frozen {
		d.paused[name] = []core.Event{}
	}
}

func (d *Driver) Resume(name string) {
	inbox, frozen := d.paused[name]
	if !frozen {
		return
	}
	delete(d.paused, name)
	for _, ev := range inbox {
		if _, ok := d.nodes[name]; ok {
			d.Send(name, ev)
		}
	}
}

func (d *Driver) Paused(name string) bool {
	_, frozen := d.paused[name]
	return frozen
}

// Step runs one queued store effect of a running machine and delivers its
// result, or delivers a question or answer between two of them.
func (d *Driver) Step() bool {
	var ready []int
	for i, q := range d.queue {
		if _, frozen := d.paused[q.node]; !frozen {
			ready = append(ready, i)
		}
	}
	if len(ready) == 0 {
		return false
	}
	i := ready[0]
	if d.Shuffle {
		i = ready[d.rand.IntN(len(ready))]
	}
	q := d.queue[i]
	d.queue = slices.Delete(d.queue, i, i+1)
	if q.eff != nil {
		q.ev = d.exec(q)
	}
	if d.nodes[q.node] == q.n {
		d.Send(q.node, q.ev)
	}
	return true
}

// Crash stops the named machine as its process dies. Of the store effects
// it issued, those sent reaches the store anyway, with no one to read the
// result; the rest are never sent. Its timers die and its clients never
// hear back: their refs are returned. The name is free for a new machine.
func (d *Driver) Crash(name string, sent func(core.Effect) bool) []core.ClientRef {
	if _, ok := d.nodes[name]; !ok {
		panic("coretest: no node " + name)
	}
	delete(d.nodes, name)
	delete(d.paused, name)
	d.queue = slices.DeleteFunc(d.queue, func(q queued) bool { return q.node == name && (q.eff == nil || !sent(q.eff)) })
	d.timers = slices.DeleteFunc(d.timers, func(t timer) bool { return t.node == name })
	var lost []core.ClientRef
	//pipberry:orderless collects and deletes, sorted below
	for ref, n := range d.open {
		if n != name {
			continue
		}
		delete(d.open, ref)
		if _, asked := d.asks[ref]; asked {
			delete(d.asks, ref)
		} else {
			lost = append(lost, ref)
		}
	}
	slices.Sort(lost)
	return lost
}

func (d *Driver) exec(q queued) core.StoreResult {
	var id uint64
	var r store.Result
	answered := false
	if d.Intercept != nil {
		r, answered = d.Intercept(q.node, q.eff)
	}
	ctx := context.Background()
	switch e := q.eff.(type) {
	case core.StorePut:
		id = e.ID
		if !answered {
			r = d.store.Put(ctx, e.Request())
		}
	case core.StoreGet:
		id = e.ID
		if !answered {
			r = d.store.Get(ctx, e.Request())
		}
	case core.StoreList:
		id = e.ID
		if !answered {
			r = d.store.List(ctx, e.Request())
		}
	case core.StoreDelete:
		id = e.ID
		if !answered {
			r = d.store.Delete(ctx, e.Key)
		}
	}
	return core.ResultFor(id, r)
}

// Settle runs store effects until none are queued. Timers do not fire.
func (d *Driver) Settle() {
	for d.Step() {
	}
}

// fireNext moves the clock to the earliest timer due by limit and fires every
// timer due at that instant.
func (d *Driver) fireNext(limit time.Duration) bool {
	slices.SortFunc(d.timers, func(a, b timer) int { return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.seq, b.seq)) })
	i := slices.IndexFunc(d.timers, func(t timer) bool { return !d.Paused(t.node) })
	if i < 0 || d.timers[i].at > limit {
		return false
	}
	t := d.timers[i]
	if now := d.clock.Now(); t.at > now {
		d.clock.Advance(t.at - now)
	}
	d.timers = slices.Delete(d.timers, i, i+1)
	d.Send(t.node, core.TimerFired{ID: t.id})
	return true
}

// Advance settles, then moves the clock forward by dur, firing timers in
// time order and settling after each.
func (d *Driver) Advance(dur time.Duration) {
	limit := d.clock.Now() + dur
	d.Settle()
	for d.fireNext(limit) {
		d.Settle()
	}
	if now := d.clock.Now(); now < limit {
		d.clock.Advance(limit - now)
	}
}

// RunUntilIdle settles and fires timers until nothing is left or the clock
// would pass now+limit. It reports whether the system went idle.
func (d *Driver) RunUntilIdle(limit time.Duration) bool {
	end := d.clock.Now() + limit
	d.Settle()
	for d.fireNext(end) {
		d.Settle()
	}
	return len(d.queue) == 0 && len(d.timers) == 0
}
