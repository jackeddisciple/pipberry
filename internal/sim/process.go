package sim

import (
	"fmt"
	"strconv"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Process is a simulated OS process. It hosts core machines unchanged and
// hands them one event at a time from a FIFO queue, each taking Cost times
// the slowdown of virtual time. A paused process keeps queueing, so its
// timers fire late. A crash loses everything in memory, but the store
// requests it already sent still land.
type Process struct {
	name   string
	s      *Scheduler
	clock  *Clock
	inc    uint64
	down   bool
	paused bool
	// dead processes never come back.
	dead   bool
	queue  []func()
	armed  bool
	busy   time.Duration
	slow   int64
	timers map[uint64]*timer
	tids   uint64

	w      Wiring
	guard  *Guard
	boot   func()
	hosted map[string]*Hosted
	// refused is set once the budget refuses a request.
	refused bool
}

// Wiring connects a process to the rest of the world.
type Wiring struct {
	Store   *Store
	Trace   *Trace
	Entropy *Entropy
	// Budget is each incarnation's request budget. Zero means none.
	Budget store.Budget
	// Buggify answers env.Buggify for the machines on node.
	Buggify func(node, site string) bool
	Alert   func(node, machine string, a core.Alert)
	// Tell gets what the machines tell their host.
	Tell func(machine string, body any)
	// Route names the machine that takes what another one asks.
	Route func(body any) string
	// Plant is the core bug planted in this process's machines, if any.
	Plant env.Plant
	// Cost is the time one event takes to handle on a process at full speed.
	Cost time.Duration
}

type timer struct {
	target time.Duration
	ver    uint64
	fn     func()
}

func NewProcess(s *Scheduler, name string) *Process {
	return &Process{
		name: name, s: s, clock: NewClock(s), inc: 1, slow: 1, timers: map[uint64]*timer{}, hosted: map[string]*Hosted{},
		w: Wiring{Trace: NewTrace(s, false), Entropy: NewEntropy(0)},
	}
}

func (p *Process) Name() string        { return p.name }
func (p *Process) Clock() *Clock       { return p.clock }
func (p *Process) Incarnation() uint64 { return p.inc }
func (p *Process) Up() bool            { return !p.down }
func (p *Process) Paused() bool        { return p.paused }

// Wire connects the process. It applies to machines hosted after it.
func (p *Process) Wire(w Wiring) {
	if w.Trace == nil {
		w.Trace = p.w.Trace
	}
	if w.Entropy == nil {
		w.Entropy = p.w.Entropy
	}
	p.w = w
	p.guard = nil
	if w.Budget != (store.Budget{}) {
		p.guard = NewGuard(w.Budget)
	}
}

// Env is the environment of a machine this process hosts.
func (p *Process) Env(rand *Stream, buggify func(string) bool) env.Env {
	return &nodeEnv{clock: p.clock, rand: env.NewRand(rand), buggify: buggify, plant: p.w.Plant}
}

func (p *Process) line(kind string) Line { return p.w.Trace.Line(p.name, kind) }

// Deliver queues fn to run as this process, after everything queued
// before it. Nothing runs while the process is paused or down.
func (p *Process) Deliver(fn func()) {
	if p.down {
		return
	}
	p.queue = append(p.queue, fn)
	p.kick()
}

func (p *Process) kick() {
	if p.armed || p.paused || p.down || len(p.queue) == 0 {
		return
	}
	p.armed = true
	inc := p.inc
	p.s.At(max(p.s.Now(), p.busy), func() {
		if p.inc != inc {
			return
		}
		p.armed = false
		if p.paused || p.down || len(p.queue) == 0 {
			return
		}
		fn := p.queue[0]
		p.queue[0] = nil
		p.queue = p.queue[1:]
		fn()
		p.busy = p.s.Now() + p.w.Cost*time.Duration(p.slow)
		p.kick()
	})
}

// Timer delivers fn once the process clock has advanced by after. It never
// fires early on that clock, and dies with the incarnation that set it.
func (p *Process) Timer(after time.Duration, fn func()) {
	p.tids++
	t := &timer{target: p.clock.Now() + max(after, 0), fn: fn}
	p.timers[p.tids] = t
	p.arm(p.tids, t)
}

func (p *Process) arm(id uint64, t *timer) {
	ver, inc := t.ver, p.inc
	p.s.At(p.clock.GlobalAt(t.target), func() {
		if p.inc != inc || t.ver != ver || p.timers[id] != t {
			return
		}
		if p.clock.Now() < t.target {
			p.arm(id, t)
			return
		}
		delete(p.timers, id)
		p.Deliver(t.fn)
	})
}

// Drift changes the clock's rate and moves every pending timer to the
// instant the new rate reaches it.
func (p *Process) Drift(ppm int64) {
	p.clock.Drift(ppm)
	p.line("drift").S("ppm", strconv.FormatInt(ppm, 10)).End()
	for _, id := range core.SortedKeys(p.timers) {
		t := p.timers[id]
		t.ver++
		p.arm(id, t)
	}
}

// Jump moves the wall clock only.
func (p *Process) Jump(d time.Duration) {
	p.clock.Jump(d)
	p.line("jump").D("by", d).End()
}

func (p *Process) Pause() {
	if p.down || p.paused {
		return
	}
	p.paused = true
	p.line("pause").End()
}

func (p *Process) Resume() {
	if !p.paused {
		return
	}
	p.paused = false
	p.line("resume").End()
	p.kick()
}

// Slow stretches the time each event takes by factor; 1 is full speed.
func (p *Process) Slow(factor int64) {
	p.slow = max(factor, 1)
	p.line("slow").U("factor", uint64(p.slow)).End()
}

// Boot sets what a new incarnation starts, and starts it now.
func (p *Process) Boot(fn func()) {
	p.boot = fn
	if !p.down {
		fn()
	}
}

// Crash ends the incarnation: queued events, timers and machines are lost,
// and replies to its requests reach no one.
func (p *Process) Crash() {
	if p.down {
		return
	}
	p.line("crash").U("inc", p.inc).End()
	p.down, p.paused, p.armed = true, false, false
	p.queue = nil
	p.timers = map[uint64]*timer{}
	for _, name := range core.SortedKeys(p.hosted) {
		p.hosted[name].gone = true
	}
	p.hosted = map[string]*Hosted{}
	p.inc++
}

// Kill crashes the process for good: it ignores Restart.
func (p *Process) Kill() {
	p.dead = true
	p.line("death").End()
	p.Crash()
}

func (p *Process) Dead() bool { return p.dead }

// Restart boots a new incarnation with a fresh uptime and budget.
func (p *Process) Restart() {
	if !p.down || p.dead {
		return
	}
	p.down = false
	p.clock.Reboot()
	if p.w.Budget != (store.Budget{}) {
		p.guard = NewGuard(p.w.Budget)
	}
	p.line("restart").U("inc", p.inc).End()
	if p.boot != nil {
		p.boot()
	}
}

// LiftBudget drops the request budget, as an operator raising it would,
// and reports whether it ever refused this process anything.
func (p *Process) LiftBudget() bool {
	refused := p.refused
	p.w.Budget, p.guard, p.refused = store.Budget{}, nil, false
	return refused
}

// CanSettle reports whether the budget covers appends in hand in this many
// groups.
func (p *Process) CanSettle(groups int) bool {
	if p.guard == nil {
		return true
	}
	classA, classB := p.guard.Open()
	return store.Settles(classA, classB, groups)
}

// Hosted is a core machine running in a process.
type Hosted struct {
	p     *Process
	name  string
	m     core.Machine
	env   env.Env
	inc   uint64
	refs  core.ClientRef
	calls map[core.ClientRef]func(any)
	gone  bool
	// after runs each time the machine has handled an event.
	after func()
}

// Host starts m under name, replacing any machine of that name, with its
// own random stream, and delivers Start.
func (p *Process) Host(name string, m core.Machine) *Hosted {
	if old := p.hosted[name]; old != nil {
		old.gone = true
	}
	h := &Hosted{p: p, name: name, m: m, inc: p.inc, calls: map[core.ClientRef]func(any){}}
	var bug func(string) bool
	if p.w.Buggify != nil {
		bug = func(site string) bool { return p.w.Buggify(p.name, site) }
	}
	h.env = p.Env(p.w.Entropy.Stream(p.name+"/"+strconv.FormatUint(p.inc, 10)+"/"+name), bug)
	p.hosted[name] = h
	h.deliver(core.Start{})
	return h
}

// Hosted is the live machine called name, or nil.
func (p *Process) Hosted(name string) *Hosted { return p.hosted[name] }

// Unhost stops a machine. What it has in flight answers no one.
func (p *Process) Unhost(name string) {
	if h := p.hosted[name]; h != nil {
		h.gone = true
		delete(p.hosted, name)
	}
}

func (h *Hosted) Name() string          { return h.name }
func (h *Hosted) Machine() core.Machine { return h.m }
func (h *Hosted) Live() bool            { return !h.gone && !h.p.down && h.p.inc == h.inc }

// Call sends body as a request; reply gets the machine's answer, unless
// the machine dies first.
func (h *Hosted) Call(body any, reply func(any)) {
	if !h.Live() {
		return
	}
	h.refs++
	h.calls[h.refs] = reply
	h.deliver(core.Request{From: h.refs, Body: body})
}

// Notify sends body as a request that gets no reply.
func (h *Hosted) Notify(body any) { h.deliver(core.Request{Body: body}) }

func (h *Hosted) deliver(ev core.Event) {
	if h.Live() {
		h.p.Deliver(func() { h.handle(ev) })
	}
}

func (h *Hosted) handle(ev core.Event) {
	if !h.Live() {
		return
	}
	effects := h.m.Handle(ev, h.env)
	if h.after != nil {
		h.after()
	}
	l := h.p.line("handle").S("machine", h.name)
	switch e := ev.(type) {
	case core.Start:
		l.S("ev", "start").End()
	case core.Request:
		l.S("ev", "request").U("from", uint64(e.From)).S("body", fmt.Sprintf("%T", e.Body)).End()
	case core.StoreResult:
		l.S("ev", "store").U("id", e.ID).S("outcome", e.Outcome.String()).End()
	case core.TimerFired:
		l.S("ev", "timer").U("id", e.ID).End()
	case core.Answer:
		l.S("ev", "answer").U("id", e.ID).S("body", fmt.Sprintf("%T", e.Body)).End()
	}
	for _, eff := range effects {
		h.exec(eff)
	}
}

func (h *Hosted) exec(eff core.Effect) {
	p := h.p
	if t, ok := eff.(core.Tell); ok {
		// Traced by what the host does about it.
		if p.w.Tell != nil {
			p.w.Tell(h.name, t.Body)
		}
		return
	}
	if d, ok := eff.(core.StoreDelete); ok {
		p.line("gc.delete").S("key", d.Key).End()
		h.store(d.ID, eff)
		return
	}
	l := p.line("effect").S("machine", h.name)
	switch e := eff.(type) {
	case core.StorePut:
		l.S("eff", "put").U("id", e.ID).S("key", e.Key).End()
		h.store(e.ID, eff)
	case core.StoreGet:
		l.S("eff", "get").U("id", e.ID).S("key", e.Key).End()
		h.store(e.ID, eff)
	case core.StoreList:
		l.S("eff", "list").U("id", e.ID).S("prefix", e.Prefix).End()
		h.store(e.ID, eff)
	case core.SetTimer:
		l.S("eff", "timer").U("id", e.ID).D("after", e.After).End()
		p.Timer(e.After, func() { h.handle(core.TimerFired{ID: e.ID}) })
	case core.Reply:
		l.S("eff", "reply").U("to", uint64(e.To)).S("body", fmt.Sprintf("%T", e.Body)).End()
		reply, ok := h.calls[e.To]
		if !ok {
			panic(fmt.Sprintf("sim: %s/%s replied to client %d, which it does not owe a reply", p.name, h.name, e.To))
		}
		delete(h.calls, e.To)
		reply(e.Body)
	case core.Alert:
		l.S("eff", "alert").S("code", string(e.Code)).Q("reason", e.Reason).End()
		if p.w.Alert != nil {
			p.w.Alert(p.name, h.name, e)
		}
	case core.Ask:
		l.S("eff", "ask").U("id", e.ID).S("body", fmt.Sprintf("%T", e.Body)).End()
		if to := p.hosted[p.w.Route(e.Body)]; to != nil {
			to.Call(e.Body, func(r any) { h.deliver(core.Answer{ID: e.ID, Body: r}) })
		}
	default:
		panic(fmt.Sprintf("sim: %s/%s returned unknown effect %T", p.name, h.name, eff))
	}
}

func (h *Hosted) store(id uint64, eff core.Effect) {
	p := h.p
	if p.guard != nil {
		if r := p.guard.Admit(eff); r.Outcome != store.OK {
			p.refused = true
			p.line("store.refused").U("id", id).S("outcome", r.Outcome.String()).End()
			h.deliver(core.ResultFor(id, r))
			return
		}
	}
	p.w.Store.Do(p.name, eff, func(r store.Result) { h.deliver(core.ResultFor(id, r)) })
}
