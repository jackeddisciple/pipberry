package runtime

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
)

// Actor runs one machine on its own goroutine, one event at a time, in the
// order events arrived.
type Actor struct {
	rt   *Runtime
	name string
	m    core.Machine
	env  env.Env

	mu      sync.Mutex
	inbox   []core.Event
	waiters map[core.ClientRef]*pending
	refs    core.ClientRef
	bytes   int64
	timers  map[uint64]stopper
	stopped bool

	wake chan struct{}
	quit chan struct{}
	done chan struct{}
}

type stopper interface{ Stop() bool }

// pending is a request without a reply yet: from a caller that waits on reply,
// or from an actor that asked under id.
type pending struct {
	reply chan any
	asker *Actor
	id    uint64
	size  int64
}

func (a *Actor) Name() string { return a.name }

// Buffered is the request bytes this actor holds unanswered.
func (a *Actor) Buffered() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.bytes
}

// Call sends body as a request and waits for the machine's reply. It fails
// fast with ErrUnavailable when the group or agent byte cap would be passed.
// If ctx ends first the request stays with the machine, and its bytes stay
// reserved until the machine answers.
func (a *Actor) Call(ctx context.Context, body any) (any, error) {
	size := int64(RequestOverhead)
	if s, ok := body.(Sizer); ok {
		size += int64(s.Size())
	}
	c := &pending{reply: make(chan any, 1), size: size}
	limit := a.rt.cfg.MaxGroupBytes
	if a.env.Buggify(env.SiteSmallMailbox) {
		limit = min(limit, env.SmallMailbox)
	}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return nil, ErrClosed
	}
	if a.bytes+size > limit {
		a.mu.Unlock()
		return nil, ErrUnavailable
	}
	if a.rt.bytes.Add(size) > a.rt.cfg.MaxAgentBytes {
		a.rt.bytes.Add(-size)
		a.mu.Unlock()
		return nil, ErrUnavailable
	}
	a.bytes += size
	a.refs++
	ref := a.refs
	a.waiters[ref] = c
	a.inbox = append(a.inbox, core.Request{From: ref, Body: body})
	a.mu.Unlock()
	a.signal()

	select {
	case r := <-c.reply:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-a.done:
		select {
		case r := <-c.reply:
			return r, nil
		default:
			return nil, ErrClosed
		}
	}
}

// Send delivers an event that is not a client request.
func (a *Actor) Send(ev core.Event) error {
	if !a.post(ev) {
		return ErrClosed
	}
	return nil
}

func (a *Actor) post(ev core.Event) bool {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return false
	}
	a.inbox = append(a.inbox, ev)
	a.mu.Unlock()
	a.signal()
	return true
}

func (a *Actor) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *Actor) pop() (core.Event, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.inbox) == 0 {
		return nil, false
	}
	ev := a.inbox[0]
	a.inbox[0] = nil
	a.inbox = a.inbox[1:]
	if len(a.inbox) == 0 {
		a.inbox = nil
	}
	return ev, true
}

func (a *Actor) run() {
	defer a.stop()
	ctx := a.rt.ctx
	for {
		select {
		case <-a.wake:
		case <-a.quit:
			return
		case <-ctx.Done():
			return
		}
		for ctx.Err() == nil {
			select {
			case <-a.quit:
				return
			default:
			}
			ev, ok := a.pop()
			if !ok {
				break
			}
			effects := a.m.Handle(ev, a.env)
			if a.rt.cfg.Trace != nil {
				a.rt.cfg.Trace(a.name, ev, effects)
			}
			a.perform(effects)
		}
	}
}

func (a *Actor) perform(effects []core.Effect) {
	for _, eff := range effects {
		switch e := eff.(type) {
		case core.StorePut:
			a.submit(putClass(e.Key), e.Key, e)
		case core.StoreGet:
			a.submit(poolGets, e.Key, e)
		case core.StoreList:
			a.submit(poolLists, e.Prefix, e)
		case core.StoreDelete:
			a.submit(poolPuts, e.Key, e)
		case core.SetTimer:
			a.after(e)
		case core.Reply:
			a.deliver(e)
		case core.Alert:
			if a.rt.cfg.OnAlert != nil {
				a.rt.cfg.OnAlert(a.name, e)
			}
		case core.Tell:
			if a.rt.cfg.OnTell != nil {
				a.rt.cfg.OnTell(a.name, e.Body)
			}
		case core.Ask:
			a.ask(e)
		default:
			panic(fmt.Sprintf("runtime: actor %s: unknown effect %T", a.name, eff))
		}
	}
}

// ask costs no buffer room: what an actor asks about is what it was asked
// itself, and that is paid for.
func (a *Actor) ask(e core.Ask) {
	to, ok := a.rt.Actor(a.rt.cfg.Route(e.Body))
	if !ok {
		return
	}
	to.mu.Lock()
	if to.stopped {
		to.mu.Unlock()
		return
	}
	to.refs++
	to.waiters[to.refs] = &pending{asker: a, id: e.ID}
	to.inbox = append(to.inbox, core.Request{From: to.refs, Body: e.Body})
	to.mu.Unlock()
	to.signal()
}

func (a *Actor) after(e core.SetTimer) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopped {
		return
	}
	// The callback takes the lock, so it cannot run before the insert.
	a.timers[e.ID] = time.AfterFunc(max(e.After, 0), func() {
		a.mu.Lock()
		delete(a.timers, e.ID)
		a.mu.Unlock()
		a.post(core.TimerFired{ID: e.ID})
	})
}

func (a *Actor) deliver(e core.Reply) {
	a.mu.Lock()
	c, ok := a.waiters[e.To]
	if ok {
		delete(a.waiters, e.To)
		a.bytes -= c.size
	}
	a.mu.Unlock()
	if !ok {
		return
	}
	if c.asker != nil {
		c.asker.post(core.Answer{ID: c.id, Body: e.Body})
		return
	}
	a.rt.bytes.Add(-c.size)
	c.reply <- e.Body
}

func (a *Actor) stop() {
	a.mu.Lock()
	a.stopped = true
	for _, t := range a.timers {
		t.Stop()
	}
	a.timers = nil
	a.rt.bytes.Add(-a.bytes)
	a.bytes = 0
	a.inbox = nil
	a.mu.Unlock()
	close(a.done)
}
