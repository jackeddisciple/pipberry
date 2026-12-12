package runtime

import (
	"context"
	"sync"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	poolSegments = iota
	poolPuts
	poolGets
	poolLists
	numPools
)

type task struct {
	actor *Actor
	eff   core.Effect
}

// pool is a fixed set of workers over an unbounded FIFO, so an actor never
// blocks handing off an effect.
type pool struct {
	mu     sync.Mutex
	cond   *sync.Cond
	q      []task
	closed bool
}

func newPool() *pool {
	p := &pool{}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *pool) submit(t task) {
	p.mu.Lock()
	if !p.closed {
		p.q = append(p.q, t)
	}
	p.mu.Unlock()
	p.cond.Signal()
}

func (p *pool) take() (task, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.q) == 0 && !p.closed {
		p.cond.Wait()
	}
	if p.closed {
		return task{}, false
	}
	t := p.q[0]
	p.q[0] = task{}
	p.q = p.q[1:]
	return t, true
}

func (p *pool) close() {
	p.mu.Lock()
	p.closed = true
	p.q = nil
	p.mu.Unlock()
	p.cond.Broadcast()
}

func (p *pool) work(ctx context.Context, s store.Store) {
	for {
		t, ok := p.take()
		if !ok {
			return
		}
		t.actor.post(Exec(ctx, s, t.eff))
	}
}

// Exec performs one store effect and returns the event that answers it.
func Exec(ctx context.Context, s store.Store, eff core.Effect) core.StoreResult {
	switch e := eff.(type) {
	case core.StorePut:
		return core.ResultFor(e.ID, s.Put(ctx, e.Request()))
	case core.StoreGet:
		return core.ResultFor(e.ID, s.Get(ctx, e.Request()))
	case core.StoreList:
		return core.ResultFor(e.ID, s.List(ctx, e.Request()))
	default:
		panic("runtime: not a store effect")
	}
}
