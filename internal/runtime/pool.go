package runtime

import (
	"context"
	"strings"
	"sync"
	"time"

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

// maxStalled is how many times over a pool's stalled calls may be replaced.
const maxStalled = 4

// Laned is a machine whose store calls belong to independent parts, such as
// one per topic. The runtime treats each part as it treats an actor. Lane
// must depend on the key alone.
type Laned interface{ Lane(key string) string }

type laneID struct {
	actor *Actor
	name  string
}

type lane struct {
	id laneID
	q  []core.Effect
	// inflight counts calls running, stalled ones too.
	inflight int
	// queued is set while the lane waits in the pool's ring.
	queued bool
}

// pool runs a class of store calls, size at once. Lanes take turns, and
// none holds every place: a group whose calls hang, or that has a backlog,
// leaves room for the others. A call that runs past stallAfter gives its
// place away, so that many groups in trouble do not add up to a full pool.
type pool struct {
	size, perLane int
	stallAfter    time.Duration
	run           func(laneID, core.Effect)
	wg            *sync.WaitGroup

	mu    sync.Mutex
	lanes map[laneID]*lane
	// ring holds the lanes with a call to start and room to start it.
	ring              []*lane
	inflight, stalled int
	closed            bool
}

func newPool(size int, stallAfter time.Duration, wg *sync.WaitGroup, run func(laneID, core.Effect)) *pool {
	return &pool{size: size, perLane: max(size-max(size/4, 1), 1), stallAfter: stallAfter, run: run, wg: wg, lanes: map[laneID]*lane{}}
}

func (p *pool) submit(id laneID, eff core.Effect) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	l := p.lanes[id]
	if l == nil {
		l = &lane{id: id}
		p.lanes[id] = l
	}
	l.q = append(l.q, eff)
	p.enqueue(l)
	p.dispatch()
}

func (p *pool) enqueue(l *lane) {
	if !l.queued && len(l.q) > 0 && l.inflight < p.perLane {
		l.queued = true
		p.ring = append(p.ring, l)
	}
}

// dispatch starts calls while there is room, one per lane in turn.
func (p *pool) dispatch() {
	for !p.closed && len(p.ring) > 0 && p.inflight < p.size+min(p.stalled, maxStalled*p.size) {
		l := p.ring[0]
		p.ring[0] = nil
		p.ring = p.ring[1:]
		eff := l.q[0]
		l.q[0] = nil
		l.q = l.q[1:]
		l.queued = false
		l.inflight++
		p.inflight++
		p.enqueue(l)
		p.wg.Go(func() { p.call(l, eff) })
	}
}

func (p *pool) call(l *lane, eff core.Effect) {
	var stalled, done bool
	stall := time.AfterFunc(p.stallAfter, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if !done {
			stalled = true
			p.stalled++
			p.dispatch()
		}
	})
	p.run(l.id, eff)
	stall.Stop()

	p.mu.Lock()
	defer p.mu.Unlock()
	done = true
	if stalled {
		p.stalled--
	}
	p.inflight--
	l.inflight--
	p.enqueue(l)
	if l.inflight == 0 && !l.queued {
		delete(p.lanes, l.id)
	}
	p.dispatch()
}

func (p *pool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.ring, p.lanes = nil, nil
}

// submit hands a store effect to its pool. It never blocks the actor.
func (a *Actor) submit(class int, key string, eff core.Effect) {
	id := laneID{actor: a}
	if l, ok := a.m.(Laned); ok {
		id.name = l.Lane(key)
	}
	a.rt.pools[class].submit(id, eff)
}

func putClass(key string) int {
	if strings.HasPrefix(key, "seg/") {
		return poolSegments
	}
	return poolPuts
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
	case core.StoreDelete:
		return core.ResultFor(e.ID, s.Delete(ctx, e.Key))
	default:
		panic("runtime: not a store effect")
	}
}
