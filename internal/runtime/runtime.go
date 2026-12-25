package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultMaxGroupBytes = 64 << 20
	DefaultMaxAgentBytes = 512 << 20
	DefaultStallAfter    = time.Second
	// RequestOverhead is charged per request on top of its Size, so empty
	// requests cannot queue without bound.
	RequestOverhead = 64
)

var (
	ErrUnavailable = errors.New("runtime: unavailable: buffered bytes over the cap")
	ErrClosed      = errors.New("runtime: closed")
)

// Sizer is implemented by request bodies that count against backpressure.
type Sizer interface{ Size() int }

type Config struct {
	Store store.Store
	// NewEnv gives each actor its environment. Nil means env.System, with one
	// clock for all of them.
	NewEnv  func(name string) env.Env
	Workers Workers
	// MaxGroupBytes caps the request bytes one actor holds unanswered, and
	// MaxAgentBytes caps all actors together. Over either, Call fails fast.
	MaxGroupBytes int64
	MaxAgentBytes int64
	// Trace, when set, sees every Handle call on the actor's goroutine.
	Trace func(name string, ev core.Event, effects []core.Effect)
	// OnAlert, when set, sees every Alert on the raising actor's goroutine.
	OnAlert func(name string, a core.Alert)
	// OnTell, when set, gets what machines tell their host, on the telling
	// actor's goroutine. It must not wait for that actor.
	OnTell func(name string, body any)
	// Route names the actor that takes what another one asks.
	Route func(body any) string
}

// Workers is how many store calls of each class run at once. Segment uploads
// are a class of their own so a burst of large ones never delays a commit
// create.
type Workers struct {
	SegmentPuts int
	Puts        int
	Gets        int
	Lists       int
	// StallAfter is when a call that has not returned stops counting.
	StallAfter time.Duration
}

func (w Workers) withDefaults() Workers {
	def := func(n, d int) int {
		if n <= 0 {
			return d
		}
		return n
	}
	if w.StallAfter <= 0 {
		w.StallAfter = DefaultStallAfter
	}
	return Workers{SegmentPuts: def(w.SegmentPuts, 8), Puts: def(w.Puts, 16), Gets: def(w.Gets, 32), Lists: def(w.Lists, 4), StallAfter: w.StallAfter}
}

// Runtime hosts actors. Nothing is shared between actors except the pools.
type Runtime struct {
	cfg    Config
	ctx    context.Context
	cancel context.CancelFunc
	pools  [numPools]*pool
	bytes  atomic.Int64
	wg     sync.WaitGroup

	mu     sync.Mutex
	actors map[string]*Actor
	closed bool
}

func New(cfg Config) *Runtime {
	if cfg.NewEnv == nil {
		all := env.NewSystem()
		cfg.NewEnv = func(string) env.Env { return all.Fork() }
	}
	if cfg.MaxGroupBytes <= 0 {
		cfg.MaxGroupBytes = DefaultMaxGroupBytes
	}
	if cfg.MaxAgentBytes <= 0 {
		cfg.MaxAgentBytes = DefaultMaxAgentBytes
	}
	cfg.Workers = cfg.Workers.withDefaults()
	r := &Runtime{cfg: cfg, actors: map[string]*Actor{}}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	sizes := [numPools]int{poolSegments: cfg.Workers.SegmentPuts, poolPuts: cfg.Workers.Puts, poolGets: cfg.Workers.Gets, poolLists: cfg.Workers.Lists}
	for i, n := range sizes {
		r.pools[i] = newPool(n, cfg.Workers.StallAfter, &r.wg, func(id laneID, eff core.Effect) {
			id.actor.post(Exec(r.ctx, cfg.Store, eff))
		})
	}
	return r
}

// Spawn starts an actor for m. Its first event is core.Start.
func (r *Runtime) Spawn(name string, m core.Machine) (*Actor, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if _, dup := r.actors[name]; dup {
		return nil, fmt.Errorf("runtime: actor %q already exists", name)
	}
	a := &Actor{
		rt: r, name: name, m: m, env: r.cfg.NewEnv(name),
		inbox:   []core.Event{core.Start{}},
		waiters: map[core.ClientRef]*pending{},
		timers:  map[uint64]stopper{},
		wake:    make(chan struct{}, 1),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	r.actors[name] = a
	a.signal()
	r.wg.Go(a.run)
	return a, nil
}

func (r *Runtime) Actor(name string) (*Actor, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.actors[name]
	return a, ok
}

// Stop ends one actor once its current event is handled and frees its
// name. Its waiters get ErrClosed; its store calls in flight finish and
// their results are dropped.
func (r *Runtime) Stop(name string) {
	r.mu.Lock()
	a := r.actors[name]
	delete(r.actors, name)
	r.mu.Unlock()
	if a == nil {
		return
	}
	close(a.quit)
	<-a.done
}

// Buffered is the request bytes held unanswered across all actors.
func (r *Runtime) Buffered() int64 { return r.bytes.Load() }

// Caps are the most bytes one actor and all of them may hold.
func (r *Runtime) Caps() (actor, all int64) { return r.cfg.MaxGroupBytes, r.cfg.MaxAgentBytes }

// Close stops every actor and pool and waits for them. In-flight store calls
// are canceled; their outcomes are never reported as failures to anyone.
func (r *Runtime) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.mu.Unlock()
	r.cancel()
	for _, p := range r.pools {
		p.close()
	}
	r.wg.Wait()
}
