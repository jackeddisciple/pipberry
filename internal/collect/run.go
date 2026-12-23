package collect

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
)

type Options struct {
	Cluster string
	// Grace spares segments made less than this ago.
	Grace  time.Duration
	DryRun bool
	// Parallel is how many requests may be out at once.
	Parallel int
	// Budget caps the run's requests, if set.
	Budget *store.Budget
	// OnVerdict hears of every segment that is not live and OnAlert what an
	// operator must look at. They are never called at the same time.
	OnVerdict func(gc.Verdict)
	OnAlert   func(core.Alert)
}

// Segments runs one collection over s. It needs to read, list and delete;
// writing is refused before it reaches the store.
func Segments(ctx context.Context, s store.Store, o Options) (gc.Report, error) {
	if o.Parallel <= 0 {
		o.Parallel = gc.DefaultParallel
	}
	m, err := gc.New(gc.Config{Cluster: o.Cluster, Parallel: o.Parallel})
	if err != nil {
		return gc.Report{}, err
	}
	if o.Budget != nil {
		s = store.Limit(s, *o.Budget)
	}
	var mu sync.Mutex
	rt := runtime.New(runtime.Config{
		Store: store.Protect(s, store.RoleCollector),
		// One actor gets three quarters of a pool.
		Workers: runtime.Workers{Gets: o.Parallel * 4 / 3, Puts: o.Parallel * 4 / 3},
		OnTell: func(_ string, body any) {
			if v, ok := body.(gc.Verdict); ok && o.OnVerdict != nil {
				mu.Lock()
				defer mu.Unlock()
				o.OnVerdict(v)
			}
		},
		OnAlert: func(_ string, a core.Alert) {
			if o.OnAlert != nil {
				mu.Lock()
				defer mu.Unlock()
				o.OnAlert(a)
			}
		},
	})
	defer rt.Close()
	actor, err := rt.Spawn("gc", m)
	if err != nil {
		return gc.Report{}, err
	}
	body, err := actor.Call(ctx, gc.Collect{DryRun: o.DryRun, Grace: o.Grace})
	if err != nil {
		return gc.Report{}, fmt.Errorf("collection stopped: %w", err)
	}
	return body.(gc.Report), nil
}
