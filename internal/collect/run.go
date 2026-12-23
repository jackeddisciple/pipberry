package collect

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
)

type Options struct {
	Cluster string
	// Stride is the cluster's, from its record.
	Stride format.Stride
	// Grace spares segments made less than this ago.
	Grace  time.Duration
	DryRun bool
	// Parallel is how many requests may be out at once.
	Parallel int
	// OnVerdict hears of every segment that is not live, OnPruned of every
	// log with something to prune and OnAlert what an operator must look at.
	// They are never called at the same time.
	OnVerdict func(gc.Verdict)
	OnPruned  func(gc.Pruned)
	OnAlert   func(core.Alert)
}

func (o Options) config() gc.Config {
	return gc.Config{Cluster: o.Cluster, Parallel: o.Parallel, Stride: o.Stride}
}

// Segments runs one collection over s. It needs to read, list and delete;
// writing is refused before it reaches the store.
func Segments(ctx context.Context, s store.Store, o Options) (gc.Report, error) {
	m, err := gc.New(o.config())
	if err != nil {
		return gc.Report{}, err
	}
	return run[gc.Report](ctx, s, o, m, gc.Collect{DryRun: o.DryRun, Grace: o.Grace})
}

// Logs prunes the logs of a cluster that allows it, with the same rights.
func Logs(ctx context.Context, s store.Store, o Options) (gc.PruneReport, error) {
	m, err := gc.NewPruner(o.config())
	if err != nil {
		return gc.PruneReport{}, err
	}
	return run[gc.PruneReport](ctx, s, o, m, gc.Prune{DryRun: o.DryRun})
}

func run[T any](ctx context.Context, s store.Store, o Options, m core.Machine, req any) (T, error) {
	var none T
	if o.Parallel <= 0 {
		o.Parallel = gc.DefaultParallel
	}
	var mu sync.Mutex
	rt := runtime.New(runtime.Config{
		Store: store.Protect(s, store.RoleCollector),
		// One actor gets three quarters of a pool.
		Workers: runtime.Workers{Gets: o.Parallel * 4 / 3, Puts: o.Parallel * 4 / 3},
		OnTell: func(_ string, body any) {
			mu.Lock()
			defer mu.Unlock()
			switch v := body.(type) {
			case gc.Verdict:
				if o.OnVerdict != nil {
					o.OnVerdict(v)
				}
			case gc.Pruned:
				if o.OnPruned != nil {
					o.OnPruned(v)
				}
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
		return none, err
	}
	body, err := actor.Call(ctx, req)
	if err != nil {
		return none, fmt.Errorf("collection stopped: %w", err)
	}
	return body.(T), nil
}
