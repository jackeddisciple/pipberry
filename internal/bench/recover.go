package bench

import (
	"context"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// recoveries starts an agent on the same log again and again, and times each
// from the start of its process to its first commit.
func (r *Runner) recoveries(ctx context.Context, p *Plan, at *Point, cfg config.Config, s store.Store) (*Run, error) {
	h, err := r.history(ctx, at, cfg)
	if err != nil {
		return nil, err
	}
	if err := h.upload(ctx, s); err != nil {
		return nil, err
	}
	run := &Run{}
	for begun := time.Now(); time.Since(begun) < p.Warmup+p.Measure; {
		warm := time.Since(begun) >= p.Warmup
		took, did, err := r.comeback(ctx, cfg)
		if err != nil {
			return nil, err
		}
		if err := h.restore(ctx, s); err != nil {
			return nil, err
		}
		if warm {
			run.Due++
			run.Acked++
			run.Latency.Record(took)
			run.Seconds += took.Seconds()
			run.add(did)
		}
	}
	return run, nil
}

func (r *Runner) comeback(ctx context.Context, cfg config.Config) (took time.Duration, did Totals, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	agents, start := r.Agents, time.Now()
	if err := agents.Start(ctx, cfg, 1); err != nil {
		return 0, did, err
	}
	defer func() {
		if stopped := agents.Stop(); err == nil {
			err = stopped
		}
	}()
	c, err := pipberry.Dial(ctx, agents.URLs()[0], pipberry.WithGRPC())
	if err != nil {
		return 0, did, err
	}
	client := pipberryLog{c}.Client()
	defer client.Close()
	if err := client.Append(ctx, 0, [][]byte{[]byte("back")}); err != nil {
		return 0, did, err
	}
	took = time.Since(start)
	err = agents.crash(ctx, agents.all[0])
	return took, agents.gone, err
}

// history writes the log of a point once, for all of its runs.
func (r *Runner) history(ctx context.Context, at *Point, cfg config.Config) (*history, error) {
	if r.last != nil && r.lastOf == at {
		return r.last, nil
	}
	stride := format.Stride(0)
	if cfg.GC.PruneChain {
		stride = format.DefaultPruneStride
	}
	h, err := write(ctx, uint64(at.Commits), uint64(cfg.Checkpoint.EveryGenerations), stride)
	r.last, r.lastOf = h, at
	return h, err
}
