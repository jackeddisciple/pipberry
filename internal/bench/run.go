package bench

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// Runner measures the points of a plan, each on agents of its own that start
// with an empty log.
type Runner struct {
	// Agents says how to start them.
	Agents Agents
	// Config is what the agents run with, after overrides like those of the
	// environment.
	Config func(overrides []string) (config.Config, error)
	// Clean deletes everything below a prefix, which is relative to that of
	// the config. Nil keeps it.
	Clean func(ctx context.Context, prefix string) error
	// Say reports progress.
	Say func(format string, args ...any)
}

// Run is one measurement of a point.
type Run struct {
	Seconds float64 `json:"seconds"`
	Tally
	// Clients is how many producers it took to have none wait for another.
	Clients int64 `json:"clients"`
	// Sent and Bytes are by operation and kind of object, such as put commit.
	Sent  map[string]float64 `json:"requests"`
	Bytes map[string]float64 `json:"bytes"`
	// CPUSeconds is over all agents, MaxMemory that of the largest.
	CPUSeconds float64 `json:"cpu_seconds"`
	MaxMemory  float64 `json:"max_memory_bytes"`
}

const topic = "bench"

// Measure runs a plan and hands over each run as it is done.
func (r *Runner) Measure(ctx context.Context, p *Plan, done func(point, run int, res *Run) error) error {
	stamp := time.Now().UTC().Format("20060102T150405")
	for i := range p.Points {
		for n := range p.Runs {
			at := &p.Points[i]
			res, err := r.once(ctx, p, at, fmt.Sprintf("%s-%s-%d-%d", strings.ToLower(p.ID), stamp, i+1, n+1), uint64(i+1))
			if err != nil {
				return fmt.Errorf("%s, %s, run %d: %w", p.ID, at.Name, n+1, err)
			}
			r.Say("%s %s, run %d of %d: %s", p.ID, at.Name, n+1, p.Runs, res)
			if err := done(i, n, res); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Run) String() string {
	return fmt.Sprintf("%d of %d appends, p50 %v, p99 %v", r.Acked, r.Due, r.Latency.Quantile(0.5).Round(10*time.Microsecond), r.Latency.Quantile(0.99).Round(10*time.Microsecond))
}

// once measures a point. The seed is the same for each run of it, so that
// they differ only by what the machine and the store make of it.
func (r *Runner) once(ctx context.Context, p *Plan, at *Point, name string, seed uint64) (res *Run, err error) {
	cfg, err := r.Config(at.Overrides())
	if err != nil {
		return nil, err
	}
	prefix := path.Join("bench", name)
	cfg.Cluster, cfg.Storage.Prefix, cfg.Server.TokensFile = "bench", path.Join(cfg.Storage.Prefix, prefix), ""
	agents := r.Agents
	defer func() {
		err = errors.Join(err, agents.Stop())
		if r.Clean != nil {
			// Also after an interrupt.
			clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
			defer cancel()
			err = errors.Join(err, r.Clean(clean, prefix+"/"))
		}
	}()
	if err := agents.Start(ctx, cfg, at.Agents); err != nil {
		return nil, err
	}
	setup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := agents.acquainted(setup); err != nil {
		return nil, err
	}
	urls := agents.URLs()
	c, err := pipberry.Dial(setup, urls[0], pipberry.WithEndpoints(urls[1:]...), pipberry.WithGRPC())
	if err != nil {
		return nil, err
	}
	if _, _, err := c.CreateTopic(setup, topic, pipberry.TopicSpec{Partitions: uint32(at.Partitions), CGSize: uint32(at.CGSize)}); err != nil {
		return nil, err
	}

	load := at.arrivals(seed)
	g := newGenerator(pipberryLog{c}, load, p.Warmup, p.Warmup+p.Measure)
	var before, after Totals
	scraped := make(chan error, 1)
	run, stop := context.WithCancel(ctx)
	defer stop()
	start := time.Now()
	go func() {
		scraped <- func() (err error) {
			if err := until(run, start.Add(p.Warmup)); err != nil {
				return err
			}
			if before, err = agents.Totals(run); err != nil {
				return err
			}
			if err := until(run, start.Add(p.Warmup+p.Measure)); err != nil {
				return err
			}
			after, err = agents.Totals(run)
			return err
		}()
	}()
	tally := g.run(ctx)
	if err := errors.Join(<-scraped, ctx.Err()); err != nil {
		return nil, err
	}
	d := after.Minus(before)
	return &Run{Seconds: p.Measure.Seconds(), Tally: *tally, Clients: g.clients.Load(), Sent: d.Sent, Bytes: d.Bytes, CPUSeconds: d.CPUSeconds, MaxMemory: d.MaxMemory}, nil
}

func until(ctx context.Context, t time.Time) error {
	select {
	case <-time.After(time.Until(t)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Point) arrivals(seed uint64) Load {
	return Load{Partitions: p.Partitions, Rate: p.Rate, Records: p.Records, Bytes: int(p.Bytes), Seed: seed}
}

// pipberryLog appends the way an application does.
type pipberryLog struct{ c *pipberry.Client }

func (l pipberryLog) Client() Client {
	return pipberryClient{l.c.Producer(topic, pipberry.ProducerOptions{MaxBatchBytes: pipberry.MaxRecordBytes})}
}

type pipberryClient struct{ p *pipberry.Producer }

func (c pipberryClient) Append(ctx context.Context, partition uint32, values [][]byte) error {
	for _, v := range values {
		c.p.SendTo(ctx, partition, pipberry.Record{Value: v})
	}
	return c.p.Flush(ctx)
}

func (c pipberryClient) Close() {
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	_ = c.p.Close(gone)
}
