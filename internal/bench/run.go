package bench

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/store"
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
	// Store is what they have below a prefix, which is relative to that of
	// the config.
	Store func(prefix string) store.Store
	// Keep leaves it there after the run.
	Keep bool
	// Late is how long after the agents are gone the store may still finish
	// a request of theirs.
	Late time.Duration
	// Say reports progress.
	Say func(format string, args ...any)

	last   *history
	lastOf *Point
}

// Run is one measurement of a point.
type Run struct {
	Seconds float64 `json:"seconds"`
	Tally
	// Clients is how many producers it took to have none wait for another.
	Clients int64 `json:"clients,omitempty"`
	// Delivered is how many bytes of records fetches brought.
	Delivered int64 `json:"delivered_bytes,omitempty"`
	// Crashes is how many agents were killed, and Gaps how long each of
	// their groups had no commit then.
	Crashes int        `json:"crashes,omitempty"`
	Gaps    *Histogram `json:"gaps,omitempty"`
	// Sent, Bytes and Unclear are by operation and kind of object, such as
	// put commit. Of the unclear ones nobody heard what became of them.
	Sent    map[string]float64 `json:"requests"`
	Bytes   map[string]float64 `json:"bytes"`
	Unclear map[string]float64 `json:"unclear,omitempty"`
	Hits    float64            `json:"cache_hits,omitempty"`
	Misses  float64            `json:"cache_misses,omitempty"`
	// CPUSeconds is over all agents, MaxMemory that of the largest.
	CPUSeconds float64 `json:"cpu_seconds"`
	MaxMemory  float64 `json:"max_memory_bytes"`
}

const topic, cluster = "bench", "bench"

// longestGap after the window a run gives up on groups without a commit, and
// on requests without an answer.
const longestGap = 2 * time.Minute

// Measure runs a plan and hands over each run as it is done.
func (r *Runner) Measure(ctx context.Context, p *Plan, done func(point, run int, res *Run) error) error {
	stamp := time.Now().UTC().Format("20060102T150405")
	return p.Each(func(i, n int, at *Point) error {
		if err := sleepUntil(ctx, time.Now().Add(p.Pause)); err != nil {
			return err
		}
		run, err := r.once(ctx, p, at, fmt.Sprintf("%s-%s-%d-%d", strings.ToLower(p.ID), stamp, i+1, n+1), seedOf(i))
		if run == nil {
			return err
		}
		// It counts even if some of its log could not be deleted.
		r.Say("%s %s, run %d of %d: %s", p.ID, at.Name, n+1, p.Runs, run)
		return errors.Join(done(i, n, run), err)
	})
}

// Each goes through all runs of all points.
func (p *Plan) Each(do func(point, run int, at *Point) error) error {
	for i := range p.Points {
		for n := range p.Runs {
			if err := do(i, n, &p.Points[i]); err != nil {
				return fmt.Errorf("%s, %s, run %d: %w", p.ID, p.Points[i].Name, n+1, err)
			}
		}
	}
	return nil
}

func (r *Run) String() string {
	at := func(q float64) time.Duration { return r.Latency.Quantile(q).Round(10 * time.Microsecond) }
	if r.Latency.Count() == 0 {
		return fmt.Sprintf("%.1f MiB in %.2f s", float64(r.Delivered)/(1<<20), r.Seconds)
	}
	return fmt.Sprintf("%d of %d, p50 %v, p99 %v", r.Acked, r.Due, at(0.5), at(0.99))
}

func (r *Run) add(t Totals) {
	sum := Totals{Sent: r.Sent, Bytes: r.Bytes, Unclear: r.Unclear, Hits: r.Hits, Misses: r.Misses, CPUSeconds: r.CPUSeconds, MaxMemory: r.MaxMemory}.plus(t)
	r.Sent, r.Bytes, r.Unclear, r.Hits, r.Misses, r.CPUSeconds, r.MaxMemory = sum.Sent, sum.Bytes, sum.Unclear, sum.Hits, sum.Misses, sum.CPUSeconds, sum.MaxMemory
}

// once measures a point.
func (r *Runner) once(ctx context.Context, p *Plan, at *Point, name string, seed uint64) (run *Run, err error) {
	cfg, err := r.Config(at.Overrides())
	if err != nil {
		return nil, err
	}
	prefix := path.Join("bench", name)
	cfg.Cluster, cfg.Storage.Prefix = cluster, path.Join(cfg.Storage.Prefix, prefix)
	// Nobody but the bench talks to its agents: no tokens and no certificates.
	forward := cfg.Server.ForwardToOwner
	cfg.Server = config.Defaults().Server
	cfg.Server.ForwardToOwner = forward
	s := r.Store(prefix)
	defer func() {
		if !r.Keep {
			// Also after an interrupt.
			clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
			defer cancel()
			if left := Remove(clean, s, r.Late); left != nil {
				err = errors.Join(err, fmt.Errorf("clean up %s: %w", prefix, left))
			}
		}
	}()
	if at.Do == Recover {
		return r.recoveries(ctx, p, at, cfg, s)
	}
	if p.lossy() {
		lossy, err := newLossy(cfg.Storage.Endpoint, at.LoseReplies, seed)
		if err != nil {
			return nil, err
		}
		defer lossy.Close()
		cfg.Storage.Endpoint = lossy.URL
	}
	// Agents settle what they have before they are gone, so the store has to
	// be there until then.
	b := bed{plan: p, point: at, agents: r.Agents, seed: seed}
	defer func() { err = errors.Join(err, b.agents.Stop()) }()
	if err := b.open(ctx, cfg); err != nil {
		return nil, err
	}
	if at.Do == Read {
		return b.read(ctx)
	}
	return b.arrivals(ctx)
}

// Drive puts the appends of a plan's point on a log that is not pipberry.
func Drive(ctx context.Context, p *Plan, point int, log Log) (*Run, error) {
	at := &p.Points[point]
	w := newAppends(log, at.Partitions, at.Records, int(at.Bytes))
	defer w.close()
	tally := newGenerator(at.arrivals(seedOf(point)), p.Warmup, p.Warmup+p.Measure, w.do).run(ctx)
	return &Run{Seconds: p.Measure.Seconds(), Tally: tally, Clients: w.clients.Load()}, ctx.Err()
}

// seedOf is the same for each run of a point, so that they differ only by
// what the machine and the store make of it.
func seedOf(point int) uint64 { return uint64(point + 1) }

// bed is a point with its agents up and its log in place.
type bed struct {
	plan   *Plan
	point  *Point
	agents Agents
	seed   uint64
	client *pipberry.Client
	writes *appends
	// records is how many there are in each partition from the start.
	records uint64
}

func (b *bed) open(ctx context.Context, cfg config.Config) error {
	if err := b.agents.Start(ctx, cfg, b.point.Agents); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := b.agents.acquainted(ctx); err != nil {
		return err
	}
	urls := b.agents.URLs()
	var err error
	if b.client, err = pipberry.Dial(ctx, urls[0], pipberry.WithEndpoints(urls[1:]...), pipberry.WithGRPC()); err != nil {
		return err
	}
	if _, _, err := b.client.CreateTopic(ctx, topic, pipberry.TopicSpec{Partitions: uint32(b.point.Partitions), CGSize: uint32(b.point.CGSize)}); err != nil {
		return err
	}
	if err := spread(ctx, b.client, b.point, b.agents.ids()); err != nil {
		return err
	}
	b.writes = newAppends(pipberryLog{b.client}, b.point.Partitions, b.point.Records, int(b.point.Bytes))
	n := b.point.fills()
	b.records = uint64(n * b.point.Records)
	if err := b.writes.fill(ctx, n, 16); err != nil {
		return fmt.Errorf("fill the log: %w", err)
	}
	return nil
}

// spread puts each group where it belongs. They all start on the agent that
// created the topic, and would move only after the minimum dwell.
func spread(ctx context.Context, c *pipberry.Client, at *Point, agents []string) error {
	for g := range at.Groups() {
		p := uint32(g * at.CGSize)
		owner := liveness.Winner(format.GroupID(topic, p, uint32(at.CGSize)), agents)
		if _, err := c.TakeOverPartition(ctx, owner, topic, p); err != nil {
			return fmt.Errorf("move group %d to %s: %w", g, owner, err)
		}
	}
	return nil
}

// arrivals puts the point's requests on the log and counts what the agents
// do in the window.
func (b *bed) arrivals(ctx context.Context) (*Run, error) {
	from, until := b.plan.Warmup, b.plan.Warmup+b.plan.Measure
	run := &Run{Seconds: b.plan.Measure.Seconds()}
	do, fetches := b.writes.do, b.fetches()
	if b.point.Do == Fetch {
		do = fetches.do
	}
	stopConsumers := fetches.follow(ctx)
	kills := crashes{agents: &b.agents, client: b.client, point: b.point, since: map[int]time.Time{}}
	b.writes.observe = kills.observe
	g := newGenerator(b.point.arrivals(b.seed), from, until, do)

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	start, watched := time.Now(), make(chan error, 1)
	if b.point.CrashEvery > 0 {
		g.more = func() bool { return kills.pending() && time.Since(start) < until+longestGap }
	}
	go func() {
		watched <- func() error {
			if err := sleepUntil(ctx, start.Add(from)); err != nil {
				return err
			}
			before, err := b.agents.Totals(ctx)
			if err != nil {
				return err
			}
			already := fetches.brought.Load()
			if err := kills.run(ctx, start.Add(from), start.Add(until)); err != nil {
				return err
			}
			if err := sleepUntil(ctx, start.Add(until)); err != nil {
				return err
			}
			run.Delivered = fetches.brought.Load() - already
			after, err := b.agents.Totals(ctx)
			run.add(after.Minus(before))
			return err
		}()
	}()
	run.Tally = g.run(ctx)
	if err := errors.Join(<-watched, ctx.Err(), kills.left(), stopConsumers()); err != nil {
		return nil, err
	}
	b.writes.close()
	run.Clients = b.writes.clients.Load()
	if run.Crashes = kills.n; kills.n > 0 {
		run.Gaps = &kills.took
	}
	return run, nil
}

// read has the readers go through the log once, and lasts as long as they do.
func (b *bed) read(ctx context.Context) (*Run, error) {
	b.writes.close()
	before, err := b.agents.Totals(ctx)
	if err != nil {
		return nil, err
	}
	log := b.fetches()
	start := time.Now()
	if err := readAll(ctx, b.point.Readers, b.point.Partitions, log.whole); err != nil {
		return nil, err
	}
	run := &Run{Seconds: time.Since(start).Seconds(), Delivered: log.brought.Load()}
	after, err := b.agents.Totals(ctx)
	if err != nil {
		return nil, err
	}
	run.add(after.Minus(before))
	return run, nil
}

func sleepUntil(ctx context.Context, t time.Time) error {
	select {
	case <-time.After(time.Until(t)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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
