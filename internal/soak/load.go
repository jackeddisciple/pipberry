package soak

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// dice are those of one of many, always the same for a seed.
func (s *soak) dice(who string, args ...any) *rand.Rand {
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, who, args...)
	return rand.New(rand.NewPCG(s.plan.Seed, h.Sum64()))
}

// write appends records one after another as they come up, whether or not
// earlier ones are in. What became of each it tells the partition in order.
func (s *soak) write(ctx context.Context, p *partition, writer int) {
	type sent struct {
		n   uint64
		due time.Time
		res *pipberry.Result
	}
	queue := make(chan sent, 1<<14)
	var open, settler sync.WaitGroup
	// broken: the producer cannot go on, as it does not know what is in.
	var broken atomic.Bool
	settler.Go(func() {
		for q := range queue {
			at, err := q.res.Wait(context.Background())
			switch {
			case err == nil:
				p.acked(writer, q.n, at)
			case errors.Is(err, pipberry.ErrUnknownResult):
				p.unclear(writer, q.n)
			default:
				p.refused(writer, q.n)
			}
			if err != nil {
				broken.Store(true)
			}
			if errors.Is(err, pipberry.ErrOutOfOrderSequence) || errors.Is(err, pipberry.ErrUnknownProducer) {
				s.found("%s/%d: writer %d: %v", p.Topic, p.number, writer, err)
			}
			s.settled(q.due, err)
			open.Done()
		}
	})
	opts := pipberry.ProducerOptions{RetryTimeout: s.plan.retries()}
	producer := s.client.Producer(p.Topic, opts)
	r := s.dice("writer %s %d %d", p.Topic, p.number, writer)
	rate := p.Rate / float64(p.Partitions*p.Writers)
	due := s.start
	for n := uint64(0); ; n++ {
		due = due.Add(time.Duration(r.ExpFloat64() / rate * float64(time.Second)))
		if !sleep(ctx, time.Until(due)) {
			break
		}
		if broken.Load() {
			open.Wait()
			_ = producer.Close(context.WithoutCancel(ctx))
			producer = s.client.Producer(p.Topic, opts)
			broken.Store(false)
		}
		open.Add(1)
		queue <- sent{n, due, producer.SendTo(ctx, uint32(p.number), pipberry.Record{Value: p.value(p.number, writer, n)})}
	}
	open.Wait()
	close(queue)
	settler.Wait()
	_ = producer.Close(context.WithoutCancel(ctx))
}

// settled counts an append that was due then.
func (s *soak) settled(due time.Time, err error) {
	took := time.Since(due)
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.res
	r.Sent++
	switch {
	case err == nil:
		r.Acked++
		s.now.acked++
		s.now.took.Record(took)
		r.Latency.Record(took)
	case errors.Is(err, pipberry.ErrUnknownResult):
		r.Unclear++
		s.now.failed++
	default:
		r.Refused++
		s.now.failed++
	}
	if err != nil {
		if what := kindOfError(err); r.Errors[what] > 0 || len(r.Errors) < enough {
			r.Errors[what]++
		}
	}
	for i := len(s.begun) - 1; i >= 0; i-- {
		if !due.Before(s.begun[i]) {
			t := &r.Troubles[i]
			t.Appends++
			t.Slowest = max(t.Slowest, config.Duration(took.Round(time.Millisecond)))
			return
		}
	}
}

func kindOfError(err error) string {
	for _, e := range []error{pipberry.ErrNotSent, pipberry.ErrUnknownResult} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	return err.Error()
}

// follow reads a partition for a consumer group, whose members take turns.
func (s *soak) follow(ctx context.Context, p *partition) {
	r := s.dice("reader %s %d", p.Topic, p.number)
	// doubt: a commit without an answer may still get in, and then the next
	// member is not the first to commit after what it read.
	doubt := false
	for turn := 0; ctx.Err() == nil; turn++ {
		c := s.client.Consumer(p.Topic, uint32(p.number), pipberry.Group("soak", fmt.Sprintf("member-%d", turn%2)), pipberry.FromBeginning(), pipberry.MaxWait(time.Second))
		half := s.plan.Members.D() / 2
		until := time.Now().Add(half + time.Duration(r.Int64N(int64(2*half))))
		var read uint64
		for last := time.Now(); time.Now().Before(until) && c.Next(ctx); {
			rec := c.Record()
			if read == 0 {
				p.resume(rec.Offset)
			}
			read++
			p.read(rec.Offset, rec.Value)
			if time.Since(last) < s.plan.commits() {
				continue
			}
			last = time.Now()
			switch err := c.Commit(ctx); {
			case err == nil:
				p.commit(c.Offset())
				doubt = false
			case !errors.Is(err, pipberry.ErrOffsetConflict):
				doubt = true
			case doubt:
				doubt = false
			default:
				s.found("%s/%d: %v, and there is nobody else", p.Topic, p.number, err)
			}
		}
		s.note(func(res *Result) { res.Read += read; res.Members++ })
		if err := c.Err(); err != nil && ctx.Err() == nil {
			s.found("%s/%d: a member of the group cannot go on: %v", p.Topic, p.number, err)
			sleep(ctx, time.Second)
		}
	}
}

// commits is how often a member commits its offset.
func (p Plan) commits() time.Duration { return min(5*time.Second, p.Every.D()/10) }

// startOver reads one partition after another from its beginning, wherever
// that is by now.
func (s *soak) startOver(ctx context.Context) {
	r := s.dice("cold reader")
	for sleep(ctx, s.plan.Cold.D()) {
		p := s.parts[r.IntN(len(s.parts))]
		if _, err := s.reread(ctx, p); err != nil && ctx.Err() == nil {
			s.found("%s/%d cannot be read from its beginning: %v", p.Topic, p.number, err)
		}
	}
}

// reread reads a partition from its beginning up to its end.
func (s *soak) reread(ctx context.Context, p *partition) (end uint64, err error) {
	c := s.client.Consumer(p.Topic, uint32(p.number), pipberry.FromBeginning(), pipberry.OnTrimmed(pipberry.SkipTrimmed), pipberry.StopAtEnd(), pipberry.Fresh())
	l := p.look()
	var read uint64
	for c.Next(ctx) {
		rec := c.Record()
		l.read(rec.Offset, c.LogStart(), rec.Value)
		read++
	}
	s.note(func(res *Result) { res.Reread += read; res.Rereads++ })
	return c.Offset(), cmp.Or(c.Err(), ctx.Err())
}

// interval is what a sample is made of.
type interval struct {
	since         time.Time
	acked, failed uint64
	took          bench.Histogram
	usage         map[string][]Usage
}

func (i *interval) reset(at time.Time) { *i = interval{since: at, usage: map[string][]Usage{}} }

// looks is how often processes are asked for each sample. Memory goes up and
// down with the garbage collector, and a sample has the median.
const looks = 20

// watch takes samples until ctx ends.
func (s *soak) watch(ctx context.Context) {
	every := s.plan.Sample.D()
	often := max(every/looks, time.Second)
	next := s.start.Add(every)
	for sleep(ctx, often) {
		s.look(ctx)
		if time.Now().Before(next) {
			continue
		}
		next = next.Add(every)
		s.sample(ctx)
		s.mu.Lock()
		err := s.Save(s.res)
		s.mu.Unlock()
		if err != nil {
			s.Say("the result cannot be saved: %v", err)
		}
	}
}

// look asks every process that is up what it has.
func (s *soak) look(ctx context.Context) {
	for _, p := range s.procs {
		if !p.up() {
			continue
		}
		if u, ok := s.ask(ctx, p); ok {
			s.mu.Lock()
			s.now.usage[p.name] = append(s.now.usage[p.name], u)
			s.mu.Unlock()
		}
	}
}

// sample adds how things are.
func (s *soak) sample(ctx context.Context) {
	// After a day the bucket is a few hundred pages long.
	ctx, cancel := context.WithTimeout(ctx, 3*patience)
	defer cancel()
	objects := map[string]int{}
	var bytes int64
	if r := store.ListAll(ctx, s.Store, store.ListRequest{}); r.Outcome == store.OK {
		for _, o := range r.Objects {
			objects[kindOf(o.Key)]++
			bytes += o.Size
		}
	}
	var behind uint64
	for _, p := range s.parts {
		behind += p.behind()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	awake := now.Sub(s.now.since)
	smp := Sample{
		At: config.Duration(now.Sub(s.start).Round(time.Second)), Acked: s.now.acked, Failed: s.now.failed, Behind: behind,
		P50: config.Duration(s.now.took.Quantile(0.5)), P99: config.Duration(s.now.took.Quantile(0.99)), Slowest: config.Duration(s.now.took.Max()),
		Processes: map[string]Usage{}, Objects: objects, Bytes: bytes,
	}
	// The clock on the wall goes on while the machine sleeps, the other not.
	if slept := now.Round(0).Sub(s.now.since.Round(0)) - awake; slept > 2*time.Second {
		smp.Slept = config.Duration(slept.Round(time.Second))
		s.res.Slept += smp.Slept
	}
	for name, all := range s.now.usage {
		smp.Processes[name] = typical(all)
	}
	s.res.Samples = append(s.res.Samples, smp)
	s.now.reset(now)
}
