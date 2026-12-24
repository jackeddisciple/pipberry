// Package simreal runs one workload twice, on the simulator and on a real
// store, to see how far the simulator's idea of time can be trusted. The
// machines are the same on both sides, only the store and the clock differ.
package simreal

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Side is what one side of a comparison saw, up to the last answer.
type Side struct {
	Batches, Acked int
	Acks           []time.Duration
	Sent           store.Usage
	Commits        int
	Throttled      int
	Took           time.Duration
}

func (s *Side) add(o Side) {
	s.Batches, s.Acked, s.Acks, s.Sent = s.Batches+o.Batches, s.Acked+o.Acked, append(s.Acks, o.Acks...), s.Sent.Add(o.Sent)
	s.Commits, s.Throttled, s.Took = s.Commits+o.Commits, s.Throttled+o.Throttled, s.Took+o.Took
}

// Quantile of the time from sending a batch to hearing it is committed.
func (s Side) Quantile(perMille int) time.Duration {
	if len(s.Acks) == 0 {
		return 0
	}
	a := slices.Sorted(slices.Values(s.Acks))
	return a[(len(a)-1)*perMille/1000]
}

// Workload is a scenario made comparable. Agents and clients share a
// process on the real side, so links cost next to nothing. Nobody can slow
// a real CPU down on cue, so slow agents are left out, and a real topic has
// whole groups only. Stretch makes each producer send that many times more,
// to meet the faults.
func Workload(sc sim.Scenario, seed uint64, stretch int) sim.Config {
	cfg := sc.Build(seed)
	cfg.Slow = sim.SlowNodes{}
	for i := range cfg.Topics {
		t := &cfg.Topics[i]
		t.Partitions = (t.Partitions + t.CGSize - 1) / t.CGSize * t.CGSize
	}
	cfg.Batches[0], cfg.Batches[1] = cfg.Batches[0]*stretch, cfg.Batches[1]*stretch
	cfg.Links = sim.LinkConfig{Delay: sim.Latency{Min: 5 * time.Microsecond, Typical: 50 * time.Microsecond}}
	cfg.MaxEvents = sim.MaxEvents * uint64(max(stretch, 1)) * 4
	return cfg
}

type sending struct {
	at time.Duration
	op store.Op
}

func countUntil(sent []sending, end time.Duration) store.Usage {
	var c store.Counter
	for _, s := range sent {
		if s.at <= end {
			c.Add(s.op)
		}
	}
	return c.Usage()
}

func isCommit(key string) bool {
	return strings.HasPrefix(key, "cg/") && strings.Contains(key, "/log/")
}

// Simulate runs cfg in virtual time.
func Simulate(cfg sim.Config) (Side, error) {
	w := sim.NewWorld(cfg)
	st, now := w.Store(), w.Scheduler().Now
	var sent []sending
	var landed []time.Duration
	onSend, onLand := st.OnSend, st.OnLand
	st.OnSend = func(lane, op, key string) {
		for _, o := range store.Ops() {
			if o.String() == op {
				sent = append(sent, sending{now(), o})
			}
		}
		onSend(lane, op, key)
	}
	st.OnLand = func(key string, body []byte) {
		if isCommit(key) {
			landed = append(landed, now())
		}
		onLand(key, body)
	}
	r, _ := check.Run(w)
	if !r.OK() {
		return Side{}, fmt.Errorf("seed %d breaks %v", cfg.Seed, r.Violations[0])
	}
	out := Side{Batches: r.Batches, Throttled: int(st.Faults())}
	for _, op := range r.History {
		// The simulator probes every group at the end, as nobody does here.
		if op.Kind == history.Append && op.Outcome == history.OK && strings.HasPrefix(op.Client, "producer") {
			out.Acked++
			out.Acks = append(out.Acks, op.Return.At-op.Call.At)
			out.Took = max(out.Took, op.Return.At)
		}
	}
	out.Sent = countUntil(sent, out.Took)
	for _, at := range landed {
		if at <= out.Took {
			out.Commits++
		}
	}
	return out, nil
}

// Real runs the same clients against agents on stores that open returns,
// one per agent, all of them on the same bucket and prefix.
func Real(ctx context.Context, cfg sim.Config, open func(ctx context.Context) (store.Store, error)) (Side, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	sh := &shaper{faults: cfg.Store.Faults, quiet: cfg.Active, start: time.Now(), buckets: map[string]*bucket{}, calm: map[store.Op]*calm{}}
	agents := map[string]*server.Agent{}
	defer func() {
		for _, a := range agents {
			a.Close()
		}
	}()
	for _, id := range cfg.Agents {
		s, err := open(ctx)
		if err != nil {
			return Side{}, err
		}
		if agents[id], err = server.StartAgent(ctx, server.AgentConfig{Cluster: "compare", Agent: id, Store: &shaped{Store: s, sh: sh}, Writer: cfg.Writer, Reader: cfg.Reader}); err != nil {
			delete(agents, id)
			return Side{}, err
		}
	}
	for _, t := range cfg.Topics {
		r, err := agents[cfg.Agents[0]].CreateTopic(ctx, topics.Create{Name: t.Name, Partitions: t.Partitions, CGSize: t.CGSize})
		if err == nil && r.Outcome != topics.OK {
			err = errors.New(r.Reason)
		}
		if err != nil {
			return Side{}, fmt.Errorf("creating %s: %w", t.Name, err)
		}
	}
	d := driver{cfg: cfg, agents: agents, sh: sh}
	producing := make(chan struct{})
	var producers, consumers sync.WaitGroup
	loads := sim.NewWorld(cfg).Loads()
	for i, l := range loads {
		r := rand.New(rand.NewPCG(cfg.Seed, uint64(i)))
		if l.Batches > 0 {
			d.out.Batches += l.Batches
			producers.Go(func() { d.produce(ctx, r, i, l) })
		} else {
			consumers.Go(func() { d.consume(ctx, r, l, producing) })
		}
	}
	producers.Wait()
	close(producing)
	consumers.Wait()
	if ctx.Err() != nil {
		d.fail(ctx.Err())
	}
	d.out.Sent, d.out.Commits, d.out.Throttled = sh.upTo(d.out.Took)
	return d.out, d.err
}

type driver struct {
	cfg    sim.Config
	agents map[string]*server.Agent
	sh     *shaper

	mu  sync.Mutex
	out Side
	err error
}

func (d *driver) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err == nil {
		d.err = err
	}
}

func between(r *rand.Rand, lo, hi int) int { return lo + r.IntN(hi-lo+1) }

func pause(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func backoff(ctx context.Context, r *rand.Rand, tries int) {
	wait := min(25*time.Millisecond<<min(tries, 16), time.Second)
	pause(ctx, wait/2+time.Duration(r.Int64N(int64(wait/2)+1)))
}

// produce does what a simulated producer does: one batch at a time, sent
// again with the same bytes until it is decided.
func (d *driver) produce(ctx context.Context, r *rand.Rand, n int, l sim.Load) {
	id := format.UUID{1, byte(n), byte(d.cfg.Seed), byte(d.cfg.Seed >> 8)}
	target := d.cfg.Agents[r.IntN(len(d.cfg.Agents))]
	pause(ctx, time.Duration(r.Int64N(int64(50*time.Millisecond))))
	for seq := range uint64(l.Batches) {
		var records []format.Record
		for i := range between(r, d.cfg.Records[0], d.cfg.Records[1]) {
			records = append(records, format.Record{Key: fmt.Append(nil, "producer-", n), Value: append(fmt.Appendf(nil, "%d/%d/%d/", n, seq, i), make([]byte, between(r, d.cfg.ValueBytes[0], d.cfg.ValueBytes[1]))...)})
		}
		start := time.Now()
		for try := 0; ; try++ {
			call, cancel := context.WithTimeout(ctx, 5*time.Second)
			res, err := d.agents[target].Produce(call, writer.Produce{Topic: l.Ref.Topic, Partition: l.Ref.Partition, Producer: id, Seq: seq, Records: records})
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err == nil && (res.Code == core.Committed || res.Code == core.Duplicate) {
				break
			}
			switch {
			case err != nil:
				target = d.next(target)
			case res.Code == core.UnknownResult || res.Code == core.Unavailable:
			case res.Code == core.NotOwner && res.Owner != "":
				target = res.Owner
			case res.Code == core.NotOwner:
				target = d.next(target)
			default:
				d.fail(fmt.Errorf("producer %d batch %d: %v %s", n, seq, res.Code, res.Reason))
				return
			}
			backoff(ctx, r, try)
		}
		d.mu.Lock()
		d.out.Acked++
		d.out.Acks = append(d.out.Acks, time.Since(start))
		d.out.Took = max(d.out.Took, time.Since(d.sh.start))
		d.mu.Unlock()
		if think := int64(d.cfg.Think); think > 0 {
			pause(ctx, time.Duration(r.Int64N(think+1)))
		}
	}
}

func (d *driver) next(agent string) string {
	i := slices.Index(d.cfg.Agents, agent)
	return d.cfg.Agents[(i+1)%len(d.cfg.Agents)]
}

func (d *driver) consume(ctx context.Context, r *rand.Rand, l sim.Load, producing <-chan struct{}) {
	mode, target, next := reader.Mode(r.IntN(2)), d.cfg.Agents[r.IntN(len(d.cfg.Agents))], uint64(0)
	pause(ctx, time.Duration(r.Int64N(int64(50*time.Millisecond))))
	for tries := 0; ctx.Err() == nil; {
		last := false
		select {
		case <-producing:
			mode, last = reader.Fresh, true
		default:
		}
		wait := time.Duration(between(r, 50, 300)) * time.Millisecond
		res, err := d.agents[target].Fetch(ctx, reader.Fetch{Topic: l.Ref.Topic, Partition: l.Ref.Partition, Offset: next, MaxBytes: 64 << 10, Mode: mode, MaxWait: wait})
		if err != nil || res.Code != core.OK {
			if err != nil {
				target = d.next(target)
			}
			backoff(ctx, r, tries)
			tries++
			continue
		}
		tries = 0
		for _, rec := range res.Records {
			if rec.Offset != next {
				d.fail(fmt.Errorf("%s/%d answered offset %d where %d was due", l.Ref.Topic, l.Ref.Partition, rec.Offset, next))
				return
			}
			next++
		}
		if last && len(res.Records) == 0 && res.HighWatermark <= next {
			return
		}
		pause(ctx, time.Duration(r.Int64N(int64(20*time.Millisecond))))
	}
}

// shaper does to a real store what a scenario's windows and throttle do to
// the simulated one: a spike adds a multiple of what requests take in calm
// times, and a prefix past its rate gets 503 for the rest of the second.
//
// The request's own time is no measure of a spike: clients wait, the store
// idles, and an idle MinIO on a laptop answers three times slower.
type shaper struct {
	faults sim.StoreFaults
	start  time.Time
	// quiet is when a simulated world stops all faults.
	quiet time.Duration

	mu        sync.Mutex
	buckets   map[string]*bucket
	sent      []sending
	commits   []time.Duration
	throttles []time.Duration
	calm      map[store.Op]*calm
}

// calm is what the last requests of a kind took outside of spikes.
type calm struct {
	took [64]time.Duration
	n    int
}

func (c *calm) add(d time.Duration) { c.took[c.n%len(c.took)] = d; c.n++ }

func (c *calm) pick() time.Duration {
	if c == nil {
		return 0
	}
	return c.took[rand.IntN(min(c.n, len(c.took)))]
}

type bucket struct {
	second int64
	n      int
}

func (h *shaper) upTo(end time.Duration) (sent store.Usage, commits, throttled int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	before := func(at []time.Duration) (n int) {
		for _, t := range at {
			if t <= end {
				n++
			}
		}
		return n
	}
	return countUntil(h.sent, end), before(h.commits), before(h.throttles)
}

// admit counts a request as the simulated store does, windows first.
func (h *shaper) admit(op store.Op, key string) (factor int, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Since(h.start)
	h.sent = append(h.sent, sending{now, op})
	factor, ok = 1, true
	if now >= h.quiet {
		return factor, ok
	}
	for _, w := range h.faults.Windows {
		if now < w.From || now >= w.Until {
			continue
		}
		if w.Kind == sim.Spike {
			factor = max(factor, w.Factor)
		}
		if ok && w.Kind == sim.Burst {
			ok = h.take(key, now, w.Rate)
		}
	}
	if ok = ok && h.take(key, now, h.faults.ThrottleRate); !ok {
		h.throttles = append(h.throttles, now)
	}
	return factor, ok
}

func (h *shaper) take(key string, now time.Duration, rate int) bool {
	if rate <= 0 {
		return true
	}
	prefix := sim.Prefix(key)
	b := h.buckets[prefix]
	if b == nil {
		b = &bucket{}
		h.buckets[prefix] = b
	}
	if s := int64(now / time.Second); s != b.second {
		b.second, b.n = s, 0
	}
	b.n++
	return b.n <= rate
}

var errSlowDown = errors.New("simreal: past the rate of this prefix")

type shaped struct {
	store.Store
	sh *shaper
}

func (s *shaped) do(ctx context.Context, op store.Op, key string, call func() store.Result) store.Result {
	factor, ok := s.sh.admit(op, key)
	if !ok {
		// A refusal takes a round trip too.
		pause(ctx, time.Duration(factor)*s.sh.usual(op, 0))
		return store.Result{Outcome: store.Throttled, Status: 503, Code: "SlowDown", Err: errSlowDown}
	}
	start := time.Now()
	r := call()
	took := time.Since(start)
	s.sh.done(op, key, factor, took, r)
	pause(ctx, time.Duration(factor-1)*s.sh.usual(op, took))
	return r
}

// usual is what a request of this kind took in calm times, or def before
// there was one.
func (h *shaper) usual(op store.Op, def time.Duration) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return cmp.Or(h.calm[op].pick(), def)
}

func (h *shaper) done(op store.Op, key string, factor int, took time.Duration, r store.Result) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if factor == 1 {
		if h.calm[op] == nil {
			h.calm[op] = &calm{}
		}
		h.calm[op].add(took)
	}
	if op == store.OpPut && r.Outcome == store.OK && isCommit(key) {
		h.commits = append(h.commits, time.Since(h.start))
	}
}

func (s *shaped) Put(ctx context.Context, req store.PutRequest) store.Result {
	return s.do(ctx, store.OpPut, req.Key, func() store.Result { return s.Store.Put(ctx, req) })
}

func (s *shaped) Get(ctx context.Context, req store.GetRequest) store.Result {
	return s.do(ctx, store.OpGet, req.Key, func() store.Result { return s.Store.Get(ctx, req) })
}

func (s *shaped) List(ctx context.Context, req store.ListRequest) store.Result {
	return s.do(ctx, store.OpList, req.Prefix, func() store.Result { return s.Store.List(ctx, req) })
}
