package bench

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
)

// Log is what is put under load: pipberry, or what it is compared with.
type Log interface {
	// Client is a producer of its own, with one append in flight at a time.
	Client() Client
}

type Client interface {
	// Append returns once the values are committed, or not.
	Append(ctx context.Context, partition uint32, values [][]byte) error
	Close()
}

// Load is appends that arrive at random, as from many clients that know
// nothing of each other. None waits for the one before it, however slow the
// log is, and each is timed from when it was due.
type Load struct {
	Partitions int
	// Rate is appends a second, over all partitions.
	Rate float64
	// Each append has Records values of Bytes bytes.
	Records, Bytes int
	// Seed decides when they arrive and where.
	Seed uint64
}

// arrivals are a Poisson process, spread evenly over the partitions.
type arrivals struct {
	r          *rand.Rand
	gap, at    float64
	partitions int
}

func (l Load) arrivals() *arrivals {
	return &arrivals{r: rand.New(rand.NewPCG(l.Seed, 1)), gap: float64(time.Second) / l.Rate, partitions: l.Partitions}
}

func (a *arrivals) next() (due time.Duration, partition int) {
	a.at += a.r.ExpFloat64() * a.gap
	return time.Duration(a.at), a.r.IntN(a.partitions)
}

// Tally is what became of the appends that were due in a window.
type Tally struct {
	Latency Histogram `json:"latency"`
	// Due counts the appends of the window and Acked those of them that were
	// committed in the end.
	Due   uint64 `json:"due"`
	Acked uint64 `json:"acked"`
	// Failed counts errors by what they say.
	Failed map[string]uint64 `json:"failed,omitempty"`
	// Late is how far behind its schedule the generator itself fell at most.
	Late config.Duration `json:"late"`
}

// generator runs a load and tells windows apart.
type generator struct {
	log   Log
	load  Load
	since time.Time
	// from and until bound the window that counts, after since.
	from, until time.Duration
	// observe, if set, hears of every append that was committed.
	observe func(partition uint32, due, acked time.Time)
	name    func(error) string

	payload []byte

	mu    sync.Mutex
	idle  [][]Client
	tally Tally
	wg    sync.WaitGroup
	// clients is how many producers it took.
	clients atomic.Int64
}

const payloadBytes = 4 << 20

func newGenerator(log Log, l Load, from, until time.Duration) *generator {
	g := &generator{log: log, load: l, from: from, until: until, idle: make([][]Client, l.Partitions), payload: make([]byte, payloadBytes+l.Bytes), name: error.Error}
	g.tally.Failed = map[string]uint64{}
	r := rand.New(rand.NewPCG(1, uint64(l.Bytes)))
	for i := range g.payload {
		g.payload[i] = byte(r.Uint32())
	}
	return g
}

// run sends every append that is due before until, and waits for all of
// them. ctx cuts it short.
func (g *generator) run(ctx context.Context) *Tally {
	g.since = time.Now()
	timer := time.NewTimer(0)
	defer timer.Stop()
	next := g.load.arrivals()
	for i := 0; ; i++ {
		due, p := next.next()
		if due >= g.until || !g.sleep(ctx, timer, due) {
			break
		}
		g.wg.Add(1)
		go g.append(ctx, i, p, due)
	}
	g.wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, idle := range g.idle {
		for _, c := range idle {
			c.Close()
		}
	}
	return &g.tally
}

// sleep returns when due has come, and says no if ctx ended first.
func (g *generator) sleep(ctx context.Context, timer *time.Timer, due time.Duration) bool {
	for {
		wait := due - time.Since(g.since)
		if wait <= 0 {
			g.behind(-wait)
			return ctx.Err() == nil
		}
		timer.Reset(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			return false
		}
	}
}

func (g *generator) behind(late time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.tally.Late = max(g.tally.Late, config.Duration(late))
}

func (g *generator) append(ctx context.Context, i, p int, due time.Duration) {
	defer g.wg.Done()
	values := make([][]byte, g.load.Records)
	for r := range values {
		at := (i*g.load.Records + r) * g.load.Bytes % payloadBytes
		values[r] = g.payload[at : at+g.load.Bytes]
	}
	c := g.take(p)
	err := c.Append(ctx, uint32(p), values)
	acked := time.Now()
	if err == nil {
		g.give(p, c)
		if g.observe != nil {
			g.observe(uint32(p), g.since.Add(due), acked)
		}
	} else {
		// What its last append became is unknown, so it is not used again.
		c.Close()
	}
	if due < g.from {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.tally.Due++
	if err != nil {
		g.tally.Failed[g.name(err)]++
		return
	}
	g.tally.Acked++
	g.tally.Latency.Record(acked.Sub(g.since) - due)
}

// take returns the client that was idle for the shortest time, so that the
// pool stays as small as the load allows.
func (g *generator) take(p int) Client {
	g.mu.Lock()
	idle := g.idle[p]
	if n := len(idle); n > 0 {
		c := idle[n-1]
		g.idle[p] = idle[:n-1]
		g.mu.Unlock()
		return c
	}
	g.mu.Unlock()
	g.clients.Add(1)
	return g.log.Client()
}

func (g *generator) give(p int, c Client) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.idle[p] = append(g.idle[p], c)
}
