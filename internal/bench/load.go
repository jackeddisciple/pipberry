package bench

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
)

// Load is requests that arrive at random, as from many clients that know
// nothing of each other. None waits for the one before it, however slow the
// log is, and each is timed from when it was due.
type Load struct {
	Partitions int
	// Rate is requests a second, over all partitions.
	Rate float64
	// Seed decides when they arrive and where.
	Seed uint64
	// Behind is how many may be under way at once. What arrives then is
	// not sent and counts as failed, before it takes all memory there is.
	Behind int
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

// request is one arrival.
type request struct {
	n, partition int
	due          time.Time
}

// Tally is what became of the requests that were due in a window.
type Tally struct {
	Latency Histogram `json:"latency"`
	// Due counts the requests of the window, and Acked those of them that
	// were answered in the end.
	Due   uint64 `json:"due"`
	Acked uint64 `json:"acked"`
	// Done counts the answers that came in the window, whenever they were due.
	Done uint64 `json:"done"`
	// Failed counts errors by what they say.
	Failed map[string]uint64 `json:"failed,omitempty"`
	// Late is how far behind its schedule the generator itself fell at most.
	Late config.Duration `json:"late"`
}

const tooFarBehind = "not sent, the log is too far behind"

var errNoAnswer = errors.New("no answer")

// generator runs a load and tells windows apart.
type generator struct {
	load Load
	do   func(ctx context.Context, r request) error
	// from and until bound the window that counts, after since.
	since       time.Time
	from, until time.Duration
	// more, if set, says whether the load goes on after the window.
	more func() bool

	mu    sync.Mutex
	under int
	tally Tally
	wg    sync.WaitGroup
}

func newGenerator(l Load, from, until time.Duration, do func(context.Context, request) error) *generator {
	return &generator{load: l, do: do, from: from, until: until, tally: Tally{Failed: map[string]uint64{}}}
}

// run sends every request that is due before until, or for as long as more
// are needed, and waits for their answers. ctx cuts it short.
func (g *generator) run(ctx context.Context) Tally {
	ctx, giveUp := context.WithCancelCause(ctx)
	defer giveUp(nil)
	g.since = time.Now()
	timer := time.NewTimer(0)
	defer timer.Stop()
	next := g.load.arrivals()
	for i := 0; ; i++ {
		due, p := next.next()
		if due >= g.until && (g.more == nil || !g.more()) || !g.sleep(ctx, timer, due) {
			break
		}
		if !g.start(due) {
			continue
		}
		g.wg.Go(func() {
			err := g.do(ctx, request{i, p, g.since.Add(due)})
			if err != nil && ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			g.finish(due, time.Since(g.since), err)
		})
	}
	defer time.AfterFunc(longestGap, func() { giveUp(errNoAnswer) }).Stop()
	g.wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.tally
}

// sleep returns when due has come, and says no if ctx ended first.
func (g *generator) sleep(ctx context.Context, timer *time.Timer, due time.Duration) bool {
	for {
		wait := due - time.Since(g.since)
		if wait <= 0 {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.tally.Late = max(g.tally.Late, config.Duration(-wait))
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

func (g *generator) counts(due time.Duration) bool { return due >= g.from && due < g.until }

func (g *generator) start(due time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.counts(due) {
		g.tally.Due++
	}
	if g.load.Behind > 0 && g.under >= g.load.Behind {
		if g.counts(due) {
			g.tally.Failed[tooFarBehind]++
		}
		return false
	}
	g.under++
	return true
}

func (g *generator) finish(due, at time.Duration, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.under--
	if err == nil && g.counts(at) {
		g.tally.Done++
	}
	switch {
	case !g.counts(due):
	case err != nil:
		g.tally.Failed[err.Error()]++
	default:
		g.tally.Acked++
		g.tally.Latency.Record(at - due)
	}
}
