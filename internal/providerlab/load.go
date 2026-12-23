package providerlab

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	rampFrom = 50
	stepFor  = time.Second
	// A step counts as throttled from this share of refusals, in percent,
	// and as out of reach below this share of the wanted rate.
	throttledAt = 5
	reachedAt   = 70
	// rampers bounds the requests in flight.
	rampers = 256
)

func rampSteps(top int) []int {
	var out []int
	for r := rampFrom; r < top; r *= 2 {
		out = append(out, r)
	}
	return append(out, top)
}

// The rate doubles until the store pushes back, or until the store or this
// machine cannot keep up.
var throttling = Suite{
	ID: "PL-11", Name: "throttling", Criterion: "thresholds and retry behavior recorded",
	Project: func(p Params) store.Usage {
		n := 0
		for _, r := range rampSteps(p.Ramp) {
			n += r
		}
		return store.Usage{Put: uint64(n)}
	},
	Skip: func(_ Target, p Params) string {
		if p.Ramp == 0 {
			return "no request rate to ramp up to"
		}
		return ""
	},
	run: func(t *trial) {
		s := t.client(ClientConfig{})
		t.fact("threshold", "none seen up to %d PUT/s on one prefix", t.p.Ramp)
		for _, rate := range rampSteps(t.p.Ramp) {
			st := t.step(s, rate)
			t.tried()
			t.count("sent", rate)
			t.count("throttled", st.throttled)
			if st.throttled*100 >= rate*throttledAt {
				t.fact("threshold", "%d%% of requests refused at %d PUT/s on one prefix", st.throttled*100/rate, rate)
				t.set("throttled_from_per_s", rate)
				t.retryThrottled(s, st.refused)
				return
			}
			if st.reached*100 < rate*reachedAt {
				t.fact("threshold", "none seen: %d PUT/s asked for, %d reached", rate, st.reached)
				return
			}
			t.set("clean_per_s", rate)
		}
	},
}

func (t *trial) set(what string, n int) {
	t.count(what, 0)
	t.mu.Lock()
	t.res.Counts[what] = uint64(n)
	t.mu.Unlock()
}

type step struct {
	throttled, reached int
	refused            store.PutRequest
}

// step sends rate requests spread over a second, however long the ones
// before take.
func (t *trial) step(s Client, rate int) step {
	var st step
	var throttled atomic.Int64
	var mu sync.Mutex
	var answered []time.Duration
	free := make(chan struct{}, rampers)
	var wg sync.WaitGroup
	// An interrupt unwinds from the sleep below, and not past the senders.
	defer wg.Wait()
	start := time.Now()
	for i := range rate {
		t.sleep(time.Until(start.Add(stepFor * time.Duration(i) / time.Duration(rate))))
		free <- struct{}{}
		wg.Go(func() {
			defer func() { <-free }()
			t.guard(func() {
				req := store.PutRequest{Key: fmt.Sprintf("ramp/%05d/%05d.json", rate, i), Body: body("PL-11", rate, i)}
				r := s.Put(t.ctx, req)
				mu.Lock()
				answered = append(answered, time.Since(start))
				mu.Unlock()
				switch r.Outcome {
				case store.OK:
				case store.Throttled:
					throttled.Add(1)
					mu.Lock()
					st.refused = req
					mu.Unlock()
				case store.Exhausted, store.Fatal:
					t.stop("put at %d/s: %v", rate, r)
				default:
					t.count(r.Outcome.String(), 1)
				}
			})
		})
	}
	wg.Wait()
	t.mu.Lock()
	err := t.err
	t.mu.Unlock()
	if err != nil {
		panic(abort{err})
	}
	st.throttled = int(throttled.Load())
	st.reached = pace(answered)
	return st
}

// pace is the rate at which answers came in, from the middle four fifths of
// them: how far away the store is and a few stragglers do not slow it down.
func pace(answered []time.Duration) int {
	slices.Sort(answered)
	n := len(answered)
	from, to := n/10, n-1-n/10
	if from >= to {
		return n
	}
	share := float64(to-from) / float64(n)
	spread := (answered[to] - answered[from]).Seconds()
	return int(float64(to-from) / max(spread, share*stepFor.Seconds()))
}

func (t *trial) retryThrottled(s Client, req store.PutRequest) {
	attempts, start := 0, time.Now()
	r := t.put(s, req, func(store.Result) { attempts++ })
	t.fact("retry", "the same PUT went through on attempt %d after %v: %v", attempts, time.Since(start).Round(time.Millisecond), r.Outcome)
}

const (
	smallBytes = 1 << 10
	largeBytes = 1 << 20
)

var latency = Suite{
	ID: "PL-14", Name: "latency distributions", Criterion: "distributions exported to the simulator",
	Project: func(p Params) store.Usage {
		n, l := uint64(p.part(2)), uint64(p.part(20))
		return store.Usage{Put: 2*n + l, Get: 2*n + l + 1, List: n}
	},
	run: func(t *trial) {
		s := t.client(ClientConfig{})
		samples := map[string][]time.Duration{}
		timed := func(what string, want store.Outcome, call func() store.Result) store.Result {
			t.alive()
			start := time.Now()
			r := call()
			took := time.Since(start)
			switch {
			case r.Outcome == want:
				samples[what] = append(samples[what], took)
				t.tried()
			case r.Outcome.Retryable():
				t.count("unanswered", 1)
			default:
				t.stop("%s: %v", what, r)
			}
			return r
		}
		pad := func(i, n int) []byte { return append(body("PL-14", i, 0), make([]byte, n)...)[:n] }
		put := func(key string, b []byte, c store.Condition) func() store.Result {
			return func() store.Result { return s.Put(t.ctx, store.PutRequest{Key: key, Body: b, Cond: c}) }
		}
		get := func(key string) func() store.Result {
			return func() store.Result { return s.Get(t.ctx, store.GetRequest{Key: key}) }
		}
		t.warm(s)
		for i := range t.p.part(2) {
			key := fmt.Sprintf("timed/%05d.json", i)
			made := timed("put_small", store.OK, put(key, pad(i, smallBytes), store.IfAbsent()))
			timed("get_small", store.OK, get(key))
			timed("get_missing", store.NotFound, get(fmt.Sprintf("timed/%05d.json", i+1)))
			timed("list", store.OK, func() store.Result { return s.List(t.ctx, store.ListRequest{Prefix: "timed/", Max: 100}) })
			if made.Outcome == store.OK {
				timed("put_if_match", store.OK, put(key, pad(i+1, smallBytes), store.IfMatch(made.ETag)))
			}
		}
		for i := range t.p.part(20) {
			key := fmt.Sprintf("large/%05d.bin", i)
			timed("put_large", store.OK, put(key, pad(i, largeBytes), store.IfAbsent()))
			timed("get_large", store.OK, get(key))
		}
		t.res.Latency = map[string]Dist{}
		for what, d := range samples {
			t.res.Latency[what] = distOf(d)
		}
	},
}

func distOf(samples []time.Duration) Dist {
	s := slices.Sorted(slices.Values(samples))
	d := Dist{N: len(s)}
	for i, q := range Quantiles {
		d.Us[i] = uint64(s[(len(s)-1)*q/10000].Microseconds())
	}
	return d
}
