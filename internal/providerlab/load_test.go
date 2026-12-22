package providerlab

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// limited refuses PUTs past a number per second.
type limited struct {
	Client
	perSecond int
	mu        *sync.Mutex
	recent    *[]time.Time
}

func (l *limited) Put(ctx context.Context, req store.PutRequest) store.Result {
	l.mu.Lock()
	now := time.Now()
	*l.recent = slices.DeleteFunc(*l.recent, func(at time.Time) bool { return now.Sub(at) > time.Second })
	full := len(*l.recent) >= l.perSecond
	if !full {
		*l.recent = append(*l.recent, now)
	}
	l.mu.Unlock()
	if full {
		return store.Result{Outcome: store.Throttled, Status: 503, Code: "SlowDown"}
	}
	return l.Client.Put(ctx, req)
}

func TestTheRampFindsAThreshold(t *testing.T) {
	t.Parallel()
	tgt := Simulated(memory.S3Strong, 1)
	inner, recent := tgt.Open, []time.Time{}
	var mu sync.Mutex
	tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
		s, err := inner(ctx, c)
		return &limited{Client: s, perSecond: 150, mu: &mu, recent: &recent}, err
	}
	r := runOn(t, tgt, Params{Trials: 1, Writers: 2, Ramp: 800}, "PL-11")["PL-11"]
	if r.Status != Pass || r.Counts["throttled_from_per_s"] != 200 || r.Counts["clean_per_s"] != 100 || r.Counts["sent"] != 350 {
		t.Fatalf("%+v", r)
	}
	if !strings.Contains(r.Facts["threshold"], "at 200 PUT/s") || !strings.Contains(r.Facts["retry"], "went through on attempt") {
		t.Fatalf("%v", r.Facts)
	}
}

func TestARampWithoutAThresholdSaysHowFarItWent(t *testing.T) {
	t.Parallel()
	tgt := Simulated(memory.S3Strong, 1)
	res := runOn(t, tgt, Params{Trials: 1, Writers: 2, Ramp: 120}, "PL-11")["PL-11"]
	if res.Status != Pass || res.Trials != 3 || res.Counts["throttled"] != 0 || res.Facts["threshold"] != "none seen up to 120 PUT/s on one prefix" || res.Used != res.Projected {
		t.Fatalf("%+v", res)
	}
}

func TestLatencyIsKeptAsQuantiles(t *testing.T) {
	t.Parallel()
	r := runOn(t, Simulated(memory.S3Strong, 1), Params{Trials: 50, Writers: 2}, "PL-14")["PL-14"]
	for what, n := range map[string]int{"put_small": 10, "get_small": 10, "get_missing": 10, "list": 10, "put_if_match": 10, "put_large": 5, "get_large": 5} {
		if d := r.Latency[what]; d.N != n || !slices.IsSorted(d.Us[:]) {
			t.Errorf("%s: %+v", what, d)
		}
	}
	var ms []time.Duration
	for i := range 1001 {
		ms = append(ms, time.Duration(i)*time.Millisecond)
	}
	rand.Shuffle(len(ms), func(i, j int) { ms[i], ms[j] = ms[j], ms[i] })
	d := distOf(ms)
	if d.At(0) != 0 || d.At(5000) != 500*time.Millisecond || d.At(9900) != 990*time.Millisecond || d.At(10000) != time.Second {
		t.Fatalf("%+v", d)
	}
}
