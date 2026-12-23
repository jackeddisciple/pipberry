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

// distant is a store at the far end of a slow link. With busy set it also
// takes that long over each PUT, one after another.
type distant struct {
	Client
	get, put time.Duration
	busy     *sync.Mutex
	each     time.Duration
}

func (d *distant) Get(ctx context.Context, req store.GetRequest) store.Result {
	time.Sleep(d.get)
	return d.Client.Get(ctx, req)
}

func (d *distant) Put(ctx context.Context, req store.PutRequest) store.Result {
	if d.busy != nil {
		d.busy.Lock()
		time.Sleep(d.each)
		d.busy.Unlock()
	}
	time.Sleep(d.put)
	return d.Client.Put(ctx, req)
}

func farAway(d distant) Target {
	tgt := Simulated(memory.S3Strong, 1)
	inner := tgt.Open
	tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
		s, err := inner(ctx, c)
		far := d
		far.Client = s
		return &far, err
	}
	return tgt
}

func TestDistanceIsNotTakenForAStoreThatFallsBehind(t *testing.T) {
	t.Parallel()
	r := runOn(t, farAway(distant{put: 600 * time.Millisecond}), Params{Trials: 1, Writers: 2, Ramp: 120}, "PL-11")["PL-11"]
	if r.Status != Pass || r.Trials != 3 || r.Facts["threshold"] != "none seen up to 120 PUT/s on one prefix" {
		t.Fatalf("%+v", r)
	}
}

func TestAStoreThatFallsBehindEndsTheRamp(t *testing.T) {
	t.Parallel()
	far := distant{put: 200 * time.Millisecond, busy: &sync.Mutex{}, each: 8 * time.Millisecond}
	r := runOn(t, farAway(far), Params{Trials: 1, Writers: 2, Ramp: 400}, "PL-11")["PL-11"]
	if r.Status != Pass || r.Trials != 3 || r.Counts["clean_per_s"] != 100 || !strings.HasPrefix(r.Facts["threshold"], "none seen: 200 PUT/s asked for") {
		t.Fatalf("%+v", r)
	}
}

func TestLateWritesAreHeldLongEnoughForADistantStore(t *testing.T) {
	t.Parallel()
	r := runOn(t, farAway(distant{get: 300 * time.Millisecond, put: 800 * time.Millisecond}), Params{Trials: 100, Writers: 2}, "PL-08")["PL-08"]
	if r.Status != Pass || r.Trials != 30 || r.Used != r.Projected {
		t.Fatalf("%+v", r)
	}
}

func TestLatencyIsKeptAsQuantiles(t *testing.T) {
	t.Parallel()
	r := runOn(t, Simulated(memory.S3Strong, 1), Params{Trials: 50, Writers: 2}, "PL-14")["PL-14"]
	for what, n := range map[string]int{"put_small": 25, "get_small": 25, "get_missing": 25, "list": 25, "put_if_match": 25, "put_large": 5, "get_large": 5} {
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
