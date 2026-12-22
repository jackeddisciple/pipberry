package providerlab

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// Params scale a run. Every suite takes its number of trials from Trials.
type Params struct {
	Trials  int `json:"trials"`
	Writers int `json:"writers"`
	// Ramp is the highest request rate PL-11 tries, per second. Zero skips it.
	Ramp int `json:"ramp_per_s"`
	// EndToEnd is how long PL-15 keeps breaking things. Zero skips it.
	EndToEnd time.Duration `json:"end_to_end_ns"`
	Seed     uint64        `json:"seed"`
}

func DefaultParams() Params {
	return Params{Trials: 1000, Writers: 8, Ramp: 1600, EndToEnd: time.Minute, Seed: 1}
}

func (p Params) Validate() error {
	switch {
	case p.Trials < 1 || p.Trials > 100_000:
		return fmt.Errorf("trials %d is not between 1 and 100000", p.Trials)
	case p.Writers < 2 || p.Writers > 64:
		return fmt.Errorf("a race needs 2 to 64 writers, not %d", p.Writers)
	case p.Ramp < 0 || p.Ramp > 10_000:
		return fmt.Errorf("ramp %d is not between 0 and 10000 requests per second", p.Ramp)
	case p.EndToEnd < 0 || p.EndToEnd > 10*time.Minute:
		return fmt.Errorf("the end to end suite runs for at most 10m, not %v", p.EndToEnd)
	}
	return nil
}

// part is one n-th of the trials, for suites that need fewer.
func (p Params) part(n int) int { return max(p.Trials/n, min(p.Trials, 5)) }

// Suite is one experiment.
type Suite struct {
	ID, Name string
	// Criterion says what passing means, for people.
	Criterion string
	// Project is what a run sends when nothing has to be sent again.
	Project func(Params) store.Usage
	// Skip gives the reason a target cannot run the suite, if any.
	Skip func(Target, Params) string
	run  func(*trial)
}

type Status string

const (
	Pass Status = "pass"
	Fail Status = "fail"
	// Recorded: the provider lacks something the log does not depend on.
	Recorded Status = "recorded"
	Skipped  Status = "skipped"
	// Inconclusive: too much went wrong around the experiment to judge it.
	// It is never a pass.
	Inconclusive Status = "inconclusive"
)

// Result is what one suite saw.
type Result struct {
	Suite      string            `json:"suite"`
	Name       string            `json:"name"`
	Status     Status            `json:"status"`
	Trials     uint64            `json:"trials"`
	Violations uint64            `json:"violations"`
	Messages   []string          `json:"messages,omitempty"`
	Counts     map[string]uint64 `json:"counts,omitempty"`
	Facts      map[string]string `json:"facts,omitempty"`
	Latency    map[string]Dist   `json:"latency_us,omitempty"`
	Projected  store.Usage       `json:"projected_requests"`
	Used       store.Usage       `json:"used_requests"`
	TookMs     int64             `json:"took_ms"`
}

const maxMessages = 10

// tooManyUnanswered is the share of trials, one in so many, that may lack
// an answer before a suite says nothing.
const tooManyUnanswered = 10

// Select picks suites by ID, in the order of the catalog. Nothing or "all"
// picks every one.
func Select(ids []string) ([]Suite, error) {
	all := Suites()
	if len(ids) == 0 || len(ids) == 1 && ids[0] == "all" {
		return all, nil
	}
	var out []Suite
	for _, s := range all {
		if slices.Contains(ids, s.ID) {
			out = append(out, s)
		}
	}
	for _, id := range ids {
		if !slices.ContainsFunc(all, func(s Suite) bool { return s.ID == id }) {
			return nil, fmt.Errorf("no suite %q: there are %s", id, strings.Join(IDs(all), ", "))
		}
	}
	return out, nil
}

func IDs(suites []Suite) []string {
	ids := make([]string, len(suites))
	for i, s := range suites {
		ids[i] = s.ID
	}
	return ids
}

// Project is what running the suites on tgt will send, retries aside.
func Project(tgt Target, p Params, suites []Suite) store.Usage {
	var sum store.Usage
	for _, s := range suites {
		if s.Skip == nil || s.Skip(tgt, p) == "" {
			sum = sum.Add(s.Project(p))
		}
	}
	return sum
}

// Run runs one suite under a prefix of its own and removes what it wrote.
func Run(ctx context.Context, tgt Target, p Params, s Suite, root string) Result {
	res := Result{Suite: s.ID, Name: s.Name}
	if s.Skip != nil {
		if why := s.Skip(tgt, p); why != "" {
			res.Status, res.Messages = Skipped, []string{why}
			return res
		}
	}
	res.Projected = s.Project(p)
	before, start := tgt.Meter.Usage(), time.Now()
	outer := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	t := &trial{ctx: ctx, cancel: cancel, tgt: tgt, p: p, prefix: strings.Trim(root+"/"+strings.ToLower(s.ID), "/"), res: &res, rand: rand.New(rand.NewPCG(p.Seed, uint64(len(s.ID))))}
	t.guard(func() { s.run(t) })
	res.TookMs = time.Since(start).Milliseconds()
	switch {
	case res.Violations > 0:
		res.Status = Fail
	case t.err != nil:
		res.Status = Inconclusive
		res.Messages = append(res.Messages, t.err.Error())
	case outer.Err() != nil:
		res.Status = Inconclusive
		res.Messages = append(res.Messages, context.Cause(outer).Error())
	case res.Status == "" && res.Counts["unanswered"]*tooManyUnanswered >= res.Trials:
		res.Status = Inconclusive
		res.Messages = append(res.Messages, fmt.Sprintf("%d requests unanswered next to %d trials", res.Counts["unanswered"], res.Trials))
	case res.Status == "":
		res.Status = Pass
	}
	res.Used = tgt.Meter.Usage().Sub(before)
	// Cleaning up survives an interrupt, or the objects would stay for good.
	clean, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer stop()
	if left, err := tgt.Clean(clean, t.prefix); err != nil || left > 0 {
		res.Messages = append(res.Messages, fmt.Sprintf("%d objects under %s were not removed: %v", left, t.prefix, err))
	}
	return res
}

// trial is a suite being run.
type trial struct {
	ctx    context.Context
	cancel context.CancelFunc
	tgt    Target
	p      Params
	prefix string
	rand   *rand.Rand

	mu  sync.Mutex
	res *Result
	err error
}

// abort ends a suite that cannot go on. It unwinds the calling goroutine,
// which guard or each started.
type abort struct{ err error }

func (t *trial) stop(format string, args ...any) { panic(abort{fmt.Errorf(format, args...)}) }

func (t *trial) guard(f func()) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		a, ok := p.(abort)
		if !ok {
			panic(p)
		}
		t.mu.Lock()
		if t.err == nil {
			t.err = a.err
		}
		t.mu.Unlock()
		t.cancel()
	}()
	f()
}

// each runs f for 0 to n-1, width at a time.
func (t *trial) each(n, width int, f func(i int)) {
	next := make(chan int)
	var wg sync.WaitGroup
	for range min(n, width) {
		wg.Go(func() {
			for i := range next {
				t.guard(func() { f(i) })
			}
		})
	}
	for i := range n {
		if t.ctx.Err() != nil {
			break
		}
		next <- i
	}
	close(next)
	wg.Wait()
	t.mu.Lock()
	err := t.err
	t.mu.Unlock()
	if err == nil {
		err = context.Cause(t.ctx)
	}
	if err != nil {
		panic(abort{err})
	}
}

func (t *trial) client(c ClientConfig) Client {
	c.Prefix = t.prefix
	s, err := t.tgt.Open(t.ctx, c)
	if err != nil {
		t.stop("opening a client: %v", err)
	}
	return s
}

func (t *trial) tried() {
	t.mu.Lock()
	t.res.Trials++
	t.mu.Unlock()
}

// violated records that the provider broke the suite's criterion.
func (t *trial) violated(format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.res.Violations++
	if len(t.res.Messages) < maxMessages {
		t.res.Messages = append(t.res.Messages, fmt.Sprintf(format, args...))
	}
}

func (t *trial) count(what string, n int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.res.Counts == nil {
		t.res.Counts = map[string]uint64{}
	}
	t.res.Counts[what] += uint64(n)
}

// alive ends an interrupted suite before its next request.
func (t *trial) alive() {
	if t.ctx.Err() != nil {
		panic(abort{context.Cause(t.ctx)})
	}
}

const (
	maxAttempts = 12
	firstWait   = 20 * time.Millisecond
	longestWait = 2 * time.Second
)

// pause waits before attempt n of a request, counted from 1.
func (t *trial) pause(n int) {
	if n < 2 {
		return
	}
	wait := min(firstWait<<(n-2), longestWait)
	select {
	case <-t.ctx.Done():
		panic(abort{context.Cause(t.ctx)})
	case <-time.After(wait/2 + rand.N(wait)):
	}
}

// settle sends the same request until its outcome decides something, and
// reports whether an earlier attempt may have been applied.
func (t *trial) settle(what string, send func() store.Result) (r store.Result, doubt bool) {
	t.alive()
	for n := 1; n <= maxAttempts; n++ {
		t.pause(n)
		r = send()
		switch {
		case r.Outcome == store.Exhausted:
			t.stop("the request budget ran out: %v", r.Err)
		case r.Outcome == store.Fatal:
			return r, doubt
		case !r.Outcome.Retryable():
			return r, doubt
		}
		t.count(r.Outcome.String(), 1)
		doubt = true
	}
	t.stop("%s is still undecided after %d attempts: %v", what, maxAttempts, r)
	return r, doubt
}

// put settles a write as the commit protocol does: a 412 after a doubt is
// decided by what the key holds. It returns ok or precondition_failed, or
// what else the provider insists on. Watchers see each attempt's outcome.
func (t *trial) put(s Client, req store.PutRequest, watch ...func(store.Result)) store.Result {
	r, doubt := t.settle("put "+req.Key, func() store.Result {
		r := s.Put(t.ctx, req)
		for _, w := range watch {
			w(r)
		}
		return r
	})
	if doubt && r.Outcome == store.PreconditionFailed {
		if got := t.get(s, req.Key); got.Outcome == store.OK && string(got.Body) == string(req.Body) {
			return store.Result{Outcome: store.OK, Status: 200, ETag: got.ETag}
		}
	}
	return r
}

func (t *trial) get(s Client, key string) store.Result {
	r, _ := t.settle("get "+key, func() store.Result { return s.Get(t.ctx, store.GetRequest{Key: key}) })
	if r.Outcome != store.OK && r.Outcome != store.NotFound {
		t.stop("get %s: %v", key, r)
	}
	return r
}

// mustPut is for writes that set a trial up.
func (t *trial) mustPut(s Client, req store.PutRequest) store.Result {
	r := t.put(s, req)
	if r.Outcome != store.OK {
		t.stop("put %s: %v", req.Key, r)
	}
	return r
}

// race starts n calls at once and waits for all of them.
func (t *trial) race(n int, call func(w int)) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range n {
		wg.Go(func() {
			<-start
			t.guard(func() { call(w) })
		})
	}
	close(start)
	wg.Wait()
	t.mu.Lock()
	err := t.err
	t.mu.Unlock()
	if err != nil {
		panic(abort{err})
	}
}

var errNoProxy = errors.New("no fault proxy")

func needsProxy(tgt Target, _ Params) string {
	if tgt.Faults == nil {
		return errNoProxy.Error()
	}
	return ""
}

func body(suite string, i, w int) []byte {
	return fmt.Appendf(nil, `{"suite":%q,"trial":%d,"writer":%d}`, suite, i, w)
}
