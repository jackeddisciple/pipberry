package storetest

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// T is the part of testing.T a case uses, so the suite also runs outside go test.
type T interface {
	Helper()
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
	Skipf(format string, args ...any)
	Context() context.Context
}

// Fixture is a fresh, empty namespace for one case.
type Fixture struct {
	Store store.Store
	// Settle lets lagging views catch up and race windows close. Nil for
	// stores that never lag.
	Settle func()
	// Degrade simulates quorum loss. Nil if the store cannot, and the
	// quorum-loss cases are skipped.
	Degrade func(on bool)
}

type Factory func(t T) Fixture

// MemoryFactory gives every case its own memory store on a manual clock.
func MemoryFactory(p memory.Profile, seed uint64) Factory {
	return func(T) Fixture {
		clock := env.NewManual(seed)
		s := memory.New(memory.Config{Profile: p, Clock: clock, Seed: seed})
		return Fixture{Store: s, Settle: func() { clock.Advance(s.ConvergeAfter()) }, Degrade: s.SetDegraded}
	}
}

type Capability string

const (
	Basic Capability = "basic"
	C1    Capability = "C1"
	C2    Capability = "C2"
	C3    Capability = "C3"
	C4    Capability = "C4"
	C5    Capability = "C5"
	C6    Capability = "C6"
	C7    Capability = "C7"
)

func Capabilities() []Capability { return []Capability{Basic, C1, C2, C3, C4, C5, C6, C7} }

type Case struct {
	Name string
	Cap  Capability
	Doc  string
	run  func(t T, fx Fixture, o options)
}

type options struct {
	writers, trials int
}

// Suite runs every case against stores made by New.
type Suite struct {
	New Factory
	// Writers is how many clients race in each trial (default 8).
	Writers int
	// Trials is how many races each race case runs (default 10).
	Trials int
}

func (s Suite) options() options {
	o := options{writers: s.Writers, trials: s.Trials}
	if o.writers < 2 {
		o.writers = 8
	}
	if o.trials < 1 {
		o.trials = 10
	}
	return o
}

// Run runs every case as a subtest.
func (s Suite) Run(t *testing.T) {
	o := s.options()
	for _, c := range Cases() {
		t.Run(c.Name, func(t *testing.T) { c.run(t, s.New(t), o) })
	}
}

// Check runs every case and reports instead of failing a test.
func (s Suite) Check(ctx context.Context) Report {
	return s.check(ctx, Cases())
}

func (s Suite) check(ctx context.Context, cases []Case) Report {
	o := s.options()
	var rep Report
	for _, c := range cases {
		rec := &recorder{ctx: ctx}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() {
				if p := recover(); p != nil {
					rec.Errorf("panic: %v", p)
				}
			}()
			c.run(rec, s.New(rec), o)
		}()
		<-done
		res := CaseResult{Name: c.Name, Cap: c.Cap, Status: Pass, Messages: rec.msgs, Elapsed: time.Since(start)}
		switch {
		case rec.failed:
			res.Status = Fail
		case rec.skipped:
			res.Status = Skip
		}
		rep.Results = append(rep.Results, res)
	}
	return rep
}

type Status string

const (
	Pass Status = "pass"
	Fail Status = "fail"
	Skip Status = "skip"
)

type CaseResult struct {
	Name     string
	Cap      Capability
	Status   Status
	Messages []string
	Elapsed  time.Duration
}

type Report struct {
	Results []CaseResult
}

func (r Report) Failed() []string {
	var names []string
	for _, c := range r.Results {
		if c.Status == Fail {
			names = append(names, c.Name)
		}
	}
	return names
}

func (r Report) Count(s Status) int {
	n := 0
	for _, c := range r.Results {
		if c.Status == s {
			n++
		}
	}
	return n
}

func (r Report) OK() bool { return r.Count(Fail) == 0 }

// recorder implements T without testing.T. Fatalf and Skipf end the case's
// goroutine with runtime.Goexit, as the testing package does.
type recorder struct {
	ctx     context.Context
	mu      sync.Mutex
	failed  bool
	skipped bool
	msgs    []string
}

func (r *recorder) Helper() {}

func (r *recorder) Logf(string, ...any) {}

func (r *recorder) Context() context.Context { return r.ctx }

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed = true
	r.msgs = append(r.msgs, strings.TrimSpace(fmt.Sprintf(format, args...)))
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

func (r *recorder) Skipf(format string, args ...any) {
	r.mu.Lock()
	r.skipped = true
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	runtime.Goexit()
}
