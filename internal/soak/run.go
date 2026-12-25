package soak

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/freeport"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// Runner has what a soak needs of the machine.
type Runner struct {
	// Program is pipberry, Verifier pipberry-verify and Proxy Toxiproxy.
	Program, Verifier, Proxy string
	// Config has the bucket of a cluster that does not exist yet. The agents
	// get Env, and the collector may have keys of its own.
	Config            config.Config
	Env, CollectorEnv []string
	// Store and Bucket are the same place, for a look at what is in it and for
	// the verifier.
	Store       store.Store
	Bucket      s3.Config
	Environment bench.Environment
	// Dir is where the processes have their configs and logs.
	Dir string
	Say func(format string, args ...any)
	// Save gets the result every now and then and at the end.
	Save func(*Result) error
}

type soak struct {
	Runner
	plan    Plan
	client  *pipberry.Client
	proxies *faultproxy.Server
	// procs are the agents and after them the collector, and links lead each
	// of them to the store.
	procs []*process
	links []*faultproxy.Proxy
	parts []*partition
	start time.Time

	// asking keeps a process from being replaced while its counters are read.
	asking sync.Mutex

	mu  sync.Mutex
	res *Result
	// begun is when each trouble so far did, and seen the counters of every
	// process when it was last asked.
	begun []time.Time
	seen  map[string]map[string]float64
	now   interval
	over  bool
}

// Run does what the plan says, or as much of it as there is until ctx ends.
// What it finds is in the result: an error means that it could not run.
func (r Runner) Run(ctx context.Context, p Plan) (*Result, error) {
	s := &soak{Runner: r, plan: p, seen: map[string]map[string]float64{}, res: &Result{
		Schema: Schema, Plan: p, Environment: r.Environment, Settings: r.Config.Settings("write", "read", "liveness", "checkpoint", "retention", "gc"),
		Totals: map[string]float64{}, Errors: map[string]int{},
	}}
	// Once it is asked to stop it still has to find out how it went.
	on := context.WithoutCancel(ctx)
	if err := s.boot(ctx); err != nil {
		return nil, errors.Join(err, s.halt())
	}
	s.start = time.Now()
	s.res.Started = s.start.UTC().Truncate(time.Second)
	s.now.reset(s.start)

	load, endLoad := context.WithCancel(on)
	reading, endReading := context.WithCancel(on)
	defer endLoad()
	defer endReading()
	var writers, readers, rest sync.WaitGroup
	for _, st := range p.Streams {
		for n := range st.Partitions {
			part := newPartition(st, n, s.found)
			s.parts = append(s.parts, part)
			for w := range st.Writers {
				writers.Go(func() { s.write(load, part, w) })
			}
			readers.Go(func() { s.follow(reading, part) })
		}
	}
	rest.Go(func() { s.trouble(load) })
	rest.Go(func() { s.startOver(load) })
	rest.Go(func() { s.watch(load) })
	select {
	case <-ctx.Done():
	case <-time.After(p.Duration.D()):
	}
	endLoad()
	s.note(func(r *Result) { r.Ran = config.Duration(time.Since(s.start).Round(time.Second)) })
	rest.Wait()
	writers.Wait()
	s.look(on)
	s.sample(on)
	// What the last readers get has to come from the bucket alone.
	if err := s.blackout(on); err != nil {
		s.found("after all agents died at once: %v", err)
	}
	s.reckon(on)
	endReading()
	readers.Wait()
	if err := s.halt(); err != nil {
		s.found("%v", err)
	}
	s.audit(on)
	for _, p := range s.parts {
		s.res.Landed += p.landed
	}
	return s.res, s.Save(s.res)
}

func (s *soak) note(f func(*Result)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s.res)
}

// enough is how many findings a result has room for. It counts all of them.
const enough = 100

func (s *soak) found(format string, args ...any) {
	what := fmt.Sprintf(format, args...)
	s.Say("found: %s", what)
	s.note(func(r *Result) {
		if r.Found++; len(r.Findings) < enough {
			r.Findings = append(r.Findings, what)
		}
	})
}

const (
	patience = time.Minute
	settling = 15 * time.Second
)

// boot starts everything and returns once every agent knows the others.
func (s *soak) boot(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	upstream, err := faultproxy.UpstreamOf(s.Config.Storage.Endpoint)
	if err != nil {
		return err
	}
	if s.proxies, err = faultproxy.Start(ctx, s.Proxy); err != nil {
		return err
	}
	if err := os.MkdirAll(s.Dir, 0o750); err != nil {
		return err
	}
	for i := range s.plan.Agents + 1 {
		p, link, err := s.process(ctx, i, upstream)
		if err != nil {
			return err
		}
		s.procs, s.links = append(s.procs, p), append(s.links, link)
	}
	var urls []string
	for _, p := range s.procs[:s.plan.Agents] {
		if err := p.start(ctx); err != nil {
			return fmt.Errorf("%w\n%s", err, p.tail())
		}
		urls = append(urls, p.url)
	}
	if s.client, err = pipberry.Dial(ctx, urls[0], pipberry.WithEndpoints(urls[1:]...)); err != nil {
		return err
	}
	for known := 0; known < s.plan.Agents; {
		all, err := s.client.Agents(ctx)
		known = 0
		for _, a := range all {
			if a.State == "live" {
				known++
			}
		}
		if !sleep(ctx, 50*time.Millisecond) {
			return fmt.Errorf("%d of %d agents know each other: %w", known, s.plan.Agents, cmp.Or(err, ctx.Err()))
		}
	}
	for _, st := range s.plan.Streams {
		spec := pipberry.TopicSpec{Partitions: uint32(st.Partitions), CGSize: uint32(st.CGSize), RetentionMs: s.plan.Retention.D().Milliseconds()}
		if _, _, err := s.client.CreateTopic(ctx, st.Topic, spec); err != nil {
			return fmt.Errorf("topic %s: %w", st.Topic, err)
		}
	}
	// It has nothing to do before there is a cluster.
	return s.procs[s.plan.Agents].start(ctx)
}

func (s *soak) process(ctx context.Context, i int, upstream string) (*process, *faultproxy.Proxy, error) {
	name := collector
	if i < s.plan.Agents {
		name = agentName(i)
	}
	link, err := s.proxies.Proxy(ctx, name, upstream)
	if err != nil {
		return nil, nil, err
	}
	port, err := freeport.Get()
	if err != nil {
		return nil, nil, err
	}
	cfg, addr, file := s.Config, "127.0.0.1:"+port, filepath.Join(s.Dir, name+".yaml")
	cfg.Storage.Endpoint = "http://" + link.Addr
	cfg.Server.AgentID, cfg.Server.Listen = name, addr
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, nil, err
	}
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		return nil, nil, err
	}
	p := &process{name: name, url: "http://" + addr, program: s.Program, env: s.Env, logs: s.Dir, args: []string{"server", "start", "--config", file}}
	if name == collector {
		p.env = slices.Concat(s.Env, s.CollectorEnv)
		p.args = []string{"gc", "run", "--config", file, "--every", s.plan.Collect.D().String(), "--listen", addr}
	}
	p.died = func(why string) {
		s.found("%s", why)
		time.Sleep(time.Second)
		s.mu.Lock()
		over := s.over
		s.mu.Unlock()
		if !over {
			if err := s.again(p); err != nil {
				s.found("%v", err)
			}
		}
	}
	return p, link, nil
}

// again starts a process that was up before.
func (s *soak) again(p *process) error {
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	s.asking.Lock()
	s.mu.Lock()
	delete(s.seen, p.name)
	s.mu.Unlock()
	s.asking.Unlock()
	return p.start(ctx)
}

func (s *soak) halt() error {
	s.mu.Lock()
	s.over = true
	s.mu.Unlock()
	errs := make([]error, len(s.procs))
	var wg sync.WaitGroup
	for i, p := range s.procs {
		wg.Go(func() { errs[i] = p.end(syscall.SIGTERM, s.leaving()) })
	}
	wg.Wait()
	if s.proxies != nil {
		s.proxies.Close()
	}
	return errors.Join(errs...)
}

// leaving is how long an agent may take to settle what it accepted.
func (s *soak) leaving() time.Duration { return s.Config.Storage.CommitDeadline.D() + settling }

// trouble causes what is planned, one thing after another.
func (s *soak) trouble(ctx context.Context) {
	r := s.dice("trouble")
	for _, t := range s.plan.Troubles() {
		if !sleep(ctx, time.Until(s.start.Add(t.At.D()))) {
			return
		}
		s.mu.Lock()
		s.begun, s.res.Troubles = append(s.begun, time.Now()), append(s.res.Troubles, t)
		s.mu.Unlock()
		if err := s.cause(ctx, t, r); err != nil {
			s.found("%s of %s: %v", t.Kind, t.Who, err)
		}
	}
}

func (s *soak) cause(ctx context.Context, t Trouble, r *rand.Rand) error {
	lease := s.plan.Lease.D()
	var f faultproxy.Fault
	switch t.Kind {
	case Kill:
		p := s.procs[s.named(t.Who)]
		s.ask(ctx, p)
		if err := p.end(syscall.SIGKILL, settling); err != nil {
			return err
		}
		sleep(ctx, t.For.D())
		return s.again(p)
	case Rolling:
		for i, p := range s.procs {
			if i == witness {
				continue
			}
			s.ask(ctx, p)
			if err := errors.Join(p.end(syscall.SIGTERM, s.leaving()), s.again(p)); err != nil {
				return err
			}
		}
		return nil
	case Lose:
		f.LoseReplies = true
	case Slow:
		f.Slow = lease / 30
	case Hold:
		// They get there once their agent has given up and may own nothing.
		f.Hold = 3 * lease / 2
	case Cut, Gone:
		f.Silent = true
	}
	links := s.links
	if t.Who != everyone {
		links = links[s.named(t.Who):][:1]
	}
	set := func(f faultproxy.Fault) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settling)
		defer cancel()
		var errs []error
		for _, l := range links {
			errs = append(errs, l.Set(ctx, f))
		}
		return errors.Join(errs...)
	}
	// Without any reply an agent gets no segment in, and never to the commit
	// after it. So replies are lost a moment at a time.
	on, off := t.For.D(), time.Duration(0)
	var errs []error
	for until := time.Now().Add(t.For.D()); time.Now().Before(until) && ctx.Err() == nil; sleep(ctx, off) {
		if t.Kind == Lose {
			on, off = 20*time.Millisecond+r.N(100*time.Millisecond), 20*time.Millisecond+r.N(300*time.Millisecond)
		}
		errs = append(errs, set(f))
		sleep(ctx, on)
		errs = append(errs, set(faultproxy.Fault{}))
	}
	return errors.Join(errs...)
}

// blackout kills all agents at once and starts them again.
func (s *soak) blackout(ctx context.Context) error {
	agents := s.procs[:s.plan.Agents]
	errs := make([]error, 2*len(agents))
	for _, p := range agents {
		s.ask(ctx, p)
	}
	for _, step := range []func(int, *process){
		func(i int, p *process) { errs[i] = p.end(syscall.SIGKILL, settling) },
		func(i int, p *process) { errs[len(agents)+i] = s.again(p) },
	} {
		var wg sync.WaitGroup
		for i, p := range agents {
			wg.Go(func() { step(i, p) })
		}
		wg.Wait()
	}
	return errors.Join(errs...)
}

func (s *soak) named(who string) int {
	return slices.IndexFunc(s.procs, func(p *process) bool { return p.name == who })
}

// ask reads the metrics of a process, and adds what happened since the last
// time to the totals. It says nothing of one that does not answer.
func (s *soak) ask(ctx context.Context, p *process) (Usage, bool) {
	s.asking.Lock()
	defer s.asking.Unlock()
	ctx, cancel := context.WithTimeout(ctx, settling)
	defer cancel()
	all, err := bench.Scrape(ctx, p.url)
	if err != nil {
		return Usage{}, false
	}
	u := Usage{Resident: p.resident()}
	counters := map[string]float64{}
	for _, m := range all {
		switch m.Name {
		case "go_heap_live_bytes":
			u.Heap = uint64(m.Value)
		case "go_memory_bytes":
			u.Memory = uint64(m.Value)
		case "go_goroutines":
			u.Goroutines = uint64(m.Value)
		default:
			if name := counted(m); name != "" {
				counters[name] += m.Value
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.seen[p.name]
	for name, v := range counters {
		s.res.Totals[name] += v - before[name]
	}
	s.seen[p.name] = counters
	return u, true
}

// counted is the total a counter goes into, if any.
func counted(m metrics.Sample) string {
	l := m.Labels
	switch m.Name {
	case "pipberry_commit_outcomes_total":
		return "commits " + l["outcome"]
	case "pipberry_takeovers_total":
		return "groups got by " + l["reason"]
	case "pipberry_stepdowns_total":
		return "groups left as " + l["reason"]
	case "pipberry_alerts_total":
		return "alerts " + l["code"]
	case "pipberry_store_requests_total":
		if l["outcome"] == store.Ambiguous.String() {
			return "requests unclear"
		}
		return "requests " + l["op"]
	case "pipberry_gc_deleted_objects_total":
		return "deleted " + l["class"]
	}
	return ""
}

// reckon has everybody read to the end and compares.
func (s *soak) reckon(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 10*patience)
	defer cancel()
	var wg sync.WaitGroup
	for _, p := range s.parts {
		wg.Go(func() {
			end, err := s.reread(ctx, p)
			if err != nil {
				s.found("%s/%d cannot be read to the end: %v", p.Topic, p.number, err)
				return
			}
			for late := time.Now().Add(patience); p.at() < end && time.Now().Before(late); {
				sleep(ctx, 20*time.Millisecond)
			}
			p.finish(max(end, p.at()))
		})
	}
	wg.Wait()
}

func (s *soak) audit(ctx context.Context) {
	r, err := audit.Local(ctx, s.Verifier, s.Bucket, "--deep")
	if err != nil {
		s.found("the verifier: %v", err)
		return
	}
	a := &Audit{
		Complete: r.Complete, Reason: r.Reason, Took: config.Duration(time.Duration(r.TookMs) * time.Millisecond),
		Groups: r.Summary.Groups, Commits: r.Summary.Records, Checkpoints: r.Summary.Checkpoints, Segments: r.Summary.Segments, Consumers: r.Summary.Consumers,
	}
	bad := r.Bad()
	for _, f := range bad[:min(len(bad), enough)] {
		a.Findings = append(a.Findings, f.String())
	}
	a.Found = len(bad)
	s.note(func(r *Result) { r.Audit = a })
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// kindOf is what a key in the bucket is for.
func kindOf(key string) string {
	switch top, _, _ := strings.Cut(key, "/"); {
	case top == "cg" && strings.Contains(key, "/log/"):
		return "commits"
	case top == "seg":
		return "segments"
	case top == "groups":
		return "offsets"
	}
	return "other"
}
