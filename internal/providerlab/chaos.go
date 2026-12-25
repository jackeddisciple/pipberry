package providerlab

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

const (
	chaosAgents     = 3
	chaosPartitions = 3
	chaosTopic      = "chaos"
	chaosLease      = 4 * time.Second
	// recovery is how long the log may take to accept writes again once
	// every fault is over.
	recovery = time.Minute
)

// What a second of chaos may take at most, the verifier's reads included.
const (
	chaosPuts  = 30
	chaosGets  = 70
	chaosLists = 4
)

var endToEnd = Suite{
	ID: "PL-15", Name: "end to end protocol", Criterion: "no acknowledged record lost, moved or doubled, and zero verifier errors",
	Project: func(p Params) store.Usage {
		// Starting, recovering and the last read are not free either.
		n := uint64(p.EndToEnd.Seconds()) + 20
		// Readers of a restarted agent go through the whole chain again, so
		// a run twice as long has twice the restarts over twice the chain:
		// one restart in 5 s, and up to 2.5 commits a second.
		replays := n * n / 4
		return store.Usage{Put: chaosPuts * n, Get: chaosGets*n + replays, List: chaosLists * n}
	},
	Skip: func(tgt Target, p Params) string {
		switch {
		case p.EndToEnd == 0:
			return "no time given to break things"
		case tgt.Verifier == "" || tgt.Audit == nil:
			return "no verifier to check the log with"
		}
		return needsProxy(tgt, p)
	},
	run: (*trial).endToEnd,
}

func (t *trial) endToEnd() {
	defer t.heal()
	c := &cluster{t: t}
	defer c.close()
	c.boot()

	h := newHistory()
	done := make(chan struct{})
	var writers, tails sync.WaitGroup
	// Whatever ends this suite, nothing it started may outlive it.
	defer func() { t.cancel(); writers.Wait(); tails.Wait() }()
	for w := range t.p.Writers {
		writers.Go(func() { t.guard(func() { c.write(h, w, done) }) })
	}
	following, stopTails := context.WithCancel(t.ctx)
	defer stopTails()
	for p := range uint32(chaosPartitions) {
		tails.Go(func() { t.guard(func() { c.follow(following, h, p) }) })
	}

	t.guard(c.breakThings)
	t.heal()
	c.reviveAll()
	close(done)
	writers.Wait()
	stopTails()
	tails.Wait()
	c.sound()

	c.readBack(h)
	h.judge(t)
	c.close()
	t.audit()
}

// audit has the verifier look at what the agents left behind.
func (t *trial) audit() {
	r, err := t.tgt.Audit(t.ctx, t.tgt.Verifier, t.prefix)
	if err != nil {
		t.stop("the verifier: %v", err)
	}
	if !r.Complete {
		t.stop("the verifier did not finish: %s", r.Reason)
	}
	t.count("verifier_errors", len(r.Bad()))
	t.count("verified_commits", int(r.Summary.Records))
	t.count("verified_segments", int(r.Summary.Segments))
	for _, f := range r.Bad() {
		t.violated("verifier: %v", f)
	}
}

// cluster is a few agents in this process, each with a store client and an
// API of its own.
type cluster struct {
	t     *trial
	nodes [chaosAgents]*node

	mu  sync.Mutex
	bad error
}

type node struct {
	id, addr string
	known    bool
	leash    *leash
	agent    *server.Agent
	http     *http.Server
	// back is when a dead node returns.
	back time.Time
}

func (n *node) up() bool { return n.agent != nil }

func (c *cluster) boot() {
	for i := range c.nodes {
		c.nodes[i] = &node{id: fmt.Sprintf("lab-%c", 'a'+i), addr: "127.0.0.1:0"}
		c.start(c.nodes[i])
	}
	if _, _, err := c.dial(0).CreateTopic(c.t.ctx, chaosTopic, pipberry.TopicSpec{Partitions: chaosPartitions}); err != nil {
		c.t.stop("creating the topic: %v", err)
	}
}

func (c *cluster) start(n *node) {
	t := c.t
	l, err := net.Listen("tcp", n.addr)
	if err != nil {
		t.stop("starting %s: %v", n.id, err)
	}
	if !n.known {
		n.addr, n.known = l.Addr().String(), true
	}
	n.leash = &leash{Store: t.client(ClientConfig{Faulty: true, Timeout: 2 * time.Second}), c: c, cut: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.ctx, recovery)
	defer cancel()
	a, err := server.StartAgent(ctx, server.AgentConfig{
		Cluster: "lab", Agent: n.id, Store: n.leash, Version: "lab",
		Writer: writer.Config{
			MaxBatchDelay: 250 * time.Millisecond, CommitDeadline: 10 * time.Second, RecheckMax: 2 * time.Second,
			IdleProbe: 2 * time.Second, CheckpointEvery: 64, HintEvery: 64, HintInterval: 10 * time.Second,
		},
		Reader:   reader.Config{RefreshInterval: 500 * time.Millisecond},
		Liveness: &liveness.Config{Endpoint: "http://" + n.addr, Heartbeat: time.Second, Listing: 2 * time.Second, Lease: chaosLease, MinDwell: 5 * time.Second},
	})
	if err != nil {
		_ = l.Close()
		t.stop("starting %s: %v", n.id, err)
	}
	n.agent, n.http = a, server.NewHTTPServer("", server.NewHandler(a, server.HTTPConfig{}), nil, slog.New(slog.DiscardHandler))
	go func() { _ = n.http.Serve(l) }()
}

// kill takes an agent away as a crash would: from one moment to the next
// it reaches neither the store nor its clients, and hands nothing over.
func (c *cluster) kill(n *node) {
	close(n.leash.cut)
	c.end(n)
}

func (c *cluster) end(n *node) {
	_ = n.http.Close()
	n.agent.Close()
	n.agent = nil
}

func (c *cluster) close() {
	for _, n := range c.nodes {
		if n != nil && n.up() {
			c.end(n)
		}
	}
}

func (c *cluster) revive(due func(*node) bool) {
	for _, n := range c.nodes {
		if !n.up() && due(n) {
			c.start(n)
		}
	}
}

func (c *cluster) reviveAll() { c.revive(func(*node) bool { return true }) }

// spoiled notes an answer after which the run says nothing about the log.
func (c *cluster) spoiled(r store.Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bad == nil {
		c.bad = errors.New(r.String())
	}
}

func (c *cluster) sound() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bad != nil {
		c.t.stop("an agent was refused by the store: %v", c.bad)
	}
	c.t.mu.Lock()
	err := c.t.err
	c.t.mu.Unlock()
	if err != nil {
		panic(abort{err})
	}
}

// act is one thing to go wrong.
type act struct {
	name  string
	fault faultproxy.Fault
	kill  int
	leave bool
	lasts time.Duration
}

// Every pass through the deck deals each card once, in another order.
var deck = []act{
	{name: "lost_replies", fault: faultproxy.Fault{LoseReplies: true}, lasts: time.Second},
	{name: "lost_replies_and_a_kill", fault: faultproxy.Fault{LoseReplies: true}, kill: 1, lasts: 500 * time.Millisecond},
	{name: "held_requests", fault: faultproxy.Fault{Hold: 2500 * time.Millisecond}, lasts: 3 * time.Second},
	{name: "held_requests_and_a_kill", fault: faultproxy.Fault{Hold: 700 * time.Millisecond}, kill: 1, lasts: 500 * time.Millisecond},
	{name: "slow_replies", fault: faultproxy.Fault{Slow: 400 * time.Millisecond}, lasts: 2 * time.Second},
	{name: "silence", fault: faultproxy.Fault{Silent: true}, lasts: 2500 * time.Millisecond},
	{name: "kill", kill: 1, lasts: 200 * time.Millisecond},
	{name: "two_kills", kill: 2, lasts: 200 * time.Millisecond},
	{name: "graceful_restart", leave: true, lasts: 200 * time.Millisecond},
}

func (c *cluster) breakThings() {
	t := c.t
	until := time.Now().Add(t.p.EndToEnd)
	for {
		for _, i := range t.rand.Perm(len(deck)) {
			t.sleep(min(time.Duration(500+t.rand.IntN(1000))*time.Millisecond, time.Until(until)))
			c.revive(func(n *node) bool { return time.Now().After(n.back) })
			if !time.Now().Before(until) {
				return
			}
			c.play(deck[i])
			t.tried()
			t.count(deck[i].name, 1)
		}
	}
}

func (c *cluster) play(a act) {
	t := c.t
	t.fault(a.fault)
	if a.leave || a.kill > 0 {
		// Let the fault catch requests of the agent that goes.
		t.sleep(100 * time.Millisecond)
	}
	order := t.rand.Perm(chaosAgents)
	for _, i := range order[:max(a.kill, map[bool]int{true: 1}[a.leave])] {
		n := c.nodes[i]
		if !n.up() {
			continue
		}
		if a.leave {
			ctx, cancel := context.WithTimeout(t.ctx, 5*time.Second)
			_ = n.agent.Leave(ctx)
			cancel()
			c.end(n)
		} else {
			c.kill(n)
			t.count("kills", 1)
		}
		// Half come back before anyone misses them, half after others had
		// to take over.
		n.back = time.Now().Add(time.Duration(t.rand.IntN(1000)) * time.Millisecond)
		if t.rand.IntN(2) == 0 {
			n.back = n.back.Add(chaosLease + 2*time.Second)
		}
	}
	t.sleep(a.lasts)
	t.fault(faultproxy.Fault{})
}

func (c *cluster) dial(first int) *pipberry.Client {
	var urls []string
	for i := range c.nodes {
		urls = append(urls, "http://"+c.nodes[(first+i)%chaosAgents].addr)
	}
	s, err := pipberry.Dial(c.t.ctx, urls[0], pipberry.WithEndpoints(urls[1:]...), pipberry.WithAttemptTimeout(4*time.Second), pipberry.WithRetryBackoff(50*time.Millisecond, 500*time.Millisecond))
	if err != nil {
		c.t.stop("%v", err)
	}
	return s
}

// write keeps one partition busy until done, and then until one more
// record went through.
func (c *cluster) write(h *history, w int, done <-chan struct{}) {
	t := c.t
	partition := uint32(w % chaosPartitions)
	client := c.dial(w % chaosAgents)
	var p *pipberry.Producer
	drop := func() {
		if p != nil {
			now, cancel := context.WithCancel(t.ctx)
			cancel()
			_ = p.Close(now)
			p = nil
		}
	}
	defer drop()
	var healed time.Time
	for n := 0; ; n++ {
		if healed.IsZero() {
			select {
			case <-done:
				healed = time.Now()
			default:
			}
		}
		if p == nil {
			p = client.Producer(chaosTopic, pipberry.ProducerOptions{RetryTimeout: recovery / 2})
		}
		err := c.burst(h, p, partition, fmt.Sprintf("writer %d round %d", w, n))
		switch {
		case t.ctx.Err() != nil || err == nil && !healed.IsZero():
			return
		case err != nil:
			// The sequence is lost, and with it the producer.
			t.count("unknown_results", 1)
			drop()
		}
		if !healed.IsZero() && time.Since(healed) > recovery {
			t.violated("partition %d took no write for %v after the last fault: %v", partition, recovery, err)
			return
		}
		t.sleep(100 * time.Millisecond)
	}
}

// burst sends a few records at once and waits for all of them.
func (c *cluster) burst(h *history, p *pipberry.Producer, partition uint32, round string) error {
	var values [5]string
	var sent [len(values)]*pipberry.Result
	for i := range sent {
		values[i] = fmt.Sprintf("%s record %d", round, i)
		h.sending(partition, values[i])
		sent[i] = p.SendTo(c.t.ctx, partition, pipberry.Record{Value: []byte(values[i])})
	}
	var first error
	for i, r := range sent {
		offset, err := r.Wait(c.t.ctx)
		if err == nil {
			h.acked(partition, offset, values[i])
		} else if first == nil {
			first = err
		}
	}
	return first
}

// follow reads a partition while everything breaks.
func (c *cluster) follow(ctx context.Context, h *history, partition uint32) {
	client := c.dial(int(partition) % chaosAgents)
	cons := client.Consumer(chaosTopic, partition, pipberry.MaxWait(time.Second))
	for cons.Next(ctx) {
		r := cons.Record()
		h.followed(partition, r.Offset, string(r.Value))
	}
	if err := cons.Err(); err != nil && ctx.Err() == nil {
		c.t.violated("following partition %d: %v", partition, err)
	}
}

func (c *cluster) readBack(h *history) {
	ctx, cancel := context.WithTimeout(c.t.ctx, recovery)
	defer cancel()
	client := c.dial(0)
	for p := range uint32(chaosPartitions) {
		cons := client.Consumer(chaosTopic, p, pipberry.FromBeginning(), pipberry.StopAtEnd(), pipberry.Fresh())
		for cons.Next(ctx) {
			h.stored(p, cons.Record().Offset, string(cons.Record().Value))
		}
		if err := cons.Err(); err != nil {
			c.t.stop("reading partition %d back: %v", p, err)
		}
	}
}

// leash is the store of one agent until the agent dies.
type leash struct {
	store.Store
	c   *cluster
	cut chan struct{}
}

func (l *leash) do(ctx context.Context, call func(context.Context) store.Result) store.Result {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan store.Result, 1)
	select {
	case <-l.cut:
	default:
		go func() { got <- call(ctx) }()
	}
	select {
	case r := <-got:
		switch r.Outcome {
		case store.OK, store.NotFound:
		case store.Exhausted, store.Fatal:
			l.c.spoiled(r)
		default:
			if ctx.Err() == nil {
				l.c.t.count("agents_got_"+r.Outcome.String(), 1)
			}
		}
		return r
	case <-l.cut:
		// Nobody is left to hear the answer.
		<-ctx.Done()
		return store.Result{Outcome: store.Ambiguous, Err: errCut}
	}
}

func (l *leash) Put(ctx context.Context, req store.PutRequest) store.Result {
	return l.do(ctx, func(ctx context.Context) store.Result { return l.Store.Put(ctx, req) })
}

func (l *leash) Get(ctx context.Context, req store.GetRequest) store.Result {
	return l.do(ctx, func(ctx context.Context) store.Result { return l.Store.Get(ctx, req) })
}

func (l *leash) Head(ctx context.Context, key string) store.Result {
	return l.do(ctx, func(ctx context.Context) store.Result { return l.Store.Head(ctx, key) })
}

func (l *leash) List(ctx context.Context, req store.ListRequest) store.Result {
	return l.do(ctx, func(ctx context.Context) store.Result { return l.Store.List(ctx, req) })
}

func (l *leash) Delete(ctx context.Context, key string) store.Result {
	return l.do(ctx, func(ctx context.Context) store.Result { return l.Store.Delete(ctx, key) })
}

type place struct {
	partition uint32
	offset    uint64
}

// history is what writers were told and what readers saw.
type history struct {
	mu    sync.Mutex
	sent  map[string]uint32
	acks  map[place]string
	last  map[uint32]time.Time
	stall time.Duration
	tail  map[place]string
	log   map[uint32][]string
	wrong []string
}

func newHistory() *history {
	return &history{sent: map[string]uint32{}, acks: map[place]string{}, last: map[uint32]time.Time{}, tail: map[place]string{}, log: map[uint32][]string{}}
}

func (h *history) sending(p uint32, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sent[value] = p
}

func (h *history) acked(p uint32, offset uint64, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at := place{p, offset}
	if old, ok := h.acks[at]; ok {
		h.wrong = append(h.wrong, fmt.Sprintf("partition %d offset %d was acknowledged for %q and for %q", p, offset, old, value))
	}
	h.acks[at] = value
	if !h.last[p].IsZero() {
		h.stall = max(h.stall, time.Since(h.last[p]))
	}
	h.last[p] = time.Now()
}

func (h *history) followed(p uint32, offset uint64, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tail[place{p, offset}] = value
}

func (h *history) stored(p uint32, offset uint64, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if want := uint64(len(h.log[p])); offset != want {
		h.wrong = append(h.wrong, fmt.Sprintf("partition %d goes from offset %d to %d", p, want, offset))
	}
	h.log[p] = append(h.log[p], value)
}

// problems compares all there is to compare.
func (h *history) problems() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := slices.Clone(h.wrong)
	holds := func(at place) string {
		if log := h.log[at.partition]; at.offset < uint64(len(log)) {
			return fmt.Sprintf("%q", log[at.offset])
		}
		return "nothing"
	}
	for what, seen := range map[string]map[place]string{"acknowledged": h.acks, "read while things broke": h.tail} {
		for at, value := range seen {
			if got := holds(at); got != fmt.Sprintf("%q", value) {
				out = append(out, fmt.Sprintf("partition %d offset %d: %q was %s, and it holds %s", at.partition, at.offset, value, what, got))
			}
		}
	}
	for p, log := range h.log {
		first := map[string]int{}
		for offset, value := range log {
			if at, ok := first[value]; ok {
				out = append(out, fmt.Sprintf("partition %d holds %q at %d and at %d", p, value, at, offset))
			}
			first[value] = offset
			if to, ok := h.sent[value]; !ok || to != p {
				out = append(out, fmt.Sprintf("partition %d offset %d holds %q, which nobody sent there", p, offset, value))
			}
		}
	}
	slices.Sort(out)
	return out
}

func (h *history) judge(t *trial) {
	for _, p := range h.problems() {
		t.violated("%s", p)
	}
	t.count("acknowledged", len(h.acks))
	t.count("followed", len(h.tail))
	t.count("longest_stall_ms", int(h.stall.Milliseconds()))
	if len(h.acks) == 0 {
		t.stop("nothing was acknowledged")
	}
}
