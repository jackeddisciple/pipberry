package sim

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Config is one simulated run. A scenario builds it from a seed.
type Config struct {
	Seed    uint64
	Cluster string
	// Agents are named; the first creates every group at boot.
	Agents []string
	Topics []Topic
	Store  StoreConfig
	// AllowUnsafe lets agents start on a store whose profile breaks C1 or
	// C2, as serve's --allow-unsafe does.
	AllowUnsafe bool
	Links       LinkConfig
	// Writer and Reader are templates, as in the agent's config.
	Writer writer.Config
	Reader reader.Config
	// Linger is how long the packer of writers that share segments waits.
	Linger time.Duration
	Budget store.Budget
	// Overcommit lets agents accept appends that Budget may not settle.
	Overcommit    bool
	MaxGroupBytes int64
	Buggify       Buggify
	// Tolerate lists alert codes this run may raise besides Tolerated.
	Tolerate []core.AlertCode
	// Strict runs have no faults, so every batch must be acked and no
	// alert raised.
	Strict bool
	// Cost is the time one event takes on an agent at full speed.
	Cost time.Duration

	Producers int
	// Batches per producer, records per batch and value bytes per record
	// are drawn between their two bounds.
	Batches, Records, ValueBytes [2]int
	// Think is the most a producer waits between batches. RateChange is the
	// chance, per batch, that a producer switches between steady, burst and
	// slow sending.
	Think      time.Duration
	RateChange Prob
	Consumers  int
	// Groups are consumer groups, each reading one partition with Members
	// drawn between its bounds; MemberCrash is the chance per poll that a
	// member crashes and resumes from the group's committed offset.
	Groups      int
	Members     [2]int
	MemberCrash Prob
	Admin       AdminConfig
	Retention   RetentionConfig
	// Stride lets the GC prune the cluster's chains. Zero keeps them whole.
	Stride   format.Stride
	Operator OperatorConfig
	// Plant turns on one of Plants, a bug the run should catch.
	Plant string
	// CallTimeout bounds one client call; RetryTimeout bounds how long a
	// producer retries one batch before calling it unknown.
	CallTimeout, RetryTimeout time.Duration

	// Faults run for Active. Then the world heals and the quiet period runs
	// for at most Quiet, until every client is done and every write landed.
	Active, Quiet time.Duration
	// LiveWithin bounds how long a batch may take to decide once the world
	// is quiet, counted from the later of its start and the quiet's.
	LiveWithin time.Duration
	MaxEvents  uint64
	// StopAfter, if set, cuts the run short after that many events. What
	// only holds at rest is then not checked.
	StopAfter uint64
	// The run's process, network and clock faults, each off at zero.
	Disrupt Disruption
	Split   SplitBrain
	Pause   PauseOwner
	Clocks  ClockChaos
	Slow    SlowNodes
	Deaths  Deaths
	// Liveness has agents watch each other and move groups by themselves.
	// Its zero value leaves that to clients and the operator.
	Liveness liveness.Config
	// Chaos schedules more faults once the world is built, for tests.
	Chaos func(*World)
	// Record keeps the decision log. Driven replays Decisions instead of
	// drawing them from the seed.
	Record, Driven bool
	Decisions      []Decision
	// Keep keeps the trace text.
	Keep bool
}

func (c Config) LivenessOn() bool { return c.Liveness.Heartbeat > 0 }

func (c Config) withDefaults() Config {
	if c.Cluster == "" {
		c.Cluster = "sim"
	}
	if len(c.Agents) == 0 {
		c.Agents = []string{"agent-a"}
	}
	if c.Admin.Retention[1] == 0 {
		c.Admin.Retention = [2]time.Duration{time.Hour, 7 * 24 * time.Hour}
	}
	if len(c.Topics) == 0 {
		c.Topics = []Topic{{Name: "orders", Partitions: 2, CGSize: 1}}
	}
	if c.Store.Put == (Latency{}) {
		d := DefaultStoreConfig()
		d.Profile, d.MaxLag, d.Faults = c.Store.Profile, c.Store.MaxLag, c.Store.Faults
		d.Timeout = cmp.Or(c.Store.Timeout, d.Timeout)
		c.Store = d
	}
	if c.Links == (LinkConfig{}) {
		c.Links = DefaultLinkConfig()
	}
	if c.Cost <= 0 {
		c.Cost = 20 * time.Microsecond
	}
	def := func(b *[2]int, lo, hi int) {
		if b[1] <= 0 {
			*b = [2]int{lo, hi}
		}
		b[0] = min(max(b[0], 0), b[1])
	}
	def(&c.Batches, 5, 20)
	def(&c.Records, 1, 4)
	def(&c.ValueBytes, 8, 64)
	def(&c.Members, 2, 3)
	if c.Admin.On() {
		def(&c.Admin.Partitions, 1, 3)
		def(&c.Admin.Grow, 1, 2)
		def(&c.Admin.Batches, 3, 10)
		c.Admin.Topics = cmp.Or(c.Admin.Topics, 2)
	}
	c.Writer.Stride, c.Reader.Stride = c.Stride, c.Stride
	if c.CallTimeout <= 0 {
		c.CallTimeout = 5 * time.Second
	}
	if c.RetryTimeout <= 0 {
		c.RetryTimeout = 2 * time.Minute
	}
	if c.Active <= 0 {
		c.Active = 10 * time.Second
	}
	if c.Quiet <= 0 {
		c.Quiet = 5 * time.Minute
	}
	if c.LiveWithin <= 0 {
		c.LiveWithin = time.Minute
	}
	if c.MaxEvents == 0 {
		c.MaxEvents = MaxEvents
		if c.LivenessOn() {
			c.MaxEvents *= 2
		}
	}
	return c
}

// A run that has not settled after MaxEvents events or MaxVirtual of
// virtual time fails INV-15. The worst scenario seeds use a third of each.
// Heartbeats never stop, so runs with liveness get twice the events.
const (
	MaxEvents  = 50_000
	MaxVirtual = 10 * time.Minute
)

// World is everything in one run, on one goroutine.
type World struct {
	cfg Config
	e   *Entropy
	s   *Scheduler
	tr  *Trace
	st  *Store
	net *Network

	agents         []*Agent
	byName         map[string]*Agent
	producers      []*Producer
	probes         []*Producer
	consumers      []*Consumer
	consumerGroups []*ConsumerGroup
	admin          *Admin
	gc             *GC
	operator       *Operator
	watch          *watcher
	probing        bool
	quiet          bool
	quietAt        time.Duration
	// handed is the agent whose liveness last gave each group up.
	handed map[string]string

	calls   uint64
	replies map[uint64]func(uint64, string, any)
	pauses  map[string]pauseTrigger

	// answers counts what appends were answered before the world went
	// quiet, and declined those of them the budget had no room for.
	answers  map[core.Code]int
	declined int

	acks       []Ack
	unknowns   int
	obs        []Observation
	history    []*history.Op
	alerts     []NodeAlert
	violations []Violation
	fired      map[string]int
	takeovers  int
}

// NodeAlert is an alert and the machine that raised it.
type NodeAlert struct {
	Node, Machine string
	At            time.Duration
	core.Alert
}

// Violation is an invariant the run broke.
type Violation struct {
	Invariant string        `json:"invariant"`
	Detail    string        `json:"detail"`
	At        time.Duration `json:"at_ns"`
	// Event is how many events had run when it was found.
	Event uint64 `json:"at_event"`
}

func NewWorld(cfg Config) *World {
	cfg = cfg.withDefaults()
	if cfg.Plant == PlantAdmitsAnyStore {
		cfg.Store.Profile = memory.StaleGet
	}
	e := NewEntropy(cfg.Seed)
	e.RecordDecisions(cfg.Record)
	if cfg.Driven {
		e.Drive(cfg.Decisions)
	}
	s := NewScheduler(e.Stream("sched/ties"))
	tr := NewTrace(s, cfg.Keep)
	w := &World{cfg: cfg, e: e, s: s, tr: tr, byName: map[string]*Agent{}, fired: map[string]int{}, replies: map[uint64]func(uint64, string, any){}, pauses: map[string]pauseTrigger{}, handed: map[string]string{}, answers: map[core.Code]int{}}
	w.st = NewStore(s, e, tr, cfg.Store)
	if cfg.Stride != 0 {
		w.allowPruning()
	}
	w.watch = newWatcher(w)
	w.st.OnLand, w.st.OnDelete, w.st.OnSend = w.watch.landed, w.watch.deleting, w.sent
	w.net = NewNetwork(s, e, tr, cfg.Links)
	for i, name := range cfg.Agents {
		a := newAgent(w, name, i == 0)
		w.agents = append(w.agents, a)
		w.byName[name] = a
	}
	refs := w.partitions()
	pick := e.Stream("scenario/workload")
	for i := range cfg.Producers {
		w.producers = append(w.producers, newProducer(w, clientName("producer", i), refs[pick.IntN(len(refs))], cfg.Batches[0]+pick.IntN(cfg.Batches[1]-cfg.Batches[0]+1)))
	}
	// Consumers read partitions producers write, when there are any.
	if len(w.producers) > 0 {
		refs = refs[:0]
		for _, p := range w.producers {
			if !slices.Contains(refs, p.ref) {
				refs = append(refs, p.ref)
			}
		}
	}
	for i := range cfg.Consumers {
		w.consumers = append(w.consumers, newConsumer(w, clientName("consumer", i), refs[pick.IntN(len(refs))]))
	}
	if cfg.Groups > 0 {
		gs := e.Stream("scenario/groups")
		for i := range cfg.Groups {
			g := newConsumerGroup(w, i, refs[gs.IntN(len(refs))], between(gs, cfg.Members[0], cfg.Members[1]))
			w.consumerGroups = append(w.consumerGroups, g)
			w.watch.follow(g)
		}
	}
	if cfg.Admin.On() {
		w.admin = newAdmin(w)
	}
	w.operator = &Operator{w: w, name: "operator"}
	return w
}

// allowPruning has the cluster be one that an earlier agent created for it.
func (w *World) allowPruning() {
	raw, err := format.EncodeClusterInfo(format.NewClusterInfo(w.cfg.Cluster, w.s.Wall().UnixMilli(), w.cfg.Stride))
	if err != nil {
		panic(fmt.Sprintf("sim: %v", err))
	}
	w.st.Memory().Put(context.Background(), store.PutRequest{Key: format.ClusterKey(), Body: raw, Cond: store.Unconditional()})
}

func (w *World) partitions() []format.PartitionRef {
	var refs []format.PartitionRef
	for _, t := range w.cfg.Topics {
		for p := range t.Partitions {
			refs = append(refs, format.PartitionRef{Topic: t.Name, Partition: p})
		}
	}
	return refs
}

// Load is what one client of the workload does: a producer sends Batches to
// Ref, a consumer has none and reads it.
type Load struct {
	Ref     format.PartitionRef
	Batches int
}

func (w *World) Loads() []Load {
	var out []Load
	for _, p := range w.producers {
		out = append(out, Load{p.ref, p.total})
	}
	for _, c := range w.consumers {
		out = append(out, Load{Ref: c.ref})
	}
	return out
}

func (w *World) Scheduler() *Scheduler    { return w.s }
func (w *World) Entropy() *Entropy        { return w.e }
func (w *World) Trace() *Trace            { return w.tr }
func (w *World) Store() *Store            { return w.st }
func (w *World) Network() *Network        { return w.net }
func (w *World) Agents() []*Agent         { return w.agents }
func (w *World) Agent(name string) *Agent { return w.byName[name] }
func (w *World) Operator() *Operator      { return w.operator }
func (w *World) Config() Config           { return w.cfg }
func (w *World) Quiet() bool              { return w.quiet }

// During runs fn at t unless the quiet period has begun by then.
func (w *World) During(t time.Duration, fn func()) {
	w.s.At(t, func() {
		if !w.quiet {
			fn()
		}
	})
}

// admitted is the check serve makes before it opens a store: a profile
// that breaks C1 or C2 is unsupported, and refused unless unsafe is allowed.
func (w *World) admitted() error {
	p := store.Profile{Provider: w.cfg.Store.Profile.String()}
	if w.cfg.Store.Profile.Broken() {
		p.Verdict.AuthoritativeMode = store.Unsupported
	}
	_, err := p.Admit(w.cfg.AllowUnsafe)
	return err
}

// Owner is the agent serving cg, if any is.
func (w *World) Owner(cg string) *Agent {
	for _, a := range w.agents {
		if wr := a.Writer(cg); wr != nil {
			if ph, _ := wr.Phase(); ph == "serving" {
				return a
			}
		}
	}
	return nil
}

// topics are the config's topics and those the admin created.
func (w *World) topics() []Topic {
	if w.admin == nil {
		return w.cfg.Topics
	}
	return append(slices.Clone(w.cfg.Topics), w.admin.liveTopics()...)
}

func (w *World) groupOf(ref format.PartitionRef) string {
	for _, t := range w.topics() {
		if t.Name == ref.Topic {
			return t.group(ref.Partition)
		}
	}
	return ""
}

func (w *World) nextAgent(name string) string {
	for i, a := range w.cfg.Agents {
		if a == name {
			return w.cfg.Agents[(i+1)%len(w.cfg.Agents)]
		}
	}
	return w.cfg.Agents[0]
}

func kindOf(body any) string {
	switch body.(type) {
	case writer.Produce:
		return "produce"
	case reader.Fetch:
		return "fetch"
	case Ownership:
		return "ownership"
	case writer.Trim:
		return "trim"
	case AdminRequest:
		return "admin"
	case offsets.Commit:
		return "commit_offset"
	case offsets.Read:
		return "fetch_offset"
	default:
		return fmt.Sprintf("%T", body)
	}
}

// call sends body from a client to an agent. reply gets the agent's
// answer; lost gets a timeout or a refused connection. Either may come
// after the other, so callers match the call ID.
func (w *World) call(from, to string, body any, reply func(uint64, string, any), lost func(uint64)) uint64 {
	w.calls++
	call := w.calls
	w.replies[call] = reply
	a := w.byName[to]
	w.net.Send(from, to, kindOf(body), func() { a.receive(from, call, body) }, func() { lost(call) })
	w.s.After(w.cfg.CallTimeout, func() { lost(call) })
	return call
}

func (w *World) reply(agent, client string, call uint64, body any) {
	w.net.Send(agent, client, "reply", func() {
		if fn := w.replies[call]; fn != nil {
			delete(w.replies, call)
			fn(call, agent, body)
		}
	}, nil)
}

func (w *World) acked(a Ack) {
	w.acks = append(w.acks, a)
	w.tr.Line(a.Client, "ack").S("agent", a.Agent).S("part", partName(a.Ref)).U("seq", a.Seq).U("first", a.Offsets.First).U("last", a.Offsets.Last).End()
	w.watch.acked(&a)
}

func (w *World) unknown() { w.unknowns++ }

func (w *World) appended(res writer.Result) {
	if w.quiet {
		return
	}
	w.answers[res.Code]++
	if res.Reason == store.ReasonBudget {
		w.declined++
	}
}

func (w *World) observe(o Observation) { w.obs = append(w.obs, o) }

func (w *World) alert(node, machine string, a core.Alert) {
	w.alerts = append(w.alerts, NodeAlert{Node: node, Machine: machine, At: w.s.Now(), Alert: a})
}

func (w *World) violate(inv, detail string) {
	w.violations = append(w.violations, Violation{Invariant: inv, Detail: detail, At: w.s.Now(), Event: w.s.Fired()})
	w.tr.Line("check", "violation").S("inv", inv).Q("detail", detail).End()
}

// decided checks a batch was decided in time once the world went quiet.
func (w *World) decided(client string, seq uint64, started time.Duration) {
	if !w.quiet {
		return
	}
	if waited := w.s.Now() - max(started, w.quietAt); waited > w.cfg.LiveWithin {
		w.violate("INV-15", fmt.Sprintf("%s seq %d took %v to decide after the world went quiet", client, seq, waited))
	}
}

func (w *World) producersDone() bool {
	for _, p := range w.producers {
		if !p.done {
			return false
		}
	}
	return true
}

func (w *World) clientsDone() bool {
	if !w.producersDone() {
		return false
	}
	for _, c := range w.consumers {
		if !c.done {
			return false
		}
	}
	for _, g := range w.consumerGroups {
		for _, m := range g.members {
			if !m.done {
				return false
			}
		}
	}
	return w.admin == nil || w.admin.done
}

// heal starts the quiet period: faults stop, the network heals, and every
// process is restarted, resumed and back to full speed.
func (w *World) heal() {
	w.quiet, w.quietAt = true, w.s.Now()
	w.tr.Line("world", "quiet").End()
	w.st.SetFaults(StoreFaults{})
	w.net.Heal()
	w.net.SetLinks(LinkConfig{Delay: w.cfg.Links.Delay})
	w.pauses = map[string]pauseTrigger{}
	for _, a := range w.agents {
		if a.p.LiftBudget() && a.p.Up() {
			a.p.Crash()
		}
		a.p.Restart()
		a.p.Resume()
		a.p.Slow(1)
	}
	if w.admin != nil {
		w.admin.settle()
	}
	w.awaitOwners()
}

// awaitOwners holds the probe back until every group an agent knows of has
// an owner that is up. A probe would only make it look so: an agent that is
// asked for a group takes it. Ten leases cover the last of five agents in
// line stepping in, and a backoff before that.
func (w *World) awaitOwners() {
	within := min(10*w.cfg.Liveness.Lease, w.cfg.LiveWithin)
	cg := ""
	if w.cfg.LivenessOn() {
		cg = w.orphan()
	}
	if cg != "" && w.s.Now()-w.quietAt <= within {
		w.s.After(100*time.Millisecond, w.awaitOwners)
		return
	}
	if cg != "" {
		w.violate("INV-15", fmt.Sprintf("nobody took %s over within %v of the faults stopping", cg, within))
	}
	w.probe()
}

// orphan names a group that none serves and that an agent knows of, or that
// its last owner gave up: whoever does that has to tell somebody.
func (w *World) orphan() string {
	for _, cg := range w.groups() {
		if w.Owner(cg) == nil && (w.givenUp(cg) || slices.ContainsFunc(w.agents, func(a *Agent) bool { return a.knows(cg) })) {
			return cg
		}
	}
	return ""
}

// givenUp reports whether cg ends in a seal that liveness asked for: its
// writer's last heartbeat has to tell of it.
func (w *World) givenUp(cg string) bool {
	g := w.watch.l.groups[cg]
	if g == nil || len(g.recs) == 0 {
		return false
	}
	last := g.recs[len(g.recs)-1]
	return last.Kind == format.KindSeal && w.handed[cg] == last.Writer.Agent
}

// probe writes one batch to every group as the quiet begins. Whatever the
// faults left behind, each group must find an owner and acknowledge it.
func (w *World) probe() {
	w.probing = true
	for _, t := range w.topics() {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			c := newProducer(w, "probe-"+t.group(p), format.PartitionRef{Topic: t.Name, Partition: p}, 1)
			w.probes = append(w.probes, c)
			c.start()
		}
	}
}

func (w *World) probed() bool {
	return w.probing && !slices.ContainsFunc(w.probes, func(p *Producer) bool { return !p.done })
}

// owed names a live machine that has not answered a request, if any has not.
func (w *World) owed() string {
	for _, a := range w.agents {
		for _, name := range core.SortedKeys(a.p.hosted) {
			if n := len(a.p.hosted[name].calls); n > 0 {
				return fmt.Sprintf("%s on %s owes %d answers", name, a.Name(), n)
			}
		}
	}
	return ""
}

// Run runs the world to the end of its quiet period.
func (w *World) Run() *Result {
	for _, p := range w.producers {
		p.start()
	}
	for _, c := range w.consumers {
		c.start()
	}
	for _, g := range w.consumerGroups {
		for _, m := range g.members {
			m.start()
		}
	}
	if w.admin != nil {
		w.admin.start()
	}
	w.operate()
	for _, c := range []interface {
		On() bool
		schedule(*World)
	}{w.cfg.Clocks, w.cfg.Disrupt, w.cfg.Split, w.cfg.Pause, w.cfg.Slow, w.cfg.Deaths} {
		if c.On() {
			c.schedule(w)
		}
	}
	if w.cfg.Chaos != nil {
		w.cfg.Chaos(w)
	}
	w.s.At(w.cfg.Active, w.heal)
	settled := func() bool {
		if !w.quiet || !w.clientsDone() || !w.probed() || w.st.InFlight() != 0 || w.owed() != "" {
			return false
		}
		for _, cg := range w.groups() {
			if !w.st.Has(format.LogKey(cg, 1)) {
				return false
			}
		}
		return true
	}
	stop := w.s.Run(settled, Limits{Events: w.cfg.MaxEvents, Time: min(w.cfg.Active+w.cfg.Quiet, MaxVirtual), Cut: w.cfg.StopAfter})
	if stop == Cut {
		return w.result(stop)
	}
	if stop != Done {
		w.violate("INV-15", fmt.Sprintf("the run did not settle: %v at %v after %d events, %s", stop, w.s.Now(), w.s.Fired(), w.pending()))
	}
	for _, v := range w.check(coretest.Bucket(w.st.Memory().Snapshot())) {
		w.violate(v.Invariant, v.Detail)
	}
	for _, p := range w.probes {
		if p.done && p.seq == 0 {
			w.violate("INV-15", fmt.Sprintf("%v got no owner: a batch sent once the faults stopped was never acknowledged", p.ref))
		}
	}
	if w.cfg.Strict {
		if n, batches := w.ackedBatches(), w.batches(); n != batches {
			w.violate("INV-15", fmt.Sprintf("%d of %d batches acked in a run without faults", n, batches))
		}
		for _, a := range w.alerts {
			w.violate("ALERT", fmt.Sprintf("%s %s raised %s in a run without faults: %s", a.Node, a.Machine, a.Code, a.Reason))
		}
	}
	return w.result(stop)
}

func (w *World) pending() string {
	producers, consumers := 0, 0
	for _, p := range slices.Concat(w.producers, w.probes) {
		if !p.done {
			producers++
		}
	}
	for _, c := range w.consumers {
		if !c.done {
			consumers++
		}
	}
	for _, g := range w.consumerGroups {
		for _, m := range g.members {
			if !m.done {
				consumers++
			}
		}
	}
	out := fmt.Sprintf("%d producers and %d consumers not done, %d writes in flight", producers, consumers, w.st.InFlight())
	if owed := w.owed(); owed != "" {
		out += ", " + owed
	}
	return out
}

// Result is what one run produced.
type Result struct {
	Seed      uint64
	TraceHash string
	Events    uint64
	Lines     uint64
	Virtual   time.Duration
	Stop      Stop
	Batches   int
	Acked     int
	Unknown   int
	Read      int
	StoreOps  uint64
	Faults    int
	Takeovers int
	Deleted   int
	// Nodes counts the agents and the workload's clients.
	Nodes     int
	Decisions uint64
	Buggified map[string]int
	Features  []string
	// Struck is how often each of the features did something to the run, for
	// those that can be counted.
	Struck     map[string]int
	Alerts     []NodeAlert
	Violations []Violation
	// History is what every client asked and heard.
	History []*history.Op
	Trace   string
}

func (r *Result) OK() bool { return len(r.Violations) == 0 }

func (w *World) batches() int {
	n := 0
	for _, p := range w.producers {
		n += p.total
	}
	return n
}

// ackedBatches counts the workload's acknowledged batches, not the probes'.
func (w *World) ackedBatches() int {
	n := len(w.acks)
	for _, p := range w.probes {
		n -= int(p.seq)
	}
	return n
}

func (w *World) struck() map[string]int {
	out := map[string]int{}
	for _, site := range core.SortedKeys(w.e.struck) {
		out[feature(site)] += w.e.struck[site]
	}
	// Outages, bursts and throttling take requests without a draw for each.
	for _, kind := range core.SortedKeys(w.st.struck) {
		out["store."+kind] = w.st.struck[kind]
	}
	return out
}

func (w *World) result(stop Stop) *Result {
	r := &Result{
		Seed: w.cfg.Seed, Events: w.s.Fired(), Virtual: w.s.Now(), Stop: stop, Acked: w.ackedBatches(), Unknown: w.unknowns,
		Read: len(w.obs), StoreOps: w.st.Ops(), Faults: w.st.Faults(), Takeovers: w.takeovers, Decisions: w.e.DecisionCount(), Buggified: w.fired, Alerts: w.alerts, Violations: w.violations, History: w.history,
	}
	r.Batches, r.Features, r.Nodes = w.batches(), w.cfg.Features(), len(w.agents)+len(w.clientNames())
	r.Struck = w.struck()
	if w.gc != nil {
		r.Deleted = w.gc.deleted
	}
	r.TraceHash, r.Lines, r.Trace = w.tr.Sum(), w.tr.Lines(), w.tr.Text()
	return r
}
