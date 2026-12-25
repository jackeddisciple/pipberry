package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Mode: any number of agents share a bucket. Each serves the groups whose
// chain names it and redirects the rest; ownership moves on a restart, a
// takeover or a handoff.
const Mode = "multi-agent"

const (
	DefaultOpenTimeout  = time.Minute
	DefaultOpenParallel = 16
	packerName          = "packer"
)

// Owner housekeeping defaults: an idle owner looks for a takeover every
// 2 s, and keeps hint.json within 64 commits or 10 s of the head. A block
// takes about 280 bytes in a checkpoint, so that many make it 4.6 MB.
const (
	DefaultIdleProbe        = 2 * time.Second
	DefaultHintEvery        = 64
	DefaultHintInterval     = 10 * time.Second
	DefaultCheckpointBlocks = 16 << 10
)

type AgentConfig struct {
	Cluster, Agent string
	Store          store.Store
	// NewEnv gives each actor its environment. Nil means env.NewSystem.
	NewEnv func(name string) env.Env
	// Writer and Reader are templates: identity, partitions, limits and
	// producer rules come from the chain and the topic. The readers of all
	// groups share the cache.
	Writer  writer.Config
	Reader  reader.Config
	Catalog topics.Config
	Offsets offsets.Config
	Workers runtime.Workers
	// MaxGroupBytes and MaxAgentBytes cap unanswered request bytes.
	MaxGroupBytes, MaxAgentBytes int64
	// Budget says what Store may still be sent for new work, nil for as much
	// as anyone likes. When it cannot settle more, appends are refused.
	Budget      func() (classA, classB uint64)
	OpenTimeout time.Duration
	// RetentionInterval is how often the agent trims the groups it owns by
	// their topics' retention. Zero never does.
	RetentionInterval time.Duration
	// ReaderIdle is how long the agent remembers the log of a group that
	// another one serves once nobody reads it here. Zero means
	// DefaultReaderIdle.
	ReaderIdle time.Duration
	// Liveness makes the agent part of a cluster that moves groups by
	// itself. Nil means groups move only when a client or operator asks.
	Liveness *liveness.Config
	Version  string
	Logger   *slog.Logger
	// Traces, if set, takes the spans of appends.
	Traces trace.TracerProvider
}

// Agent serves groups. Groups open on first use: the writer recovers the
// chain and serves it if the chain names this agent, creating genesis when
// it is empty, or redirects to the owner. A reader serves fetches on its
// own, from any agent.
type Agent struct {
	cfg     AgentConfig
	rt      *runtime.Runtime
	catalog *runtime.Actor
	offsets *runtime.Actor
	log     *slog.Logger
	meters  *telemetry
	// tracer is nil if nobody takes traces.
	tracer trace.Tracer

	mu      sync.Mutex
	topics  map[string]*format.TopicRevision
	groups  map[string]*group
	readers map[string]*runtime.Actor
	live    *runtime.Actor
	// busy is how many groups have appends in hand, if there is a budget.
	busy int

	// work is retention and the orders of the liveness layer being carried
	// out, at most as many of those at once as moving has room for.
	ctx    context.Context
	cancel context.CancelFunc
	work   sync.WaitGroup
	moving chan struct{}
}

type group struct {
	cg     string
	ready  chan struct{}
	fail   string
	writer *runtime.Actor
	reader *runtime.Actor
	// limitsRev is the newest topic revision whose limits the writer has.
	limitsRev uint64
	appends   int
}

// PartitionInfo answers DescribePartition from the writer's committed state.
type PartitionInfo struct {
	Topic       string
	Partition   uint32
	CG          string
	Owner       string
	Epoch, Head uint64
	Next        uint64
	LogStart    uint64
	Sealed      bool
	Successor   string
	Checkpoint  uint64
	State       string
	Reason      string
}

// Refusal is a protocol answer given before reaching a group.
type Refusal struct {
	Code   core.Code
	Reason string
}

func (r *Refusal) Error() string { return r.Code.String() + ": " + r.Reason }

func StartAgent(ctx context.Context, cfg AgentConfig) (*Agent, error) {
	for _, id := range []string{cfg.Cluster, cfg.Agent} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("agent: %w", err)
		}
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = DefaultOpenTimeout
	}
	if cfg.Reader.Cache == nil {
		cfg.Reader.Cache = NewBlockCache(reader.DefaultCacheBytes)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	log = log.With("agent", cfg.Agent)
	cfg.Catalog.Cluster, cfg.Catalog.Agent = cfg.Cluster, cfg.Agent
	cat, err := topics.New(cfg.Catalog)
	if err != nil {
		return nil, err
	}
	cfg.Offsets.Cluster, cfg.Offsets.Agent = cfg.Cluster, cfg.Agent
	off, err := offsets.New(cfg.Offsets)
	if err != nil {
		return nil, err
	}
	a := &Agent{cfg: cfg, log: log, meters: newTelemetry(cfg.Agent), topics: map[string]*format.TopicRevision{}, groups: map[string]*group{}, readers: map[string]*runtime.Actor{}, moving: make(chan struct{}, DefaultOpenParallel)}
	if cfg.Traces != nil {
		a.tracer = cfg.Traces.Tracer("github.com/jackeddisciple/pipberry")
	}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.rt = runtime.New(runtime.Config{
		Store: store.Protect(cfg.Store, store.RoleAgent), NewEnv: cfg.NewEnv, Workers: cfg.Workers, MaxGroupBytes: cfg.MaxGroupBytes, MaxAgentBytes: cfg.MaxAgentBytes,
		OnAlert: a.alerted, OnTell: a.told,
		// Only writers ask anything, and only the packer.
		Route: func(any) string { return packerName },
	})
	if a.catalog, err = a.rt.Spawn("catalog", cat); err != nil {
		a.Close()
		return nil, err
	}
	if a.offsets, err = a.rt.Spawn("offsets", off); err != nil {
		a.Close()
		return nil, err
	}
	if w := cfg.Writer; w.Shared {
		p, err := packer.New(packer.Config{Agent: cfg.Agent, RetryBase: w.RetryBase, RetryMax: w.RetryMax, Deadline: w.CommitDeadline})
		if err == nil {
			_, err = a.rt.Spawn(packerName, p)
		}
		if err != nil {
			a.Close()
			return nil, err
		}
	}
	res, err := a.callCatalog(ctx, topics.Ready{})
	if err == nil && res.Outcome != topics.OK {
		err = fmt.Errorf("agent: %s", res.Reason)
	}
	if err == nil {
		// The cluster decides, not this agent's config.
		a.cfg.Writer.Stride, a.cfg.Reader.Stride = res.Stride, res.Stride
		if a.cfg.Catalog.PruneStride != 0 && res.Stride == 0 {
			a.log.Warn("records stay for good: the cluster was created without gc.prune_chain")
		}
		if a.cfg.Writer.InlineBytes > 0 && res.Stride == 0 {
			a.log.Warn("inline data stays for good, even past retention: the cluster was created without gc.prune_chain")
		}
		err = a.startLiveness()
	}
	if err != nil {
		a.Close()
		return nil, err
	}
	a.startRetention()
	a.startResting()
	log.Info("agent ready", "cluster", cfg.Cluster, "mode", Mode, "version", cfg.Version)
	return a, nil
}

func (a *Agent) ID() string      { return a.cfg.Agent }
func (a *Agent) Cluster() string { return a.cfg.Cluster }
func (a *Agent) Version() string { return a.cfg.Version }

// Close stops every actor. Commits in flight are abandoned, never reported
// as failed: their clients see the call end and retry.
func (a *Agent) Close() {
	a.cancel()
	a.rt.Close()
	a.work.Wait()
}

func (a *Agent) callCatalog(ctx context.Context, body any) (topics.Result, error) {
	out, err := a.catalog.Call(ctx, body)
	if err != nil {
		if errors.Is(err, runtime.ErrClosed) {
			return topics.Result{Outcome: topics.Unavailable, Reason: "agent is shutting down"}, nil
		}
		return topics.Result{}, err
	}
	res := out.(topics.Result)
	if res.Topic != nil {
		a.remember(res.Topic)
	}
	for _, t := range res.Topics {
		a.remember(t)
	}
	return res, nil
}

func (a *Agent) remember(rev *format.TopicRevision) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if old := a.topics[rev.Topic]; old == nil || old.Rev < rev.Rev {
		a.topics[rev.Topic] = rev
	}
}

// ---- topics ----------------------------------------------------------------

// CreateTopic writes revision 1, then opens every group so their geneses
// exist when it returns. A group that fails to open now opens on first use.
func (a *Agent) CreateTopic(ctx context.Context, req topics.Create) (topics.Result, error) {
	res, err := a.callCatalog(ctx, req)
	if err != nil || res.Outcome != topics.OK {
		return res, err
	}
	a.openRange(ctx, res.Topic, 0, res.Topic.Partitions)
	return res, nil
}

// AlterTopic writes the next revision and opens the groups of new partitions.
func (a *Agent) AlterTopic(ctx context.Context, req topics.Alter) (topics.Result, error) {
	a.mu.Lock()
	before := a.topics[req.Name]
	a.mu.Unlock()
	res, err := a.callCatalog(ctx, req)
	if err != nil || res.Outcome != topics.OK {
		return res, err
	}
	from := uint32(0)
	if before != nil && before.TopicID == res.Topic.TopicID {
		from = before.Partitions
	}
	a.openRange(ctx, res.Topic, from, res.Topic.Partitions)
	return res, nil
}

func (a *Agent) DescribeTopic(ctx context.Context, name string) (topics.Result, error) {
	return a.callCatalog(ctx, topics.Describe{Name: name})
}

func (a *Agent) ListTopics(ctx context.Context) (topics.Result, error) {
	return a.callCatalog(ctx, topics.List{})
}

func (a *Agent) openRange(ctx context.Context, rev *format.TopicRevision, from, to uint32) {
	sem := make(chan struct{}, DefaultOpenParallel)
	var wg sync.WaitGroup
	for p := from; p < to; p++ {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			if _, err := a.group(ctx, rev.Topic, p); err != nil {
				a.log.Warn("group did not open", "topic", rev.Topic, "partition", p, "err", err)
			}
		})
	}
	wg.Wait()
}

// ---- groups ----------------------------------------------------------------

// group returns the open group serving (topic, p), opening it if needed.
// A *Refusal error carries the protocol answer for the client.
func (a *Agent) group(ctx context.Context, topic string, p uint32) (*group, error) {
	if err := format.ValidateTopic(topic); err != nil {
		return nil, &Refusal{Code: core.InvalidRequest, Reason: err.Error()}
	}
	rev, err := a.topicFor(ctx, topic, p)
	if err != nil {
		return nil, err
	}
	cg := rev.Group(p)
	for {
		a.mu.Lock()
		g := a.groups[cg]
		mine := g == nil
		if mine {
			g = &group{cg: cg, ready: make(chan struct{})}
			a.groups[cg] = g
		}
		a.mu.Unlock()
		if mine {
			go a.open(g, rev, p)
		}
		select {
		case <-g.ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if g.fail == "" {
			return g, nil
		}
		if !mine {
			continue
		}
		return nil, &Refusal{Code: core.Unavailable, Reason: g.fail}
	}
}

// topicFor finds the revision that holds partition p, asking the catalog
// when the cached one does not.
func (a *Agent) topicFor(ctx context.Context, topic string, p uint32) (*format.TopicRevision, error) {
	a.mu.Lock()
	rev := a.topics[topic]
	a.mu.Unlock()
	if rev != nil && p < rev.Partitions {
		return rev, nil
	}
	res, err := a.DescribeTopic(ctx, topic)
	switch {
	case err != nil:
		return nil, err
	case res.Outcome == topics.NotFound:
		return nil, &Refusal{Code: core.TopicNotFound, Reason: res.Reason}
	case res.Outcome != topics.OK:
		return nil, &Refusal{Code: core.Unavailable, Reason: res.Reason}
	case p >= res.Topic.Partitions:
		return nil, &Refusal{Code: core.TopicNotFound, Reason: fmt.Sprintf("topic %s has %d partitions", topic, res.Topic.Partitions)}
	}
	return res.Topic, nil
}

func partitionsOf(rev *format.TopicRevision, p uint32) []format.PartitionRef {
	size := max(rev.CGSize, 1)
	first := p / size * size
	var refs []format.PartitionRef
	for q := first; q < first+size && q < rev.Partitions; q++ {
		refs = append(refs, format.PartitionRef{Topic: rev.Topic, Partition: q})
	}
	return refs
}

func producerRules(rev *format.TopicRevision) producer.Config {
	return producer.Config{Window: int(rev.Producers.Window), ExpiryMs: rev.Producers.ExpiryMs}
}

// open starts the group's writer, which recovers the chain first. A writer
// that halts while opening is stopped, so the next request tries again; one
// still recovering at the open timeout keeps going and refuses work until
// it is done.
func (a *Agent) open(g *group, rev *format.TopicRevision, p uint32) {
	cg := rev.Group(p)
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.OpenTimeout)
	defer cancel()
	fail := func(why string) {
		a.mu.Lock()
		delete(a.groups, cg)
		a.mu.Unlock()
		g.fail = why
		close(g.ready)
		a.log.Warn("group open failed", "cg", cg, "reason", why)
	}
	rules := producerRules(rev)
	rd, err := a.reader(cg, rules)
	if err != nil {
		fail(err.Error())
		return
	}
	wc := a.cfg.Writer
	wc.Cluster, wc.CG, wc.Agent = a.cfg.Cluster, cg, a.cfg.Agent
	wc.Partitions, wc.Producers = partitionsOf(rev, p), rules
	wc.MaxRecordBytes = int(rev.MaxRecordBytes)
	wc.MaxBatchBytes = max(wc.MaxBatchBytes, wc.MaxRecordBytes)
	w, err := writer.Recover(wc)
	if err != nil {
		fail(err.Error())
		return
	}
	name := "writer/" + cg
	wa, err := a.rt.Spawn(name, w)
	if err != nil {
		fail(err.Error())
		return
	}
	out, err := wa.Call(ctx, writer.Describe{})
	switch {
	case err != nil:
		a.log.Warn("group still recovering", "cg", cg, "err", err)
		go a.settleOpen(cg, name, g, wa)
	case out.(writer.Status).Phase == "halted":
		a.rt.Stop(name)
		fail("recovering " + cg + ": " + out.(writer.Status).Reason)
		return
	default:
		s := out.(writer.Status)
		a.log.Info("group open", "cg", cg, "phase", s.Phase, "head", s.Head, "epoch", s.Epoch, "owner", s.Owner)
	}
	g.reader, g.writer, g.limitsRev = rd, wa, rev.Rev
	close(g.ready)
}

// settleOpen waits for a writer still opening at the open timeout. One
// that halts is stopped and forgotten, so the next request opens it again.
func (a *Agent) settleOpen(cg, name string, g *group, wa *runtime.Actor) {
	out, err := wa.Call(context.Background(), writer.Describe{})
	if err != nil {
		return
	}
	s := out.(writer.Status)
	if s.Phase != "halted" {
		a.log.Info("group open", "cg", cg, "phase", s.Phase, "head", s.Head, "epoch", s.Epoch, "owner", s.Owner)
		return
	}
	a.rt.Stop(name)
	a.mu.Lock()
	if a.groups[cg] == g {
		delete(a.groups, cg)
	}
	a.mu.Unlock()
	a.log.Warn("group open failed", "cg", cg, "reason", "recovering "+cg+": "+s.Reason)
}

// reader returns the group's reader actor, which outlives failed opens.
func (a *Agent) reader(cg string, rules producer.Config) (*runtime.Actor, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if rd := a.readers[cg]; rd != nil {
		return rd, nil
	}
	rc := a.cfg.Reader
	rc.Cluster, rc.CG, rc.Producers = a.cfg.Cluster, cg, rules
	r, err := reader.New(rc)
	if err != nil {
		return nil, err
	}
	rd, err := a.rt.Spawn("reader/"+cg, r)
	if err != nil {
		return nil, err
	}
	a.readers[cg] = rd
	return rd, nil
}

// ---- data path -------------------------------------------------------------

// Produce appends a batch, or says who to ask instead. An agent that is
// asked for a group that belongs to it but whose owner is gone takes the
// group over first.
func (a *Agent) Produce(ctx context.Context, p writer.Produce) (writer.Result, error) {
	res, _, err := a.route(ctx, p)
	return res, err
}

// route is Produce that also says where the owner it names can be reached,
// if that is known.
func (a *Agent) route(ctx context.Context, p writer.Produce) (res writer.Result, endpoint string, err error) {
	began := time.Now()
	defer func() {
		a.meters.appended(res, err, time.Since(began))
		if res.Attempt != nil && !res.Code.Succeeded() {
			res.Reason += " (attempt " + res.Attempt.ID + ")"
		}
		a.traced(ctx, &p, res, err, began)
	}()
	res, err = a.produce(ctx, p)
	if err != nil || res.Code != core.NotOwner {
		res.Reason = a.explain(res.Code, res.Reason)
		return res, "", err
	}
	at := a.redirect(ctx, p.Topic, p.Partition, res.Owner)
	if at.Self {
		own, _, err := a.ownership(ctx, p.Topic, p.Partition, writer.TakeOver{Spare: at.Spare})
		if err != nil {
			return writer.Result{}, "", err
		}
		switch own.Code {
		case core.OK:
			res, err := a.produce(ctx, p)
			return res, "", err
		case core.NotOwner:
			at.Agent, at.Endpoint = own.Owner, ""
		default:
			// Still this agent's to take: the client comes back here.
		}
	}
	res.Owner = at.Agent
	return res, at.Endpoint, nil
}

func (a *Agent) produce(ctx context.Context, p writer.Produce) (writer.Result, error) {
	if !a.canSettle(1) {
		return writer.Result{Code: core.Unavailable, Reason: outOfBudget}, nil
	}
	g, err := a.group(ctx, p.Topic, p.Partition)
	if r, ok := asRefusal(err); ok {
		return writer.Result{Code: r.Code, Reason: r.Reason}, nil
	}
	if err != nil {
		return writer.Result{}, err
	}
	if err := a.syncLimits(ctx, g, p.Topic); err != nil {
		if code, why, ok := runtimeRefusal(err); ok {
			return writer.Result{Code: code, Reason: why}, nil
		}
		return writer.Result{}, err
	}
	done, ok := a.admit(g)
	if !ok {
		return writer.Result{Code: core.Unavailable, Reason: outOfBudget}, nil
	}
	defer done()
	out, err := g.writer.Call(ctx, p)
	switch {
	case errors.Is(err, runtime.ErrUnavailable):
		return writer.Result{Code: core.Unavailable, Reason: "write buffer full"}, nil
	case errors.Is(err, runtime.ErrClosed):
		// The batch may already be in a commit in flight.
		return writer.Result{Code: core.UnknownResult, Reason: "agent is shutting down"}, nil
	case err != nil:
		return writer.Result{}, err
	}
	res := out.(writer.Result)
	if res.Code == core.Committed || res.Code == core.Duplicate && !res.OutOfWindow {
		// Before the client hears back, so its next cached read sees it.
		_, _ = g.reader.Call(ctx, reader.Acked{Ref: format.PartitionRef{Topic: p.Topic, Partition: p.Partition}, Next: res.Offsets.Last + 1})
	}
	return res, nil
}

// syncLimits gives the group's writer the newest record limit this agent
// knows for the topic. The writer handles requests in arrival order, so a
// produce sent after this is checked against that limit.
func (a *Agent) syncLimits(ctx context.Context, g *group, topic string) error {
	a.mu.Lock()
	rev := a.topics[topic]
	behind := rev != nil && rev.Rev > g.limitsRev
	a.mu.Unlock()
	if !behind {
		return nil
	}
	if _, err := g.writer.Call(ctx, writer.Limits{Rev: rev.Rev, MaxRecordBytes: int(rev.MaxRecordBytes)}); err != nil {
		return err
	}
	a.mu.Lock()
	g.limitsRev = max(g.limitsRev, rev.Rev)
	a.mu.Unlock()
	return nil
}

func (a *Agent) Fetch(ctx context.Context, f reader.Fetch) (reader.Result, error) {
	began := time.Now()
	res, err := a.fetch(ctx, f)
	a.meters.fetched(f.Mode, res, time.Since(began))
	res.Reason = a.explain(res.Code, res.Reason)
	return res, err
}

func (a *Agent) fetch(ctx context.Context, f reader.Fetch) (reader.Result, error) {
	g, err := a.group(ctx, f.Topic, f.Partition)
	if r, ok := asRefusal(err); ok {
		return reader.Result{Code: r.Code, Reason: r.Reason}, nil
	}
	if err != nil {
		return reader.Result{}, err
	}
	out, err := g.reader.Call(ctx, f)
	if code, why, ok := runtimeRefusal(err); ok {
		return reader.Result{Code: code, Reason: why}, nil
	}
	if err != nil {
		return reader.Result{}, err
	}
	res := out.(reader.Result)
	if res.Epoch > 0 {
		// A read that saw a newer epoch tells a stale owner at once.
		_ = g.writer.Send(core.Request{Body: writer.Observe{Epoch: res.Epoch}})
	}
	return res, nil
}

// TakeOver makes this agent claim the group holding (topic, p).
func (a *Agent) TakeOver(ctx context.Context, topic string, p uint32) (writer.OwnershipResult, string, error) {
	return a.ownership(ctx, topic, p, writer.TakeOver{})
}

// HandOff asks this agent, as owner, to seal the group for successor.
func (a *Agent) HandOff(ctx context.Context, topic string, p uint32, successor string, force bool) (writer.OwnershipResult, string, error) {
	return a.ownership(ctx, topic, p, writer.HandOff{Successor: successor, Force: force})
}

func (a *Agent) ownership(ctx context.Context, topic string, p uint32, body any) (writer.OwnershipResult, string, error) {
	g, err := a.group(ctx, topic, p)
	if r, ok := asRefusal(err); ok {
		return writer.OwnershipResult{Code: r.Code, Reason: r.Reason}, "", nil
	}
	if err != nil {
		return writer.OwnershipResult{}, "", err
	}
	cg := g.cg
	out, err := g.writer.Call(ctx, body)
	if code, why, ok := runtimeRefusal(err); ok {
		return writer.OwnershipResult{Code: code, Reason: why}, cg, nil
	}
	if err != nil {
		return writer.OwnershipResult{}, cg, err
	}
	res := out.(writer.OwnershipResult)
	a.log.Info("ownership", "cg", cg, "request", fmt.Sprintf("%T", body), "code", res.Code.String(), "owner", res.Owner, "epoch", res.Epoch, "reason", res.Reason)
	return res, cg, nil
}

func (a *Agent) DescribePartition(ctx context.Context, topic string, p uint32) (PartitionInfo, *Refusal, error) {
	g, err := a.group(ctx, topic, p)
	if r, ok := asRefusal(err); ok {
		return PartitionInfo{}, r, nil
	}
	if err != nil {
		return PartitionInfo{}, nil, err
	}
	out, err := g.writer.Call(ctx, writer.Describe{})
	if code, why, ok := runtimeRefusal(err); ok {
		return PartitionInfo{}, &Refusal{Code: code, Reason: why}, nil
	}
	if err != nil {
		return PartitionInfo{}, nil, err
	}
	st := out.(writer.Status)
	info := PartitionInfo{
		Topic: topic, Partition: p, Owner: st.Owner, Epoch: st.Epoch, Head: st.Head, Sealed: st.Sealed,
		Successor: st.Successor, Checkpoint: st.Checkpoint, State: st.Phase, Reason: st.Reason,
	}
	ref := format.PartitionRef{Topic: topic, Partition: p}
	for _, ps := range st.Partitions {
		if ps.Ref == ref {
			info.Next, info.LogStart = ps.Next, ps.LogStart
		}
	}
	a.mu.Lock()
	if rev := a.topics[topic]; rev != nil {
		info.CG = rev.Group(p)
	}
	a.mu.Unlock()
	return info, nil, nil
}

func asRefusal(err error) (*Refusal, bool) {
	var r *Refusal
	if errors.As(err, &r) {
		return r, true
	}
	return nil, false
}

// runtimeRefusal maps runtime refusals for calls that change nothing.
func runtimeRefusal(err error) (core.Code, string, bool) {
	switch {
	case errors.Is(err, runtime.ErrUnavailable):
		return core.Unavailable, "write buffer full", true
	case errors.Is(err, runtime.ErrClosed):
		return core.Unavailable, "agent is shutting down", true
	}
	return 0, "", false
}

func (a *Agent) alerted(actor string, al core.Alert) {
	a.meters.alerts[al.Code].Add(1)
	logAlert(a.log, actor, al)
}
