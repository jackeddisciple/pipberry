package verifier

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// audit is one run over one bucket.
//
// The bucket may be written to meanwhile. Records are immutable and only
// ever added, so what was listed can be read later; what a newer write could
// explain is looked up again before it is reported.
type audit struct {
	src   Source
	opts  Options
	found *findings
	slots chan struct{}

	cluster  string
	stride   uint64 // 0 unless records may have been pruned
	inv      inventory
	mu       sync.Mutex
	topics   map[string]*topic
	chains   map[string]*chain
	read     atomic.Uint64
	bytes    atomic.Uint64
	records  atomic.Uint64
	ckpts    atomic.Uint64
	unjudged atomic.Uint64

	segmentsRead uint64
}

// Run audits a bucket. Whatever keeps it from finishing is in the report.
func Run(ctx context.Context, src Source, opts Options) *Report {
	opts = opts.withDefaults()
	started := time.Now()
	a := &audit{src: src, opts: opts, found: newFindings(opts.State.forget), slots: make(chan struct{}, opts.Parallel), topics: map[string]*topic{}, chains: map[string]*chain{}}
	save := opts.State.saving()
	err := errors.Join(a.run(ctx), save())

	rep := &Report{
		Verifier: opts.Version, Mode: opts.Mode, Target: opts.Target, Cluster: a.cluster,
		Started: started.UTC().Format(time.RFC3339), TookMs: time.Since(started).Milliseconds(),
		Complete: true, Sample: opts.Sample, ObjectsRead: a.read.Load(), BytesRead: a.bytes.Load(), Findings: a.found.sorted(), unjudged: a.unjudged.Load(),
		Summary: Summary{
			Groups: uint64(len(a.chains)), Records: a.records.Load(), Checkpoints: a.ckpts.Load(), Topics: a.topicCount(),
			Consumers: uint64(len(a.inv.consumers)), Segments: uint64(len(a.inv.segments)), SegmentsRead: a.segmentsRead,
			Errors: a.found.counts[Error], Warnings: a.found.counts[Warning], Info: a.found.counts[Info],
		},
	}
	if m, ok := src.(Metered); ok {
		rep.Requests = m.Requests()
		rep.EstimatedCostUSD, rep.S3CostUSD = opts.Prices.cost(rep.Requests), S3Prices.cost(rep.Requests)
	}
	switch {
	case err != nil:
		rep.Complete, rep.Reason = false, err.Error()
	case rep.unjudged > 0:
		rep.Complete, rep.Reason = false, "some objects are of a format this verifier does not know"
	}
	return rep
}

func (a *audit) topicCount() (n uint64) {
	for _, t := range a.topics {
		if t.exists {
			n++
		}
	}
	return n
}

func (a *audit) run(ctx context.Context) error {
	if err := a.clusterRecord(ctx); err != nil {
		return err
	}
	if a.opts.Mode == Quick {
		return a.quick(ctx)
	}
	if err := a.opts.State.about(a.cluster); err != nil {
		return err
	}
	if err := a.list(ctx); err != nil {
		return err
	}
	if err := a.affordable(); err != nil {
		return err
	}
	for _, cg := range a.opts.State.groups() {
		if a.inv.chains[cg] == nil {
			a.opts.State.pin(cg)
			a.found.add(Finding{Code: ChainGap, CG: cg, Gen: 1, Message: "the last audit saw this group and it is gone"})
		}
	}
	if err := each(ctx, a.opts.Parallel, slices.Values(slices.Sorted(maps.Keys(a.inv.chains))), a.chain); err != nil {
		return err
	}
	if err := each(ctx, a.opts.Parallel, slices.Values(slices.Sorted(maps.Keys(a.inv.topics))), func(ctx context.Context, name string) error {
		_, err := a.topic(ctx, name)
		return err
	}); err != nil {
		return err
	}
	if err := each(ctx, a.opts.Parallel, slices.Values(slices.SortedFunc(maps.Keys(a.inv.consumers), byConsumer)), a.consumer); err != nil {
		return err
	}
	if err := each(ctx, a.opts.Parallel, slices.Values(a.inv.heartbeats), a.heartbeat); err != nil {
		return err
	}
	if err := a.segments(ctx); err != nil || a.opts.Mode != Deep {
		return err
	}
	return a.deep(ctx)
}

// affordable refuses an audit whose reads would not fit the budget, before
// spending any of it on them.
func (a *audit) affordable() error {
	m, ok := a.src.(Metered)
	if !ok || m.Budget().ClassB == 0 {
		return nil
	}
	reads := uint64(len(a.inv.topics) + len(a.inv.heartbeats))
	count := func(runs []span) {
		for _, r := range runs {
			reads += r.last - r.first + 1
		}
	}
	for cg, c := range a.inv.chains {
		if saved, ok := a.opts.State.chain(cg); ok && a.opts.Mode != Deep {
			count(after(c.records, saved.Gen))
		} else {
			count(c.records)
		}
		reads += uint64(len(c.checkpoints))
		if c.hint {
			reads++
		}
	}
	for _, runs := range a.inv.consumers {
		count(runs)
	}
	if a.opts.Mode == Deep {
		for key := range a.inv.segments {
			if a.opts.sampled(key) && !a.opts.State.checked(key) {
				reads++
			}
		}
	}
	if left := m.Budget().ClassB - m.Requests().ClassB; reads > left {
		return fmt.Errorf("the audit needs at least %d more GETs and the request budget leaves %d", reads, left)
	}
	return nil
}

// get reads size bytes of an object from offset, or all of it for 0 and 0,
// within the limit on reads in flight.
func (a *audit) get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	select {
	case a.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	defer func() { <-a.slots }()
	b, err := a.src.Get(ctx, key, offset, size)
	if err == nil {
		a.read.Add(1)
		a.bytes.Add(uint64(len(b)))
	}
	return b, err
}

func (a *audit) exists(ctx context.Context, key string) (bool, error) {
	_, err := a.get(ctx, key, 0, 1)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// unreadable reports an object that does not decode. shape is the code for
// one that would, were it in canonical form.
func (a *audit) unreadable(err error, shape Code, f Finding) {
	f.Code, f.Message = ObjectFormat, err.Error()
	switch {
	case errors.Is(err, wire.ErrVersion):
		if f.Severity == "" {
			a.unjudged.Add(1)
		}
	case errors.Is(err, wire.ErrNotCanonical):
		f.Code = shape
	}
	a.found.add(f)
}

// foreign reports an object that names something its key does not.
func (a *audit) foreign(f Finding, what, says, want string) bool {
	if says == want || want == "" {
		return false
	}
	f.Code, f.Message = ObjectFormat, fmt.Sprintf("the object says its %s is %s, not %s", what, says, want)
	a.found.add(f)
	return true
}

func (a *audit) clusterRecord(ctx context.Context) error {
	key := wire.Key{Kind: wire.ClusterKey}.String()
	raw, err := a.get(ctx, key, 0, 0)
	if errors.Is(err, ErrNotFound) {
		a.found.add(Finding{Code: ClusterRecord, Keys: []string{key}, Message: "there is no cluster.json"})
		return nil
	}
	if err != nil {
		return err
	}
	c, err := wire.DecodeCluster(raw)
	if err != nil {
		if errors.Is(err, wire.ErrVersion) {
			a.unjudged.Add(1)
		}
		a.found.add(Finding{Code: ClusterRecord, Keys: []string{key}, Message: err.Error()})
		return nil
	}
	a.cluster, a.stride = c.Cluster, c.PruneStride
	return nil
}

func (a *audit) heartbeat(ctx context.Context, agent string) error {
	key := wire.Key{Kind: wire.HeartbeatKey, Agent: agent}.String()
	raw, err := a.get(ctx, key, 0, 0)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	f := Finding{Severity: Warning, Keys: []string{key}, Consequence: "Agents ignore it"}
	h, err := wire.DecodeHeartbeat(raw)
	if err != nil {
		a.unreadable(err, ObjectFormat, f)
	} else if !a.foreign(f, "cluster", h.Cluster, a.cluster) {
		a.foreign(f, "agent", h.Agent, agent)
	}
	return nil
}

// span is a run of generations with none missing.
type span struct{ first, last uint64 }

// extend adds the next larger generation to a list of runs.
func extend(runs []span, gen uint64) []span {
	if n := len(runs); n > 0 && runs[n-1].last+1 == gen {
		runs[n-1].last = gen
		return runs
	}
	return append(runs, span{gen, gen})
}

type chainKeys struct {
	records     []span
	checkpoints []uint64
	hint        bool
}

type consumerKey struct {
	group string
	wire.Partition
}

func byConsumer(a, b consumerKey) int {
	if c := strings.Compare(a.group, b.group); c != 0 {
		return c
	}
	return byPartition(a.Partition, b.Partition)
}

// inventory is what a listing found.
type inventory struct {
	chains     map[string]*chainKeys
	consumers  map[consumerKey][]span
	topics     map[string]bool
	segments   map[string]int64
	heartbeats []string
}

// list walks the whole prefix. The two large parts are listed next to the
// rest, not after it.
func (a *audit) list(ctx context.Context) error {
	a.inv = inventory{chains: map[string]*chainKeys{}, consumers: map[consumerKey][]span{}, topics: map[string]bool{}, segments: map[string]int64{}}
	large := []string{"cg/", "seg/"}
	return each(ctx, 3, slices.Values(append(large, "")), func(ctx context.Context, prefix string) error {
		if prefix != "" {
			return a.src.List(ctx, prefix, "", a.file)
		}
		for after, more := "", true; more; {
			more = false
			if err := a.src.List(ctx, "", after, func(o Object) bool {
				for _, p := range large {
					if strings.HasPrefix(o.Key, p) {
						after, more = p+"\U0010FFFF", true
						return false
					}
				}
				return a.file(o)
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (a *audit) file(o Object) bool {
	k := wire.ParseKey(o.Key)
	a.mu.Lock()
	defer a.mu.Unlock()
	switch k.Kind {
	case wire.ClusterKey:
	case wire.TopicKey:
		a.inv.topics[k.Topic] = true
	case wire.CommitKey, wire.CheckpointKey, wire.HintKey:
		c := a.inv.chains[k.CG]
		if c == nil {
			c = &chainKeys{}
			a.inv.chains[k.CG] = c
		}
		c.file(k)
	case wire.OffsetKey:
		id := consumerKey{k.Group, wire.Partition{Topic: k.Topic, Index: k.Partition}}
		a.inv.consumers[id] = extend(a.inv.consumers[id], k.Gen)
	case wire.SegmentKey:
		a.inv.segments[o.Key] = o.Size
	case wire.HeartbeatKey:
		a.inv.heartbeats = append(a.inv.heartbeats, k.Agent)
	case wire.UnknownKey:
		a.found.add(Finding{Code: UnknownKey, Keys: []string{o.Key}, Message: "not a key Pipberry writes"})
	}
	return true
}

func (c *chainKeys) file(k wire.Key) {
	switch k.Kind {
	case wire.CommitKey:
		c.records = extend(c.records, k.Gen)
	case wire.CheckpointKey:
		c.checkpoints = append(c.checkpoints, k.Gen)
	case wire.HintKey:
		c.hint = true
	default:
	}
}
