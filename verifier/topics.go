package verifier

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// topic is a topic's newest configuration.
type topic struct {
	once       sync.Once
	err        error
	exists     bool
	partitions uint32
	cgSize     uint32
	rules      rules
}

// topic reads a topic's revisions once. Chains ask for the topics they
// name, after they were listed, so a topic created during the audit is seen.
func (a *audit) topic(ctx context.Context, name string) (*topic, error) {
	a.mu.Lock()
	t := a.topics[name]
	if t == nil {
		t = &topic{rules: defaultRules}
		a.topics[name] = t
	}
	a.mu.Unlock()
	t.once.Do(func() { t.err = a.revisions(ctx, name, t) })
	return t, t.err
}

func (a *audit) revisions(ctx context.Context, name string, t *topic) error {
	var revs []uint64
	if err := a.src.List(ctx, "topics/"+name+"/", "", func(o Object) bool {
		if k := wire.ParseKey(o.Key); k.Kind == wire.TopicKey {
			revs = append(revs, k.Gen)
		}
		return true
	}); err != nil {
		return err
	}
	type revision struct {
		rev uint64
		raw []byte
	}
	var prev *wire.Topic
	var sum wire.Hash
	next := uint64(1)
	return inOrder(ctx, a.opts.Parallel, slices.Values(revs), func(ctx context.Context, rev uint64) (revision, error) {
		raw, err := a.get(ctx, wire.Key{Kind: wire.TopicKey, Topic: name, Gen: rev}.String(), 0, 0)
		return revision{rev, raw}, err
	}, func(r revision) error {
		t.exists = true
		f := Finding{Code: TopicRevisions, Gen: r.rev, Keys: []string{wire.Key{Kind: wire.TopicKey, Topic: name, Gen: r.rev}.String()}}
		if r.rev != next {
			f.Message = fmt.Sprintf("revisions %d to %d of topic %s are missing", next, r.rev-1, name)
			a.found.add(f)
			prev = nil
		}
		next = r.rev + 1
		v, err := wire.DecodeTopic(r.raw)
		if err != nil {
			a.unreadable(err, TopicRevisions, f)
			prev = nil
			return nil
		}
		if a.foreign(f, "cluster", v.Cluster, a.cluster) || a.foreign(f, "topic", v.Topic, name) {
			prev = nil
			return nil
		}
		if f.Message = revisionBreaks(prev, sum, r.rev, v); f.Message != "" {
			a.found.add(f)
		}
		prev, sum = v, wire.Sum(r.raw)
		t.partitions, t.cgSize = max(t.partitions, v.Partitions), v.CGSize
		t.rules = rules{window: v.Window, expiryMs: v.ExpiryMs}
		return nil
	})
}

func revisionBreaks(prev *wire.Topic, sum wire.Hash, rev uint64, v *wire.Topic) string {
	switch {
	case v.Rev != rev:
		return fmt.Sprintf("the record at revision %d says it is revision %d", rev, v.Rev)
	case (v.Prev == nil) != (rev == 1):
		return "only revision 1 has no link to the one before"
	case v.Prev != nil && v.Prev.Gen != rev-1:
		return fmt.Sprintf("links to revision %d, not %d", v.Prev.Gen, rev-1)
	case prev == nil:
		return ""
	case v.Prev.SHA256 != sum:
		return fmt.Sprintf("prev.sha256 does not match revision %d", rev-1)
	case v.Partitions < prev.Partitions:
		return fmt.Sprintf("partitions go down from %d to %d", prev.Partitions, v.Partitions)
	case v.TopicID != prev.TopicID || v.CGSize != prev.CGSize || v.Window != prev.Window || v.ExpiryMs != prev.ExpiryMs:
		return "changes the topic's ID, group size or producer rules, which are fixed"
	}
	return ""
}

func (a *audit) consumer(ctx context.Context, id consumerKey) error {
	key := func(gen uint64) string {
		return wire.Key{Kind: wire.OffsetKey, Group: id.group, Topic: id.Topic, Partition: id.Index, Gen: gen}.String()
	}
	runs := a.inv.consumers[id]
	next, linked := uint64(1), true
	var sum wire.Hash
	type stored struct {
		gen uint64
		raw []byte
	}
	return inOrder(ctx, a.opts.Parallel, generations(runs), func(ctx context.Context, gen uint64) (stored, error) {
		raw, err := a.get(ctx, key(gen), 0, 0)
		return stored{gen, raw}, err
	}, func(s stored) error {
		f := Finding{Code: ConsumerOffsets, Gen: s.gen, Keys: []string{key(s.gen)}}
		report := func(format string, args ...any) {
			f.Message = fmt.Sprintf("group %s on %s: ", id.group, nameOf(id.Partition)) + fmt.Sprintf(format, args...)
			a.found.add(f)
		}
		if s.gen != next {
			report("generations %d to %d are missing", next, s.gen-1)
			linked = false
		}
		next = s.gen + 1
		before, checked := sum, linked
		sum, linked = wire.Sum(s.raw), true
		o, err := wire.DecodeOffset(s.raw)
		if err != nil {
			a.unreadable(err, ConsumerOffsets, f)
			return nil
		}
		if a.foreign(f, "cluster", o.Cluster, a.cluster) || a.foreign(f, "group", o.Group, id.group) || a.foreign(f, "partition", nameOf(o.Partition), nameOf(id.Partition)) {
			return nil
		}
		switch {
		case o.Gen != s.gen:
			report("the record at generation %d says it is generation %d", s.gen, o.Gen)
		case (o.Prev == nil) != (s.gen == 1):
			report("only generation 1 has no link to the one before")
		case o.Prev != nil && o.Prev.Gen != s.gen-1:
			report("links to generation %d, not %d", o.Prev.Gen, s.gen-1)
		case o.Prev != nil && checked && o.Prev.SHA256 != before:
			report("prev.sha256 does not match generation %d", s.gen-1)
		}
		return a.withinLog(ctx, id, o.Offset, report)
	})
}

// withinLog checks that a consumer offset is not past the end of the log.
func (a *audit) withinLog(ctx context.Context, id consumerKey, offset uint64, report func(string, ...any)) error {
	t, err := a.topic(ctx, id.Topic)
	if err != nil {
		return err
	}
	var c *chain
	if t.cgSize > 0 {
		c = a.chains[fmt.Sprintf("%s.g%d", id.Topic, id.Index/t.cgSize)]
	}
	switch {
	case !t.exists || id.Index >= t.partitions:
		report("there is no such partition")
	case c == nil && offset > 0:
		report("offset %d is past the end of an empty log", offset)
	case c != nil:
		p := c.parts[id.Partition]
		if p == nil || !p.known || offset <= p.next {
			return nil
		}
		if grown, err := a.grown(ctx, c); err != nil || grown {
			return err
		}
		report("offset %d is past the end of the log at %d", offset, p.next)
	}
	return nil
}
