package verifier

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sync"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// chain is what an audited group turned out to hold.
type chain struct {
	cg      string
	records []span
	head    uint64
	parts   map[wire.Partition]*partition
	refs    []ref

	once  sync.Once
	newer bool
	err   error
}

// grown is whether the chain got longer after it was listed.
func (a *audit) grown(ctx context.Context, c *chain) (bool, error) {
	c.once.Do(func() { c.newer, c.err = a.exists(ctx, wire.CommitName(c.cg, c.head+1)) })
	return c.newer, c.err
}

func generations(runs []span) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for _, r := range runs {
			for gen := r.first; gen >= r.first && gen <= r.last; gen++ {
				if !yield(gen) {
					return
				}
			}
		}
	}
}

// step is one generation to look at: its record, its checkpoint or both. A
// step with a gap has neither, and stands for the generations before gen
// that are missing.
type step struct {
	gen                uint64
	record, checkpoint bool
	gap                uint64

	raw, rawCkpt []byte
	missing      bool
	commit       *wire.Commit
	err          error
	ckpt         *wire.Checkpoint
	ckptErr      error
}

// steps orders a group's keys for replay. checkpoints are ascending.
func steps(runs []span, checkpoints []uint64) iter.Seq[step] {
	return func(yield func(step) bool) {
		for i, r := range runs {
			for len(checkpoints) > 0 && checkpoints[0] < r.first {
				if !yield(step{gen: checkpoints[0], checkpoint: true}) {
					return
				}
				checkpoints = checkpoints[1:]
			}
			if i > 0 && !yield(step{gen: r.first - 1, gap: runs[i-1].last + 1}) {
				return
			}
			for gen := range generations(runs[i : i+1]) {
				s := step{gen: gen, record: true}
				if len(checkpoints) > 0 && checkpoints[0] == gen {
					s.checkpoint, checkpoints = true, checkpoints[1:]
				}
				if !yield(s) {
					return
				}
			}
		}
	}
}

func (a *audit) load(ctx context.Context, cg string, s step) (step, error) {
	var err error
	if s.record {
		s.raw, err = a.get(ctx, wire.CommitName(cg, s.gen), 0, 0)
		if s.missing = errors.Is(err, ErrNotFound); !s.missing && err != nil {
			return s, err
		}
		if !s.missing {
			s.commit, s.err = wire.DecodeCommit(s.raw)
			a.records.Add(1)
		}
	}
	if s.checkpoint {
		s.rawCkpt, err = a.get(ctx, checkpointName(cg, s.gen), 0, 0)
		if err != nil {
			s.checkpoint = false
			if errors.Is(err, ErrNotFound) {
				err = nil
			}
			return s, err
		}
		s.ckpt, s.ckptErr = wire.DecodeCheckpoint(s.rawCkpt)
		a.ckpts.Add(1)
	}
	return s, nil
}

func checkpointName(cg string, gen uint64) string {
	return wire.Key{Kind: wire.CheckpointKey, CG: cg, Gen: gen}.String()
}

// report files a finding about one generation of a group.
func (a *audit) report(cg string) func(Code, uint64, string, ...any) {
	return func(code Code, gen uint64, format string, args ...any) {
		key := wire.CommitName(cg, gen)
		if code == CheckpointState {
			key = checkpointName(cg, gen)
		}
		a.found.add(Finding{Code: code, CG: cg, Gen: gen, Keys: []string{key}, Message: fmt.Sprintf(format, args...)})
	}
}

// rulesOf looks a topic's producer rules up once per chain.
func (a *audit) rulesOf(ctx context.Context, failed *error) func(string) rules {
	known := map[string]rules{}
	return func(name string) rules {
		if r, ok := known[name]; ok {
			return r
		}
		t, err := a.topic(ctx, name)
		if err != nil {
			*failed = err
		}
		known[name] = t.rules
		return t.rules
	}
}

func (a *audit) chain(ctx context.Context, cg string) error {
	keys := a.inv.chains[cg]
	slices.Sort(keys.checkpoints)
	report := a.report(cg)
	var failed error
	r := newReplay(cg, a.rulesOf(ctx, &failed), a.opts.MaxSkew.Milliseconds(), report)

	c := &chain{cg: cg}
	if n := len(keys.records); n > 0 {
		c.head = keys.records[n-1].last
	}
	runs, checkpoints, resumed, err := a.resume(ctx, cg, c, keys, r)
	if err != nil {
		return err
	}
	if !resumed {
		runs, checkpoints = a.anchor(cg, keys, r)
	}
	c.records = runs
	if err := inOrder(ctx, a.opts.Parallel, steps(runs, checkpoints), func(ctx context.Context, s step) (step, error) {
		return a.load(ctx, cg, s)
	}, func(s step) error {
		a.replay(r, s)
		if s.gen%saveEachRecords == 0 {
			a.keep(r)
		}
		return failed
	}); err != nil {
		return err
	}
	a.keep(r)
	c.parts, c.refs = r.parts, r.refs
	a.mu.Lock()
	a.chains[cg] = c
	a.mu.Unlock()

	for _, gen := range checkpoints {
		if gen > c.head {
			if grown, err := a.grown(ctx, c); err != nil || grown {
				return err
			}
			report(CheckpointState, gen, "a checkpoint of generation %d in a chain that ends at %d", gen, c.head)
		}
	}
	if err := a.members(ctx, c); err != nil {
		return err
	}
	if keys.hint {
		return a.hint(ctx, c)
	}
	return nil
}

// keep saves how far a group was checked, if all of it is in order.
func (a *audit) keep(r *replay) {
	if a.opts.State != nil && r.exact && r.hashed && r.epoch != 0 && a.found.clean(r.cg) {
		a.opts.State.keep(r.cg, r.save())
	}
}

// resume continues from the state an earlier audit saved, after a look at
// the record it stopped at. A deep audit needs every reference and starts
// over.
func (a *audit) resume(ctx context.Context, cg string, c *chain, keys *chainKeys, r *replay) ([]span, []uint64, bool, error) {
	saved, ok := a.opts.State.chain(cg)
	if !ok {
		return nil, nil, false, nil
	}
	report := a.report(cg)
	if saved.Gen > c.head {
		grown, err := a.grown(ctx, c)
		if err != nil || grown {
			return nil, nil, false, err
		}
		a.opts.State.pin(cg)
		report(ChainGap, c.head+1, "the chain ends at generation %d and the last audit saw %d", c.head, saved.Gen)
		return nil, nil, false, nil
	}
	if first := keys.records[0]; saved.Gen < first.first || saved.Gen > first.last {
		return nil, nil, false, nil
	}
	raw, err := a.get(ctx, wire.CommitName(cg, saved.Gen), 0, 0)
	if err != nil {
		return nil, nil, false, err
	}
	if wire.Sum(raw) != saved.SHA256 {
		a.opts.State.pin(cg)
		report(HashLink, saved.Gen, "the record changed since the last audit")
		return nil, nil, false, nil
	}
	if a.opts.Mode == Deep {
		return nil, nil, false, nil
	}
	r.restore(saved)
	i, _ := slices.BinarySearch(keys.checkpoints, saved.Gen+1)
	return after(keys.records, saved.Gen), keys.checkpoints[i:], true, nil
}

// anchor decides where a chain starts. One without its genesis was pruned
// up to a checkpoint, and what is left below that is out of reach.
func (a *audit) anchor(cg string, keys *chainKeys, r *replay) ([]span, []uint64) {
	runs := keys.records
	if len(runs) == 0 || runs[0].first == 1 {
		return runs, keys.checkpoints
	}
	i := slices.IndexFunc(runs, func(s span) bool {
		return slices.ContainsFunc(keys.checkpoints, func(gen uint64) bool { return s.first-1 <= gen && gen <= s.last })
	})
	if i < 0 {
		a.report(cg)(ChainGap, runs[0].first, "the chain starts at generation %d and no checkpoint anchors it", runs[0].first)
		i = 0
	}
	for _, z := range runs[:i] {
		a.found.add(Finding{Code: ZombieCommit, CG: cg, Gen: z.first, Keys: []string{wire.CommitName(cg, z.first)},
			Message: fmt.Sprintf("%d records from generation %d, below the start of the chain at %d", z.last-z.first+1, z.first, runs[i].first)})
	}
	runs = runs[i:]
	r.lose(runs[0].first-1, nil)
	from, _ := slices.BinarySearch(keys.checkpoints, runs[0].first-1)
	return runs, keys.checkpoints[from:]
}

func (a *audit) replay(r *replay, s step) {
	f := Finding{CG: r.cg, Gen: s.gen, Keys: []string{wire.CommitName(r.cg, s.gen)}}
	switch {
	case s.gap > 0:
		// A checkpoint inside the gap already gave the state at its end.
		if !r.hashed || r.gen != s.gen {
			r.lose(s.gen, nil)
		}
		r.report(ChainGap, s.gap, "generations %d to %d are missing", s.gap, s.gen)
		return
	case s.missing:
		r.report(ChainGap, s.gen, "generation %d was listed and is gone", s.gen)
		r.lose(s.gen, nil)
	case s.record:
		sum := wire.Sum(s.raw)
		switch {
		case s.err != nil:
			a.unreadable(s.err, HashLink, f)
			r.lose(s.gen, &sum)
		case a.foreign(f, "cluster", s.commit.Cluster, a.cluster) || a.foreign(f, "group", s.commit.CG, r.cg):
			r.lose(s.gen, &sum)
		default:
			r.apply(s.gen, sum, s.commit)
		}
	}
	if !s.checkpoint {
		return
	}
	f.Keys = []string{checkpointName(r.cg, s.gen)}
	if !s.record && r.gen != s.gen {
		r.lose(s.gen, nil)
	}
	if s.err != nil {
		// The record is known to be damaged, so the checkpoint is the better
		// witness of what it was.
		r.hashed = false
	}
	if s.ckptErr != nil {
		a.unreadable(s.ckptErr, CheckpointState, f)
	} else if !a.foreign(f, "cluster", s.ckpt.Cluster, a.cluster) && !a.foreign(f, "group", s.ckpt.CG, r.cg) {
		r.checkpoint(s.gen, wire.Sum(s.rawCkpt), s.ckpt)
	}
}

// members checks a group's partitions against its topics.
func (a *audit) members(ctx context.Context, c *chain) error {
	for _, id := range slices.SortedFunc(maps.Keys(c.parts), byPartition) {
		t, err := a.topic(ctx, id.Topic)
		if err != nil {
			return err
		}
		f := Finding{Code: TopicRevisions, CG: c.cg}
		switch {
		case !t.exists:
			f.Message = fmt.Sprintf("the group serves %s and the topic has no revision", nameOf(id))
		case t.cgSize == 0:
		case id.Index >= t.partitions:
			f.Message = fmt.Sprintf("the group serves %s and the topic has %d partitions", nameOf(id), t.partitions)
		case c.cg != fmt.Sprintf("%s.g%d", id.Topic, id.Index/t.cgSize):
			f.Message = fmt.Sprintf("%s belongs to group %s.g%d", nameOf(id), id.Topic, id.Index/t.cgSize)
		}
		if f.Message != "" {
			a.found.add(f)
		}
	}
	return nil
}

func (a *audit) hint(ctx context.Context, c *chain) error {
	key := wire.Key{Kind: wire.HintKey, CG: c.cg}.String()
	raw, err := a.get(ctx, key, 0, 0)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	f := Finding{Severity: Warning, CG: c.cg, Keys: []string{key}, Consequence: checkOf(HintAhead).after}
	h, err := wire.DecodeHint(raw)
	if err != nil {
		a.unreadable(err, ObjectFormat, f)
		return nil
	}
	if a.foreign(f, "cluster", h.Cluster, a.cluster) || a.foreign(f, "group", h.CG, c.cg) || h.Head <= c.head {
		return nil
	}
	if grown, err := a.grown(ctx, c); err != nil || grown {
		return err
	}
	f.Code, f.Gen, f.Message = HintAhead, h.Head, fmt.Sprintf("the hint says the head is at least %d and the chain ends at %d", h.Head, c.head)
	a.found.add(f)
	return nil
}
