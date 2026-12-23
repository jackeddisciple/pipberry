package verifier

import (
	"context"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// quick looks at the ends of every group: the newest checkpoint, the record
// it anchors and the head. Keys are skipped, not listed, so it costs a few
// requests per group however long the chains are.
func (a *audit) quick(ctx context.Context) error {
	names, err := a.under(ctx, "topics/")
	if err != nil {
		return err
	}
	if err := each(ctx, a.opts.Parallel, slices.Values(names), func(ctx context.Context, name string) error {
		_, err := a.topic(ctx, name)
		return err
	}); err != nil {
		return err
	}
	groups, err := a.under(ctx, "cg/")
	if err != nil {
		return err
	}
	return each(ctx, a.opts.Parallel, slices.Values(groups), a.ends)
}

// under names what is directly below a prefix.
func (a *audit) under(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	for after, more := "", true; more; {
		more = false
		if err := a.src.List(ctx, prefix, after, func(o Object) bool {
			name, _, _ := strings.Cut(o.Key[len(prefix):], "/")
			names, after, more = append(names, name), prefix+name+"/\U0010FFFF", true
			return false
		}); err != nil {
			return nil, err
		}
	}
	return names, nil
}

func (a *audit) ends(ctx context.Context, cg string) error {
	keys := &chainKeys{}
	first := func(o Object) bool {
		keys.file(wire.ParseKey(o.Key))
		return false
	}
	if err := a.src.List(ctx, "cg/"+cg+"/ckpt/", "", first); err != nil {
		return err
	}
	log := func(after string) error {
		return a.src.List(ctx, "cg/"+cg+"/log/", after, func(o Object) bool {
			if k := wire.ParseKey(o.Key); k.Kind == wire.CommitKey {
				keys.file(k)
			}
			return true
		})
	}
	if len(keys.checkpoints) > 0 && keys.checkpoints[0] > 1 {
		if err := log(wire.CommitName(cg, keys.checkpoints[0]-1)); err != nil {
			return err
		}
	}
	if len(keys.records) == 0 {
		if err := log(""); err != nil {
			return err
		}
	}
	report := a.report(cg)
	c := &chain{cg: cg, records: keys.records}
	a.mu.Lock()
	a.chains[cg] = c
	a.mu.Unlock()
	if len(keys.records) == 0 {
		report(ChainGap, 1, "the group has no records")
		return nil
	}
	c.head = keys.records[len(keys.records)-1].last
	if a.stride != 0 && len(keys.checkpoints) > 0 && keys.checkpoints[0] > c.head {
		// The whole log was listed, and older records may have been pruned.
		keys.records = keys.records[len(keys.records)-1:]
	}
	for i, r := range keys.records[1:] {
		report(ChainGap, keys.records[i].last+1, "generations %d to %d are missing", keys.records[i].last+1, r.first-1)
	}

	var failed error
	r := newReplay(cg, a.rulesOf(ctx, &failed), a.opts.MaxSkew.Milliseconds(), report)
	var look []step
	if len(keys.checkpoints) == 0 {
		if first := keys.records[0].first; first != 1 {
			report(ChainGap, 1, "the chain starts at generation %d and no checkpoint anchors it", first)
		}
	} else if gen := keys.checkpoints[0]; gen <= c.head {
		look = append(look, step{gen: gen, record: gen >= keys.records[0].first, checkpoint: true})
	} else if grown, err := a.grown(ctx, c); err != nil {
		return err
	} else if !grown {
		report(CheckpointState, gen, "a checkpoint of generation %d in a chain that ends at %d", gen, c.head)
	}
	if len(look) == 0 || look[0].gen != c.head {
		look = append(look, step{gen: c.head, record: true})
	}
	var epoch uint64
	for _, s := range look {
		s, err := a.load(ctx, cg, s)
		if err != nil {
			return err
		}
		if s.gen != r.gen+1 {
			r.lose(s.gen-1, nil)
		}
		if a.replay(r, s); failed != nil {
			return failed
		}
		if r.epoch != 0 && r.epoch < epoch {
			report(EpochRule, s.gen, "written at epoch %d after a checkpoint at epoch %d", r.epoch, epoch)
		}
		epoch = r.epoch
	}
	return a.hint(ctx, c)
}
