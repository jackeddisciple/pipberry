package verifier

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// live is whether readers can still reach a batch.
func (c *chain) live(r ref) bool {
	p := c.parts[r.Partition]
	return p == nil || r.last >= p.logStart
}

// home is the object that holds the batch.
func (r *ref) home() string {
	if r.Inline() {
		return wire.CommitName(r.cg, r.gen)
	}
	return r.Segment
}

// segments checks that everything the live log references is there. Of the
// batches held inline only those are among the references whose record is not.
func (a *audit) segments(ctx context.Context) error {
	missing := map[string]ref{}
	for _, cg := range slices.Sorted(maps.Keys(a.chains)) {
		c := a.chains[cg]
		for _, r := range c.refs {
			key := r.home()
			if _, ok := a.inv.segments[key]; ok || !c.live(r) {
				continue
			}
			if _, ok := missing[key]; !ok {
				missing[key] = r
			}
		}
	}
	return each(ctx, a.opts.Parallel, slices.Values(slices.Sorted(maps.Keys(missing))), func(ctx context.Context, key string) error {
		r := missing[key]
		if !r.Inline() {
			// It may have been uploaded after its key was passed.
			if ok, err := a.exists(ctx, key); ok || err != nil {
				return err
			}
		}
		f, err := a.gone(ctx, key, r)
		if err == nil && f != nil {
			a.found.add(*f)
		}
		return err
	})
}

// gone judges a segment or a record that is not there and that r needs.
func (a *audit) gone(ctx context.Context, key string, r ref) (*Finding, error) {
	if trimmed, err := a.trimmedSince(ctx, r); trimmed || err != nil {
		return nil, err
	}
	what := "segment"
	if r.Inline() {
		what = "record"
	}
	return &Finding{Code: DataMissing, CG: r.cg, Gen: r.gen, Keys: []string{key},
		Message: fmt.Sprintf("the %s that holds %s up to offset %d is gone", what, nameOf(r.Partition), r.last)}, nil
}

// trimmedSince follows a chain past where it was listed, for a trim that
// lets a segment go.
func (a *audit) trimmedSince(ctx context.Context, r ref) (bool, error) {
	c := a.chains[r.cg]
	if grown, err := a.grown(ctx, c); err != nil || !grown {
		return false, err
	}
	for gen := c.head + 1; ; gen++ {
		raw, err := a.get(ctx, wire.CommitName(r.cg, gen), 0, 0)
		if errors.Is(err, ErrNotFound) {
			if pruned, err := a.passed(ctx, r.cg, gen); err != nil || !pruned {
				return false, err
			}
			ck, err := a.newest(ctx, r.cg)
			if err != nil || ck == nil || ck.Gen < gen {
				return false, err
			}
			for _, p := range ck.Partitions {
				if p.Partition == r.Partition && p.LogStart > r.last {
					return true, nil
				}
			}
			gen = ck.Gen
			continue
		}
		if err != nil {
			return false, err
		}
		commit, err := wire.DecodeCommit(raw)
		if err != nil {
			return false, nil
		}
		for _, t := range commit.Trims {
			if t.Partition == r.Partition && t.LogStart > r.last {
				return true, nil
			}
		}
	}
}

// newest reads a group's newest checkpoint, or nil if there is no sound one.
func (a *audit) newest(ctx context.Context, cg string) (*wire.Checkpoint, error) {
	var key string
	if err := a.src.List(ctx, "cg/"+cg+"/ckpt/", "", func(o Object) bool {
		key = o.Key
		return false
	}); err != nil || key == "" {
		return nil, err
	}
	raw, err := a.get(ctx, key, 0, 0)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ck, err := wire.DecodeCheckpoint(raw)
	if err != nil || flaw(wire.ParseKey(key).Gen, ck) != "" {
		return nil, nil
	}
	return ck, nil
}
