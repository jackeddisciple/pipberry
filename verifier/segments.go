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

// segments checks that everything the live log references is there.
func (a *audit) segments(ctx context.Context) error {
	missing := map[string]ref{}
	for _, cg := range slices.Sorted(maps.Keys(a.chains)) {
		c := a.chains[cg]
		for _, r := range c.refs {
			if _, ok := a.inv.segments[r.Segment]; ok || !c.live(r) {
				continue
			}
			if _, ok := missing[r.Segment]; !ok {
				missing[r.Segment] = r
			}
		}
	}
	return each(ctx, a.opts.Parallel, slices.Values(slices.Sorted(maps.Keys(missing))), func(ctx context.Context, key string) error {
		// It may have been uploaded after its key was passed.
		if ok, err := a.exists(ctx, key); ok || err != nil {
			return err
		}
		f, err := a.gone(ctx, key, missing[key])
		if err == nil && f != nil {
			a.found.add(*f)
		}
		return err
	})
}

// gone judges a segment that is not there and that r needs.
func (a *audit) gone(ctx context.Context, key string, r ref) (*Finding, error) {
	if trimmed, err := a.trimmedSince(ctx, r); trimmed || err != nil {
		return nil, err
	}
	return &Finding{Code: SegmentMissing, CG: r.cg, Gen: r.gen, Keys: []string{key},
		Message: fmt.Sprintf("the segment that holds %s up to offset %d is gone", nameOf(r.Partition), r.last)}, nil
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
			return false, nil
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
