package format

import (
	"fmt"
	"math"
)

const (
	DefaultPruneStride Stride = 256
	MaxPruneStride     Stride = 1 << 20
	// PruneKeep is how many checkpoints keep the whole log after them: records
	// go only once their milestone is at or below the oldest of these.
	PruneKeep = 3
)

// Stride says which records of a cluster's chains are milestones: every
// Stride-th one, which is never deleted. Any other record may be, but only
// after the milestone that follows it was written. So a slot that reads 404
// was never filled if its milestone reads 404 after it. Zero means that no
// record is ever deleted.
type Stride uint64

func (s Stride) Validate() error {
	if s == 1 || s > MaxPruneStride {
		return fmt.Errorf("prune stride %d is not in 2..%d", s, MaxPruneStride)
	}
	return nil
}

// Milestone returns the generation that must exist before the record at gen
// may be deleted, or 0 if that record is never deleted.
func (s Stride) Milestone(gen uint64) uint64 {
	if s == 0 || gen <= 1 || gen%uint64(s) == 0 || gen > math.MaxUint64-uint64(s) {
		return 0
	}
	return gen - gen%uint64(s) + uint64(s)
}
