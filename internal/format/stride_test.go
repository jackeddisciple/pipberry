package format

import (
	"math"
	"testing"
)

func TestMilestones(t *testing.T) {
	for _, c := range []struct {
		stride    Stride
		gen, want uint64
	}{
		{0, 7, 0}, {8, 0, 0}, {8, 1, 0}, {8, 2, 8}, {8, 7, 8}, {8, 8, 0}, {8, 9, 16}, {8, 16, 0},
		{2, 2, 0}, {2, 3, 4}, {8, math.MaxUint64, 0}, {8, math.MaxUint64 - 8, math.MaxUint64 - 7},
	} {
		if got := c.stride.Milestone(c.gen); got != c.want {
			t.Errorf("stride %d, gen %d: got %d, want %d", c.stride, c.gen, got, c.want)
		}
	}
	for s, ok := range map[Stride]bool{0: true, 1: false, 2: true, DefaultPruneStride: true, MaxPruneStride: true, MaxPruneStride + 1: false} {
		if (s.Validate() == nil) != ok {
			t.Errorf("stride %d: %v", s, s.Validate())
		}
	}
}
