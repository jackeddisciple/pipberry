package coretest

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Prune deletes from s what a cluster with this stride may lose of cg once
// its third newest checkpoint is at anchor, and returns the generations.
func Prune(t testing.TB, s *memory.Store, cg string, stride format.Stride, anchor uint64) []uint64 {
	t.Helper()
	b := s.Snapshot()
	var gone []uint64
	for gen := uint64(1); gen < anchor; gen++ {
		raw, ok := b[format.LogKey(cg, gen)]
		if m := stride.Milestone(gen); !ok || m == 0 || m > anchor {
			continue
		}
		c, err := format.DecodeCommit(raw)
		if err != nil {
			t.Fatal(err)
		}
		if c.Kind == format.KindEpochChange {
			continue
		}
		s.Delete(t.Context(), format.LogKey(cg, gen))
		gone = append(gone, gen)
	}
	return gone
}
