package coretest

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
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

// Zombie puts an epoch change by agent into the slot after st, as an agent
// does whose takeover arrives after the record there was pruned. It returns
// the state that agent would then believe in.
func Zombie(t testing.TB, s *memory.Store, st *chain.State, agent string) *chain.State {
	t.Helper()
	c := ownership.EpochChange(st, agent, format.ReasonTakeover, "01HV0000000000000000000000", 1)
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	next := st.Clone()
	if err := next.Apply(c, raw); err != nil {
		t.Fatal(err)
	}
	if r := s.Put(t.Context(), store.PutRequest{Key: format.LogKey(c.CG, c.Gen), Body: raw, Cond: store.IfAbsent()}); r.Outcome != store.OK {
		t.Fatalf("slot %d is not empty: %v", c.Gen, r.Outcome)
	}
	return next
}
