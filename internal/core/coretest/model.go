package coretest

import (
	"fmt"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Bucket is a store snapshot keyed by object key. It resolves segments for
// the reference model, so replays check rule 4 (intents) too.
type Bucket map[string][]byte

func (b Bucket) Segment(key string) (refmodel.SegmentInfo, bool) {
	raw, ok := b[key]
	if !ok {
		return refmodel.SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(raw)
	if err != nil {
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(seg), true
}

// Replay runs the group's chain in b through the reference model from
// genesis to the first missing generation. A log key past that point is a
// detached record and an error, like any record the model rejects.
func (b Bucket) Replay(cg string, rules producer.Config) (refmodel.State, []*format.Commit, error) {
	m, recs, err := b.Model(cg, rules)
	if err != nil {
		return refmodel.State{}, nil, err
	}
	return m.State(), recs, nil
}

// Model is Replay returning the reference model itself, to ask it what an
// owner would answer next.
func (b Bucket) Model(cg string, rules producer.Config) (*refmodel.Model, []*format.Commit, error) {
	m := refmodel.New(refmodel.Config{DedupWindow: rules.Window, ProducerExpiryMs: rules.ExpiryMs}, b)
	var recs []*format.Commit
	for gen := uint64(1); ; gen++ {
		raw, ok := b[format.LogKey(cg, gen)]
		if !ok {
			break
		}
		if err := m.ApplyBytes(raw); err != nil {
			return nil, nil, fmt.Errorf("record %d breaks the chain: %w", gen, err)
		}
		c, _ := format.DecodeCommit(raw)
		recs = append(recs, c)
	}
	for _, key := range core.SortedKeys(b) {
		if !strings.HasPrefix(key, "cg/"+cg+"/log/") {
			continue
		}
		if _, gen, err := format.ParseLogKey(key); err != nil || gen > uint64(len(recs)) {
			return nil, nil, fmt.Errorf("stray or detached log key %s", key)
		}
	}
	return m, recs, nil
}

// ModelState is s in the reference model's terms, for direct comparison.
func ModelState(s *chain.State) refmodel.State {
	out := refmodel.State{Cluster: s.Cluster(), CG: s.CG(), Head: s.Head(), HeadHash: s.HeadHash(), Epoch: s.Epoch(), Owner: s.Owner(), Sealed: s.Sealed(), Successor: s.Successor(), Producers: []refmodel.ProducerState{}}
	for _, ref := range s.Partitions() {
		p, _ := s.Partition(ref)
		out.Partitions = append(out.Partitions, refmodel.PartitionState{Topic: ref.Topic, Partition: ref.Partition, NextOffset: p.Next, LogStart: p.LogStart})
	}
	for _, ps := range s.Producers().Snapshot() {
		st := refmodel.ProducerState{Topic: ps.Part.Topic, Partition: ps.Part.Partition, ID: ps.ID, LastSeq: ps.LastSeq, LastWriteMs: ps.LastWriteMs}
		for _, b := range ps.Recent {
			st.Recent = append(st.Recent, refmodel.Batch{Seq: b.Seq, First: b.First, Last: b.Last})
		}
		out.Producers = append(out.Producers, st)
	}
	return out
}
