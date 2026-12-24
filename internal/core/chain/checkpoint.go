package chain

import (
	"errors"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

var ErrCheckpoint = errors.New("chain: checkpoint does not describe a valid state")

// Checkpoint is the state at its head as a checkpoint record. manifest must
// list the appends in (manifest.From, head]; prev names the checkpoint at
// manifest.From when one was written. Nothing else goes in, so the bytes
// follow from the chain alone.
func (s *State) Checkpoint(manifest format.Manifest, prev *format.PrevLink) *format.Checkpoint {
	ck := &format.Checkpoint{
		Format: format.ManifestFormat(manifest), Cluster: s.cluster, CG: s.cg, Gen: s.head, SHA256: s.headHash, CreatedMs: s.headMs,
		Epoch: s.epoch, Owner: s.owner, Sealed: s.sealed, Successor: s.successor, Manifest: manifest,
	}
	if prev != nil && prev.Gen == manifest.From {
		p := *prev
		ck.Prev = &p
	}
	at := map[format.PartitionRef]int{}
	for _, ref := range s.Partitions() {
		p := s.parts[ref]
		at[ref] = len(ck.Partitions)
		ck.Partitions = append(ck.Partitions, format.CheckpointPartition{Topic: ref.Topic, Partition: ref.Partition, Next: p.Next, LogStart: p.LogStart})
	}
	for _, ps := range s.producers.Snapshot() {
		cp := &ck.Partitions[at[ps.Part]]
		st := format.ProducerState{ID: ps.ID, LastSeq: ps.LastSeq, LastWriteMs: ps.LastWriteMs}
		for _, b := range ps.Recent {
			st.Recent = append(st.Recent, format.ProducerBatch{Seq: b.Seq, First: b.First, Last: b.Last})
		}
		cp.Producers = append(cp.Producers, st)
	}
	return ck
}

// FromCheckpoint rebuilds the state a checkpoint describes, for replay to
// continue from record ck.Gen + 1. cfg must be the group's producer rules.
func FromCheckpoint(ck *format.Checkpoint, cfg producer.Config) (*State, error) {
	if err := ck.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCheckpoint, err)
	}
	s := New(cfg)
	s.cluster, s.cg = ck.Cluster, ck.CG
	s.head, s.headHash, s.headMs = ck.Gen, ck.SHA256, ck.CreatedMs
	s.epoch, s.owner, s.sealed, s.successor = ck.Epoch, ck.Owner, ck.Sealed, ck.Successor
	var states []producer.State
	for i := range ck.Partitions {
		p := &ck.Partitions[i]
		s.parts[p.Ref()] = &Partition{Next: p.Next, LogStart: p.LogStart}
		for _, ps := range p.Producers {
			st := producer.State{Key: producer.Key{Part: p.Ref(), ID: ps.ID}, LastSeq: ps.LastSeq, LastWriteMs: ps.LastWriteMs}
			for _, b := range ps.Recent {
				st.Recent = append(st.Recent, producer.Batch{Seq: b.Seq, First: b.First, Last: b.Last})
			}
			states = append(states, st)
		}
	}
	t, err := producer.Restore(cfg, states, ck.CreatedMs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCheckpoint, err)
	}
	s.producers = t
	return s, nil
}

// Delta collects the appends after a checkpoint for the next one's
// manifest, which covers (From, Through]. Past Limit commits it forgets the
// oldest, and the manifest then starts later, without a link to the
// previous checkpoint.
type Delta struct {
	From uint64
	// Through is the last generation offered to Add.
	Through uint64
	Commits []format.ManifestCommit
	Limit   int
}

// DefaultDeltaLimit keeps a few checkpoint intervals of appends in memory.
const DefaultDeltaLimit = 4096

// NewDelta starts a delta after generation from.
func NewDelta(from uint64) Delta { return Delta{From: from, Through: from} }

// Add takes the record at the next generation and keeps it if it is an
// append, but for inline data, which a manifest only names. After a gap
// nothing before c is known, so the manifest restarts.
func (d *Delta) Add(c *format.Commit) {
	switch {
	case c.Gen <= d.Through:
		return
	case c.Gen != d.Through+1:
		d.From, d.Commits = c.Gen-1, nil
	}
	d.Through = c.Gen
	if c.Kind == format.KindAppend {
		d.Commits = append(d.Commits, format.ManifestCommit{Gen: c.Gen, CreatedMs: c.CreatedMs, Entries: format.NamedEntries(c.Entries)})
		d.trim()
	}
}

// Extend appends o, a delta that starts where d ends. Any other o replaces d.
func (d *Delta) Extend(o Delta) {
	if o.From != d.Through {
		limit := d.Limit
		*d = o.Clone()
		d.Limit = limit
		d.trim()
		return
	}
	d.Commits = append(d.Commits, o.Commits...)
	d.Through = max(d.Through, o.Through)
	d.trim()
}

func (d *Delta) trim() {
	limit := d.Limit
	if limit <= 0 {
		limit = DefaultDeltaLimit
	}
	if n := len(d.Commits) - limit; n > 0 {
		d.From = d.Commits[n-1].Gen
		d.Commits = slices.Delete(d.Commits, 0, n)
	}
}

// Manifest lists the collected appends up to gen.
func (d *Delta) Manifest(gen uint64) format.Manifest {
	m := format.Manifest{From: d.From}
	for _, c := range d.Commits {
		if c.Gen <= gen {
			m.Commits = append(m.Commits, c)
		}
	}
	return m
}

// Advance forgets everything up to a checkpoint written at gen.
func (d *Delta) Advance(gen uint64) {
	if gen <= d.From {
		return
	}
	d.From, d.Through = gen, max(d.Through, gen)
	d.Commits = slices.DeleteFunc(d.Commits, func(c format.ManifestCommit) bool { return c.Gen <= gen })
}

func (d *Delta) Clone() Delta {
	return Delta{From: d.From, Through: d.Through, Commits: slices.Clone(d.Commits), Limit: d.Limit}
}
