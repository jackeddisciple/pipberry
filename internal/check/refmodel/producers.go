package refmodel

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/format"
)

type Config struct{}

func (c Config) withDefaults() Config { return c }

// Batch is one committed producer batch and the offsets it was given.
type Batch struct {
	Seq, First, Last uint64
}

type producerKey struct {
	part format.PartitionRef
	id   format.UUID
}

type producerEntry struct {
	lastSeq     uint64
	lastWriteMs int64
}

type producerTable map[producerKey]*producerEntry

// stagedProducers collects one record's producer updates so a rejected record
// changes nothing.
type stagedProducers struct {
	base    producerTable
	changes map[producerKey]*producerEntry
}

func (t producerTable) stage() *stagedProducers {
	return &stagedProducers{base: t, changes: map[producerKey]*producerEntry{}}
}

func (s *stagedProducers) lookup(k producerKey) *producerEntry {
	if e, ok := s.changes[k]; ok {
		return e
	}
	return s.base[k]
}

func (s *stagedProducers) commit(part format.PartitionRef, id format.UUID, b Batch, nowMs int64) error {
	k := producerKey{part: part, id: id}
	cur := s.lookup(k)
	switch {
	case cur == nil && b.Seq != 0:
		return ErrUnknownProducer
	case cur != nil && b.Seq <= cur.lastSeq:
		return ErrDuplicateSequence
	case cur != nil && b.Seq != cur.lastSeq+1:
		return ErrSequenceGap
	}
	s.changes[k] = &producerEntry{lastSeq: b.Seq, lastWriteMs: nowMs}
	return nil
}

func (t producerTable) merge(s *stagedProducers) {
	for k, e := range s.changes {
		t[k] = e
	}
}

type ProducerState struct {
	Topic       string
	Partition   uint32
	ID          format.UUID
	LastSeq     uint64
	LastWriteMs int64
}

func (t producerTable) snapshot() []ProducerState {
	keys := make([]producerKey, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b producerKey) int {
		return cmp.Or(comparePartition(a.part, b.part), bytes.Compare(a.id[:], b.id[:]))
	})
	out := make([]ProducerState, 0, len(keys))
	for _, k := range keys {
		e := t[k]
		out = append(out, ProducerState{Topic: k.part.Topic, Partition: k.part.Partition, ID: k.id, LastSeq: e.lastSeq, LastWriteMs: e.lastWriteMs})
	}
	return out
}
