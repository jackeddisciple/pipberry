package refmodel

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/format"
)

const (
	DefaultDedupWindow      = 5
	DefaultProducerExpiryMs = 7 * 24 * 60 * 60 * 1000
)

type Config struct {
	// DedupWindow is how many committed batches per (producer, partition)
	// keep their offsets for DUPLICATE answers.
	DedupWindow int
	// ProducerExpiryMs drops producer state after this much commit time without
	// a write. Commit timestamps are informational, so expiry only bounds memory.
	ProducerExpiryMs int64
}

func (c Config) withDefaults() Config {
	if c.DedupWindow <= 0 {
		c.DedupWindow = DefaultDedupWindow
	}
	if c.ProducerExpiryMs <= 0 {
		c.ProducerExpiryMs = DefaultProducerExpiryMs
	}
	return c
}

// Batch is one committed producer batch and the offsets it was given.
type Batch struct {
	Seq, First, Last uint64
}

type Verdict int

const (
	Accept Verdict = iota
	Duplicate
	DuplicateOutOfWindow
	OutOfOrderSequence
	UnknownProducer
)

func (v Verdict) String() string {
	switch v {
	case Accept:
		return "ACCEPT"
	case Duplicate:
		return "DUPLICATE"
	case DuplicateOutOfWindow:
		return "DUPLICATE_OUT_OF_WINDOW"
	case OutOfOrderSequence:
		return "OUT_OF_ORDER_SEQUENCE"
	default:
		return "UNKNOWN_PRODUCER"
	}
}

// Decision answers an incoming batch. Original is set for Duplicate.
type Decision struct {
	Verdict  Verdict
	Original Batch
}

// CheckProducer is what an owner answers for an incoming batch at the current head.
func (m *Model) CheckProducer(part format.PartitionRef, id format.UUID, seq uint64) Decision {
	return decide(m.producers[producerKey{part: part, id: id}], seq)
}

// CheckProducerAt is CheckProducer for a batch committed at nowMs: a
// producer idle for the expiry by then has no state.
func (m *Model) CheckProducerAt(part format.PartitionRef, id format.UUID, seq uint64, nowMs int64) Decision {
	cur := m.producers[producerKey{part: part, id: id}]
	if cur != nil && cur.expired(nowMs, m.cfg.ProducerExpiryMs) {
		cur = nil
	}
	return decide(cur, seq)
}

func decide(cur *producerEntry, seq uint64) Decision {
	switch {
	case cur == nil && seq == 0:
		return Decision{Verdict: Accept}
	case cur == nil:
		return Decision{Verdict: UnknownProducer}
	case seq == cur.lastSeq+1 && cur.lastSeq+1 != 0:
		return Decision{Verdict: Accept}
	case seq <= cur.lastSeq:
		for _, b := range cur.recent {
			if b.Seq == seq {
				return Decision{Verdict: Duplicate, Original: b}
			}
		}
		return Decision{Verdict: DuplicateOutOfWindow}
	default:
		return Decision{Verdict: OutOfOrderSequence}
	}
}

type producerKey struct {
	part format.PartitionRef
	id   format.UUID
}

type producerEntry struct {
	lastSeq     uint64
	lastWriteMs int64
	recent      []Batch // oldest first, at most DedupWindow
}

func (e *producerEntry) expired(nowMs, expiryMs int64) bool {
	return nowMs-e.lastWriteMs >= expiryMs
}

type producerTable map[producerKey]*producerEntry

// expire drops every entry idle for at least expiryMs at commit time nowMs.
func (t producerTable) expire(nowMs, expiryMs int64) {
	//pipberry:orderless deletes only
	for k, e := range t {
		if e.expired(nowMs, expiryMs) {
			delete(t, k)
		}
	}
}

// stagedProducers collects one record's producer updates so a rejected record
// changes nothing.
type stagedProducers struct {
	base    producerTable
	cfg     Config
	changes map[producerKey]*producerEntry
}

func (t producerTable) stage(cfg Config) *stagedProducers {
	return &stagedProducers{base: t, cfg: cfg, changes: map[producerKey]*producerEntry{}}
}

func (s *stagedProducers) lookup(k producerKey, nowMs int64) *producerEntry {
	if e, ok := s.changes[k]; ok {
		return e
	}
	if e := s.base[k]; e != nil && !e.expired(nowMs, s.cfg.ProducerExpiryMs) {
		return e
	}
	return nil
}

func (s *stagedProducers) commit(part format.PartitionRef, id format.UUID, b Batch, nowMs int64) error {
	k := producerKey{part: part, id: id}
	cur := s.lookup(k, nowMs)
	switch decide(cur, b.Seq).Verdict {
	case Accept:
	case UnknownProducer:
		return ErrUnknownProducer
	case Duplicate, DuplicateOutOfWindow:
		return ErrDuplicateSequence
	case OutOfOrderSequence:
		return ErrSequenceGap
	}
	next := &producerEntry{lastSeq: b.Seq, lastWriteMs: nowMs}
	if cur != nil {
		next.recent = append(next.recent, cur.recent...)
	}
	next.recent = append(next.recent, b)
	if n := len(next.recent) - s.cfg.DedupWindow; n > 0 {
		next.recent = slices.Delete(next.recent, 0, n)
	}
	s.changes[k] = next
	return nil
}

func (t producerTable) merge(s *stagedProducers) {
	//pipberry:orderless copies into a map by key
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
	Recent      []Batch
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
		out = append(out, ProducerState{
			Topic: k.part.Topic, Partition: k.part.Partition, ID: k.id,
			LastSeq: e.lastSeq, LastWriteMs: e.lastWriteMs, Recent: slices.Clone(e.recent),
		})
	}
	return out
}
