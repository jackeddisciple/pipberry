package refmodel

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/format"
)

var (
	ErrMalformed         = errors.New("refmodel: malformed record")
	ErrNoGenesis         = errors.New("refmodel: chain must start with exactly one genesis")
	ErrWrongGroup        = errors.New("refmodel: record belongs to another cluster or group")
	ErrGeneration        = errors.New("refmodel: generation is not head+1")
	ErrPrevHash          = errors.New("refmodel: prev hash does not match the head")
	ErrEpoch             = errors.New("refmodel: epoch is not the epoch in effect")
	ErrNotOwner          = errors.New("refmodel: writer is not the owner in effect")
	ErrSealed            = errors.New("refmodel: only an epoch change may follow a seal")
	ErrUnknownPartition  = errors.New("refmodel: partition is not in this group")
	ErrOffsetGap         = errors.New("refmodel: offsets do not start at the next offset")
	ErrUnknownSegment    = errors.New("refmodel: referenced segment is unknown")
	ErrIntent            = errors.New("refmodel: segment does not list this slot among its intents")
	ErrBlockMismatch     = errors.New("refmodel: block range or hash does not match the segment footer")
	ErrDuplicateSequence = errors.New("refmodel: producer sequence already committed")
	ErrSequenceGap       = errors.New("refmodel: producer sequence is not last+1")
	ErrUnknownProducer   = errors.New("refmodel: new producer must start at sequence 0")
	ErrTrimBackwards     = errors.New("refmodel: log start moves backwards")
	ErrTrimPastNext      = errors.New("refmodel: log start passes the next offset")
)

// Slot is a (commit group, generation) position a segment may be committed at.
type Slot struct {
	CG  string
	Gen uint64
}

// BlockLocation is one footer entry of a segment.
type BlockLocation struct {
	Offset uint64
	Length uint32
	SHA256 format.Hash
}

type SegmentInfo struct {
	Intents []Slot
	Blocks  []BlockLocation
}

// Segments resolves segment headers and footers for rule 4. A nil resolver
// replays metadata only and skips that rule.
type Segments interface {
	Segment(key string) (SegmentInfo, bool)
}

// Model replays one commit group's chain and rejects any record that breaks a
// chain rule. A rejected record leaves the state unchanged.
type Model struct {
	cfg      Config
	segments Segments

	cluster, cg string
	head        uint64
	headHash    format.Hash
	epoch       uint64
	owner       string
	sealed      bool
	successor   string
	partitions  map[format.PartitionRef]*partitionState
	producers   producerTable
}

type partitionState struct {
	next, logStart uint64
}

func New(cfg Config, segments Segments) *Model {
	return &Model{
		cfg:        cfg.withDefaults(),
		segments:   segments,
		partitions: map[format.PartitionRef]*partitionState{},
		producers:  producerTable{},
	}
}

// ApplyBytes decodes a stored record and applies it.
func (m *Model) ApplyBytes(b []byte) error {
	c, err := format.DecodeCommit(b)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return m.Apply(c)
}

// Apply validates c against the chain so far and, if valid, advances the state.
// The hash recorded for c is that of its canonical encoding.
func (m *Model) Apply(c *format.Commit) error {
	raw, err := format.EncodeCommit(c)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if c.Kind == format.KindGenesis {
		if m.head != 0 {
			return m.fail(c, ErrNoGenesis, "genesis after gen %d", m.head)
		}
		m.applyGenesis(c)
		m.headHash = format.SumSHA256(raw)
		return nil
	}
	if m.head == 0 {
		return m.fail(c, ErrNoGenesis, "first record is %s", c.Kind)
	}
	if err := m.checkLink(c); err != nil {
		return err
	}
	switch c.Kind {
	case format.KindEpochChange:
		err = m.applyEpochChange(c)
	case format.KindAppend:
		err = m.applyAppend(c)
	case format.KindSeal:
		err = m.checkOwnerWrite(c)
		if err == nil {
			m.sealed, m.successor = true, c.Seal.Successor
		}
	default:
		err = m.applyTrims(c)
	}
	if err != nil {
		return err
	}
	m.producers.expire(c.CreatedMs, m.cfg.ProducerExpiryMs)
	m.head, m.headHash = c.Gen, format.SumSHA256(raw)
	return nil
}

func (m *Model) fail(c *format.Commit, sentinel error, msg string, args ...any) error {
	return fmt.Errorf("%w: gen %d (%s): %s", sentinel, c.Gen, c.Kind, fmt.Sprintf(msg, args...))
}

func (m *Model) applyGenesis(c *format.Commit) {
	m.cluster, m.cg = c.Cluster, c.CG
	m.head, m.epoch, m.owner, m.sealed, m.successor = 1, 1, c.Genesis.Owner, false, ""
	for _, p := range c.Genesis.Partitions {
		m.partitions[p] = &partitionState{}
	}
}

// checkLink enforces rules 1 and 2 and the group identity.
func (m *Model) checkLink(c *format.Commit) error {
	if c.Cluster != m.cluster || c.CG != m.cg {
		return m.fail(c, ErrWrongGroup, "%s/%s, chain is %s/%s", c.Cluster, c.CG, m.cluster, m.cg)
	}
	if c.Gen != m.head+1 {
		return m.fail(c, ErrGeneration, "head is %d", m.head)
	}
	if c.Prev.SHA256 != m.headHash {
		return m.fail(c, ErrPrevHash, "prev %s, head %s", c.Prev.SHA256, m.headHash)
	}
	if c.Kind == format.KindEpochChange {
		if c.Change.From != m.epoch {
			return m.fail(c, ErrEpoch, "change from %d, epoch in effect %d", c.Change.From, m.epoch)
		}
	} else if c.Epoch != m.epoch {
		return m.fail(c, ErrEpoch, "epoch %d, epoch in effect %d", c.Epoch, m.epoch)
	}
	return nil
}

func (m *Model) checkOwnerWrite(c *format.Commit) error {
	if m.sealed {
		return m.fail(c, ErrSealed, "epoch %d was sealed by %s", m.epoch, m.owner)
	}
	if c.Writer.Agent != m.owner {
		return m.fail(c, ErrNotOwner, "writer %s, owner %s", c.Writer.Agent, m.owner)
	}
	return nil
}

func (m *Model) applyEpochChange(c *format.Commit) error {
	if c.Writer.Agent != c.Change.Owner {
		return m.fail(c, ErrNotOwner, "epoch change naming %s written by %s", c.Change.Owner, c.Writer.Agent)
	}
	m.epoch, m.owner, m.sealed, m.successor = c.Epoch, c.Change.Owner, false, ""
	return nil
}

func (m *Model) applyAppend(c *format.Commit) error {
	if err := m.checkOwnerWrite(c); err != nil {
		return err
	}
	staged := m.producers.stage(m.cfg)
	nexts := make([]uint64, len(c.Entries))
	for i := range c.Entries {
		e := &c.Entries[i]
		p, ok := m.partitions[e.Ref()]
		if !ok {
			return m.fail(c, ErrUnknownPartition, "%s/%d", e.Topic, e.Partition)
		}
		if e.Offsets.First != p.next {
			return m.fail(c, ErrOffsetGap, "%s/%d first %d, next %d", e.Topic, e.Partition, e.Offsets.First, p.next)
		}
		first := e.Offsets.First
		for j := range e.Blocks {
			b := &e.Blocks[j]
			if err := m.checkBlock(c, b); err != nil {
				return err
			}
			last := first + uint64(b.Records) - 1
			if err := staged.commit(e.Ref(), b.Producer.ID, Batch{Seq: b.Producer.Seq, First: first, Last: last}, c.CreatedMs); err != nil {
				return m.fail(c, err, "%s/%d producer %s seq %d", e.Topic, e.Partition, b.Producer.ID, b.Producer.Seq)
			}
			first = last + 1
		}
		nexts[i] = e.Offsets.Last + 1
	}
	for i := range c.Entries {
		m.partitions[c.Entries[i].Ref()].next = nexts[i]
	}
	m.producers.merge(staged)
	return nil
}

// checkBlock enforces rule 4 when segment metadata is available. An inline
// block is in the slot it belongs to, and was checked with its record.
func (m *Model) checkBlock(c *format.Commit, b *format.BlockRef) error {
	if m.segments == nil || b.IsInline() {
		return nil
	}
	seg, ok := m.segments.Segment(b.Segment)
	if !ok {
		return m.fail(c, ErrUnknownSegment, "%s", b.Segment)
	}
	if !slices.Contains(seg.Intents, Slot{CG: c.CG, Gen: c.Gen}) {
		return m.fail(c, ErrIntent, "%s does not list %s@%d", b.Segment, c.CG, c.Gen)
	}
	want := BlockLocation{Offset: b.Range.Offset, Length: b.Range.Length, SHA256: b.SHA256}
	if !slices.Contains(seg.Blocks, want) {
		return m.fail(c, ErrBlockMismatch, "%s has no block at [%d,%d] with hash %s", b.Segment, b.Range.Offset, b.Range.Length, b.SHA256)
	}
	return nil
}

func (m *Model) applyTrims(c *format.Commit) error {
	if err := m.checkOwnerWrite(c); err != nil {
		return err
	}
	for i := range c.Trims {
		t := &c.Trims[i]
		p, ok := m.partitions[t.Ref()]
		if !ok {
			return m.fail(c, ErrUnknownPartition, "%s/%d", t.Topic, t.Partition)
		}
		if t.LogStart < p.logStart {
			return m.fail(c, ErrTrimBackwards, "%s/%d log start %d < %d", t.Topic, t.Partition, t.LogStart, p.logStart)
		}
		if t.LogStart > p.next {
			return m.fail(c, ErrTrimPastNext, "%s/%d log start %d > next %d", t.Topic, t.Partition, t.LogStart, p.next)
		}
	}
	for i := range c.Trims {
		m.partitions[c.Trims[i].Ref()].logStart = c.Trims[i].LogStart
	}
	return nil
}

// State is a deep, deterministically ordered snapshot of the model.
type State struct {
	Cluster  string
	CG       string
	Head     uint64
	HeadHash format.Hash
	Epoch    uint64
	Owner    string
	Sealed   bool
	// Successor is the agent the seal in effect named, if any.
	Successor  string
	Partitions []PartitionState
	Producers  []ProducerState
}

type PartitionState struct {
	Topic      string
	Partition  uint32
	NextOffset uint64
	LogStart   uint64
}

func (m *Model) State() State {
	s := State{
		Cluster: m.cluster, CG: m.cg, Head: m.head, HeadHash: m.headHash,
		Epoch: m.epoch, Owner: m.owner, Sealed: m.sealed, Successor: m.successor,
		Producers: m.producers.snapshot(),
	}
	for _, ref := range sortedRefs(m.partitions) {
		p := m.partitions[ref]
		s.Partitions = append(s.Partitions, PartitionState{Topic: ref.Topic, Partition: ref.Partition, NextOffset: p.next, LogStart: p.logStart})
	}
	return s
}

func comparePartition(a, b format.PartitionRef) int {
	return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
}

func sortedRefs[V any](m map[format.PartitionRef]V) []format.PartitionRef {
	refs := make([]format.PartitionRef, 0, len(m))
	for r := range m {
		refs = append(refs, r)
	}
	slices.SortFunc(refs, comparePartition)
	return refs
}
