// Package chain replays one commit group's records and rejects any record
// that is not a valid next link. The writer, the reader and recovery share
// it; the reference model is the independent oracle it is tested against.
package chain

import (
	"errors"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

var (
	ErrMalformed         = errors.New("chain: malformed record")
	ErrNoGenesis         = errors.New("chain: must start with exactly one genesis")
	ErrWrongGroup        = errors.New("chain: record belongs to another cluster or group")
	ErrGeneration        = errors.New("chain: generation is not head+1")
	ErrPrevHash          = errors.New("chain: prev hash does not match the head")
	ErrEpoch             = errors.New("chain: epoch is not the epoch in effect")
	ErrNotOwner          = errors.New("chain: writer is not the owner in effect")
	ErrSealed            = errors.New("chain: only an epoch change may follow a seal")
	ErrUnknownPartition  = errors.New("chain: partition is not in this group")
	ErrOffsetGap         = errors.New("chain: offsets do not start at the next offset")
	ErrDuplicateSequence = errors.New("chain: producer sequence already committed")
	ErrSequenceGap       = errors.New("chain: producer sequence is not last+1")
	ErrUnknownProducer   = errors.New("chain: new producer must start at sequence 0")
	ErrTrimBackwards     = errors.New("chain: log start moves backwards")
	ErrTrimPastNext      = errors.New("chain: log start passes the next offset")
)

type Partition struct {
	Next, LogStart uint64
}

// State is a commit group as its chain defines it. Apply either advances it
// by one record or leaves it unchanged.
type State struct {
	cluster, cg string
	head        uint64
	headHash    format.Hash
	epoch       uint64
	owner       string
	sealed      bool
	successor   string
	headMs      int64
	parts       map[format.PartitionRef]*Partition
	producers   *producer.Table
}

func New(cfg producer.Config) *State {
	return &State{parts: map[format.PartitionRef]*Partition{}, producers: producer.NewTable(cfg)}
}

func (s *State) Cluster() string       { return s.cluster }
func (s *State) CG() string            { return s.cg }
func (s *State) Head() uint64          { return s.head }
func (s *State) HeadHash() format.Hash { return s.headHash }
func (s *State) Epoch() uint64         { return s.epoch }
func (s *State) Owner() string         { return s.owner }
func (s *State) Sealed() bool          { return s.sealed }

// Successor is the agent a seal named to take over next, if any.
func (s *State) Successor() string { return s.successor }

// HeadMs is the head record's created_ms.
func (s *State) HeadMs() int64 { return s.headMs }

// Producers is the committed producer table. Callers must not change it.
func (s *State) Producers() *producer.Table { return s.producers }

func (s *State) Partition(ref format.PartitionRef) (Partition, bool) {
	p, ok := s.parts[ref]
	if !ok {
		return Partition{}, false
	}
	return *p, true
}

func (s *State) Partitions() []format.PartitionRef {
	refs := make([]format.PartitionRef, 0, len(s.parts))
	for r := range s.parts {
		refs = append(refs, r)
	}
	slices.SortFunc(refs, producer.ComparePartitions)
	return refs
}

func (s *State) Clone() *State {
	c := *s
	c.parts = make(map[format.PartitionRef]*Partition, len(s.parts))
	//pipberry:orderless copies into a map by key
	for r, p := range s.parts {
		cp := *p
		c.parts[r] = &cp
	}
	c.producers = s.producers.Clone()
	return &c
}

// ApplyBytes decodes a stored record strictly and applies it.
func (s *State) ApplyBytes(raw []byte) (*format.Commit, error) {
	c, err := format.DecodeCommit(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return c, s.Apply(c, raw)
}

// Apply checks c against the chain so far and, if valid, advances. raw must
// be c's canonical bytes as stored: the next record links to their hash.
func (s *State) Apply(c *format.Commit, raw []byte) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if c.Kind == format.KindGenesis {
		if s.head != 0 {
			return fail(c, ErrNoGenesis, "genesis after gen %d", s.head)
		}
		s.cluster, s.cg = c.Cluster, c.CG
		s.head, s.epoch, s.owner, s.sealed, s.successor = 1, 1, c.Genesis.Owner, false, ""
		for _, p := range c.Genesis.Partitions {
			s.parts[p] = &Partition{}
		}
		s.headHash, s.headMs = format.SumSHA256(raw), c.CreatedMs
		return nil
	}
	if s.head == 0 {
		return fail(c, ErrNoGenesis, "first record is %s", c.Kind)
	}
	if err := s.checkLink(c); err != nil {
		return err
	}
	var err error
	switch c.Kind {
	case format.KindEpochChange:
		if c.Writer.Agent != c.Change.Owner {
			return fail(c, ErrNotOwner, "epoch change naming %s written by %s", c.Change.Owner, c.Writer.Agent)
		}
		s.epoch, s.owner, s.sealed, s.successor = c.Epoch, c.Change.Owner, false, ""
	case format.KindAppend:
		err = s.applyAppend(c)
	case format.KindSeal:
		if err = s.checkOwnerWrite(c); err == nil {
			s.sealed, s.successor = true, c.Seal.Successor
		}
	default:
		err = s.applyTrims(c)
	}
	if err != nil {
		return err
	}
	s.producers.Expire(c.CreatedMs)
	s.head, s.headHash, s.headMs = c.Gen, format.SumSHA256(raw), c.CreatedMs
	return nil
}

func fail(c *format.Commit, sentinel error, msg string, args ...any) error {
	return fmt.Errorf("%w: gen %d (%s): %s", sentinel, c.Gen, c.Kind, fmt.Sprintf(msg, args...))
}

func (s *State) checkLink(c *format.Commit) error {
	if c.Cluster != s.cluster || c.CG != s.cg {
		return fail(c, ErrWrongGroup, "%s/%s, chain is %s/%s", c.Cluster, c.CG, s.cluster, s.cg)
	}
	if c.Gen != s.head+1 {
		return fail(c, ErrGeneration, "head is %d", s.head)
	}
	if c.Prev.SHA256 != s.headHash {
		return fail(c, ErrPrevHash, "prev %s, head %s", c.Prev.SHA256, s.headHash)
	}
	if c.Kind == format.KindEpochChange {
		if c.Change.From != s.epoch {
			return fail(c, ErrEpoch, "change from %d, epoch in effect %d", c.Change.From, s.epoch)
		}
	} else if c.Epoch != s.epoch {
		return fail(c, ErrEpoch, "epoch %d, epoch in effect %d", c.Epoch, s.epoch)
	}
	return nil
}

func (s *State) checkOwnerWrite(c *format.Commit) error {
	if s.sealed {
		return fail(c, ErrSealed, "epoch %d was sealed by %s", s.epoch, s.owner)
	}
	if c.Writer.Agent != s.owner {
		return fail(c, ErrNotOwner, "writer %s, owner %s", c.Writer.Agent, s.owner)
	}
	return nil
}

var verdictErrors = map[producer.Verdict]error{
	producer.Duplicate:            ErrDuplicateSequence,
	producer.DuplicateOutOfWindow: ErrDuplicateSequence,
	producer.OutOfOrderSequence:   ErrSequenceGap,
	producer.UnknownProducer:      ErrUnknownProducer,
}

func (s *State) applyAppend(c *format.Commit) error {
	if err := s.checkOwnerWrite(c); err != nil {
		return err
	}
	stage := s.producers.Stage(c.CreatedMs)
	for i := range c.Entries {
		e := &c.Entries[i]
		p, ok := s.parts[e.Ref()]
		if !ok {
			return fail(c, ErrUnknownPartition, "%s/%d", e.Topic, e.Partition)
		}
		if e.Offsets.First != p.Next {
			return fail(c, ErrOffsetGap, "%s/%d first %d, next %d", e.Topic, e.Partition, e.Offsets.First, p.Next)
		}
		first := e.Offsets.First
		for j := range e.Blocks {
			b := &e.Blocks[j]
			last := first + uint64(b.Records) - 1
			k := producer.Key{Part: e.Ref(), ID: b.Producer.ID}
			if d := stage.Commit(k, producer.Batch{Seq: b.Producer.Seq, First: first, Last: last}); d.Verdict != producer.Accept {
				return fail(c, verdictErrors[d.Verdict], "%s/%d producer %s seq %d", e.Topic, e.Partition, b.Producer.ID, b.Producer.Seq)
			}
			first = last + 1
		}
	}
	for i := range c.Entries {
		s.parts[c.Entries[i].Ref()].Next = c.Entries[i].Offsets.Last + 1
	}
	s.producers.Merge(stage)
	return nil
}

func (s *State) applyTrims(c *format.Commit) error {
	if err := s.checkOwnerWrite(c); err != nil {
		return err
	}
	for i := range c.Trims {
		t := &c.Trims[i]
		p, ok := s.parts[t.Ref()]
		if !ok {
			return fail(c, ErrUnknownPartition, "%s/%d", t.Topic, t.Partition)
		}
		if t.LogStart < p.LogStart {
			return fail(c, ErrTrimBackwards, "%s/%d log start %d < %d", t.Topic, t.Partition, t.LogStart, p.LogStart)
		}
		if t.LogStart > p.Next {
			return fail(c, ErrTrimPastNext, "%s/%d log start %d > next %d", t.Topic, t.Partition, t.LogStart, p.Next)
		}
	}
	for i := range c.Trims {
		s.parts[c.Trims[i].Ref()].LogStart = c.Trims[i].LogStart
	}
	return nil
}
