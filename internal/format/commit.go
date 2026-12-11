package format

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

const CommitFormat = 1

var (
	ErrUnsupportedFormat = errors.New("format: unsupported format version")
	ErrInvalidCommit     = errors.New("format: invalid commit record")
)

type Kind string

const (
	KindGenesis     Kind = "genesis"
	KindAppend      Kind = "append"
	KindEpochChange Kind = "epoch_change"
	KindSeal        Kind = "seal"
	KindTrim        Kind = "trim"
)

type ChangeReason string

const (
	ReasonTakeover  ChangeReason = "takeover"
	ReasonHandoff   ChangeReason = "handoff"
	ReasonBootstrap ChangeReason = "bootstrap"
)

// Commit is one record of a commit group's chain, stored as canonical JSON at
// LogKey(CG, Gen). Exactly one kind-specific field is set, matching Kind.
type Commit struct {
	Format    int          `json:"format"`
	Cluster   string       `json:"cluster"`
	CG        string       `json:"cg"`
	Gen       uint64       `json:"gen"`
	Kind      Kind         `json:"kind"`
	Epoch     uint64       `json:"epoch"`
	Writer    Writer       `json:"writer"`
	Prev      *PrevLink    `json:"prev,omitempty"`
	CreatedMs int64        `json:"created_ms"`
	Genesis   *Genesis     `json:"genesis,omitempty"`
	Entries   []Entry      `json:"entries,omitempty"`
	Change    *EpochChange `json:"change,omitempty"`
	Seal      *Seal        `json:"seal,omitempty"`
	Trims     []Trim       `json:"trims,omitempty"`
}

type Writer struct {
	Agent   string `json:"agent"`
	Attempt string `json:"attempt"`
}

type PrevLink struct {
	Gen    uint64 `json:"gen"`
	SHA256 Hash   `json:"sha256"`
}

type Genesis struct {
	Owner      string         `json:"owner"`
	Partitions []PartitionRef `json:"partitions"`
}

type PartitionRef struct {
	Topic     string `json:"topic"`
	Partition uint32 `json:"partition"`
}

type Entry struct {
	Topic     string      `json:"topic"`
	Partition uint32      `json:"partition"`
	Offsets   OffsetRange `json:"offsets"`
	Blocks    []BlockRef  `json:"blocks"`
}

func (e *Entry) Ref() PartitionRef { return PartitionRef{Topic: e.Topic, Partition: e.Partition} }

type OffsetRange struct {
	First uint64 `json:"first"`
	Last  uint64 `json:"last"`
}

type BlockRef struct {
	Segment  string      `json:"segment"`
	Range    ByteRange   `json:"range"`
	SHA256   Hash        `json:"sha256"`
	Records  uint32      `json:"records"`
	Producer ProducerSeq `json:"producer"`
}

// ByteRange locates a block inside a segment. It encodes as [offset, length].
type ByteRange struct {
	Offset uint64
	Length uint32
}

func (r ByteRange) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "[%d,%d]", r.Offset, r.Length), nil
}

func (r *ByteRange) UnmarshalJSON(b []byte) error {
	var v []uint64
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	if len(v) != 2 || v[1] > math.MaxUint32 {
		return fmt.Errorf("%w: range must be [offset, length] with a 32-bit length", ErrInvalidCommit)
	}
	r.Offset, r.Length = v[0], uint32(v[1])
	return nil
}

type ProducerSeq struct {
	ID  UUID   `json:"id"`
	Seq uint64 `json:"seq"`
}

type EpochChange struct {
	From   uint64       `json:"from"`
	Owner  string       `json:"owner"`
	Reason ChangeReason `json:"reason"`
}

type Seal struct {
	Successor string `json:"successor,omitempty"`
}

type Trim struct {
	Topic     string `json:"topic"`
	Partition uint32 `json:"partition"`
	LogStart  uint64 `json:"log_start"`
}

func (t *Trim) Ref() PartitionRef { return PartitionRef{Topic: t.Topic, Partition: t.Partition} }

// EncodeCommit validates c and returns its canonical bytes. The SHA-256 of
// these bytes is what the next record links to.
func EncodeCommit(c *Commit) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(c)
}

// DecodeCommit accepts only canonical, well-formed records of a known version
// that re-encode to exactly the input bytes.
func DecodeCommit(b []byte) (*Commit, error) {
	if err := CheckCanonical(b); err != nil {
		return nil, err
	}
	var head struct {
		Format json.Number `json:"format"`
	}
	if err := json.Unmarshal(b, &head); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidJSON, err)
	}
	if head.Format != "1" {
		return nil, fmt.Errorf("%w: commit format %q", ErrUnsupportedFormat, head.Format)
	}
	var c Commit
	if err := UnmarshalCanonical(b, &c); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate checks everything that can be checked from the record alone. Rules
// that need the rest of the chain live in the reference model and the verifier.
func (c *Commit) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: gen %d: %s", ErrInvalidCommit, c.Gen, fmt.Sprintf(format, args...))
	}
	if c.Format != CommitFormat {
		return fmt.Errorf("%w: commit format %d", ErrUnsupportedFormat, c.Format)
	}
	for _, f := range []struct{ name, v string }{{"cluster", c.Cluster}, {"cg", c.CG}, {"writer.agent", c.Writer.Agent}} {
		if err := ValidateID(f.v); err != nil {
			return bad("%s: %v", f.name, err)
		}
	}
	if err := ValidateULID(c.Writer.Attempt); err != nil {
		return bad("writer.attempt: %v", err)
	}
	if c.Gen == 0 || c.Epoch == 0 {
		return bad("gen and epoch start at 1")
	}
	if c.CreatedMs < 0 {
		return bad("created_ms is negative")
	}
	if c.Kind == KindGenesis {
		if c.Gen != 1 || c.Epoch != 1 || c.Prev != nil {
			return bad("genesis must be gen 1 at epoch 1 with no prev")
		}
	} else if c.Prev == nil || c.Prev.Gen+1 != c.Gen {
		return bad("prev must name gen %d", c.Gen-1)
	}
	if err := c.checkBody(); err != nil {
		return bad("%v", err)
	}
	return nil
}

func (c *Commit) checkBody() error {
	set := map[Kind]bool{
		KindGenesis:     c.Genesis != nil,
		KindAppend:      c.Entries != nil,
		KindEpochChange: c.Change != nil,
		KindSeal:        c.Seal != nil,
		KindTrim:        c.Trims != nil,
	}
	if _, known := set[c.Kind]; !known {
		return fmt.Errorf("unknown kind %q", c.Kind)
	}
	for k, present := range set {
		if present != (k == c.Kind) {
			return fmt.Errorf("kind %q must carry exactly its own body", c.Kind)
		}
	}
	switch c.Kind {
	case KindGenesis:
		return c.Genesis.validate()
	case KindAppend:
		return validateEntries(c.Entries)
	case KindEpochChange:
		return c.Change.validate(c.Epoch)
	case KindSeal:
		if s := c.Seal.Successor; s != "" {
			if err := ValidateID(s); err != nil {
				return fmt.Errorf("seal.successor: %w", err)
			}
		}
		return nil
	default:
		return validateTrims(c.Trims)
	}
}

func (g *Genesis) validate() error {
	if err := ValidateID(g.Owner); err != nil {
		return fmt.Errorf("genesis.owner: %w", err)
	}
	if len(g.Partitions) == 0 {
		return errors.New("genesis needs at least one partition")
	}
	seen := make(map[PartitionRef]bool, len(g.Partitions))
	for i, p := range g.Partitions {
		if err := ValidateID(p.Topic); err != nil {
			return fmt.Errorf("genesis.partitions[%d]: %w", i, err)
		}
		if seen[p] {
			return fmt.Errorf("genesis.partitions[%d]: duplicate %s/%d", i, p.Topic, p.Partition)
		}
		seen[p] = true
	}
	return nil
}

func validateEntries(entries []Entry) error {
	if len(entries) == 0 {
		return errors.New("append needs at least one entry")
	}
	seen := make(map[PartitionRef]bool, len(entries))
	for i := range entries {
		e := &entries[i]
		if err := ValidateID(e.Topic); err != nil {
			return fmt.Errorf("entries[%d].topic: %w", i, err)
		}
		if seen[e.Ref()] {
			return fmt.Errorf("entries[%d]: partition %s/%d appears twice", i, e.Topic, e.Partition)
		}
		seen[e.Ref()] = true
		if e.Offsets.Last < e.Offsets.First {
			return fmt.Errorf("entries[%d].offsets: last < first", i)
		}
		if len(e.Blocks) == 0 {
			return fmt.Errorf("entries[%d] has no blocks", i)
		}
		var total uint64
		for j := range e.Blocks {
			if err := e.Blocks[j].validate(); err != nil {
				return fmt.Errorf("entries[%d].blocks[%d]: %w", i, j, err)
			}
			total += uint64(e.Blocks[j].Records)
		}
		if total-1 != e.Offsets.Last-e.Offsets.First {
			return fmt.Errorf("entries[%d]: block records sum to %d, offsets span %d..%d", i, total, e.Offsets.First, e.Offsets.Last)
		}
	}
	return nil
}

func (b *BlockRef) validate() error {
	if _, err := ParseSegmentKey(b.Segment); err != nil {
		return err
	}
	if b.Range.Length == 0 {
		return errors.New("empty byte range")
	}
	if b.Range.Offset > math.MaxUint64-uint64(b.Range.Length) {
		return errors.New("byte range overflows")
	}
	if b.Records == 0 {
		return errors.New("records must be at least 1")
	}
	if b.Producer.ID == (UUID{}) {
		return errors.New("producer id is the nil UUID")
	}
	return nil
}

func (ch *EpochChange) validate(epoch uint64) error {
	if ch.From == 0 || ch.From == math.MaxUint64 || epoch != ch.From+1 {
		return fmt.Errorf("epoch_change from %d must produce epoch %d, record says %d", ch.From, ch.From+1, epoch)
	}
	if err := ValidateID(ch.Owner); err != nil {
		return fmt.Errorf("change.owner: %w", err)
	}
	switch ch.Reason {
	case ReasonTakeover, ReasonHandoff, ReasonBootstrap:
		return nil
	default:
		return fmt.Errorf("change.reason %q", ch.Reason)
	}
}

func validateTrims(trims []Trim) error {
	if len(trims) == 0 {
		return errors.New("trim needs at least one partition")
	}
	seen := make(map[PartitionRef]bool, len(trims))
	for i := range trims {
		if err := ValidateID(trims[i].Topic); err != nil {
			return fmt.Errorf("trims[%d].topic: %w", i, err)
		}
		if seen[trims[i].Ref()] {
			return fmt.Errorf("trims[%d]: partition appears twice", i)
		}
		seen[trims[i].Ref()] = true
	}
	return nil
}
