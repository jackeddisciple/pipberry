package format

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// CheckpointFormat 2 added created_ms to the commits of a manifest. Format
	// 1 is still read.
	CheckpointFormat = 2
	// InlineCheckpointFormat is format 2 with a manifest that names inline
	// blocks. Any other checkpoint stays in format 2 (ADR-016).
	InlineCheckpointFormat = 3
)

var ErrInvalidCheckpoint = errors.New("format: invalid checkpoint")

// Checkpoint is cg/<cg>/ckpt/<inverted gen>.json: a commit group's state
// right after record Gen. It is derived from the chain alone, so any agent
// that builds it from the same records and the same previous checkpoint
// writes the same bytes (ADR-012).
type Checkpoint struct {
	Format  int    `json:"format"`
	Cluster string `json:"cluster"`
	CG      string `json:"cg"`
	Gen     uint64 `json:"gen"`
	// SHA256 is the hash of record Gen as stored. Recovery compares it
	// before trusting anything else here.
	SHA256 Hash `json:"sha256"`
	// CreatedMs is record Gen's created_ms, never the writer's clock.
	CreatedMs  int64                 `json:"created_ms"`
	Epoch      uint64                `json:"epoch"`
	Owner      string                `json:"owner"`
	Sealed     bool                  `json:"sealed"`
	Successor  string                `json:"successor,omitempty"`
	Partitions []CheckpointPartition `json:"partitions"`
	Manifest   Manifest              `json:"manifest"`
	// Prev links the previous checkpoint by generation and the hash of its
	// stored bytes. It is set only when the manifest starts right after it.
	Prev *PrevLink `json:"prev,omitempty"`
	// Digest is the SHA-256 of the canonical bytes with Digest all zeros,
	// so a flipped bit anywhere in a stored checkpoint is caught on read.
	Digest Hash `json:"digest"`
}

type CheckpointPartition struct {
	Topic     string          `json:"topic"`
	Partition uint32          `json:"partition"`
	Next      uint64          `json:"next"`
	LogStart  uint64          `json:"log_start"`
	Producers []ProducerState `json:"producers,omitempty"`
}

func (p *CheckpointPartition) Ref() PartitionRef {
	return PartitionRef{Topic: p.Topic, Partition: p.Partition}
}

// ProducerState is one producer's committed state on one partition: its
// last sequence and the offsets of its most recent batches, oldest first.
type ProducerState struct {
	ID          UUID            `json:"id"`
	LastSeq     uint64          `json:"last_seq"`
	LastWriteMs int64           `json:"last_write_ms"`
	Recent      []ProducerBatch `json:"recent"`
}

type ProducerBatch struct {
	Seq   uint64 `json:"seq"`
	First uint64 `json:"first"`
	Last  uint64 `json:"last"`
}

// Manifest lists every append in (From, Gen] with its block references, so
// historical reads can be planned without walking the chain.
type Manifest struct {
	From    uint64           `json:"from"`
	Commits []ManifestCommit `json:"commits,omitempty"`
}

type ManifestCommit struct {
	Gen uint64 `json:"gen"`
	// CreatedMs is the record's. It is missing in format 1.
	CreatedMs int64   `json:"created_ms,omitempty"`
	Entries   []Entry `json:"entries"`
}

// ManifestFormat is the format of a checkpoint with this manifest.
func ManifestFormat(m Manifest) int {
	for i := range m.Commits {
		if m.Commits[i].Entries[0].Blocks[0].IsInline() {
			return InlineCheckpointFormat
		}
	}
	return CheckpointFormat
}

// Timed reports whether the manifest says when its commits were made.
func (c *Checkpoint) Timed() bool { return c.Format > 1 }

// EncodeCheckpoint validates c, fills in its digest and returns its
// canonical bytes.
func EncodeCheckpoint(c *Checkpoint) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	c.Digest = Hash{}
	b, err := MarshalCanonical(c)
	if err != nil {
		return nil, err
	}
	c.Digest = SumSHA256(b)
	hex.Encode(digestIn(b), c.Digest[:])
	return b, nil
}

// DecodeCheckpoint accepts only canonical, valid checkpoints whose digest
// matches their bytes.
func DecodeCheckpoint(b []byte) (*Checkpoint, error) {
	var c Checkpoint
	if err := decodeVersioned(b, "checkpoint", InlineCheckpointFormat, &c); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b = bytes.Clone(b)
	copy(digestIn(b), Hash{}.String())
	if sum := SumSHA256(b); sum != c.Digest {
		return nil, fmt.Errorf("%w: digest %s, bytes hash to %s", ErrInvalidCheckpoint, c.Digest, sum)
	}
	return &c, nil
}

// digestIn is the part of a checkpoint's canonical bytes with its digest. What
// comes before cannot look the same, as quotes in strings are escaped.
func digestIn(b []byte) []byte {
	const name = `"digest":"`
	at := bytes.Index(b, []byte(name)) + len(name)
	return b[at : at+hex.EncodedLen(len(Hash{}))]
}

func (c *Checkpoint) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: gen %d: %s", ErrInvalidCheckpoint, c.Gen, fmt.Sprintf(format, args...))
	}
	if c.Format < 1 || c.Format > InlineCheckpointFormat {
		return fmt.Errorf("%w: checkpoint format %d", ErrUnsupportedFormat, c.Format)
	}
	for _, f := range []struct{ name, v string }{{"cluster", c.Cluster}, {"cg", c.CG}, {"owner", c.Owner}} {
		if err := ValidateID(f.v); err != nil {
			return bad("%s: %v", f.name, err)
		}
	}
	switch {
	case c.Gen == 0 || c.Epoch == 0:
		return bad("gen and epoch start at 1")
	case c.SHA256.IsZero():
		return bad("sha256 of record %d is missing", c.Gen)
	case c.CreatedMs < 0:
		return bad("created_ms is negative")
	case c.Successor != "" && !c.Sealed:
		return bad("only a sealed group names a successor")
	}
	if c.Successor != "" {
		if err := ValidateID(c.Successor); err != nil {
			return bad("successor: %v", err)
		}
	}
	if err := c.validatePartitions(); err != nil {
		return bad("%v", err)
	}
	if err := c.validateManifest(); err != nil {
		return bad("%v", err)
	}
	return nil
}

func (c *Checkpoint) validatePartitions() error {
	if len(c.Partitions) == 0 {
		return errors.New("needs at least one partition")
	}
	for i := range c.Partitions {
		p := &c.Partitions[i]
		if err := ValidateID(p.Topic); err != nil {
			return fmt.Errorf("partitions[%d].topic: %w", i, err)
		}
		if i > 0 && comparePartitionRefs(c.Partitions[i-1].Ref(), p.Ref()) >= 0 {
			return fmt.Errorf("partitions[%d]: not in strictly increasing order", i)
		}
		if p.LogStart > p.Next {
			return fmt.Errorf("partitions[%d]: log_start %d passes next %d", i, p.LogStart, p.Next)
		}
		for j := range p.Producers {
			if err := p.Producers[j].validate(p.Next); err != nil {
				return fmt.Errorf("partitions[%d].producers[%d]: %w", i, j, err)
			}
			if j > 0 && bytes.Compare(p.Producers[j-1].ID[:], p.Producers[j].ID[:]) >= 0 {
				return fmt.Errorf("partitions[%d].producers[%d]: not in strictly increasing id order", i, j)
			}
		}
	}
	return nil
}

func (s *ProducerState) validate(next uint64) error {
	switch {
	case s.ID == (UUID{}):
		return errors.New("producer id is the nil UUID")
	case s.LastWriteMs < 0:
		return errors.New("last_write_ms is negative")
	case len(s.Recent) == 0:
		return errors.New("recent needs at least the last batch")
	case s.Recent[len(s.Recent)-1].Seq != s.LastSeq:
		return fmt.Errorf("last recent batch has seq %d, last_seq is %d", s.Recent[len(s.Recent)-1].Seq, s.LastSeq)
	}
	for i, b := range s.Recent {
		if b.First > b.Last || b.Last >= next {
			return fmt.Errorf("recent[%d]: offsets %d..%d outside 0..%d", i, b.First, b.Last, next)
		}
		if i > 0 && (b.Seq <= s.Recent[i-1].Seq || b.First <= s.Recent[i-1].Last) {
			return fmt.Errorf("recent[%d]: batches must increase in sequence and offset", i)
		}
	}
	return nil
}

func (c *Checkpoint) validateManifest() error {
	m, held := &c.Manifest, false
	if m.From >= c.Gen {
		return fmt.Errorf("manifest.from %d is not below gen %d", m.From, c.Gen)
	}
	for i := range m.Commits {
		mc := &m.Commits[i]
		if mc.Gen <= m.From || mc.Gen > c.Gen {
			return fmt.Errorf("manifest.commits[%d]: gen %d outside (%d, %d]", i, mc.Gen, m.From, c.Gen)
		}
		if i > 0 && mc.Gen <= m.Commits[i-1].Gen {
			return fmt.Errorf("manifest.commits[%d]: gens must increase", i)
		}
		if c.Timed() != (mc.CreatedMs > 0) {
			return fmt.Errorf("manifest.commits[%d]: created_ms is %d in format %d", i, mc.CreatedMs, c.Format)
		}
		inline, err := validateEntries(mc.Entries, true)
		if err != nil {
			return fmt.Errorf("manifest.commits[%d]: %w", i, err)
		}
		if inline && c.Format != InlineCheckpointFormat {
			return fmt.Errorf("manifest.commits[%d]: its blocks are inline and format %d cannot name them", i, c.Format)
		}
		held = held || inline
	}
	if !held && c.Format == InlineCheckpointFormat {
		return fmt.Errorf("format %d with nothing inline", c.Format)
	}
	if p := c.Prev; p != nil {
		if p.Gen == 0 || p.Gen != m.From || p.SHA256.IsZero() {
			return fmt.Errorf("prev must name checkpoint %d, where the manifest starts, with its hash", m.From)
		}
	}
	return nil
}

func comparePartitionRefs(a, b PartitionRef) int {
	return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
}
