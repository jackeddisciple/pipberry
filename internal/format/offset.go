package format

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	OffsetFormat = 1
	// MaxOffsetMetadata bounds what a member may note next to its offset.
	MaxOffsetMetadata = 4096
)

var ErrInvalidOffset = errors.New("format: invalid offset commit")

// OffsetCommit is one generation of a consumer group's offset chain for a
// partition. Generations are created once and hash-linked, like the commit
// chain, and the newest one holds the group's offset (ADR-036).
type OffsetCommit struct {
	Format    int       `json:"format"`
	Cluster   string    `json:"cluster"`
	Group     string    `json:"group"`
	Topic     string    `json:"topic"`
	Partition uint32    `json:"partition"`
	Gen       uint64    `json:"gen"`
	Prev      *PrevLink `json:"prev,omitempty"`
	// Offset is the next one to read, so every record before it is done.
	Offset uint64 `json:"offset"`
	// Member is who committed, in the group's own terms.
	Member   string `json:"member"`
	Metadata string `json:"metadata,omitempty"`
	// Agent wrote the record for the member.
	Agent     string `json:"agent"`
	CreatedMs int64  `json:"created_ms"`
}

// OffsetChain names one group's chain for one partition.
type OffsetChain struct {
	Group, Topic string
	Partition    uint32
}

func (c OffsetChain) Key(gen uint64) string { return OffsetKey(c.Group, c.Topic, c.Partition, gen) }

func (c OffsetChain) String() string {
	return c.Group + "/" + c.Topic + "/" + strconv.FormatUint(uint64(c.Partition), 10)
}

func (c OffsetChain) Validate() error {
	if err := ValidateID(c.Group); err != nil {
		return fmt.Errorf("group: %w", err)
	}
	if err := ValidateTopic(c.Topic); err != nil {
		return err
	}
	if c.Partition >= MaxPartitions {
		return fmt.Errorf("partition %d is not below %d", c.Partition, MaxPartitions)
	}
	return nil
}

func (c *OffsetCommit) Chain() OffsetChain {
	return OffsetChain{Group: c.Group, Topic: c.Topic, Partition: c.Partition}
}

func EncodeOffsetCommit(c *OffsetCommit) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(c)
}

func DecodeOffsetCommit(b []byte) (*OffsetCommit, error) {
	var c OffsetCommit
	if err := decodeVersioned(b, "offset", OffsetFormat, &c); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *OffsetCommit) Validate() error {
	if c.Format != OffsetFormat {
		return fmt.Errorf("%w: offset format %d", ErrUnsupportedFormat, c.Format)
	}
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %v gen %d: %s", ErrInvalidOffset, c.Chain(), c.Gen, fmt.Sprintf(format, args...))
	}
	if err := c.Chain().Validate(); err != nil {
		return bad("%v", err)
	}
	for _, f := range []struct{ name, v string }{{"cluster", c.Cluster}, {"member", c.Member}, {"agent", c.Agent}} {
		if err := ValidateID(f.v); err != nil {
			return bad("%s: %v", f.name, err)
		}
	}
	switch {
	case c.Gen == 0:
		return bad("generations start at 1")
	case c.Gen == 1 && c.Prev != nil:
		return bad("gen 1 has no prev")
	case c.Gen > 1 && (c.Prev == nil || c.Prev.Gen+1 != c.Gen):
		return bad("prev must name gen %d", c.Gen-1)
	case len(c.Metadata) > MaxOffsetMetadata:
		return bad("metadata is longer than %d bytes", MaxOffsetMetadata)
	case !utf8.ValidString(c.Metadata):
		return bad("metadata is not UTF-8")
	case c.CreatedMs < 0:
		return bad("created_ms is negative")
	}
	return nil
}

func ParseOffsetKey(key string) (OffsetChain, uint64, error) {
	bad := fmt.Errorf("%w: %q", ErrInvalidKey, key)
	f := strings.Split(key, "/")
	if len(f) != 6 || f[0] != "groups" || f[4] != "log" {
		return OffsetChain{}, 0, bad
	}
	digits, ok := strings.CutSuffix(f[5], ".json")
	p, perr := strconv.ParseUint(f[3], 10, 32)
	gen, gerr := strconv.ParseUint(digits, 10, 64)
	c := OffsetChain{Group: f[1], Topic: f[2], Partition: uint32(p)}
	if !ok || perr != nil || gerr != nil || gen == 0 || c.Validate() != nil || c.Key(gen) != key {
		return OffsetChain{}, 0, bad
	}
	return c, gen, nil
}
