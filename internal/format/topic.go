package format

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

const (
	TopicFormat = 1
	// ClusterFormat 2 adds the prune stride. A cluster without one is still
	// written as format 1.
	ClusterFormat = 2
	// MaxPartitions keeps every group ID within MaxIDLen for the longest topic.
	MaxPartitions = 1 << 16
	// MaxTopicLen leaves room for ".g" and five digits of group index.
	MaxTopicLen = MaxIDLen - len(".g") - 5
	// MaxRecordLimit is the most a topic may raise its record limit to.
	MaxRecordLimit = 8 << 20
)

var (
	ErrInvalidTopic   = errors.New("format: invalid topic revision")
	ErrInvalidCluster = errors.New("format: invalid cluster record")
)

// TopicRevision is one revision of a topic's configuration, stored at
// TopicRevisionKey(Topic, Rev). Revisions form a hash-linked chain like the
// commit chain: each is created once and never modified.
type TopicRevision struct {
	Format    int      `json:"format"`
	Cluster   string   `json:"cluster"`
	Topic     string   `json:"topic"`
	TopicID   string   `json:"topic_id"`
	Rev       uint64   `json:"rev"`
	Prev      *RevLink `json:"prev,omitempty"`
	Agent     string   `json:"agent"`
	CreatedMs int64    `json:"created_ms"`
	// Partitions only grow. Partition p belongs to group GroupID(topic, p, CGSize).
	Partitions     uint32 `json:"partitions"`
	CGSize         uint32 `json:"cg_size"`
	RetentionMs    int64  `json:"retention_ms"`
	RetentionBytes int64  `json:"retention_bytes"`
	MaxRecordBytes uint32 `json:"max_record_bytes"`
	// Producers are chain rules every writer, reader and verifier of the
	// topic's groups must share, so they are fixed at creation.
	Producers ProducerRules `json:"producers"`
}

type RevLink struct {
	Rev    uint64 `json:"rev"`
	SHA256 Hash   `json:"sha256"`
}

type ProducerRules struct {
	Window   uint32 `json:"window"`
	ExpiryMs int64  `json:"expiry_ms"`
}

// ClusterInfo is cluster.json: created once, it ties a prefix to a cluster.
type ClusterInfo struct {
	Format    int    `json:"format"`
	Cluster   string `json:"cluster"`
	CreatedMs int64  `json:"created_ms"`
	// PruneStride is set, for good, if chains of the cluster may be pruned.
	PruneStride Stride `json:"prune_stride,omitempty"`
}

// NewClusterInfo returns the record in the oldest format that can hold it.
func NewClusterInfo(cluster string, createdMs int64, stride Stride) *ClusterInfo {
	c := &ClusterInfo{Format: 1, Cluster: cluster, CreatedMs: createdMs, PruneStride: stride}
	if stride != 0 {
		c.Format = 2
	}
	return c
}

func EncodeTopicRevision(r *TopicRevision) ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(r)
}

func DecodeTopicRevision(b []byte) (*TopicRevision, error) {
	var r TopicRevision
	if err := decodeVersioned(b, "topic", TopicFormat, &r); err != nil {
		return nil, err
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return &r, nil
}

func (r *TopicRevision) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s rev %d: %s", ErrInvalidTopic, r.Topic, r.Rev, fmt.Sprintf(format, args...))
	}
	if r.Format != TopicFormat {
		return fmt.Errorf("%w: topic format %d", ErrUnsupportedFormat, r.Format)
	}
	if err := ValidateTopic(r.Topic); err != nil {
		return bad("%v", err)
	}
	for _, f := range []struct{ name, v string }{{"cluster", r.Cluster}, {"agent", r.Agent}} {
		if err := ValidateID(f.v); err != nil {
			return bad("%s: %v", f.name, err)
		}
	}
	if err := ValidateULID(r.TopicID); err != nil {
		return bad("topic_id: %v", err)
	}
	switch {
	case r.Rev == 0:
		return bad("revisions start at 1")
	case r.Rev == 1 && r.Prev != nil:
		return bad("rev 1 has no prev")
	case r.Rev > 1 && (r.Prev == nil || r.Prev.Rev+1 != r.Rev):
		return bad("prev must name rev %d", r.Rev-1)
	}
	switch {
	case r.CreatedMs < 0:
		return bad("created_ms is negative")
	case r.Partitions == 0 || r.Partitions > MaxPartitions:
		return bad("partitions %d not in 1..%d", r.Partitions, MaxPartitions)
	case r.CGSize == 0:
		return bad("cg_size must be at least 1")
	case r.RetentionMs < 0 || r.RetentionBytes < 0:
		return bad("retention is negative")
	case r.MaxRecordBytes == 0 || r.MaxRecordBytes > MaxRecordLimit:
		return bad("max_record_bytes %d not in 1..%d", r.MaxRecordBytes, MaxRecordLimit)
	case r.Producers.Window == 0 || r.Producers.ExpiryMs <= 0:
		return bad("producer window and expiry must be positive")
	}
	return nil
}

// Group is the commit group partition p of the topic belongs to.
func (r *TopicRevision) Group(p uint32) string { return GroupID(r.Topic, p, r.CGSize) }

func EncodeClusterInfo(c *ClusterInfo) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(c)
}

func DecodeClusterInfo(b []byte) (*ClusterInfo, error) {
	var c ClusterInfo
	if err := decodeVersioned(b, "cluster", ClusterFormat, &c); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *ClusterInfo) Validate() error {
	if c.Format < 1 || c.Format > ClusterFormat {
		return fmt.Errorf("%w: cluster format %d", ErrUnsupportedFormat, c.Format)
	}
	if (c.Format > 1) != (c.PruneStride != 0) {
		return fmt.Errorf("%w: prune_stride is %d in format %d", ErrInvalidCluster, c.PruneStride, c.Format)
	}
	if err := c.PruneStride.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCluster, err)
	}
	if err := ValidateID(c.Cluster); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCluster, err)
	}
	if c.CreatedMs < 0 {
		return fmt.Errorf("%w: created_ms is negative", ErrInvalidCluster)
	}
	return nil
}

// decodeVersioned accepts only canonical bytes of format 1 to newest that decode
// strictly into v.
func decodeVersioned(b []byte, what string, newest int, v any) error {
	members, err := parseCanonical(b)
	if err != nil {
		return err
	}
	if b[0] != '{' {
		return fmt.Errorf("%w: a %s is an object", ErrInvalidJSON, what)
	}
	var version []byte
	if i := slices.IndexFunc(members, func(m member) bool { return string(m.key) == "format" }); i >= 0 {
		version = b[members[i].start+len(`"format":`) : members[i].end]
		version = version[:min(len(version), 20)]
	}
	if n, err := strconv.Atoi(string(version)); err != nil || n < 1 || n > newest {
		return fmt.Errorf("%w: %s format %q", ErrUnsupportedFormat, what, version)
	}
	return unmarshalStrict(b, v)
}

// ValidateTopic is ValidateID with room left for the group suffix.
func ValidateTopic(topic string) error {
	if err := ValidateID(topic); err != nil {
		return err
	}
	if len(topic) > MaxTopicLen {
		return fmt.Errorf("%w: topic longer than %d bytes", ErrInvalidID, MaxTopicLen)
	}
	return nil
}

// GroupID names the commit group of partition p: <topic>.g<p div cgSize>.
func GroupID(topic string, p, cgSize uint32) string {
	return topic + ".g" + strconv.FormatUint(uint64(p/max(cgSize, 1)), 10)
}

// ParseGroupID splits a group ID at its last ".g". The topic itself may
// contain ".g", but never as a suffix followed by only digits.
func ParseGroupID(cg string) (topic string, index uint32, err error) {
	i := strings.LastIndex(cg, ".g")
	if i <= 0 {
		return "", 0, fmt.Errorf("%w: group %q", ErrInvalidID, cg)
	}
	topic, digits := cg[:i], cg[i+2:]
	n, perr := strconv.ParseUint(digits, 10, 32)
	if perr != nil || strconv.FormatUint(n, 10) != digits || ValidateTopic(topic) != nil {
		return "", 0, fmt.Errorf("%w: group %q", ErrInvalidID, cg)
	}
	return topic, uint32(n), nil
}
