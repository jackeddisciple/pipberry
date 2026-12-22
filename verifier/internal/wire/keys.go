package wire

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type KeyKind uint8

const (
	UnknownKey KeyKind = iota
	ClusterKey
	TopicKey
	CommitKey
	CheckpointKey
	HintKey
	SegmentKey
	OffsetKey
	HeartbeatKey
)

// Key is a parsed object key. Gen is the generation of a commit, checkpoint
// or offset, the revision of a topic and the epoch in a segment's name.
type Key struct {
	Kind      KeyKind
	CG        string
	Gen       uint64
	Topic     string
	Partition uint32
	Group     string
	Agent     string
}

func CommitName(cg string, gen uint64) string { return Key{Kind: CommitKey, CG: cg, Gen: gen}.String() }

// String is the key's name. A segment's holds more than Key keeps.
func (k Key) String() string {
	switch k.Kind {
	case ClusterKey:
		return "cluster.json"
	case TopicKey:
		return fmt.Sprintf("topics/%s/rev-%010d.json", k.Topic, k.Gen)
	case CommitKey:
		return fmt.Sprintf("cg/%s/log/%020d.json", k.CG, k.Gen)
	case CheckpointKey:
		return fmt.Sprintf("cg/%s/ckpt/%s.json", k.CG, invert(fmt.Sprintf("%020d", k.Gen)))
	case HintKey:
		return "cg/" + k.CG + "/hint.json"
	case OffsetKey:
		return fmt.Sprintf("groups/%s/%s/%d/log/%020d.json", k.Group, k.Topic, k.Partition, k.Gen)
	case HeartbeatKey:
		return "agents/" + k.Agent + ".json"
	case SegmentKey:
		return "seg/…/" + k.Agent
	case UnknownKey:
	}
	return ""
}

// invert is 99999999999999999999 minus the number, digit by digit.
func invert(digits string) string {
	b := []byte(digits)
	for i := range b {
		b[i] = '9' - b[i] + '0'
	}
	return string(b)
}

// number reads a zero padded number of exactly width digits, from 1 up.
func number(s string, width int) (uint64, bool) {
	if len(s) != width || !every(s, isDigit) {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && n > 0
}

// plain reads a number without leading zeros.
func plain(s string, bits int) (uint64, bool) {
	n, err := strconv.ParseUint(s, 10, bits)
	return n, err == nil && strconv.FormatUint(n, 10) == s
}

// ParseKey reads a key by the layout in docs/formats.md. A key that is not
// in it has kind UnknownKey.
func ParseKey(key string) Key {
	if key == "cluster.json" {
		return Key{Kind: ClusterKey}
	}
	if name, ok := strings.CutSuffix(key, ".seg"); ok {
		return parseSegmentKey(name)
	}
	name, ok := strings.CutSuffix(key, ".json")
	if !ok {
		return Key{}
	}
	p := strings.Split(name, "/")
	switch {
	case len(p) == 2 && p[0] == "agents" && validID(p[1]):
		return Key{Kind: HeartbeatKey, Agent: p[1]}
	case len(p) == 3 && p[0] == "topics" && validTopic(p[1]):
		rev, ok := strings.CutPrefix(p[2], "rev-")
		if n, fits := number(rev, 10); ok && fits {
			return Key{Kind: TopicKey, Topic: p[1], Gen: n}
		}
	case len(p) == 3 && p[0] == "cg" && p[2] == "hint" && validID(p[1]):
		return Key{Kind: HintKey, CG: p[1]}
	case len(p) == 4 && p[0] == "cg" && validID(p[1]):
		if n, ok := number(p[3], 20); ok && p[2] == "log" {
			return Key{Kind: CommitKey, CG: p[1], Gen: n}
		}
		if p[2] == "ckpt" && every(p[3], isDigit) {
			if n, ok := number(invert(p[3]), 20); ok {
				return Key{Kind: CheckpointKey, CG: p[1], Gen: n}
			}
		}
	case len(p) == 6 && p[0] == "groups" && p[4] == "log" && validID(p[1]) && validTopic(p[2]):
		part, ok1 := plain(p[3], 16)
		n, ok2 := number(p[5], 20)
		if ok1 && ok2 {
			return Key{Kind: OffsetKey, Group: p[1], Topic: p[2], Partition: uint32(part), Gen: n}
		}
	}
	return Key{}
}

// parseSegmentKey reads seg/<yyyy>/<mm>/<dd>/<hh>/<agent>-<epoch>-<ulid>,
// where the agent may hold dashes of its own.
func parseSegmentKey(key string) Key {
	const hour = "seg/2006/01/02/15/"
	if len(key) < len(hour) {
		return Key{}
	}
	if _, err := time.Parse(hour, key[:len(hour)]); err != nil {
		return Key{}
	}
	rest, ulid, ok := cutLast(key[len(hour):])
	agent, epoch, ok2 := cutLast(rest)
	n, ok3 := plain(epoch, 64)
	if !ok || !ok2 || !ok3 || !validULID(ulid) || !validID(agent) {
		return Key{}
	}
	return Key{Kind: SegmentKey, Agent: agent, Gen: n}
}

func cutLast(s string) (before, after string, ok bool) {
	i := strings.LastIndexByte(s, '-')
	if i < 0 {
		return "", "", false
	}
	return s[:i], s[i+1:], true
}

// SegmentCreated is the time in a segment key's ULID, in milliseconds.
func SegmentCreated(key string) int64 {
	const digits = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	id := strings.TrimSuffix(key, ".seg")
	if len(id) < 26 {
		return 0
	}
	var ms int64
	for _, c := range id[len(id)-26:][:10] {
		ms = ms<<5 | int64(strings.IndexRune(digits, c))
	}
	return ms
}
