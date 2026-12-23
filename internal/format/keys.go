package format

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var ErrInvalidKey = errors.New("format: invalid object key")

const (
	GenDigits = 20
	RevDigits = 10
)

func ClusterKey() string { return "cluster.json" }

// OwnKey reports whether key lies where the log keeps its objects. A bucket
// may hold others.
func OwnKey(key string) bool {
	dir, _, nested := strings.Cut(key, "/")
	switch dir {
	case "agents", "cg", "groups", "seg", "topics":
		return nested
	default:
		return key == ClusterKey()
	}
}

func HintKey(cg string) string { return "cg/" + cg + "/hint.json" }

func AgentKey(agent string) string { return "agents/" + agent + ".json" }

func TopicRevisionKey(topic string, rev uint64) string {
	return fmt.Sprintf("topics/%s/rev-%0*d.json", topic, RevDigits, rev)
}

// LogKey is the commit record key. Zero padding makes lexicographic order
// equal numeric order, so LIST with StartAfter walks the chain forward.
func LogKey(cg string, gen uint64) string {
	return "cg/" + cg + "/log/" + padGen(gen) + ".json"
}

// CheckpointKey inverts the generation (99999999999999999999 - gen), so the
// newest checkpoint sorts first. The inversion is a per-digit nines' complement
// because 10^20-1 does not fit in a uint64.
func CheckpointKey(cg string, gen uint64) string {
	return "cg/" + cg + "/ckpt/" + ninesComplement(padGen(gen)) + ".json"
}

func OffsetKey(group, topic string, partition uint32, gen uint64) string {
	return fmt.Sprintf("groups/%s/%s/%d/log/%s.json", group, topic, partition, padGen(gen))
}

// SegmentKey places segments under hourly prefixes (UTC) of their creation time.
func SegmentKey(createdMs int64, agent string, epoch uint64, ulid string) string {
	t := time.UnixMilli(createdMs).UTC()
	return fmt.Sprintf("seg/%04d/%02d/%02d/%02d/%s-%d-%s.seg", t.Year(), t.Month(), t.Day(), t.Hour(), agent, epoch, ulid)
}

func ParseLogKey(key string) (cg string, gen uint64, err error) {
	return parseGenKey(key, "/log/", false)
}

func ParseCheckpointKey(key string) (cg string, gen uint64, err error) {
	return parseGenKey(key, "/ckpt/", true)
}

func parseGenKey(key, kind string, inverted bool) (string, uint64, error) {
	rest, ok := strings.CutPrefix(key, "cg/")
	if !ok {
		return "", 0, fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	cg, file, ok := strings.Cut(rest, kind)
	if !ok || ValidateID(cg) != nil {
		return "", 0, fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	digits, ok := strings.CutSuffix(file, ".json")
	if !ok || len(digits) != GenDigits || !allDigits(digits) {
		return "", 0, fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	if inverted {
		digits = ninesComplement(digits)
	}
	gen, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("%w: %q: generation out of range", ErrInvalidKey, key)
	}
	return cg, gen, nil
}

// SegmentName is the parsed form of a segment key.
type SegmentName struct {
	Hour  time.Time
	Agent string
	Epoch uint64
	ULID  string
}

func ParseSegmentKey(key string) (SegmentName, error) {
	bad := func() (SegmentName, error) { return SegmentName{}, fmt.Errorf("%w: %q", ErrInvalidKey, key) }
	rest, ok := strings.CutPrefix(key, "seg/")
	if !ok {
		return bad()
	}
	rest, ok = strings.CutSuffix(rest, ".seg")
	if !ok || len(rest) < len("yyyy/mm/dd/hh/") {
		return bad()
	}
	hour, err := time.Parse("2006/01/02/15/", rest[:len("yyyy/mm/dd/hh/")])
	if err != nil {
		return bad()
	}
	name := rest[len("yyyy/mm/dd/hh/"):]
	i := strings.LastIndexByte(name, '-')
	if i < 0 || ValidateULID(name[i+1:]) != nil {
		return bad()
	}
	ulid, name := name[i+1:], name[:i]
	i = strings.LastIndexByte(name, '-')
	if i < 0 || !allDigits(name[i+1:]) {
		return bad()
	}
	epoch, err := strconv.ParseUint(name[i+1:], 10, 64)
	if err != nil || strconv.FormatUint(epoch, 10) != name[i+1:] || ValidateID(name[:i]) != nil {
		return bad()
	}
	return SegmentName{Hour: hour, Agent: name[:i], Epoch: epoch, ULID: ulid}, nil
}

func padGen(gen uint64) string {
	s := strconv.FormatUint(gen, 10)
	return strings.Repeat("0", GenDigits-len(s)) + s
}

func ninesComplement(digits string) string {
	b := []byte(digits)
	for i, c := range b {
		b[i] = '9' - (c - '0')
	}
	return string(b)
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
