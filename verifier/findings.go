package verifier

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

// Code names a check. Codes are stable: scripts match on them.
type Code string

const (
	ClusterRecord    Code = "V-01"
	TopicRevisions   Code = "V-02"
	ChainGap         Code = "V-03"
	GenesisRecord    Code = "V-04"
	HashLink         Code = "V-05"
	EpochRule        Code = "V-06"
	AfterSeal        Code = "V-07"
	OffsetGap        Code = "V-08"
	TrimRange        Code = "V-09"
	BlockBytes       Code = "V-10"
	BlockFraming     Code = "V-11"
	IntentSlot       Code = "V-12"
	ProducerSequence Code = "V-13"
	CheckpointState  Code = "V-14"
	ConsumerOffsets  Code = "V-15"
	HintAhead        Code = "V-16"
	OrphanSegment    Code = "V-17"
	ZombieCommit     Code = "V-18"
	UnknownKey       Code = "V-19"
	DataMissing      Code = "V-20"
	ClockBackwards   Code = "V-21"
	ObjectFormat     Code = "V-22"
)

type Severity string

const (
	Error   Severity = "error"
	Warning Severity = "warning"
	Info    Severity = "info"
)

// Check describes one code.
type Check struct {
	Code     Code
	Severity Severity
	About    string
	// Deep checks need segment bytes. Blocks inline in a record are judged
	// whenever it is read.
	Deep bool
	// after is what a finding means for the data, with the group and the
	// generation filled in.
	after string
}

var checks = []Check{
	{ClusterRecord, Error, "cluster.json is there, well formed and of a known format", false, "Nothing ties this prefix to a cluster"},
	{TopicRevisions, Error, "topic revisions are contiguous and partitions never decrease", false, "The topic's configuration cannot be trusted"},
	{ChainGap, Error, "each group's chain is contiguous from genesis, but for what pruning may take", false, "Group %s is untrusted from generation %d onward"},
	{GenesisRecord, Error, "genesis is generation 1 at epoch 1", false, "Group %s has no trusted start"},
	{HashLink, Error, "every record links to the bytes of the one before", false, "Group %s is untrusted from generation %d onward"},
	{EpochRule, Error, "epochs only move by epoch changes and only owners write", false, "Two agents may have written to group %s around generation %d"},
	{AfterSeal, Error, "nothing is committed after a seal at the same epoch", false, "Group %s was written after its owner gave it up at generation %d"},
	{OffsetGap, Error, "offsets are contiguous in every partition", false, "Readers of group %s see wrong offsets from generation %d onward"},
	{TrimRange, Error, "trims move forward and stay within what is committed", false, "Where the log of group %s starts is unclear from generation %d onward"},
	{BlockBytes, Error, "referenced bytes are in bounds and match their SHA-256", true, "Committed records are damaged"},
	{BlockFraming, Error, "blocks are well formed and hold the records they claim", true, "Committed records cannot be read"},
	{IntentSlot, Error, "a segment lists every slot that references it", true, "Garbage collection could delete committed records"},
	{ProducerSequence, Error, "producer sequences go up by one, with no duplicates", false, "Group %s holds a batch twice or lost one at generation %d"},
	{CheckpointState, Error, "each checkpoint equals replay and anchors the right record", false, "Recovering group %s from the checkpoint at %d would be wrong"},
	{ConsumerOffsets, Error, "consumer offset chains are contiguous and within the log", false, "The consumer group may skip or repeat records"},
	{HintAhead, Warning, "a hint is never ahead of the head", false, "Recovery ignores it and costs more requests"},
	{OrphanSegment, Info, "segments nothing references, by whether they can be collected", true, "Takes up space until it is collected"},
	{ZombieCommit, Warning, "records in slots that pruning had emptied", false, "Harmless, no reader looks there"},
	{UnknownKey, Warning, "keys Pipberry does not write", false, "Pipberry ignores it"},
	{DataMissing, Error, "segments the live log references are there, and records that hold live data", false, "Committed records are lost"},
	{ClockBackwards, Info, "commit times do not run backwards by more than the skew bound", false, "Retention by time may be early or late"},
	{ObjectFormat, Error, "every object is well formed and of a known format", false, "The object cannot be read"},
}

// Checks lists every check in code order.
func Checks() []Check { return slices.Clone(checks) }

func checkOf(code Code) Check {
	i := slices.IndexFunc(checks, func(c Check) bool { return c.Code == code })
	return checks[i]
}

func consequence(code Code, cg string, gen uint64) string {
	after := checkOf(code).after
	switch strings.Count(after, "%") {
	case 1:
		return fmt.Sprintf(after, cg)
	case 2:
		return fmt.Sprintf(after, cg, gen)
	}
	return after
}

// Finding is one thing that is wrong, or worth knowing.
type Finding struct {
	Code        Code     `json:"code"`
	Severity    Severity `json:"severity"`
	CG          string   `json:"cg,omitempty"`
	Gen         uint64   `json:"gen,omitempty"`
	Keys        []string `json:"keys,omitempty"`
	Message     string   `json:"message"`
	Consequence string   `json:"consequence,omitempty"`
}

// perScope is how many findings of one code one group may list. The rest
// are only counted: a thousand broken links say no more than twenty.
const perScope = 20

type scope struct {
	code Code
	cg   string
}

// findings collects from every goroutine of an audit.
type findings struct {
	mu     sync.Mutex
	list   []Finding
	counts map[Severity]uint64
	groups map[string]map[Severity]uint64 // counts again, by group
	seen   map[scope]uint64
	dirty  map[string]bool // groups with an error or a warning
	// broke is told about each of those groups.
	broke func(cg string)
}

func newFindings(broke func(cg string)) *findings {
	return &findings{broke: broke, counts: map[Severity]uint64{}, groups: map[string]map[Severity]uint64{}, seen: map[scope]uint64{}, dirty: map[string]bool{}}
}

func (f *findings) add(v Finding) {
	if v.Severity == "" {
		v.Severity = checkOf(v.Code).Severity
	}
	if v.Consequence == "" {
		v.Consequence = consequence(v.Code, v.CG, v.Gen)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.counts[v.Severity]++
	if f.groups[v.CG] == nil {
		f.groups[v.CG] = map[Severity]uint64{}
	}
	f.groups[v.CG][v.Severity]++
	if v.Severity != Info {
		f.dirty[v.CG] = true
		f.broke(v.CG)
	}
	s := scope{v.Code, v.CG}
	f.seen[s]++
	if f.seen[s] <= perScope {
		f.list = append(f.list, v)
	}
}

// drop forgets everything found in a group, which is about to be audited
// again.
func (f *findings) drop(cg string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for severity, n := range f.groups[cg] {
		f.counts[severity] -= n
	}
	delete(f.groups, cg)
	delete(f.dirty, cg)
	maps.DeleteFunc(f.seen, func(s scope, _ uint64) bool { return s.cg == cg })
	f.list = slices.DeleteFunc(f.list, func(v Finding) bool { return v.CG == cg })
}

func (f *findings) clean(cg string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.dirty[cg]
}

// sorted puts the worst first and is the same for every order of arrival.
func (f *findings) sorted() []Finding {
	rank := map[Severity]int{Error: 0, Warning: 1, Info: 2}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]Finding{}, f.list...)
	slices.SortFunc(out, func(a, b Finding) int {
		return cmp.Or(cmp.Compare(rank[a.Severity], rank[b.Severity]), cmp.Compare(a.Code, b.Code), cmp.Compare(a.CG, b.CG),
			cmp.Compare(a.Gen, b.Gen), slices.Compare(a.Keys, b.Keys), cmp.Compare(a.Message, b.Message))
	})
	return out
}
