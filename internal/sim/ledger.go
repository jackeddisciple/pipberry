package sim

import (
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// ledger is what the chains commit, by the reference model's rules: every
// record goes through the model as it lands, and the records of its blocks
// are laid out at their offsets. During a run it is fed by the store, and
// after one by a bucket.
type ledger struct {
	rules producer.Config
	// object reads a segment.
	object func(key string) ([]byte, bool)
	report func(inv, detail string)
	// landed, if set, sees each record that extends its chain.
	landed  func(*format.Commit)
	groups  map[string]*groupLedger
	decoded map[string]*format.Segment
	logs    map[format.PartitionRef][]format.Record
	// starts is where trims put each log's start; logs keeps what is below.
	starts map[format.PartitionRef]uint64
	// batches is where each (partition, producer, sequence) was committed.
	batches map[batchKey]batchAt
}

type groupLedger struct {
	cg    string
	model *refmodel.Model
	// raws and recs hold record gen at gen-1.
	raws      [][]byte
	recs      []*format.Commit
	owners    map[uint64]string
	takeovers int
	// broken groups broke a rule, so nothing after it is checked.
	broken bool
}

type batchKey struct {
	ref format.PartitionRef
	id  format.UUID
	seq uint64
}

type batchAt struct {
	gen         uint64
	first, last uint64
}

func newLedger(rules producer.Config, object func(string) ([]byte, bool), report func(inv, detail string)) *ledger {
	return &ledger{
		rules: rules, object: object, report: report, groups: map[string]*groupLedger{}, decoded: map[string]*format.Segment{},
		logs: map[format.PartitionRef][]format.Record{}, starts: map[format.PartitionRef]uint64{}, batches: map[batchKey]batchAt{},
	}
}

func (l *ledger) model(segs refmodel.Segments) *refmodel.Model {
	return refmodel.New(refmodel.Config{DedupWindow: l.rules.Window, ProducerExpiryMs: l.rules.ExpiryMs}, segs)
}

func (l *ledger) group(cg string) *groupLedger {
	g := l.groups[cg]
	if g == nil {
		g = &groupLedger{cg: cg, model: l.model(l), owners: map[uint64]string{}}
		l.groups[cg] = g
	}
	return g
}

func (l *ledger) segment(key string) *format.Segment {
	if s, ok := l.decoded[key]; ok {
		return s
	}
	raw, ok := l.object(key)
	if !ok {
		return nil
	}
	s, err := format.DecodeSegment(raw)
	if err != nil {
		return nil
	}
	l.decoded[key] = s
	return s
}

// Segment resolves segments for the model.
func (l *ledger) Segment(key string) (refmodel.SegmentInfo, bool) {
	s := l.segment(key)
	if s == nil {
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(s), true
}

func (l *ledger) breaks(g *groupLedger, inv, f string, args ...any) {
	g.broken = true
	l.report(inv, fmt.Sprintf(f, args...))
}

func invariantOf(err error) string {
	is := func(targets ...error) bool {
		return slices.ContainsFunc(targets, func(t error) bool { return errors.Is(err, t) })
	}
	switch {
	case is(refmodel.ErrEpoch, refmodel.ErrNotOwner, refmodel.ErrSealed):
		return "INV-07"
	case is(refmodel.ErrOffsetGap, refmodel.ErrTrimBackwards, refmodel.ErrTrimPastNext, refmodel.ErrUnknownPartition):
		return "INV-02"
	case is(refmodel.ErrDuplicateSequence, refmodel.ErrSequenceGap, refmodel.ErrUnknownProducer):
		return "INV-06"
	case is(refmodel.ErrIntent):
		return "INV-10"
	case is(refmodel.ErrUnknownSegment, refmodel.ErrBlockMismatch):
		return "INV-09"
	default:
		return "INV-08"
	}
}

// record takes the record that landed at (cg, gen).
func (l *ledger) record(cg string, gen uint64, raw []byte) {
	g := l.group(cg)
	if head := uint64(len(g.raws)); gen != head+1 {
		if !g.broken {
			l.breaks(g, "INV-08", "%s record %d landed on a chain that ends at %d", cg, gen, head)
		}
		return
	}
	c, err := format.DecodeCommit(raw)
	g.raws, g.recs = append(g.raws, raw), append(g.recs, c)
	if g.broken {
		return
	}
	if err != nil {
		l.breaks(g, "INV-08", "%s record %d: %v", cg, gen, err)
		return
	}
	if l.landed != nil {
		l.landed(c)
	}
	if o, ok := g.owners[c.Epoch]; ok && o != c.Writer.Agent {
		l.breaks(g, "INV-13", "%s record %d: %s and %s both committed at epoch %d", cg, gen, o, c.Writer.Agent, c.Epoch)
		return
	}
	if err := g.model.Apply(c); err != nil {
		l.breaks(g, invariantOf(err), "%s record %d: %v", cg, gen, err)
		return
	}
	g.owners[c.Epoch] = c.Writer.Agent
	if c.Kind == format.KindEpochChange {
		g.takeovers++
	}
	for i := range c.Entries {
		if !l.entry(g, gen, &c.Entries[i]) {
			return
		}
	}
	for i := range c.Trims {
		l.starts[c.Trims[i].Ref()] = c.Trims[i].LogStart
	}
}

// entry lays the records of e's blocks out at their offsets. The model has
// checked each block's range and hash against its segment.
func (l *ledger) entry(g *groupLedger, gen uint64, e *format.Entry) bool {
	ref := e.Ref()
	log := l.logs[ref]
	if e.Offsets.First != uint64(len(log)) {
		l.breaks(g, "INV-02", "%s record %d: %v starts at %d after %d records", g.cg, gen, ref, e.Offsets.First, len(log))
		return false
	}
	for _, blk := range e.Blocks {
		b, where := l.block(&blk)
		if len(b.Records) != int(blk.Records) || b.Topic != ref.Topic || b.Partition != ref.Partition || b.Producer != blk.Producer.ID || b.Seq != blk.Producer.Seq {
			l.breaks(g, "INV-09", "%s record %d: block %s holds %d records of %s/%d seq %d", g.cg, gen, where, len(b.Records), b.Topic, b.Partition, b.Seq)
			return false
		}
		first := uint64(len(log))
		log = append(log, b.Records...)
		k := batchKey{ref: ref, id: blk.Producer.ID, seq: blk.Producer.Seq}
		if prev, seen := l.batches[k]; seen {
			l.breaks(g, "INV-06", "%v: producer %s seq %d committed at records %d and %d", ref, blk.Producer.ID, blk.Producer.Seq, prev.gen, gen)
			return false
		}
		l.batches[k] = batchAt{gen: gen, first: first, last: uint64(len(log)) - 1}
	}
	l.logs[ref] = log
	return true
}

func (l *ledger) block(ref *format.BlockRef) (*format.Block, string) {
	if ref.IsInline() {
		b, err := format.DecodeBlock(ref.Data, ref.SHA256)
		if err != nil {
			panic(fmt.Sprintf("sim: a valid record holds a block that is none: %v", err))
		}
		return &b, "inline"
	}
	seg := l.segment(ref.Segment)
	i := slices.IndexFunc(seg.Index, func(x format.BlockIndexEntry) bool { return x.Offset == ref.Range.Offset })
	return &seg.Blocks[i], fmt.Sprintf("%s@%d", ref.Segment, ref.Range.Offset)
}

// stateAt is the model's state right after record gen, if it has it.
func (l *ledger) stateAt(cg string, gen uint64) (refmodel.State, bool) {
	g := l.groups[cg]
	if g == nil || g.broken || gen == 0 || gen > uint64(len(g.recs)) {
		return refmodel.State{}, false
	}
	if gen == uint64(len(g.recs)) {
		return g.model.State(), true
	}
	m := l.model(nil)
	for _, c := range g.recs[:gen] {
		if err := m.Apply(c); err != nil {
			panic(fmt.Sprintf("sim: %s record %d applied once and not twice: %v", cg, c.Gen, err))
		}
	}
	return m.State(), true
}

// agrees compares what claims to be the state at record gen with the
// model's, and says how they differ.
func (l *ledger) agrees(cg string, gen uint64, what string, got refmodel.State) string {
	g := l.groups[cg]
	if g != nil && g.broken {
		return ""
	}
	want, ok := l.stateAt(cg, gen)
	if !ok {
		head := 0
		if g != nil {
			head = len(g.recs)
		}
		return fmt.Sprintf("%s is at head %d, past %s's head %d", what, gen, cg, head)
	}
	if reflect.DeepEqual(want, got) {
		return ""
	}
	return fmt.Sprintf("%s at head %d differs from replay (-replay +%s):\n%s", what, gen, what, cmp.Diff(want, got))
}

// ackProblem says what is wrong with an acknowledgement, if anything: the
// batch must be committed, at the offsets the producer was told and with
// the bytes it sent.
func (l *ledger) ackProblem(a *Ack) string {
	at, ok := l.batches[batchKey{ref: a.Ref, id: a.Producer, seq: a.Seq}]
	switch {
	case !ok:
		return fmt.Sprintf("%s seq %d was acked by %s and is not in the log", a.Client, a.Seq, a.Agent)
	case a.Known && (at.first != a.Offsets.First || at.last != a.Offsets.Last):
		return fmt.Sprintf("%s seq %d was acked at %d..%d and committed at %d..%d", a.Client, a.Seq, a.Offsets.First, a.Offsets.Last, at.first, at.last)
	}
	log := l.logs[a.Ref]
	for i, r := range a.Records {
		off := at.first + uint64(i)
		if off > at.last || !sameRecord(log[off], r) {
			return fmt.Sprintf("%s seq %d: offset %d does not hold the record acked", a.Client, a.Seq, off)
		}
	}
	return ""
}
