package sim

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Tolerated are the alerts a run may raise without failing: each reports
// a fault the core handled, never a broken rule.
var Tolerated = []core.AlertCode{core.AlertUncertain, core.AlertBudget, core.AlertCorruptCheckpoint}

type checker struct {
	w    *World
	b    coretest.Bucket
	logs map[format.PartitionRef][]format.Record
	// batches is where each (partition, producer, sequence) was committed.
	batches map[batchKey]batchAt
	// broken groups failed replay, so nothing read from them is checked.
	broken map[string]bool
	// blamed clients already have a violation; one each is enough.
	blamed    map[string]bool
	takeovers int
	out       []Violation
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

// check runs the end-of-run invariants over b, the store's final
// contents, and over what clients and machines saw during the run.
func (w *World) check(b coretest.Bucket) []Violation {
	c := &checker{w: w, b: b, logs: map[format.PartitionRef][]format.Record{}, batches: map[batchKey]batchAt{}, broken: map[string]bool{}, blamed: map[string]bool{}}
	for _, cg := range w.groups() {
		c.group(cg)
	}
	c.acks()
	c.reads()
	c.checkOffsets()
	c.checkTopics()
	c.alerts()
	w.takeovers = c.takeovers
	return c.out
}

func (c *checker) fail(inv, f string, args ...any) {
	c.out = append(c.out, Violation{Invariant: inv, Detail: fmt.Sprintf(f, args...), At: c.w.s.Now()})
}

func (w *World) groups() []string {
	var out []string
	for _, t := range w.topics() {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			out = append(out, t.group(p))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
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

// group replays cg's chain through the reference model, rule 4 included,
// and checks live writers and checkpoints against it at their heads.
func (c *checker) group(cg string) {
	rules := c.w.cfg.Writer.Producers
	m := refmodel.New(refmodel.Config{DedupWindow: rules.Window, ProducerExpiryMs: rules.ExpiryMs}, c.b)
	type at struct {
		what  string
		inv   string
		state refmodel.State
	}
	want := map[uint64][]at{}
	for _, a := range c.w.agents {
		wr := a.Writer(cg)
		if wr == nil {
			continue
		}
		if ph, _ := wr.Phase(); ph == "halted" || wr.State().Head() == 0 {
			continue
		}
		st := wr.State()
		want[st.Head()] = append(want[st.Head()], at{what: a.Name() + "'s writer", inv: "INV-11", state: coretest.ModelState(st)})
	}
	for _, key := range core.SortedKeys(c.b) {
		if !strings.HasPrefix(key, "cg/"+cg+"/ckpt/") {
			continue
		}
		ck, err := format.DecodeCheckpoint(c.b[key])
		var st *chain.State
		if err == nil {
			st, err = chain.FromCheckpoint(ck, rules)
		}
		if err != nil {
			c.fail("INV-12", "%s is unreadable: %v", key, err)
			continue
		}
		want[ck.Gen] = append(want[ck.Gen], at{what: key, inv: "INV-12", state: coretest.ModelState(st)})
	}

	owners := map[uint64]string{}
	gen := uint64(1)
	for ; ; gen++ {
		raw, ok := c.b[format.LogKey(cg, gen)]
		if !ok {
			break
		}
		if err := m.ApplyBytes(raw); err != nil {
			c.fail(invariantOf(err), "%s record %d: %v", cg, gen, err)
			c.broken[cg] = true
			return
		}
		rec, _ := format.DecodeCommit(raw)
		if o, ok := owners[rec.Epoch]; ok && o != rec.Writer.Agent {
			c.fail("INV-13", "%s record %d: %s and %s both committed at epoch %d", cg, gen, o, rec.Writer.Agent, rec.Epoch)
		}
		owners[rec.Epoch] = rec.Writer.Agent
		if rec.Kind == format.KindEpochChange {
			c.takeovers++
		}
		for i := range rec.Entries {
			c.entry(cg, gen, &rec.Entries[i])
		}
		if len(want[gen]) > 0 {
			got := m.State()
			for _, x := range want[gen] {
				if d := cmp.Diff(got, x.state); d != "" {
					c.fail(x.inv, "%s at head %d differs from replay (-replay +%s):\n%s", x.what, gen, x.what, d)
				}
			}
			delete(want, gen)
		}
	}
	head := gen - 1
	if head == 0 {
		c.fail("INV-15", "%s never got a genesis", cg)
	}
	for _, g := range core.SortedKeys(want) {
		for _, x := range want[g] {
			c.fail(x.inv, "%s is at head %d, past the chain's head %d", x.what, g, head)
		}
	}
	for _, key := range core.SortedKeys(c.b) {
		if !strings.HasPrefix(key, "cg/"+cg+"/log/") {
			continue
		}
		if _, g, err := format.ParseLogKey(key); err != nil || g > head {
			c.fail("INV-08", "%s is detached from a chain that ends at %d", key, head)
		}
	}
}

// entry reads every block of e out of its segment and lays its records
// out at their offsets.
func (c *checker) entry(cg string, gen uint64, e *format.Entry) {
	ref := e.Ref()
	log := c.logs[ref]
	if e.Offsets.First != uint64(len(log)) {
		c.fail("INV-02", "%s record %d: %v starts at %d after %d records", cg, gen, ref, e.Offsets.First, len(log))
		c.broken[cg] = true
		return
	}
	defer func() { c.logs[ref] = log }()
	for _, blk := range e.Blocks {
		seg, ok := c.b[blk.Segment]
		end := blk.Range.Offset + uint64(blk.Range.Length)
		if !ok || end > uint64(len(seg)) {
			c.fail("INV-09", "%s record %d: block %s@%d is missing", cg, gen, blk.Segment, blk.Range.Offset)
			c.broken[cg] = true
			return
		}
		b, err := format.DecodeBlock(seg[blk.Range.Offset:end], blk.SHA256)
		switch {
		case err != nil:
			c.fail("INV-09", "%s record %d: block %s@%d: %v", cg, gen, blk.Segment, blk.Range.Offset, err)
			c.broken[cg] = true
			return
		case len(b.Records) != int(blk.Records) || b.Topic != ref.Topic || b.Partition != ref.Partition || b.Producer != blk.Producer.ID || b.Seq != blk.Producer.Seq:
			c.fail("INV-09", "%s record %d: block %s@%d holds %d records of %s/%d seq %d", cg, gen, blk.Segment, blk.Range.Offset, len(b.Records), b.Topic, b.Partition, b.Seq)
			c.broken[cg] = true
			return
		}
		first := uint64(len(log))
		log = append(log, b.Records...)
		k := batchKey{ref: ref, id: blk.Producer.ID, seq: blk.Producer.Seq}
		prev, seen := c.batches[k]
		switch {
		case !seen:
			c.batches[k] = batchAt{gen: gen, first: first, last: uint64(len(log)) - 1}
		case prev.gen == gen:
			prev.last = uint64(len(log)) - 1
			c.batches[k] = prev
		default:
			c.fail("INV-06", "%v: producer %s seq %d committed at records %d and %d", ref, blk.Producer.ID, blk.Producer.Seq, prev.gen, gen)
		}
	}
	if uint64(len(log)) != e.Offsets.Last+1 {
		c.fail("INV-09", "%s record %d: %v blocks hold offsets to %d, the entry says %d", cg, gen, ref, len(log)-1, e.Offsets.Last)
		c.broken[cg] = true
	}
}

// blame reports a client's first violation, unless its group is broken.
func (c *checker) blame(client string, ref format.PartitionRef, inv, f string, args ...any) {
	if c.blamed[client] || c.broken[c.w.groupOf(ref)] {
		return
	}
	c.blamed[client] = true
	c.fail(inv, f, args...)
}

func sameRecord(a, b format.Record) bool {
	return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) && slices.EqualFunc(a.Headers, b.Headers, func(x, y format.RecordHeader) bool {
		return x.Key == y.Key && bytes.Equal(x.Value, y.Value)
	})
}

// acks checks every acknowledged batch is in the final log, at the
// offsets the producer was told and with the bytes it sent.
func (c *checker) acks() {
	for _, a := range c.w.acks {
		at, ok := c.batches[batchKey{ref: a.Ref, id: a.Producer, seq: a.Seq}]
		switch {
		case !ok:
			c.blame(a.Client, a.Ref, "INV-01", "%s seq %d was acked by %s and is not in the log", a.Client, a.Seq, a.Agent)
			continue
		case a.Known && (at.first != a.Offsets.First || at.last != a.Offsets.Last):
			c.blame(a.Client, a.Ref, "INV-01", "%s seq %d was acked at %d..%d and committed at %d..%d", a.Client, a.Seq, a.Offsets.First, a.Offsets.Last, at.first, at.last)
			continue
		}
		log := c.logs[a.Ref]
		for i, r := range a.Records {
			off := at.first + uint64(i)
			if off > at.last || !sameRecord(log[off], r) {
				c.blame(a.Client, a.Ref, "INV-01", "%s seq %d: offset %d does not hold the record acked", a.Client, a.Seq, off)
				break
			}
		}
	}
}

// reads checks every record a consumer read was committed at its offset.
func (c *checker) reads() {
	for _, o := range c.w.obs {
		log := c.logs[o.Ref]
		if o.Offset >= uint64(len(log)) || !bytes.Equal(log[o.Offset].Key, o.Key) || !bytes.Equal(log[o.Offset].Value, o.Value) {
			c.blame(o.Client, o.Ref, "INV-04", "%s read %v at %d from %s, which the log does not hold there", o.Client, o.Ref, o.Offset, o.Agent)
		}
	}
}

func (c *checker) alerts() {
	for _, a := range c.w.alerts {
		if !slices.Contains(Tolerated, a.Code) && !slices.Contains(c.w.cfg.Tolerate, a.Code) {
			c.fail("ALERT", "%s %s raised %s at %v: %s", a.Node, a.Machine, a.Code, a.At, a.Reason)
		}
	}
}
