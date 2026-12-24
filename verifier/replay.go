package verifier

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// rules are a topic's producer rules, which decide what a valid sequence is.
type rules struct {
	window   uint32
	expiryMs int64
}

var defaultRules = rules{window: 5, expiryMs: 7 * 24 * 3600 * 1000}

type producer struct {
	last    uint64
	writeMs int64
	recent  []wire.Batch
}

type partition struct {
	next, logStart uint64
	producers      map[wire.UUID]*producer
	// known is whether next is, and complete whether every producer is.
	// Both are lost with a record that cannot be read.
	known, complete bool
	// oldest is at most the earliest writeMs, so that most records need no
	// search for producers to expire.
	oldest int64
}

// ref is a committed batch, by where its bytes are.
type ref struct {
	wire.BlockRef
	wire.Partition
	cg   string
	gen  uint64
	last uint64
}

type appended struct {
	gen uint64
	// createdMs is 0 if an older verifier saved the append without it.
	createdMs int64
	sum       wire.Hash
}

// replay rebuilds a group's state from its records and reports every rule
// one of them breaks. After a broken rule it goes on from what the record
// says, so that one problem is one finding.
type replay struct {
	cg     string
	rules  func(topic string) rules
	skewMs int64
	report func(code Code, gen uint64, format string, args ...any)

	gen       uint64
	sum       wire.Hash
	hashed    bool // sum is known
	createdMs int64
	epoch     uint64 // 0 if unknown
	owner     string
	sealed    bool
	successor string
	parts     map[wire.Partition]*partition
	members   bool // parts holds every partition of the group
	// exact is false once the state may differ from the writer's for a
	// reason already reported. Checkpoints are then loaded, not compared.
	exact bool

	refs []ref
	// appends are the entries of every append after floor, for manifests.
	appends     []appended
	floor       uint64
	checkpoints map[uint64]wire.Hash
}

func newReplay(cg string, rulesOf func(string) rules, skewMs int64, report func(Code, uint64, string, ...any)) *replay {
	return &replay{cg: cg, rules: rulesOf, skewMs: skewMs, report: report, exact: true, parts: map[wire.Partition]*partition{}, checkpoints: map[uint64]wire.Hash{}}
}

// broken reports a rule that leaves the state in doubt.
func (r *replay) broken(code Code, gen uint64, format string, args ...any) {
	r.exact = false
	r.report(code, gen, format, args...)
}

// lose skips a record that is missing or cannot be read. sum is the hash of
// its bytes, if there are any.
func (r *replay) lose(gen uint64, sum *wire.Hash) {
	r.gen, r.exact, r.epoch, r.owner, r.sealed, r.createdMs = gen, false, 0, "", false, 0
	if r.hashed = sum != nil; r.hashed {
		r.sum = *sum
	}
	for _, p := range r.parts {
		p.known, p.complete, p.producers = false, false, map[wire.UUID]*producer{}
	}
}

func (r *replay) apply(gen uint64, sum wire.Hash, c *wire.Commit) {
	if c.Gen != gen {
		r.report(ChainGap, gen, "the record at generation %d says it is generation %d", gen, c.Gen)
		r.lose(gen, &sum)
		return
	}
	switch {
	case gen == 1:
		r.genesis(c)
	case c.Kind == wire.Genesis:
		r.report(GenesisRecord, gen, "a second genesis")
		r.lose(gen, &sum)
		return
	default:
		r.link(gen, c.Prev)
		r.ownership(gen, c)
	}
	switch c.Kind {
	case wire.Append:
		r.append(gen, c)
	case wire.Trim:
		r.trim(gen, c)
	case wire.Seal:
		r.sealed, r.successor = true, c.Successor
	case wire.Genesis, wire.EpochChange:
	}
	if back := r.createdMs - c.CreatedMs; back > r.skewMs {
		r.report(ClockBackwards, gen, "created %d ms before the record it follows", back)
	}
	r.gen, r.sum, r.hashed, r.createdMs = gen, sum, true, c.CreatedMs
	r.expire(c.CreatedMs)
}

func (r *replay) genesis(c *wire.Commit) {
	switch {
	case c.Kind != wire.Genesis:
		r.broken(GenesisRecord, 1, "generation 1 is a record of kind %s", c.Kind)
		r.epoch, r.owner = c.Epoch, c.Writer
		return
	case c.Epoch != 1:
		r.broken(GenesisRecord, 1, "genesis is at epoch %d", c.Epoch)
	case c.Prev != nil:
		r.broken(GenesisRecord, 1, "genesis links to generation %d", c.Prev.Gen)
	case c.Writer != c.Owner:
		r.broken(GenesisRecord, 1, "genesis for %s is written by %s", c.Owner, c.Writer)
	}
	r.owner, r.members = c.Owner, true
	if c.Epoch == 1 {
		r.epoch = 1
	}
	for _, id := range c.Partitions {
		if r.parts[id] != nil {
			r.broken(GenesisRecord, 1, "genesis names %s twice", nameOf(id))
			continue
		}
		r.parts[id] = &partition{known: true, complete: true, producers: map[wire.UUID]*producer{}, oldest: math.MaxInt64}
	}
}

func nameOf(p wire.Partition) string { return fmt.Sprintf("%s/%d", p.Topic, p.Index) }

func (r *replay) link(gen uint64, prev *wire.Link) {
	switch {
	case prev == nil:
		r.report(HashLink, gen, "the record links to nothing")
	case prev.Gen != gen-1:
		r.report(HashLink, gen, "the record links to generation %d, not %d", prev.Gen, gen-1)
	case r.hashed && prev.SHA256 != r.sum:
		r.report(HashLink, gen, "prev.sha256 does not match the record at generation %d", gen-1)
	}
}

// breaks is whether a record does not link to the one replayed before it.
func (r *replay) breaks(s step) bool {
	return s.commit != nil && s.commit.Prev != nil && r.hashed && s.gen == r.gen+1 && s.commit.Prev.SHA256 != r.sum
}

func (r *replay) ownership(gen uint64, c *wire.Commit) {
	if c.Kind == wire.EpochChange {
		switch {
		case c.Epoch != c.From+1 || c.From == math.MaxUint64:
			r.broken(EpochRule, gen, "an epoch change from %d to %d", c.From, c.Epoch)
		case r.epoch != 0 && c.From != r.epoch:
			r.broken(EpochRule, gen, "an epoch change from %d while epoch %d is in effect", c.From, r.epoch)
		case c.Writer != c.Owner:
			r.broken(EpochRule, gen, "the epoch change that puts %s in charge is written by %s", c.Owner, c.Writer)
		}
		r.epoch, r.owner, r.sealed, r.successor = c.Epoch, c.Owner, false, ""
		return
	}
	switch {
	case r.epoch == 0:
		r.epoch, r.owner = c.Epoch, c.Writer
	case r.sealed && c.Epoch == r.epoch:
		r.broken(AfterSeal, gen, "a record of kind %s follows the seal of epoch %d", c.Kind, r.epoch)
	case c.Epoch != r.epoch:
		r.broken(EpochRule, gen, "written at epoch %d while epoch %d is in effect", c.Epoch, r.epoch)
	case c.Writer != r.owner:
		r.broken(EpochRule, gen, "written by %s while %s owns epoch %d", c.Writer, r.owner, r.epoch)
	}
}

// at finds a partition. With genesis lost, the first record that names one
// is what says it is there.
func (r *replay) at(id wire.Partition) *partition {
	p := r.parts[id]
	if p == nil && !r.members {
		p = &partition{producers: map[wire.UUID]*producer{}, oldest: math.MaxInt64}
		r.parts[id] = p
	}
	return p
}

func (r *replay) append(gen uint64, c *wire.Commit) {
	r.appends = append(r.appends, appended{gen, c.CreatedMs, wire.Sum(c.EntriesRaw)})
	for i, e := range c.Entries {
		p := r.at(e.Partition)
		var records uint64
		for _, b := range e.Blocks {
			records += uint64(b.Records)
		}
		switch {
		case p == nil:
			r.broken(OffsetGap, gen, "%s is not a partition of the group", nameOf(e.Partition))
			continue
		case slices.ContainsFunc(c.Entries[:i], func(o wire.Entry) bool { return o.Partition == e.Partition }):
			r.broken(OffsetGap, gen, "%s has two entries", nameOf(e.Partition))
			continue
		case e.Last < e.First || e.Last == math.MaxUint64:
			r.broken(OffsetGap, gen, "%s offsets run from %d to %d", nameOf(e.Partition), e.First, e.Last)
			continue
		case p.known && e.First != p.next:
			r.broken(OffsetGap, gen, "%s continues at offset %d, not %d", nameOf(e.Partition), e.First, p.next)
		case records != e.Last-e.First+1:
			r.broken(OffsetGap, gen, "%s offsets %d to %d cover %d records", nameOf(e.Partition), e.First, e.Last, records)
		}
		at := e.First
		for _, b := range e.Blocks {
			last := at + uint64(b.Records) - 1
			r.sequence(gen, e.Partition, p, b, wire.Batch{Seq: b.Seq, First: at, Last: last}, c.CreatedMs)
			if !b.Inline() {
				r.refs = append(r.refs, ref{BlockRef: b, Partition: e.Partition, cg: r.cg, gen: gen, last: last})
			}
			at = last + 1
		}
		p.next, p.known = e.Last+1, true
	}
}

func (r *replay) sequence(gen uint64, id wire.Partition, p *partition, b wire.BlockRef, batch wire.Batch, now int64) {
	rule := r.rules(id.Topic)
	s := p.producers[b.Producer]
	if s != nil && now-s.writeMs >= rule.expiryMs {
		s = nil
	}
	switch {
	case s == nil && b.Seq != 0 && p.complete:
		r.broken(ProducerSequence, gen, "%s: producer %s starts at sequence %d", nameOf(id), b.Producer, b.Seq)
	case s != nil && b.Seq <= s.last:
		r.broken(ProducerSequence, gen, "%s: producer %s repeats sequence %d after %d", nameOf(id), b.Producer, b.Seq, s.last)
	case s != nil && b.Seq != s.last+1:
		r.broken(ProducerSequence, gen, "%s: producer %s goes from sequence %d to %d", nameOf(id), b.Producer, s.last, b.Seq)
	}
	if s == nil {
		s = &producer{}
		p.producers[b.Producer] = s
	}
	s.last, s.writeMs = b.Seq, now
	if len(s.recent) >= int(rule.window) {
		s.recent = append(s.recent[:0], s.recent[len(s.recent)-int(rule.window)+1:]...)
	}
	s.recent = append(s.recent, batch)
	p.oldest = min(p.oldest, now)
}

func (r *replay) expire(now int64) {
	for id, p := range r.parts {
		limit := r.rules(id.Topic).expiryMs
		if len(p.producers) == 0 || now-p.oldest < limit {
			continue
		}
		p.oldest = math.MaxInt64
		for producer, s := range p.producers {
			if now-s.writeMs >= limit {
				delete(p.producers, producer)
			} else {
				p.oldest = min(p.oldest, s.writeMs)
			}
		}
	}
}

func (r *replay) trim(gen uint64, c *wire.Commit) {
	for i, t := range c.Trims {
		p := r.at(t.Partition)
		switch {
		case p == nil:
			r.broken(TrimRange, gen, "%s is not a partition of the group", nameOf(t.Partition))
		case slices.ContainsFunc(c.Trims[:i], func(o wire.TrimTo) bool { return o.Partition == t.Partition }):
			r.broken(TrimRange, gen, "%s is trimmed twice", nameOf(t.Partition))
		case t.LogStart < p.logStart:
			r.broken(TrimRange, gen, "%s is trimmed back from %d to %d", nameOf(t.Partition), p.logStart, t.LogStart)
		case p.known && t.LogStart > p.next:
			r.broken(TrimRange, gen, "%s is trimmed to %d and ends at %d", nameOf(t.Partition), t.LogStart, p.next)
		default:
			p.logStart = t.LogStart
		}
	}
}

func byPartition(a, b wire.Partition) int {
	return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Index, b.Index))
}

// snapshot is the checkpoint that replay says belongs here, without its
// manifest.
func (r *replay) snapshot() *wire.Checkpoint {
	ck := &wire.Checkpoint{CG: r.cg, Gen: r.gen, SHA256: r.sum, CreatedMs: r.createdMs, Epoch: r.epoch, Owner: r.owner, Sealed: r.sealed, Successor: r.successor}
	for _, id := range slices.SortedFunc(maps.Keys(r.parts), byPartition) {
		p := r.parts[id]
		cp := wire.CheckpointPartition{Partition: id, Next: p.next, LogStart: p.logStart}
		for _, u := range slices.SortedFunc(maps.Keys(p.producers), func(a, b wire.UUID) int { return bytes.Compare(a[:], b[:]) }) {
			s := p.producers[u]
			cp.Producers = append(cp.Producers, wire.ProducerState{ID: u, LastSeq: s.last, LastWriteMs: s.writeMs, Recent: slices.Clone(s.recent)})
		}
		ck.Partitions = append(ck.Partitions, cp)
	}
	return ck
}

// checkpoint judges the checkpoint stored for gen, which was just replayed.
func (r *replay) checkpoint(gen uint64, sum wire.Hash, ck *wire.Checkpoint) {
	r.checkpoints[gen] = sum
	says := flaw(gen, ck)
	switch {
	case says != "":
		r.report(CheckpointState, gen, "%s", says)
	case r.hashed && ck.SHA256 != r.sum:
		r.report(CheckpointState, gen, "sha256 does not match the record at generation %d", gen)
	case !r.exact:
		r.load(ck)
	default:
		if diff := r.differs(ck); diff != "" {
			r.report(CheckpointState, gen, "%s", diff)
		}
	}
}

// flaw is what is wrong with a checkpoint whatever the chain holds.
func flaw(gen uint64, ck *wire.Checkpoint) string {
	switch {
	case !ck.DigestOK:
		return "the checkpoint does not match its own digest"
	case ck.Gen != gen:
		return fmt.Sprintf("the checkpoint says it is of generation %d", ck.Gen)
	}
	return ""
}

func (r *replay) differs(ck *wire.Checkpoint) string {
	want := r.snapshot()
	switch {
	case ck.CreatedMs != want.CreatedMs:
		return fmt.Sprintf("created_ms is %d, the record's is %d", ck.CreatedMs, want.CreatedMs)
	case ck.Epoch != want.Epoch || ck.Owner != want.Owner:
		return fmt.Sprintf("says %s owns epoch %d, replay gives %s and %d", ck.Owner, ck.Epoch, want.Owner, want.Epoch)
	case ck.Sealed != want.Sealed || ck.Successor != want.Successor:
		return fmt.Sprintf("sealed is %v for %q, replay gives %v for %q", ck.Sealed, ck.Successor, want.Sealed, want.Successor)
	case len(ck.Partitions) != len(want.Partitions):
		return fmt.Sprintf("holds %d partitions, replay gives %d", len(ck.Partitions), len(want.Partitions))
	}
	for i, p := range ck.Partitions {
		w := want.Partitions[i]
		switch {
		case p.Partition != w.Partition:
			return fmt.Sprintf("%s is where %s belongs", nameOf(p.Partition), nameOf(w.Partition))
		case p.Next != w.Next:
			return fmt.Sprintf("%s ends at %d, replay gives %d", nameOf(p.Partition), p.Next, w.Next)
		case p.LogStart != w.LogStart:
			return fmt.Sprintf("%s starts at %d, replay gives %d", nameOf(p.Partition), p.LogStart, w.LogStart)
		case len(p.Producers) != len(w.Producers):
			return fmt.Sprintf("%s has %d producers, replay gives %d", nameOf(p.Partition), len(p.Producers), len(w.Producers))
		}
		for j, s := range p.Producers {
			if o := w.Producers[j]; s.ID != o.ID || s.LastSeq != o.LastSeq || s.LastWriteMs != o.LastWriteMs || !slices.Equal(s.Recent, o.Recent) {
				return fmt.Sprintf("%s: the state of producer %s differs from replay", nameOf(p.Partition), s.ID)
			}
		}
	}
	return cmp.Or(r.manifestDiffers(ck), r.linkDiffers(ck))
}

func (r *replay) manifestDiffers(ck *wire.Checkpoint) string {
	if ck.From >= ck.Gen {
		return fmt.Sprintf("the manifest starts after generation %d", ck.From)
	}
	from := max(ck.From, r.floor)
	i, _ := slices.BinarySearchFunc(r.appends, from+1, func(a appended, gen uint64) int { return cmp.Compare(a.gen, gen) })
	want := r.appends[i:]
	got := ck.Commits
	for len(got) > 0 && got[0].Gen > ck.From && got[0].Gen <= from {
		got = got[1:]
	}
	if len(got) != len(want) {
		return fmt.Sprintf("the manifest holds %d appends after generation %d, the chain has %d", len(got), from, len(want))
	}
	for i, m := range got {
		if m.Gen != want[i].gen || wire.Sum(m.EntriesRaw) != want[i].sum {
			return fmt.Sprintf("the manifest differs from the append at generation %d", want[i].gen)
		}
		if ck.Timed && want[i].createdMs != 0 && m.CreatedMs != want[i].createdMs {
			return fmt.Sprintf("the manifest says generation %d was created at %d, the record says %d", m.Gen, m.CreatedMs, want[i].createdMs)
		}
	}
	return ""
}

func (r *replay) linkDiffers(ck *wire.Checkpoint) string {
	if ck.Prev == nil {
		return ""
	}
	if ck.Prev.Gen != ck.From {
		return fmt.Sprintf("links to the checkpoint at %d and its manifest starts after %d", ck.Prev.Gen, ck.From)
	}
	if sum, ok := r.checkpoints[ck.Prev.Gen]; ok && sum != ck.Prev.SHA256 {
		return fmt.Sprintf("prev.sha256 does not match the checkpoint at generation %d", ck.Prev.Gen)
	}
	return ""
}

// load takes a checkpoint's word for the state, as recovery does.
func (r *replay) load(ck *wire.Checkpoint) {
	r.gen, r.sum, r.hashed, r.createdMs = ck.Gen, ck.SHA256, true, ck.CreatedMs
	r.epoch, r.owner, r.sealed, r.successor = ck.Epoch, ck.Owner, ck.Sealed, ck.Successor
	r.parts, r.members, r.exact = map[wire.Partition]*partition{}, true, true
	r.appends, r.floor = nil, ck.Gen
	for _, cp := range ck.Partitions {
		p := &partition{next: cp.Next, logStart: cp.LogStart, known: true, complete: true, producers: map[wire.UUID]*producer{}, oldest: math.MaxInt64}
		for _, s := range cp.Producers {
			p.producers[s.ID] = &producer{last: s.LastSeq, writeMs: s.LastWriteMs, recent: slices.Clone(s.Recent)}
			p.oldest = min(p.oldest, s.LastWriteMs)
		}
		r.parts[cp.Partition] = p
	}
}
