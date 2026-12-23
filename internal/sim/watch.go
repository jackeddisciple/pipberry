package sim

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// watcher checks the invariants while the run goes on, at the event that
// could break each: a write landing in the store, a delete, a recovery, an
// acknowledgement, a fetch answered. A violation is found where it
// happens, not when the run ends.
type watcher struct {
	w    *World
	l    *ledger
	segs map[string][]byte
	// gone holds the segments the collector was free to delete.
	gone map[string][]byte
	// ckpts holds the checkpoints that agreed with replay as they landed.
	ckpts map[string][]byte
	// pruned is what the GC took from each group's log.
	pruned  map[string]*prunedLog
	offsets map[format.OffsetChain]*offsetWatch
	// allowed is the most anyone asked to trim of each log, and revs each
	// topic's newest revision.
	allowed map[format.PartitionRef]uint64
	revs    map[string]uint64
	// at is when each record of a group landed.
	at map[string][]time.Duration
	// blamed clients already have a violation; one each is enough.
	blamed map[string]bool
	// unsafe: a write was acknowledged that no agent should have taken.
	unsafe bool
}

// offsetWatch follows one consumer group's offset chain.
type offsetWatch struct {
	g      *ConsumerGroup
	recs   []*format.OffsetCommit
	last   []byte
	broken bool
}

func newWatcher(w *World) *watcher {
	o := &watcher{w: w, segs: map[string][]byte{}, gone: map[string][]byte{}, ckpts: map[string][]byte{}, pruned: map[string]*prunedLog{}, offsets: map[format.OffsetChain]*offsetWatch{}, blamed: map[string]bool{}, allowed: map[format.PartitionRef]uint64{}, revs: map[string]uint64{}, at: map[string][]time.Duration{}}
	o.l = newLedger(w.cfg.Writer.Producers, func(key string) ([]byte, bool) { b, ok := o.segs[key]; return b, ok }, w.violate)
	o.l.landed = func(c *format.Commit) {
		o.at[c.CG] = append(o.at[c.CG], o.w.s.Now())
		o.trace(c)
		o.trimmed(c)
	}
	return o
}

func (o *watcher) trace(c *format.Commit) {
	records := uint64(0)
	for i := range c.Entries {
		records += c.Entries[i].Offsets.Last - c.Entries[i].Offsets.First + 1
	}
	o.w.tr.Line("store", "record").S("cg", c.CG).U("gen", c.Gen).S("kind", string(c.Kind)).U("epoch", c.Epoch).S("agent", c.Writer.Agent).U("records", records).End()
}

func (o *watcher) follow(g *ConsumerGroup) {
	o.offsets[g.chain] = &offsetWatch{g: g}
}

// landed sees every object a put stores, at the moment it does.
func (o *watcher) landed(key string, body []byte) {
	switch {
	case strings.HasPrefix(key, "seg/"):
		o.segs[key] = body
	case strings.HasPrefix(key, "groups/"):
		o.offset(key, body)
	case strings.HasPrefix(key, "topics/"):
		if rev, err := format.DecodeTopicRevision(body); err == nil {
			o.revs[rev.Topic] = max(o.revs[rev.Topic], rev.Rev)
		}
	case strings.Contains(key, "/log/"):
		if cg, gen, err := format.ParseLogKey(key); err == nil && !o.late(cg, gen, body) {
			o.l.record(cg, gen, body)
		}
	case strings.Contains(key, "/ckpt/"):
		if cg, gen, err := format.ParseCheckpointKey(key); err == nil {
			o.checkpoint(key, cg, gen, body)
		}
	}
}

// checkpoint is INV-12: a checkpoint equals the replay of the chain up to it.
func (o *watcher) checkpoint(key, cg string, gen uint64, body []byte) {
	if why := checkpointProblem(o.l, key, cg, gen, body); why != "" {
		o.w.violate("INV-12", why)
		return
	}
	o.ckpts[key] = body
	if o.w.cfg.Stride != 0 {
		o.prunedLog(cg).landed(gen)
	}
}

func checkpointProblem(l *ledger, key, cg string, gen uint64, body []byte) string {
	ck, err := format.DecodeCheckpoint(body)
	if err != nil {
		return fmt.Sprintf("%s is unreadable: %v", key, err)
	}
	st, err := chain.FromCheckpoint(ck, l.rules)
	if err != nil {
		return fmt.Sprintf("%s is unreadable: %v", key, err)
	}
	return l.agrees(cg, gen, key, coretest.ModelState(st))
}

// opened is INV-11 at recovery: a writer that has just rebuilt its group
// holds the model's state at its head.
func (o *watcher) opened(agent, cg string, wr *writer.Writer) {
	if ph, _ := wr.Phase(); ph == "halted" {
		return
	}
	st := wr.State()
	if st.Head() == 0 {
		return
	}
	if why := o.l.agrees(cg, st.Head(), agent+"'s writer", coretest.ModelState(st)); why != "" {
		o.w.violate("INV-11", why)
	}
}

// recoveries is INV-11 whenever a writer has read its chain again: it may not
// stop short of what the log held when it began.
func (o *watcher) recoveries(agent, cg string, wr *writer.Writer) func() {
	since := uint64(0)
	var run *recovery.Run
	return func() {
		was := run
		if run = wr.Recovery(); run == was || o.w.cfg.Store.Profile.Broken() {
			return
		}
		if was != nil {
			if res, done := was.Done(); done && res.Code == core.OK && res.State.Head() < since {
				o.w.violate("INV-11", fmt.Sprintf("%s's writer recovered %s up to %d, and it held %d records when that began", agent, cg, res.State.Head(), since))
			}
		}
		since = 0
		if g := o.l.groups[cg]; g != nil && !g.broken {
			since = uint64(len(g.recs))
		}
	}
}

func (x *offsetWatch) offset() uint64 {
	if len(x.recs) == 0 {
		return 0
	}
	return x.recs[len(x.recs)-1].Offset
}

func (o *watcher) badOffsets(x *offsetWatch, f string, args ...any) {
	x.broken = true
	o.w.violate("INV-14", x.g.name+": "+fmt.Sprintf(f, args...))
}

// offset is INV-14 as a commit to a group's offset chain lands.
func (o *watcher) offset(key string, body []byte) {
	chain, gen, err := format.ParseOffsetKey(key)
	x := o.offsets[chain]
	if err != nil || x == nil || x.broken {
		return
	}
	if next := uint64(len(x.recs)) + 1; gen != next {
		o.badOffsets(x, "%s landed on an offset chain that ends at %d", key, next-1)
		return
	}
	c, why := offsetProblem(chain, gen, body, x.last)
	switch limit := uint64(len(o.l.logs[x.g.ref])); {
	case why != "":
		o.badOffsets(x, "%s", why)
		return
	case c.Offset < x.offset():
		o.badOffsets(x, "generation %d moves the offset back from %d to %d", gen, x.offset(), c.Offset)
		return
	case c.Offset > limit && !o.brokenAt(x.g.ref):
		o.badOffsets(x, "generation %d commits offset %d past the log's %d records", gen, c.Offset, limit)
		return
	}
	x.recs, x.last = append(x.recs, c), body
}

// offsetTold is INV-14 as a member hears about its group's offset: the
// answer names a generation that is in the chain, no older than any known
// before the request, and does not deny or claim a commit wrongly.
func (o *watcher) offsetTold(m *Member, q *question, from string, res *offsets.Result) {
	x := o.offsets[m.g.chain]
	if x.broken {
		return
	}
	gen := uint64(0)
	if res.Commit != nil {
		gen = res.Commit.Gen
	}
	c, commits := q.body.(offsets.Commit)
	mine := func(gen uint64) bool {
		return gen > 0 && gen <= uint64(len(x.recs)) && sameCommit(x.recs[gen-1], &format.OffsetCommit{Offset: c.Offset, Member: c.Member, Metadata: c.Metadata})
	}
	switch {
	case gen > uint64(len(x.recs)) || gen > 0 && !sameCommit(x.recs[gen-1], res.Commit):
		o.badOffsets(x, "%s told %s of a generation %d that the chain does not hold", from, m.name, gen)
	case commits && res.Code == core.OK && !mine(gen):
		o.badOffsets(x, "%s told %s that its commit is generation %d, which is another one", from, m.name, gen)
	case commits && res.Code != core.OK && mine(*c.On+1):
		o.badOffsets(x, "%s told %s that its commit lost generation %d, which it holds", from, m.name, *c.On+1)
	case (!commits || res.Code != core.OK) && gen < q.floor:
		o.badOffsets(x, "%s told %s that generation %d is the newest, after %d was known", from, m.name, gen, q.floor)
	}
}

func (o *watcher) brokenAt(ref format.PartitionRef) bool {
	g := o.l.groups[o.w.groupOf(ref)]
	return g != nil && g.broken
}

// deleting sees each key just before a delete that lands removes it.
func (o *watcher) deleting(key string) {
	if !o.w.st.Has(key) {
		return
	}
	switch {
	case strings.Contains(key, "/log/"):
		if cg, gen, err := format.ParseLogKey(key); err == nil {
			o.pruning(cg, gen)
		}
	case strings.Contains(key, "/ckpt/"):
		if cg, gen, err := format.ParseCheckpointKey(key); err == nil {
			o.droppingCheckpoint(cg, gen)
		}
	default:
		o.collecting(key)
	}
}

// collecting is INV-10 at the moment a delete lands: no record at any of the
// segment's intent slots may need it, and none of those slots may be open, or
// a commit could still land there and reference it.
func (o *watcher) collecting(key string) {
	raw, ok := o.segs[key]
	if !ok {
		return
	}
	delete(o.segs, key)
	h, _, err := format.DecodeSegmentHeader(raw)
	if err != nil {
		return
	}
	trimmed := true
	needed := func(e *format.Entry) bool { return e.Offsets.Last >= o.l.starts[e.Ref()] }
	for _, in := range h.Intents {
		g := o.l.groups[in.CG]
		if g == nil || in.Gen > uint64(len(g.recs)) {
			o.w.violate("INV-10", fmt.Sprintf("%s deleted while its intent (%s, %d) was open", key, in.CG, in.Gen))
			trimmed = false
			continue
		}
		if c := g.recs[in.Gen-1]; c != nil && references(c, key, needed) {
			o.w.violate("INV-10", fmt.Sprintf("%s deleted while %s record %d references it", key, in.CG, in.Gen))
			trimmed = false
		}
	}
	if trimmed {
		o.gone[key] = raw
	}
}

// blame reports a client's first violation, unless its group is broken.
func (o *watcher) blame(client string, ref format.PartitionRef, inv, detail string) {
	if o.blamed[client] || o.brokenAt(ref) {
		return
	}
	o.blamed[client] = true
	o.w.violate(inv, detail)
}

// acked is INV-01 as a producer hears its batch is committed, and INV-16:
// nobody acknowledges a write on a store they had to refuse.
func (o *watcher) acked(a *Ack) {
	if err := o.w.admitted(); err != nil && !o.unsafe {
		o.unsafe = true
		o.w.violate("INV-16", fmt.Sprintf("%s acknowledged %s seq %d: %v", a.Agent, a.Client, a.Seq, err))
	}
	if why := o.l.ackProblem(a); why != "" {
		o.blame(a.Client, a.Ref, "INV-01", why)
	}
}

// served is INV-04 and INV-05 as an agent answers a fetch: a run from the
// offset asked for, each record already committed where it is served.
func (o *watcher) served(client, agent string, f reader.Fetch, res *reader.Result) {
	if res.Code != core.OK {
		return
	}
	ref := f.Ref()
	log := o.l.logs[ref]
	for i := range res.Records {
		r := &res.Records[i]
		switch want := f.Offset + uint64(i); {
		case r.Offset != want:
			o.blame(client, ref, "INV-05", fmt.Sprintf("%s answered %s offset %d of %v where %d was due", agent, client, r.Offset, ref, want))
			return
		case want >= uint64(len(log)):
			o.blame(client, ref, "INV-04", fmt.Sprintf("%s answered %s offset %d of %v, which commits only %d", agent, client, want, ref, len(log)))
			return
		case !bytes.Equal(log[want].Key, r.Key) || !bytes.Equal(log[want].Value, r.Value):
			o.blame(client, ref, "INV-04", fmt.Sprintf("%s answered %s a record at %d of %v that is not the one committed there", agent, client, want, ref))
			return
		}
	}
	if res.HighWatermark > uint64(len(log)) {
		o.blame(client, ref, "INV-04", fmt.Sprintf("%s told %s that %v ends at %d, it commits only %d", agent, client, ref, res.HighWatermark, len(log)))
	}
}
