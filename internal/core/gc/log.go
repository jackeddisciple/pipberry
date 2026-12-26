package gc

import (
	"errors"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

type phase uint8

const (
	looking   phase = iota // listing checkpoints, then records
	probing                // for the oldest record that could go
	sorting                // what is left of the log before start
	vouching               // loading what the replay is held against
	replaying              // from start through the newest checkpoint
	deleting
)

type span struct{ first, last uint64 }

// held is a checkpoint the replay is held against.
type held struct {
	ck  *format.Checkpoint
	sum format.Hash
}

// log is one group's chain on its way to being pruned.
type log struct {
	cg    string
	rules producer.Config
	phase phase
	round int
	lost  uint64 // the record that was missing at the look before, if any
	// cut is the record after a takeover that came too late, which looks like
	// part of the log without a gap. Each one found is worth another round.
	cut  uint64
	cuts int
	// until is the newest checkpoint this look is about, and below what goes,
	// once live inline data was found further back than the newest three.
	until, below uint64

	out   int // requests in flight, but for those of walk
	moved bool
	done  bool

	after string
	// listed are the checkpoints, newest first, and spans the records up to
	// anchor, the third newest of them. Everything from floor on stays.
	listed        []uint64
	spans         []span
	anchor, floor uint64
	// whole is where the log without a gap up to anchor starts.
	whole uint64
	// oldest is the first record from whole on that is no epoch change, and
	// fresh says that it can go.
	oldest *format.Commit
	fresh  bool

	// start is the checkpoint the replay starts after, 0 for genesis.
	start uint64
	// stale are the records up to start that can go.
	stale []uint64
	asked uint64 // the last generation asked for

	walk  *manifest.Run
	chain []uint64 // checkpoints the oldest live offsets are found through
	held  map[uint64]*held

	st      *chain.State
	got     map[uint64][]byte
	commits []format.ManifestCommit // for the manifests to come
	sweep   int                     // how many of them call for a look at which those are
	changes map[uint64]bool         // epoch changes replayed

	records, checkpoints uint64
	next                 int // of stale, then of old
	old                  []uint64
	failed               uint64
}

// window is how many requests one log may have in flight.
func (p *Pruner) window() int { return max(p.cfg.Parallel/DefaultGroups, 1) }

// unfinished is how many deletes of one log may be in flight, however many
// requests a run may send. The next run, or one at the same time, goes by it:
// if more records are left below one that is gone, the store lost that.
const unfinished = 32

func (p *Pruner) look(l *log) {
	l.got, l.held, l.changes = map[uint64][]byte{}, map[uint64]*held{}, map[uint64]bool{}
	p.issue(pruneOp{kind: askCheckpoints, l: l, key: "cg/" + l.cg + "/ckpt/"})
}

func (p *Pruner) logResult(l *log, o pruneOp, res core.StoreResult) {
	if o.kind == askDelete {
		if res.Outcome == store.OK || res.Outcome == store.NotFound {
			p.run.rep.Deleted++
		} else {
			p.run.rep.Failed++
			l.failed++
		}
		return
	}
	if res.Outcome != store.OK && res.Outcome != store.NotFound {
		p.keep(l, fmt.Sprintf("reading it: %v", res.Outcome))
		return
	}
	switch o.kind {
	case askCheckpoints:
		p.checkpointsListed(l, o, res)
	case askRecords:
		p.recordsListed(l, o, res)
	case askRules:
		p.rulesResult(l, res)
	case askHeld:
		p.heldResult(l, o, res)
	case askRecord:
		p.recordResult(l, o, res)
	case askGroups, askDelete, askStall:
	}
}

func (p *Pruner) checkpointsListed(l *log, o pruneOp, res core.StoreResult) {
	for _, key := range res.Keys {
		l.after = key
		if cg, gen, err := format.ParseCheckpointKey(key); err == nil && cg == l.cg && (l.until == 0 || gen <= l.until) {
			l.listed = append(l.listed, gen)
		}
	}
	if res.Truncated && len(res.Keys) > 0 {
		p.issue(o)
		return
	}
	if len(l.listed) >= format.PruneKeep {
		l.anchor = l.listed[format.PruneKeep-1]
		l.floor = l.anchor - l.anchor%uint64(p.cfg.Stride)
		if l.until > 0 {
			l.floor = l.below
		}
	}
	if l.floor == 0 {
		p.drop(l)
		return
	}
	l.after = ""
	p.issue(pruneOp{kind: askRecords, l: l, key: "cg/" + l.cg + "/log/"})
}

func (p *Pruner) recordsListed(l *log, o pruneOp, res core.StoreResult) {
	more := res.Truncated && len(res.Keys) > 0
	for _, key := range res.Keys {
		l.after = key
		cg, gen, err := format.ParseLogKey(key)
		if err != nil || cg != l.cg {
			continue
		}
		if gen > l.anchor {
			more = false
			break
		}
		if n := len(l.spans); n > 0 && l.spans[n-1].last+1 == gen {
			l.spans[n-1].last = gen
		} else {
			l.spans = append(l.spans, span{gen, gen})
		}
	}
	if more {
		p.issue(o)
		return
	}
	n := len(l.spans)
	switch {
	case n == 0 || l.spans[n-1].last < l.anchor:
		p.hole(l, l.anchor)
		return
	case l.spans[n-1].first > l.floor:
		p.hole(l, l.spans[n-1].first-1)
		return
	case l.spans[0].first != 1:
		p.hole(l, 1)
		return
	}
	l.whole = max(l.spans[n-1].first, l.cut)
	l.phase, l.asked = probing, max(l.whole, 2)-1
}

// hole deals with a record that has to be there and is not.
func (p *Pruner) hole(l *log, gen uint64) {
	before := l.lost
	l.lost = gen
	if p.again(l) {
		return
	}
	// A run that sees newer checkpoints may prune more than this one, just
	// ahead of it. What is still missing at the next look is lost.
	if gen != before && p.cfg.Stride.Milestone(gen) != 0 {
		p.keep(l, "another run is pruning it")
		return
	}
	why := fmt.Sprintf("record %d is missing", gen)
	p.alert(core.AlertCorruptChain, l, why)
	p.keep(l, why)
}

// feed asks for what a log needs next.
func (p *Pruner) feed(l *log) {
	switch l.phase {
	case probing:
		p.probe(l)
	case sorting:
		p.sort(l)
	case replaying:
		for !l.done && l.asked < l.listed[0] && l.asked < l.st.Head()+uint64(p.window()) {
			l.asked++
			p.read(l, l.asked)
		}
	case deleting:
		p.delete(l)
	case looking, vouching:
	}
}

func (p *Pruner) read(l *log, gen uint64) {
	p.issue(pruneOp{kind: askRecord, l: l, gen: gen, key: format.LogKey(l.cg, gen)})
}

// probe looks for the oldest record below floor that is no epoch change.
// Without one a former run was here already, and there is no need to vouch for
// the log again.
func (p *Pruner) probe(l *log) {
	if l.out > 0 {
		return
	}
	for l.asked++; !l.fresh && l.asked < l.floor; l.asked++ {
		if p.cfg.Stride.Milestone(l.asked) != 0 {
			p.read(l, l.asked)
			return
		}
	}
	if l.whole > 1 {
		l.start = l.whole - 1
		if l.fresh {
			i, _ := slices.BinarySearchFunc(l.listed, l.whole, func(gen, whole uint64) int {
				if gen >= whole {
					return -1
				}
				return 1
			})
			l.start = l.listed[i-1]
		}
	}
	l.phase, l.asked = sorting, 1
	p.sort(l)
}

// judge decides whether the oldest record can go. If it holds live data inline
// it stays, and so does all that follows.
func (p *Pruner) judge(l *log) {
	anchor := l.held[l.anchor]
	switch {
	case l.until > 0 || l.oldest.Format != format.InlineCommitFormat:
		l.fresh = true
	case anchor == nil:
		p.issue(pruneOp{kind: askHeld, l: l, gen: l.anchor, key: format.CheckpointKey(l.cg, l.anchor)})
	case p.holdsLive(l.oldest.Entries, anchor.ck):
		l.floor = l.oldest.Gen
	default:
		l.fresh = true
	}
}

// holdsLive is whether any of the entries has data inline that the state in ck
// still counts to its log.
func (p *Pruner) holdsLive(entries []format.Entry, ck *format.Checkpoint) bool {
	return !env.Planted(p.env, env.PlantPrunesInline) && slices.ContainsFunc(entries, func(e format.Entry) bool {
		return e.Blocks[0].IsInline() && slices.ContainsFunc(ck.Partitions, func(part format.CheckpointPartition) bool {
			return part.Ref() == e.Ref() && part.LogStart <= e.Offsets.Last
		})
	})
}

// sort reads the records up to start for their kind.
func (p *Pruner) sort(l *log) {
	for i := range l.spans {
		for gen := max(l.spans[i].first, l.asked+1); gen <= min(l.spans[i].last, l.start, l.floor-1); gen++ {
			if l.out >= p.window() {
				return
			}
			if l.asked = gen; p.cfg.Stride.Milestone(gen) != 0 {
				p.read(l, gen)
			}
		}
	}
	if l.out > 0 {
		return
	}
	slices.Sort(l.stale)
	if n := len(l.stale); len(l.spans) > 1 && l.whole > 1 {
		// Records go oldest first, so a run that stopped leaves few behind.
		first := l.spans[0].last
		if at, _ := slices.BinarySearch(l.stale, first+1); n > 0 && at > unfinished {
			why := fmt.Sprintf("record %d is missing and pruning did not take it", first+1)
			p.alert(core.AlertCorruptChain, l, why)
			p.keep(l, why)
			return
		}
	}
	if !l.fresh {
		if p.condemn(l); l.phase == deleting {
			p.delete(l)
		}
		return
	}
	l.phase = vouching
	if topic, _, err := format.ParseGroupID(l.cg); err == nil {
		p.issue(pruneOp{kind: askRules, l: l, key: format.TopicRevisionKey(topic, 1)})
	} else {
		p.loadWalk(l)
	}
}

// walked takes the manifests that lead from the oldest checkpoint that stays
// to the oldest live offset, then asks for the two after it.
func (p *Pruner) walked(l *log) {
	res, ok := l.walk.Done()
	if !ok || l.phase != vouching {
		return
	}
	l.walk = nil
	switch {
	case res.Code != core.OK:
		p.keep(l, res.Reason)
		return
	case res.State.Head() != l.anchor:
		p.keep(l, fmt.Sprintf("checkpoint %d does not lead back to every live record", l.anchor))
		return
	}
	for _, link := range res.Chain {
		l.chain = append(l.chain, link.Gen)
		raw, err := format.EncodeCheckpoint(link.Checkpoint)
		if err != nil {
			p.keep(l, fmt.Sprintf("checkpoint %d: %v", link.Gen, err))
			return
		}
		l.held[link.Gen] = &held{ck: link.Checkpoint, sum: format.SumSHA256(raw)}
	}
	if at := slices.IndexFunc(res.Commits, func(c format.ManifestCommit) bool { return p.holdsLive(c.Entries, l.held[l.anchor].ck) }); at >= 0 && l.until == 0 {
		gen := res.Commits[at].Gen
		l.floor = min(l.floor, gen)
		if p.stepBack(l, gen) {
			return
		}
	}
	for _, gen := range append(slices.Clone(l.listed[:format.PruneKeep-1]), l.start) {
		if gen > 0 && l.held[gen] == nil {
			p.issue(pruneOp{kind: askHeld, l: l, gen: gen, key: format.CheckpointKey(l.cg, gen)})
		}
	}
	p.vouched(l)
}

// stepBack looks at the log again as if the three checkpoints after gen were
// the newest. The record there holds live data inline, so it stays along with
// all that follows, however much that is, and there is no need to read it.
func (p *Pruner) stepBack(l *log, gen uint64) bool {
	i := len(l.listed) - 1
	for l.listed[i] < gen {
		i--
	}
	if i < format.PruneKeep {
		return false
	}
	p.restart(l, log{until: l.listed[i-format.PruneKeep+1], below: l.floor})
	return true
}

func (p *Pruner) heldResult(l *log, o pruneOp, res core.StoreResult) {
	if res.Outcome == store.NotFound {
		if !p.again(l) {
			p.keep(l, fmt.Sprintf("checkpoint %d was listed and is gone", o.gen))
		}
		return
	}
	ck, err := format.DecodeCheckpoint(res.Body)
	if err == nil && (ck.Cluster != p.cfg.Cluster || ck.CG != l.cg || ck.Gen != o.gen) {
		err = fmt.Errorf("it is for %s/%s at generation %d", ck.Cluster, ck.CG, ck.Gen)
	}
	if err != nil {
		if !p.again(l) {
			p.badCheckpoint(l, o.gen, err.Error())
		}
		return
	}
	l.held[o.gen] = &held{ck: ck, sum: format.SumSHA256(res.Body)}
	if l.phase == probing {
		p.judge(l)
		return
	}
	p.vouched(l)
}

func (p *Pruner) badCheckpoint(l *log, gen uint64, why string) {
	why = fmt.Sprintf("checkpoint %d: %s", gen, why)
	p.alert(core.AlertCorruptCheckpoint, l, why)
	p.keep(l, why)
}

// vouched starts the replay once every checkpoint it needs is there.
func (p *Pruner) vouched(l *log) {
	if l.out > 0 {
		return
	}
	for i := format.PruneKeep - 2; i >= 0; i-- {
		gen := l.listed[i]
		if prev := l.held[gen].ck.Prev; prev != nil && l.held[prev.Gen] != nil && l.held[prev.Gen].sum != prev.SHA256 {
			p.badCheckpoint(l, gen, fmt.Sprintf("it links to other bytes than those of checkpoint %d", prev.Gen))
			return
		}
		if !l.leadsBack(gen) {
			p.keep(l, fmt.Sprintf("checkpoint %d does not lead back to every live record", gen))
			return
		}
	}
	l.st = chain.New(l.rules)
	if l.start > 0 {
		st, err := chain.FromCheckpoint(l.held[l.start].ck, l.rules)
		if err != nil {
			p.badCheckpoint(l, l.start, err.Error())
			return
		}
		l.st = st
	}
	l.phase, l.asked = replaying, l.start
}

// leadsBack is whether a reader that starts at a checkpoint finds every live
// offset, given that it would from each older one held.
func (l *log) leadsBack(gen uint64) bool {
	ck := l.held[gen].ck
	need := map[format.PartitionRef]uint64{}
	for _, c := range slices.Backward(ck.Manifest.Commits) {
		for i := range c.Entries {
			need[c.Entries[i].Ref()] = c.Entries[i].Offsets.First
		}
	}
	if !slices.ContainsFunc(ck.Partitions, func(cp format.CheckpointPartition) bool {
		first, ok := need[cp.Ref()]
		return !ok && cp.Next > cp.LogStart || ok && first > cp.LogStart
	}) {
		return true
	}
	return ck.Prev != nil && (slices.Contains(l.chain, ck.Prev.Gen) || slices.Contains(l.listed[:format.PruneKeep], ck.Prev.Gen))
}

func (p *Pruner) recordResult(l *log, o pruneOp, res core.StoreResult) {
	if res.Outcome == store.NotFound {
		p.hole(l, o.gen)
		return
	}
	if l.phase == replaying {
		l.got[o.gen] = res.Body
		p.replay(l)
		return
	}
	c, err := format.DecodeCommit(res.Body)
	if err == nil && (c.Cluster != p.cfg.Cluster || c.CG != l.cg || c.Gen != o.gen) {
		err = fmt.Errorf("it is for %s/%s generation %d", c.Cluster, c.CG, c.Gen)
	}
	if err != nil {
		p.damaged(l, o.gen, err)
		return
	}
	switch {
	case c.Kind == format.KindEpochChange && !env.Planted(p.env, env.PlantPrunesTakeovers):
	case l.phase == probing:
		l.oldest = c
		p.judge(l)
	default:
		l.stale = append(l.stale, o.gen)
	}
}

// damaged reads a log again that does not fit together, as the bytes may have
// been damaged on the way, and gives up on it if it stays like that.
func (p *Pruner) damaged(l *log, gen uint64, err error) {
	if p.again(l) {
		return
	}
	why := fmt.Sprintf("record %d: %v", gen, err)
	p.alert(core.AlertCorruptChain, l, why)
	p.keep(l, why)
}

func (p *Pruner) replay(l *log) {
	for {
		gen := l.st.Head() + 1
		raw, ok := l.got[gen]
		if !ok {
			return
		}
		delete(l.got, gen)
		c, err := l.st.ApplyBytes(raw)
		if errors.Is(err, chain.ErrPrevHash) && l.changes[gen-1] && gen <= l.floor && p.cfg.Stride.Milestone(gen-1) != 0 {
			// The takeover before it is no part of the log: it arrived after
			// the record there was pruned.
			l.cut, l.cuts = gen, l.cuts+1
			p.again(l)
			return
		}
		if err != nil {
			p.damaged(l, gen, err)
			return
		}
		switch {
		case c.Kind == format.KindEpochChange:
			l.changes[gen] = !env.Planted(p.env, env.PlantPrunesTakeovers)
		case gen < l.floor && p.cfg.Stride.Milestone(gen) != 0:
			l.records++
		}
		if c.Kind == format.KindAppend {
			l.commits = append(l.commits, format.ManifestCommit{Gen: c.Gen, CreatedMs: c.CreatedMs, Entries: format.NamedEntries(c.Entries)})
		}
		if h := l.held[gen]; h != nil {
			if why := l.differs(h.ck); why != "" {
				if !p.again(l) {
					p.badCheckpoint(l, gen, why)
				}
				return
			}
		}
		if l.held[gen] != nil || len(l.commits) >= max(l.sweep, minSweep) {
			l.forget(gen)
		}
		if gen == l.listed[0] {
			p.condemn(l)
			return
		}
	}
}

const minSweep = 1000

// forget drops the appends that no manifest still to come names.
func (l *log) forget(gen uint64) {
	from := l.listed[0]
	for _, g := range core.SortedKeys(l.held) {
		if g > gen {
			from = min(from, l.held[g].ck.Manifest.From)
		}
	}
	l.commits = slices.DeleteFunc(l.commits, func(c format.ManifestCommit) bool { return c.Gen <= from })
	l.sweep = 2 * len(l.commits)
}

// differs builds a checkpoint from the replay and compares the two.
func (l *log) differs(ck *format.Checkpoint) string {
	m := format.Manifest{From: ck.Manifest.From}
	for _, c := range ck.Manifest.Commits {
		if c.Gen <= l.start {
			m.Commits = append(m.Commits, c)
		}
	}
	for _, c := range l.commits {
		if c.Gen > m.From {
			if !ck.Timed() {
				c.CreatedMs = 0
			}
			m.Commits = append(m.Commits, c)
		}
	}
	ours := l.st.Checkpoint(m, ck.Prev)
	ours.Format = ck.Format
	if _, err := format.EncodeCheckpoint(ours); err != nil {
		return err.Error()
	}
	if ours.Digest != ck.Digest {
		return "it is not what the records before it give"
	}
	return ""
}

// condemn decides what goes, now that nothing speaks against it.
func (p *Pruner) condemn(l *log) {
	// The floor may have come down since these were found.
	l.stale = slices.DeleteFunc(l.stale, func(gen uint64) bool { return gen >= l.floor })
	l.records += uint64(len(l.stale))
	if l.fresh {
		for _, gen := range slices.Backward(l.listed) {
			if gen < l.anchor && !slices.Contains(l.chain, gen) {
				l.old = append(l.old, gen)
			}
		}
	}
	l.checkpoints = uint64(len(l.old))
	if p.run.req.DryRun {
		p.finish(l)
		return
	}
	l.phase, l.next, l.asked = deleting, 0, max(l.start, 1)
}

// delete goes from the oldest record up and takes the checkpoints last, so
// that a run that stops anywhere leaves a log the next one can vouch for.
func (p *Pruner) delete(l *log) {
	for l.failed == 0 && l.out < min(p.window(), unfinished) {
		if l.next < len(l.stale) {
			p.issue(pruneOp{kind: askDelete, l: l, key: format.LogKey(l.cg, l.stale[l.next])})
			l.next++
			continue
		}
		if l.fresh && l.asked+1 < l.floor {
			if l.asked++; p.cfg.Stride.Milestone(l.asked) != 0 && !l.changes[l.asked] {
				p.issue(pruneOp{kind: askDelete, l: l, key: format.LogKey(l.cg, l.asked)})
			}
			continue
		}
		at := l.next - len(l.stale)
		if at == len(l.old) {
			break
		}
		p.issue(pruneOp{kind: askDelete, l: l, key: format.CheckpointKey(l.cg, l.old[at])})
		l.next++
	}
	if l.out == 0 {
		p.finish(l)
	}
}
