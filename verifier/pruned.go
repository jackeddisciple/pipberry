package verifier

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

const (
	// keepWhole is how many checkpoints, the newest ones, must have the
	// whole log after them.
	keepWhole = 3
	// maxRelists is how often a chain is listed again because part of it
	// went away during the audit.
	maxRelists = 4
)

var (
	// errShrunk is a record or checkpoint that was listed and is gone.
	errShrunk = errors.New("the chain was pruned during the audit")
	// errRefilled is a chain that only looks whole: a late create sits where
	// a record was pruned.
	errRefilled = errors.New("a pruned slot was filled again")
)

// milestone returns the generation that has to exist before the record at
// gen may be deleted, or 0 if it never may.
func (a *audit) milestone(gen uint64) uint64 {
	if a.stride == 0 || gen <= 1 || gen%a.stride == 0 {
		return 0
	}
	return gen - gen%a.stride + a.stride
}

// floorOf is where the log has to be whole from: the last milestone at or
// below the third newest checkpoint, or genesis. checkpoints are ascending.
func (a *audit) floorOf(checkpoints []uint64) uint64 {
	if a.stride == 0 || len(checkpoints) < keepWhole {
		return 1
	}
	anchor := checkpoints[len(checkpoints)-keepWhole]
	return max(anchor-anchor%a.stride, 1)
}

// passed is whether the chain went on beyond gen, which is missing.
func (a *audit) passed(ctx context.Context, cg string, gen uint64) (bool, error) {
	m := a.milestone(gen)
	if m == 0 {
		return false, nil
	}
	return a.exists(ctx, wire.CommitName(cg, m))
}

// relist lists a chain again. Checkpoints come last, so that they explain
// whatever was pruned by the time the records were listed.
func (a *audit) relist(ctx context.Context, cg string, old *chainKeys, records bool) (*chainKeys, error) {
	keys := &chainKeys{records: old.records, hint: old.hint}
	file := func(o Object) bool {
		if k := wire.ParseKey(o.Key); k.Kind == wire.CommitKey || k.Kind == wire.CheckpointKey {
			keys.file(k)
		}
		return true
	}
	if records {
		keys.records = nil
		if err := a.src.List(ctx, "cg/"+cg+"/log/", "", file); err != nil {
			return nil, err
		}
	}
	err := a.src.List(ctx, "cg/"+cg+"/ckpt/", "", file)
	slices.Sort(keys.checkpoints)
	return keys, err
}

// pruned is a chain that lost records. Its replay starts at base, the first
// checkpoint from floor on.
type pruned struct {
	cg          string
	base, floor uint64
	records     []span // all that is left
	checkpoints []uint64

	first *wire.Commit // the record at base
	ckpts map[uint64]*wire.Checkpoint
	sums  map[uint64]wire.Hash // of those checkpoints
	// kept are the hashes of the records left below base, and appends those
	// of the entries of each append. late are those of appends that nothing
	// links to.
	kept, appends, late map[uint64]wire.Hash
	// linked are the batches in segments that the records from whole on
	// name, which have no gap up to base.
	linked []ref
	whole  uint64
}

// holds is whether the record a manifest names is there. One that differs or
// cannot be read is reported as that.
func (p *pruned) holds(m wire.ManifestCommit) bool {
	i, _ := slices.BinarySearchFunc(p.records, m.Gen, func(s span, gen uint64) int { return cmp.Compare(s.last, gen) })
	if i == len(p.records) || p.records[i].first > m.Gen {
		return false
	}
	sum, late := p.late[m.Gen]
	return !late || sum == wire.Sum(m.EntriesRaw)
}

// split returns nil for a chain that has to be whole from genesis, or is.
func (a *audit) split(cg string, keys *chainKeys, refilled bool) *pruned {
	floor, n := a.floorOf(keys.checkpoints), len(keys.records)
	if floor == 1 || n == 0 || keys.records[n-1].last < floor || !refilled && keys.records[0].first == 1 && keys.records[0].last >= floor {
		return nil
	}
	at, _ := slices.BinarySearch(keys.checkpoints, floor)
	return &pruned{
		cg: cg, base: keys.checkpoints[at], whole: keys.checkpoints[at], floor: floor, records: keys.records, checkpoints: keys.checkpoints,
		ckpts: map[uint64]*wire.Checkpoint{}, sums: map[uint64]wire.Hash{}, kept: map[uint64]wire.Hash{}, appends: map[uint64]wire.Hash{}, late: map[uint64]wire.Hash{},
	}
}

// gaps reports what is missing before base and had to stay.
func (a *audit) gaps(p *pruned, report func(Code, uint64, string, ...any)) {
	next := uint64(1)
	for _, r := range p.records {
		first := min(r.first, p.base)
		if next == 1 && first > 1 {
			report(ChainGap, 1, "genesis is missing")
		}
		m := (next + a.stride - 1) / a.stride * a.stride
		if end := min(first, p.floor); m < end {
			report(ChainGap, m, "the milestones from generation %d to %d are missing", m, (end-1)/a.stride*a.stride)
		}
		if from := max(next, p.floor); from < first {
			report(ChainGap, from, "generations %d to %d are missing and only those before %d may be", from, first-1, p.floor)
		}
		if next = r.last + 1; r.last >= p.base-1 {
			return
		}
	}
}

// saw remembers what the rest of the audit needs from the replay.
func (a *audit) saw(p *pruned, s step) {
	if s.gen == p.base && s.err == nil {
		p.first = s.commit
	}
	if s.checkpoint && s.ckptErr == nil && flaw(s.gen, s.ckpt) == "" && s.ckpt.CG == p.cg {
		p.ckpts[s.gen], p.sums[s.gen] = s.ckpt, wire.Sum(s.rawCkpt)
	}
}

// below checks what pruning left before base and returns the batches in
// there that readers still need.
func (a *audit) below(ctx context.Context, p *pruned, shrink bool) ([]ref, error) {
	a.gaps(p, a.report(p.cg))
	if err := a.leftRecords(ctx, p, shrink); err != nil {
		return nil, err
	}
	if err := a.leftCheckpoints(ctx, p, shrink); err != nil {
		return nil, err
	}
	report := a.report(p.cg)
	for _, gen := range slices.Sorted(maps.Keys(p.ckpts)) {
		if says := p.contradicts(p.ckpts[gen]); says != "" {
			report(CheckpointState, gen, "%s", says)
		}
	}
	var refs []ref
	found, broken := false, false
	for i, gen := range slices.Backward(p.checkpoints) {
		newest := i >= len(p.checkpoints)-keepWhole
		if gen+1 < p.whole || found && !newest {
			break
		}
		ck := p.ckpts[gen]
		if ck == nil {
			broken = true // Which was reported.
			continue
		}
		got, lost, err := p.walk(ck)
		switch {
		case err != nil && newest:
			report(CheckpointState, gen, "readers that start here do not find every record: %v", err)
			broken = true
		case err == nil && !lost && !found:
			refs, found = got, true
			for _, r := range p.linked {
				if r.gen > gen {
					refs = append(refs, r)
				}
			}
		}
	}
	if !found && !broken {
		report(CheckpointState, p.checkpoints[len(p.checkpoints)-1], "no checkpoint with a whole log after it leads back to every record")
	}
	return slices.DeleteFunc(refs, func(r ref) bool { return r.gen >= p.base }), nil
}

// leftRecords reads the records left below base, newest first. Genesis,
// milestones and epoch changes stay for good. Anything else, and whatever
// does not fit in between those, is out of every reader's reach.
func (a *audit) leftRecords(ctx context.Context, p *pruned, shrink bool) error {
	report := a.report(p.cg)
	var (
		link  *wire.Link // to the record right below
		epoch uint64     // in effect after the record below, 0 if unknown
		owner string     // of that epoch, if known
		above uint64
	)
	follow := func(gen uint64, c *wire.Commit) {
		above, link, epoch, owner = gen, c.Prev, c.Epoch, c.Writer
		if c.Kind == wire.EpochChange {
			epoch, owner = c.From, ""
		}
	}
	lose := func() { link, epoch, owner = nil, 0, "" }
	if p.first != nil {
		follow(p.base, p.first)
	}
	descending := func(yield func(uint64) bool) {
		for _, r := range slices.Backward(p.records) {
			for gen := min(r.last, p.base-1); gen >= r.first; gen-- {
				if !yield(gen) {
					return
				}
			}
		}
	}
	return inOrder(ctx, a.opts.Parallel, descending, func(ctx context.Context, gen uint64) (step, error) {
		return a.load(ctx, p.cg, step{gen: gen, record: true})
	}, func(s step) error {
		f := Finding{CG: p.cg, Gen: s.gen, Keys: []string{wire.CommitName(p.cg, s.gen)}}
		switch {
		case s.missing && shrink:
			return errShrunk
		case s.missing:
			report(ChainGap, s.gen, "generation %d was listed and is gone", s.gen)
		case s.err != nil:
			a.unreadable(s.err, HashLink, f)
		case a.foreign(f, "cluster", s.commit.Cluster, a.cluster) || a.foreign(f, "group", s.commit.CG, p.cg):
		case s.commit.Gen != s.gen:
			report(ChainGap, s.gen, "the record at generation %d says it is generation %d", s.gen, s.commit.Gen)
		case (s.gen == 1) != (s.commit.Kind == wire.Genesis) || s.gen == 1 && s.commit.Epoch != 1:
			report(GenesisRecord, s.gen, "generation %d is a record of kind %s at epoch %d", s.gen, s.commit.Kind, s.commit.Epoch)
		default:
			c, sum := s.commit, wire.Sum(s.raw)
			linked := link != nil && link.Gen == s.gen
			fits := linked && link.SHA256 == sum
			// No slot was ever empty but those pruning may empty.
			late := s.gen < p.floor && a.milestone(s.gen) != 0
			if late && !fits && (linked || c.Kind != wire.EpochChange || epoch != 0 && c.Epoch > epoch) {
				report(ZombieCommit, s.gen, "a record of kind %s by %s where the log was pruned", c.Kind, c.Writer)
				link, p.late[s.gen] = nil, wire.Sum(c.EntriesRaw)
				return nil
			}
			who := c.Writer
			if c.Kind == wire.Genesis || c.Kind == wire.EpochChange {
				who = c.Owner
			}
			switch {
			case linked && !fits:
				report(HashLink, s.gen+1, "prev.sha256 does not match the record at generation %d", s.gen)
			case c.Kind == wire.EpochChange && c.Epoch != c.From+1:
				report(EpochRule, s.gen, "an epoch change from %d to %d", c.From, c.Epoch)
			case epoch == 0:
			case c.Epoch > epoch:
				report(EpochRule, s.gen, "written at epoch %d before a record of epoch %d", c.Epoch, epoch)
			case c.Epoch < epoch && fits:
				report(EpochRule, s.gen+1, "epoch %d follows epoch %d without a change", epoch, c.Epoch)
			case c.Epoch < epoch:
				report(ChainGap, s.gen+1, "the changes from epoch %d to %d are missing between generations %d and %d", c.Epoch, epoch, s.gen, above)
			case owner != "" && who != owner:
				report(EpochRule, s.gen, "%s and %s both wrote at epoch %d", who, owner, epoch)
			}
			a.held(s)
			p.kept[s.gen] = sum
			if fits && s.gen+1 == p.whole {
				p.whole = s.gen
			}
			if c.Kind == wire.Append {
				p.appends[s.gen] = wire.Sum(c.EntriesRaw)
				if s.gen == p.whole {
					p.linked = append(p.linked, slices.DeleteFunc(refsOf(p.cg, s.gen, c.Entries), func(r ref) bool { return r.Inline() })...)
				}
			}
			follow(s.gen, c)
			return nil
		}
		lose()
		return nil
	})
}

// leftCheckpoints reads the checkpoints left below base.
func (a *audit) leftCheckpoints(ctx context.Context, p *pruned, shrink bool) error {
	n, _ := slices.BinarySearch(p.checkpoints, p.base)
	return inOrder(ctx, a.opts.Parallel, slices.Values(p.checkpoints[:n]), func(ctx context.Context, gen uint64) (step, error) {
		return a.load(ctx, p.cg, step{gen: gen, checkpoint: true})
	}, func(s step) error {
		f := Finding{CG: p.cg, Gen: s.gen, Keys: []string{checkpointName(p.cg, s.gen)}}
		switch {
		case !s.checkpoint && shrink:
			return errShrunk
		case !s.checkpoint:
		case s.ckptErr != nil:
			a.unreadable(s.ckptErr, CheckpointState, f)
		case a.foreign(f, "cluster", s.ckpt.Cluster, a.cluster) || a.foreign(f, "group", s.ckpt.CG, p.cg):
		default:
			if says := flaw(s.gen, s.ckpt); says != "" {
				a.report(p.cg)(CheckpointState, s.gen, "%s", says)
			}
			a.saw(p, s)
		}
		return nil
	})
}

// contradicts compares a checkpoint with the records left below base.
func (p *pruned) contradicts(ck *wire.Checkpoint) string {
	if sum, ok := p.kept[ck.Gen]; ok && sum != ck.SHA256 {
		return fmt.Sprintf("sha256 does not match the record at generation %d", ck.Gen)
	}
	named := map[uint64]bool{}
	for _, m := range ck.Commits {
		named[m.Gen] = true
		if _, ok := p.kept[m.Gen]; ok && p.appends[m.Gen] != wire.Sum(m.EntriesRaw) {
			return fmt.Sprintf("the manifest differs from the record at generation %d", m.Gen)
		}
	}
	for gen := range p.appends {
		if gen > ck.From && gen <= ck.Gen && !named[gen] {
			return "the manifest leaves out an append that is still there"
		}
	}
	return ""
}

func refsOf(cg string, gen uint64, entries []wire.Entry) []ref {
	var out []ref
	for _, e := range entries {
		at := e.First
		for _, b := range e.Blocks {
			last := at + uint64(b.Records) - 1
			out = append(out, ref{BlockRef: b, Partition: e.Partition, cg: cg, gen: gen, last: last})
			at = last + 1
		}
	}
	return out
}

// walk follows manifests back from a checkpoint, as readers do, until they
// name every live batch. It returns those in segments, and those in records
// that are gone. It is lost at a manifest that says it does not know what
// came before, as one may after too many appends: readers then start from an
// older checkpoint. An error is damage.
func (p *pruned) walk(ck *wire.Checkpoint) (refs []ref, lost bool, err error) {
	need, start := map[wire.Partition]uint64{}, map[wire.Partition]uint64{}
	for _, cp := range ck.Partitions {
		need[cp.Partition], start[cp.Partition] = cp.Next, cp.LogStart
	}
	done := func() bool {
		for id, from := range start {
			if need[id] > from {
				return false
			}
		}
		return true
	}
	for !done() {
		for _, m := range slices.Backward(ck.Commits) {
			entries, err := wire.DecodeEntries(m.EntriesRaw)
			if err != nil {
				return nil, false, err
			}
			for _, e := range entries {
				if need[e.Partition] != e.Last+1 {
					return nil, false, fmt.Errorf("generation %d ends %s at offset %d, not %d", m.Gen, nameOf(e.Partition), e.Last, need[e.Partition]-1)
				}
				need[e.Partition] = e.First
			}
			if got := refsOf(p.cg, m.Gen, entries); !got[0].Inline() || !p.holds(m) {
				refs = append(refs, got...)
			}
		}
		if done() {
			break
		}
		older := p.ckpts[ck.From]
		switch {
		case ck.From >= ck.Gen:
			return nil, false, fmt.Errorf("the manifest of the checkpoint at generation %d starts after %d", ck.Gen, ck.From)
		case ck.Prev == nil && older == nil:
			return nil, true, nil
		case ck.Prev == nil:
			// Its writer did not know the one before it, which will do if the
			// two fit together.
		case older == nil || ck.Prev.Gen != ck.From:
			return nil, false, fmt.Errorf("the checkpoint at generation %d is missing or damaged", ck.Prev.Gen)
		case ck.Prev.SHA256 != p.sums[ck.From]:
			return nil, false, fmt.Errorf("the checkpoint at generation %d does not link to the one at %d", ck.Gen, ck.From)
		}
		ck = older
	}
	return refs, false, nil
}
