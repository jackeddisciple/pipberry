package reader

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/manifest"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// syncRun is one refresh of the head. A cold run loads what checkpoints
// know, then lists the chain to find the records after them to fetch in
// parallel; every run ends by probing head+1 until the store says 404,
// because LIST is only a hint.
type syncRun struct {
	n          uint64
	listing    bool
	listAfter  string
	listed     []uint64
	next       int
	inflight   int
	fetched    map[uint64][]byte
	listTries  int
	tries      map[uint64]int
	probeTries int
	probing    bool
	probeSeq   uint64
	probeAt    time.Duration
	probeMs    int64
}

func (r *Reader) logPrefix() string { return "cg/" + r.cfg.CG + "/log/" }

func (r *Reader) startSync() {
	if r.sync != nil || r.halted != "" {
		return
	}
	r.runs++
	r.sync = &syncRun{n: r.runs, fetched: map[uint64][]byte{}, tries: map[uint64]int{}}
	switch {
	case r.synced:
		r.probe()
	case r.st.Head() == 0 && !r.genesis && !r.cfg.NoCheckpoints:
		run, effects := manifest.Start(manifest.Config{
			Cluster: r.cfg.Cluster, CG: r.cfg.CG, ListPage: r.cfg.ListPage, RetryBase: r.cfg.RetryBase, RetryMax: r.cfg.RetryMax, Producers: r.cfg.Producers, Timed: true, Below: r.below, Stride: r.cfg.Stride,
		}, &r.ids, r.env)
		r.load = run
		r.out = append(r.out, effects...)
		r.loaded()
	default:
		r.follow()
	}
}

func (r *Reader) loading(ev core.Event) {
	r.out = append(r.out, r.load.Handle(ev, r.env)...)
	r.loaded()
}

// loaded takes over what the checkpoints know once they have been read.
func (r *Reader) loaded() {
	res, done := r.load.Done()
	if !done {
		return
	}
	r.load = nil
	if res.Code != core.OK {
		r.sync = nil
		r.syncFailed(res.Reason)
		return
	}
	r.st, r.base = res.State, res.State.Head()
	for i := range res.Commits {
		c := &res.Commits[i]
		for j := range c.Entries {
			r.indexEntry(c.Gen, c.CreatedMs, &c.Entries[j])
		}
	}
	for _, ref := range r.st.Partitions() {
		if pi := r.index[ref]; pi != nil {
			p, _ := r.st.Partition(ref)
			pi.trim(p.LogStart)
		}
	}
	r.follow()
}

// follow lists the records after the head.
func (r *Reader) follow() {
	r.sync.listing = true
	if r.st.Head() > 0 {
		r.sync.listAfter = format.LogKey(r.cfg.CG, r.st.Head())
	}
	r.list()
}

// distrust gives up a checkpoint the log does not continue and reads the log
// from further back.
func (r *Reader) distrust(gen uint64, raw []byte, err error) {
	r.emit(core.Alert{Code: core.AlertCorruptCheckpoint, Reason: fmt.Sprintf("reading %s: record %d does not continue the checkpoints: %v", r.cfg.CG, gen, err),
		Objects: []core.Object{{Key: format.LogKey(r.cfg.CG, gen), Body: raw}}})
	if r.cfg.Stride != 0 {
		r.below = r.base
	} else {
		r.genesis = true
	}
	r.reset()
}

// outrun starts over from the newest checkpoint after the log was pruned past
// the record this reader wants next. It halts for why if that does not help.
func (r *Reader) outrun(why string) {
	if r.outruns++; r.outruns > recovery.MaxRestarts {
		r.halt(why)
		return
	}
	r.below = 0
	r.reset()
}

// reset forgets the chain and reads it again.
func (r *Reader) reset() {
	r.unlearn()
	r.startSync()
}

func (r *Reader) unlearn() {
	r.st, r.index, r.base = chain.New(r.cfg.Producers), map[format.PartitionRef]*partIndex{}, 0
	r.sync, r.synced = nil, false
}

func (r *Reader) rest(idle time.Duration) int {
	if r.refreshing || r.env.Now()-r.asked < idle {
		return 0
	}
	return r.letGo()
}

// letGo forgets the chain, which is most of what a reader keeps, unless it is
// being read. It returns how many appends that were.
func (r *Reader) letGo() int {
	if r.sync != nil || len(r.reads) > 0 || r.halted != "" {
		return 0
	}
	n := 0
	//pipberry:orderless a sum
	for _, pi := range r.index {
		for i := range pi.extents {
			n += len(pi.extents[i].blocks)
		}
	}
	r.unlearn()
	r.below, r.genesis, r.outruns, r.passed = 0, false, 0, 0
	return n
}

func (r *Reader) list() {
	id := r.ids.Next()
	r.ops[id] = op{kind: opList, run: r.sync.n}
	r.emit(core.StoreList{ID: id, Prefix: r.logPrefix(), StartAfter: r.sync.listAfter, Max: r.cfg.ListPage})
}

func (r *Reader) listResult(res core.StoreResult) {
	s := r.sync
	if !s.listing {
		// The listing was abandoned after a listed record could not be read;
		// a late page must not add GETs behind the probe.
		return
	}
	switch {
	case res.Outcome == store.OK:
		// Only a contiguous run after the head can be applied; anything past
		// a gap is ignored here and found later by probing, or never.
		want := r.st.Head() + 1
		if n := len(s.listed); n > 0 {
			want = s.listed[n-1] + 1
		}
		gap := false
		for _, key := range res.Keys {
			if !strings.HasPrefix(key, r.logPrefix()) {
				continue
			}
			cg, gen, err := format.ParseLogKey(key)
			if err != nil || cg != r.cfg.CG || gen < want {
				continue
			}
			if gen != want {
				gap = true
				break
			}
			s.listed = append(s.listed, gen)
			want++
		}
		if res.Truncated && !gap && len(res.Keys) > 0 {
			s.listAfter = res.Keys[len(res.Keys)-1]
			r.list()
		} else {
			s.listing = false
		}
		r.pump()
	case res.Outcome.Retryable():
		r.backoff(op{kind: opList, run: s.n}, &s.listTries)
	default:
		// No usable LIST: probing alone still finds every record.
		s.listing = false
		r.pump()
	}
}

// pump keeps up to Parallel listed records in flight and probes once the
// listing is exhausted.
func (r *Reader) pump() {
	s := r.sync
	for s.inflight < r.cfg.Parallel && s.next < len(s.listed) {
		r.getRecord(s.listed[s.next])
		s.next++
		s.inflight++
	}
	if !s.listing && !s.probing && s.inflight == 0 && s.next == len(s.listed) {
		r.probe()
	}
}

// drain applies every fetched record that continues the chain. It reports
// false if a record halted the reader.
func (r *Reader) drain() bool {
	s := r.sync
	for {
		raw, ok := s.fetched[r.st.Head()+1]
		if !ok {
			return true
		}
		delete(s.fetched, r.st.Head()+1)
		if !r.apply(raw) {
			return false
		}
	}
}

func (r *Reader) getRecord(gen uint64) {
	id := r.ids.Next()
	r.ops[id] = op{kind: opRecord, run: r.sync.n, gen: gen}
	r.emit(core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, gen)})
}

func (r *Reader) recordResult(gen uint64, res core.StoreResult) {
	s := r.sync
	switch {
	case res.Outcome == store.OK:
		s.inflight--
		s.fetched[gen] = res.Body
		if !r.drain() {
			return
		}
		r.pump()
	case res.Outcome == store.NotFound:
		// LIST showed a key a GET cannot see. Stop trusting the listing;
		// probing decides where the chain ends.
		s.inflight--
		s.listing = false
		s.listed = s.listed[:s.next]
		r.pump()
	case res.Outcome.Retryable():
		n := s.tries[gen]
		r.backoff(op{kind: opRecord, run: s.n, gen: gen}, &n)
		s.tries[gen] = n
	default:
		r.sync = nil
		r.syncFailed(fmt.Sprintf("reading record %d: %v", gen, res.Outcome))
	}
}

func (r *Reader) probe() {
	s := r.sync
	s.probing = true
	r.clock++
	s.probeSeq, s.probeAt, s.probeMs = r.clock, r.env.Now(), r.env.Wall().UnixMilli()
	id := r.ids.Next()
	r.ops[id] = op{kind: opProbe, run: s.n}
	r.emit(core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, r.st.Head()+1)})
}

func (r *Reader) probeResult(res core.StoreResult) {
	s := r.sync
	switch {
	case res.Outcome == store.OK:
		s.probeTries = 0
		// Records fetched before the listing was abandoned are applied
		// rather than read again.
		if r.apply(res.Body) && r.drain() {
			r.probe()
		}
	case res.Outcome == store.NotFound:
		switch m := r.cfg.Stride.Milestone(r.st.Head() + 1); {
		case m == 0 || env.Planted(r.env, env.PlantTrustsMissing):
			r.confirmed()
		case m <= r.passed:
			r.outrun(fmt.Sprintf("record %d is missing although later ones exist", r.st.Head()+1))
		default:
			r.milestone()
		}
	case res.Outcome.Retryable():
		r.backoff(op{kind: opProbe, run: s.n}, &s.probeTries)
	default:
		r.sync = nil
		r.syncFailed(fmt.Sprintf("probing for record %d: %v", r.st.Head()+1, res.Outcome))
	}
}

// milestone asks for the record that must exist before the one just found
// missing could have been pruned.
func (r *Reader) milestone() {
	id := r.ids.Next()
	r.ops[id] = op{kind: opMilestone, run: r.sync.n}
	r.emit(core.StoreGet{ID: id, Key: format.LogKey(r.cfg.CG, r.cfg.Stride.Milestone(r.st.Head()+1))})
}

func (r *Reader) milestoneResult(res core.StoreResult) {
	s := r.sync
	switch {
	case res.Outcome == store.NotFound:
		r.confirmed()
	case res.Outcome == store.OK:
		// Only a record still missing now was pruned: it may have landed, and
		// the milestone after it, between the two reads.
		r.passed = r.cfg.Stride.Milestone(r.st.Head() + 1)
		r.probe()
	case res.Outcome.Retryable():
		r.backoff(op{kind: opMilestone, run: s.n}, &s.probeTries)
	default:
		r.sync = nil
		r.syncFailed(fmt.Sprintf("reading the milestone after record %d: %v", r.st.Head(), res.Outcome))
	}
}

// confirmed notes that the state is the whole chain as of the last probe.
func (r *Reader) confirmed() {
	s := r.sync
	r.sync, r.synced, r.outruns = nil, true, 0
	r.confirmedSeq, r.confirmedAt, r.confirmedMs = s.probeSeq, s.probeAt, s.probeMs
	r.refreshed()
}

// apply validates the next record against the chain and indexes it. A
// record that is not a valid next link halts the reader: it never serves
// past a broken chain.
func (r *Reader) apply(raw []byte) bool {
	gen := r.st.Head() + 1
	c, err := r.st.ApplyBytes(raw)
	if errors.Is(err, chain.ErrPrevHash) && r.cfg.Stride != 0 && r.base < gen-1 {
		// The record before it may be a takeover that arrived after the real
		// one was pruned.
		r.outrun(fmt.Sprintf("record %d breaks the chain: %v", gen, err))
		return false
	}
	if err != nil && r.base > 0 {
		r.distrust(gen, raw, err)
		return false
	}
	if err != nil {
		why := fmt.Sprintf("record %d breaks the chain: %v", gen, err)
		if errors.Is(err, chain.ErrUnknownProducer) || errors.Is(err, chain.ErrDuplicateSequence) || errors.Is(err, chain.ErrSequenceGap) {
			why += "; check that the producer window and expiry match the writers'"
		}
		r.halt(why)
		return false
	}
	if c.Gen == 1 && (c.Cluster != r.cfg.Cluster || c.CG != r.cfg.CG) {
		r.halt(fmt.Sprintf("record 1 is for %s/%s", c.Cluster, c.CG))
		return false
	}
	entries := format.NamedEntries(c.Entries)
	for i := range entries {
		r.indexEntry(c.Gen, c.CreatedMs, &entries[i])
	}
	if blocks, err := inlined(format.LogKey(r.cfg.CG, c.Gen), c); err == nil {
		r.keep(blocks)
	}
	for i := range c.Trims {
		if pi := r.index[c.Trims[i].Ref()]; pi != nil {
			pi.trim(c.Trims[i].LogStart)
		}
	}
	return true
}

// partIndex maps a partition's committed offsets to blocks. Extents are
// contiguous and ascending, one per commit that touched the partition.
type partIndex struct {
	extents []extent
}

type extent struct {
	first, last uint64
	createdMs   int64
	blocks      []planned
}

type planned struct {
	first, last uint64
	gen         uint64
	createdMs   int64
	ref         format.BlockRef
	part        format.PartitionRef
}

func (r *Reader) indexEntry(gen uint64, createdMs int64, e *format.Entry) {
	pi := r.index[e.Ref()]
	if pi == nil {
		pi = &partIndex{}
		r.index[e.Ref()] = pi
	}
	ext := extent{first: e.Offsets.First, last: e.Offsets.Last, createdMs: createdMs}
	first := e.Offsets.First
	for _, b := range e.Blocks {
		last := first + uint64(b.Records) - 1
		ext.blocks = append(ext.blocks, planned{first: first, last: last, gen: gen, createdMs: createdMs, ref: b, part: e.Ref()})
		first = last + 1
	}
	pi.extents = append(pi.extents, ext)
}

// blocksFrom returns the blocks holding offset and those after it, up to
// budget bytes and always at least one.
func (pi *partIndex) blocksFrom(offset uint64, budget int) []planned {
	i := sort.Search(len(pi.extents), func(i int) bool { return pi.extents[i].last >= offset })
	var out []planned
	for ; i < len(pi.extents); i++ {
		for _, b := range pi.extents[i].blocks {
			if b.last < offset {
				continue
			}
			if len(out) > 0 && budget < b.ref.Size() {
				return out
			}
			out = append(out, b)
			budget -= b.ref.Size()
		}
	}
	return out
}

func (pi *partIndex) trim(logStart uint64) {
	i := sort.Search(len(pi.extents), func(i int) bool { return pi.extents[i].last >= logStart })
	pi.extents = append(pi.extents[:0:0], pi.extents[i:]...)
}
