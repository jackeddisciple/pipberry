package reader

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// syncRun is one refresh of the head. A cold run lists the chain to find
// records to fetch in parallel; every run ends by probing head+1 until the
// store says 404, because LIST is only a hint.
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
}

func (r *Reader) logPrefix() string { return "cg/" + r.cfg.CG + "/log/" }

func (r *Reader) startSync() {
	if r.sync != nil || r.halted != "" {
		return
	}
	r.runs++
	r.sync = &syncRun{n: r.runs, fetched: map[uint64][]byte{}, tries: map[uint64]int{}}
	if !r.synced {
		r.sync.listing = true
		if r.st.Head() > 0 {
			r.sync.listAfter = format.LogKey(r.cfg.CG, r.st.Head())
		}
		r.list()
		return
	}
	r.probe()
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
	s.probeSeq, s.probeAt = r.clock, r.env.Now()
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
		r.sync, r.synced = nil, true
		r.confirmedSeq, r.confirmedAt = s.probeSeq, s.probeAt
		r.refreshed()
	case res.Outcome.Retryable():
		r.backoff(op{kind: opProbe, run: s.n}, &s.probeTries)
	default:
		r.sync = nil
		r.syncFailed(fmt.Sprintf("probing for record %d: %v", r.st.Head()+1, res.Outcome))
	}
}

// apply validates the next record against the chain and indexes it. A
// record that is not a valid next link halts the reader: it never serves
// past a broken chain.
func (r *Reader) apply(raw []byte) bool {
	gen := r.st.Head() + 1
	c, err := r.st.ApplyBytes(raw)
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
	for i := range c.Entries {
		r.indexEntry(c, &c.Entries[i])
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
	createdMs   int64
	ref         format.BlockRef
	part        format.PartitionRef
}

func (r *Reader) indexEntry(c *format.Commit, e *format.Entry) {
	pi := r.index[e.Ref()]
	if pi == nil {
		pi = &partIndex{}
		r.index[e.Ref()] = pi
	}
	ext := extent{first: e.Offsets.First, last: e.Offsets.Last, createdMs: c.CreatedMs}
	first := e.Offsets.First
	for _, b := range e.Blocks {
		last := first + uint64(b.Records) - 1
		ext.blocks = append(ext.blocks, planned{first: first, last: last, createdMs: c.CreatedMs, ref: b, part: e.Ref()})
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
			if len(out) > 0 && budget < int(b.ref.Range.Length) {
				return out
			}
			out = append(out, b)
			budget -= int(b.ref.Range.Length)
		}
	}
	return out
}

func (pi *partIndex) trim(logStart uint64) {
	i := sort.Search(len(pi.extents), func(i int) bool { return pi.extents[i].last >= logStart })
	pi.extents = append(pi.extents[:0:0], pi.extents[i:]...)
}
