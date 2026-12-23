package reader

import (
	"bytes"
	"cmp"
	"fmt"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

type blockKey struct {
	segment string
	offset  uint64
	length  uint32
	sha     format.Hash
}

// blockRead is one ranged GET shared by every fetch that needs the block.
type blockRead struct {
	loc     planned
	waiters []*fetch
	tries   int
	corrupt int
}

func compareBlockKeys(a, b blockKey) int {
	return cmp.Or(strings.Compare(a.segment, b.segment), cmp.Compare(a.offset, b.offset), cmp.Compare(a.length, b.length), bytes.Compare(a.sha[:], b.sha[:]))
}

func keyOf(b planned) blockKey {
	return blockKey{segment: b.ref.Segment, offset: b.ref.Range.Offset, length: b.ref.Range.Length, sha: b.ref.SHA256}
}

func (r *Reader) serve(f *fetch, plan []planned) {
	f.plan, f.ready = plan, 0
	f.parts = make([][]format.Record, len(f.plan))
	for i, b := range f.plan {
		k := keyOf(b)
		if recs, ok := r.cache.get(r.cacheKey(k)); ok {
			f.parts[i] = recs
			f.ready++
			continue
		}
		if br := r.reads[k]; br != nil {
			br.waiters = append(br.waiters, f)
			continue
		}
		r.reads[k] = &blockRead{loc: b, waiters: []*fetch{f}}
		r.getBlock(k)
	}
	if f.ready == len(f.plan) {
		r.assemble(f)
	}
}

func (r *Reader) cacheKey(k blockKey) blockKey {
	if env.Planted(r.env, env.PlantCacheByOffset) {
		return blockKey{offset: k.offset}
	}
	return k
}

func (r *Reader) getBlock(k blockKey) {
	id := r.ids.Next()
	r.ops[id] = op{kind: opBlock, block: k}
	r.emit(core.StoreGet{ID: id, Key: k.segment, Range: &store.ByteRange{Off: int64(k.offset), Len: int64(k.length)}})
}

func (r *Reader) blockResult(k blockKey, res core.StoreResult) {
	br := r.reads[k]
	if br == nil {
		return
	}
	switch {
	case res.Outcome == store.OK:
		recs, err := decode(br.loc, res.Body)
		if err != nil {
			if br.corrupt < r.cfg.CorruptRetries {
				br.corrupt++
				r.getBlock(k)
				return
			}
			r.dropRead(k, fmt.Sprintf("corrupt block at %s [%d+%d]: %v", k.segment, k.offset, k.length, err))
			return
		}
		r.cache.put(r.cacheKey(k), recs)
		r.delivered(k, recs)
	case res.Outcome == store.NotFound:
		r.missing(k)
	case res.Outcome.Retryable():
		r.backoff(op{kind: opBlock, block: k}, &br.tries)
	default:
		r.dropRead(k, fmt.Sprintf("reading %s: %v", k.segment, res.Outcome))
	}
}

// decode verifies the block's SHA-256 before decoding anything, then checks
// that the block is the one its commit record describes.
func decode(loc planned, body []byte) ([]format.Record, error) {
	if len(body) != int(loc.ref.Range.Length) {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", format.ErrBlockHash, len(body), loc.ref.Range.Length)
	}
	blk, err := format.DecodeBlock(body, loc.ref.SHA256)
	if err != nil {
		return nil, err
	}
	if blk.Topic != loc.part.Topic || blk.Partition != loc.part.Partition || blk.Producer != loc.ref.Producer.ID ||
		blk.Seq != loc.ref.Producer.Seq || uint64(len(blk.Records)) != uint64(loc.ref.Records) {
		return nil, fmt.Errorf("block does not match its commit record")
	}
	return blk.Records, nil
}

// missing settles a block that is not there. It is lost, unless a trim this
// reader has not seen let garbage collection take it, so the head is read
// again before anyone hears of it.
func (r *Reader) missing(k blockKey) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		if f.done || f.lost != "" {
			continue
		}
		r.clock++
		f.lost, f.arrived, f.plan, f.parts = k.segment, r.clock, nil, nil
		r.wait(f)
	}
}

func (r *Reader) dropRead(k blockKey, why string) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		r.fail(f, why)
	}
}

func (r *Reader) delivered(k blockKey, recs []format.Record) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		if f.done || f.lost != "" {
			continue
		}
		for i, b := range f.plan {
			if keyOf(b) == k && f.parts[i] == nil {
				f.parts[i] = recs
				f.ready++
			}
		}
		if f.ready == len(f.plan) || env.Planted(r.env, env.PlantPartialFetch) {
			r.assemble(f)
		}
	}
}

// assemble returns the planned blocks' records from the requested offset on.
// Timestamps are relative to the commit's created_ms, which the writer also
// stamps on the segment.
func (r *Reader) assemble(f *fetch) {
	if !r.synced {
		// The log is being read again, and where it ends is part of the answer.
		r.wait(f)
		return
	}
	var out []Record
	for i, b := range f.plan {
		for j, rec := range f.parts[i] {
			off := b.first + uint64(j)
			if off < f.req.Offset {
				continue
			}
			out = append(out, Record{Offset: off, TimestampMs: b.createdMs + rec.TimestampDelta, Key: rec.Key, Value: rec.Value, Headers: rec.Headers})
		}
	}
	p, _ := r.st.Partition(f.req.Ref())
	r.finish(f, Result{Code: core.OK, Records: out, HighWatermark: p.Next, LogStart: p.LogStart})
}
