package reader

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// blockKey is the object a block is in, where in it, and which block it is.
// An inline block is in its log record, at no offset of its own.
type blockKey struct {
	object string
	offset uint64
	length uint32
	sha    format.Hash
}

// blockRead is one GET shared by every fetch that needs what it brings: a
// block of a segment, or a record and every block inside. Its key has no
// length then.
type blockRead struct {
	loc     planned
	waiters []*fetch
	tries   int
	corrupt int
}

type readBlock struct {
	key     blockKey
	records []format.Record
}

func compareBlockKeys(a, b blockKey) int {
	return cmp.Or(strings.Compare(a.object, b.object), cmp.Compare(a.offset, b.offset), cmp.Compare(a.length, b.length), bytes.Compare(a.sha[:], b.sha[:]))
}

func (r *Reader) keyOf(b planned) blockKey {
	if b.ref.IsInline() {
		return blockKey{object: format.LogKey(r.cfg.CG, b.gen), length: uint32(b.ref.Size()), sha: b.ref.SHA256}
	}
	return blockKey{object: b.ref.Segment, offset: b.ref.Range.Offset, length: b.ref.Range.Length, sha: b.ref.SHA256}
}

// readKey names the read that brings b.
func (r *Reader) readKey(b planned) blockKey {
	k := r.keyOf(b)
	if b.ref.IsInline() {
		return blockKey{object: k.object}
	}
	return k
}

func (r *Reader) serve(f *fetch, plan []planned) {
	f.plan, f.ready = plan, 0
	f.parts = make([][]format.Record, len(f.plan))
	for i, b := range f.plan {
		if recs, ok := r.cache.get(r.cacheKey(r.keyOf(b))); ok {
			f.parts[i] = recs
			f.ready++
			continue
		}
		k := r.readKey(b)
		if br := r.reads[k]; br != nil {
			if br.waiters[len(br.waiters)-1] != f {
				br.waiters = append(br.waiters, f)
			}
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
	get := core.StoreGet{ID: id, Key: k.object}
	if k.length > 0 {
		get.Range = &store.ByteRange{Off: int64(k.offset), Len: int64(k.length)}
	}
	r.emit(get)
}

func (r *Reader) blockResult(k blockKey, res core.StoreResult) {
	br := r.reads[k]
	if br == nil {
		return
	}
	switch {
	case res.Outcome == store.OK:
		got, err := decode(k, br.loc, res.Body)
		if err != nil {
			if br.corrupt < r.cfg.CorruptRetries {
				br.corrupt++
				r.getBlock(k)
				return
			}
			r.dropRead(k, fmt.Sprintf("corrupt %s: %v", k, err))
			return
		}
		r.keep(got)
		r.delivered(k, got)
	case res.Outcome == store.NotFound:
		r.missing(k)
	case res.Outcome.Retryable():
		r.backoff(op{kind: opBlock, block: k}, &br.tries)
	default:
		r.dropRead(k, fmt.Sprintf("reading %s: %v", k.object, res.Outcome))
	}
}

func (k blockKey) String() string {
	if k.length == 0 {
		return "record " + k.object
	}
	return fmt.Sprintf("block at %s [%d+%d]", k.object, k.offset, k.length)
}

// decode checks what the read k brought before it decodes any of it.
func decode(k blockKey, loc planned, body []byte) ([]readBlock, error) {
	if !loc.ref.IsInline() {
		blk, err := loc.ref.Open(loc.part, body)
		if err != nil {
			return nil, err
		}
		return []readBlock{{k, blk.Records}}, nil
	}
	c, err := format.DecodeCommit(body)
	if err != nil {
		return nil, err
	}
	return inlined(k.object, c)
}

// inlined decodes the blocks in the record at key.
func inlined(key string, c *format.Commit) ([]readBlock, error) {
	var out []readBlock
	for i := range c.Entries {
		for _, b := range c.Entries[i].Blocks {
			if !b.IsInline() {
				return nil, nil
			}
			blk, err := format.DecodeBlock(b.Data, b.SHA256)
			if err != nil {
				return nil, err
			}
			out = append(out, readBlock{blockKey{object: key, length: uint32(len(b.Data)), sha: b.SHA256}, blk.Records})
		}
	}
	return out, nil
}

func (r *Reader) keep(blocks []readBlock) {
	for _, b := range blocks {
		r.cache.put(r.cacheKey(b.key), b.records)
	}
}

func (r *Reader) missing(k blockKey) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		if !f.done && f.lost == "" {
			r.lose(f, k)
		}
	}
}

// lose settles a block that is not there. It is lost, unless a trim this
// reader has not seen let garbage collection take it, so the head is read
// again before anyone hears of it.
func (r *Reader) lose(f *fetch, k blockKey) {
	r.clock++
	f.lost, f.arrived, f.plan, f.parts = "segment "+k.object, r.clock, nil, nil
	if k.length == 0 {
		f.lost = "record " + k.object
	}
	r.wait(f)
}

func (r *Reader) dropRead(k blockKey, why string) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		r.fail(f, why)
	}
}

// delivered hands the blocks of the read k to the fetches that wait for it. A
// record without a block that a checkpoint has seen there is another record.
func (r *Reader) delivered(k blockKey, got []readBlock) {
	br := r.reads[k]
	delete(r.reads, k)
	for _, f := range br.waiters {
		if f.done || f.lost != "" {
			continue
		}
		missed := false
		for i, b := range f.plan {
			if f.parts[i] != nil || r.readKey(b) != k {
				continue
			}
			at := slices.IndexFunc(got, func(g readBlock) bool { return g.key == r.keyOf(b) })
			if at < 0 {
				missed = true
				break
			}
			f.parts[i] = got[at].records
			f.ready++
		}
		switch {
		case missed:
			r.lose(f, k)
		case f.ready == len(f.plan) || env.Planted(r.env, env.PlantPartialFetch):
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
