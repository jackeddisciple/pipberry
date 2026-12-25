package reader

import (
	"bytes"
	"cmp"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// BlockKey is the object a block is in, where in it, and which block it is.
// An inline block is in its log record, at no offset of its own.
type BlockKey struct {
	object string
	offset uint64
	length uint32
	sha    format.Hash
}

// blockRead is one GET shared by every fetch that needs what it brings:
// blocks that follow each other in a segment, or a record and every block
// inside.
type blockRead struct {
	blocks  []planned
	waiters []*fetch
	tries   int
	corrupt int
}

type readBlock struct {
	key     BlockKey
	records []format.Record
}

func compareBlockKeys(a, b BlockKey) int {
	return cmp.Or(strings.Compare(a.object, b.object), cmp.Compare(a.offset, b.offset), cmp.Compare(a.length, b.length), bytes.Compare(a.sha[:], b.sha[:]))
}

func (r *Reader) keyOf(b planned) BlockKey {
	if b.ref.IsInline() {
		return BlockKey{object: format.LogKey(r.cfg.CG, b.gen), length: uint32(b.ref.Size()), sha: b.ref.SHA256}
	}
	return BlockKey{object: b.ref.Segment, offset: b.ref.Range.Offset, length: b.ref.Range.Length, sha: b.ref.SHA256}
}

// readKey names b among the reads under way. Every block of a record has the
// same name there, and no length.
func (r *Reader) readKey(b planned) BlockKey {
	k := r.keyOf(b)
	if b.ref.IsInline() {
		return BlockKey{object: k.object}
	}
	return k
}

func (r *Reader) serve(f *fetch, plan []planned) {
	f.plan, f.ready = plan, 0
	f.parts = make([][]format.Record, len(f.plan))
	var missing []planned
	for i, b := range f.plan {
		if recs, ok := r.cache.Get(r.cacheKey(r.keyOf(b))); ok {
			f.parts[i] = recs
			f.ready++
			continue
		}
		br := r.reads[r.readKey(b)]
		if br == nil {
			missing = append(missing, b)
		} else if br.waiters[len(br.waiters)-1] != f {
			br.waiters = append(br.waiters, f)
		}
	}
	for blocks := range adjacent(missing) {
		r.read(&blockRead{blocks: blocks, waiters: []*fetch{f}})
	}
	if f.ready == len(f.plan) {
		r.assemble(f)
	}
}

// adjacent splits blocks into what one GET each can bring without bytes that
// nobody asked for.
func adjacent(blocks []planned) iter.Seq[[]planned] {
	return func(yield func([]planned) bool) {
		for len(blocks) > 0 {
			n := 1
			for n < len(blocks) && follows(&blocks[n-1], &blocks[n]) {
				n++
			}
			if !yield(blocks[:n:n]) {
				return
			}
			blocks = blocks[n:]
		}
	}
}

// follows says whether b is in the same record as a, or right after it in the
// same segment.
func follows(a, b *planned) bool {
	if a.ref.IsInline() && b.ref.IsInline() {
		return a.gen == b.gen
	}
	return a.ref.Segment == b.ref.Segment && a.ref.Range.Offset+uint64(a.ref.Range.Length) == b.ref.Range.Offset
}

func (r *Reader) cacheKey(k BlockKey) BlockKey {
	if env.Planted(r.env, env.PlantCacheByOffset) {
		return BlockKey{offset: k.offset}
	}
	return k
}

func (r *Reader) read(br *blockRead) {
	for _, b := range br.blocks {
		r.reads[r.readKey(b)] = br
	}
	r.getBlocks(br)
}

func (r *Reader) getBlocks(br *blockRead) {
	id := r.ids.Next()
	r.ops[id] = op{kind: opBlock, read: br}
	get := core.StoreGet{ID: id, Key: r.keyOf(br.blocks[0]).object}
	if n := br.size(); n > 0 {
		get.Range = &store.ByteRange{Off: int64(br.blocks[0].ref.Range.Offset), Len: n}
	}
	r.emit(get)
}

// size is how much of a segment br reads, or 0 for a record.
func (br *blockRead) size() int64 {
	var n int64
	for i := range br.blocks {
		n += int64(br.blocks[i].ref.Range.Length)
	}
	return n
}

// wanted reports whether br is still under way: a halt forgets all reads.
func (r *Reader) wanted(br *blockRead) bool { return r.reads[r.readKey(br.blocks[0])] == br }

func (r *Reader) forget(br *blockRead) {
	for _, b := range br.blocks {
		delete(r.reads, r.readKey(b))
	}
}

func (r *Reader) blockResult(br *blockRead, res core.StoreResult) {
	if !r.wanted(br) {
		return
	}
	switch {
	case res.Outcome == store.OK:
		r.forget(br)
		got, bad, err := br.open(r.keyOf(br.blocks[0]).object, res.Body)
		r.keep(got)
		if len(bad) < len(br.blocks) {
			r.delivered(br, got)
		}
		if err != nil {
			r.damaged(br, bad, err)
		}
	case res.Outcome == store.NotFound:
		r.missing(br)
	case res.Outcome.Retryable():
		r.backoff(op{kind: opBlock, read: br}, &br.tries)
	default:
		r.dropRead(br, fmt.Sprintf("reading %s: %v", r.keyOf(br.blocks[0]).object, res.Outcome))
	}
}

func (k BlockKey) String() string {
	if k.length == 0 {
		return "record " + k.object
	}
	return fmt.Sprintf("block at %s [%d+%d]", k.object, k.offset, k.length)
}

// open checks each block that br brought before it decodes any of it. Those
// that are not what was committed are bad, and err is about the first.
func (br *blockRead) open(object string, body []byte) (got []readBlock, bad []planned, err error) {
	if br.blocks[0].ref.IsInline() {
		c, err := format.DecodeCommit(body)
		if err == nil {
			got, err = inlined(object, c)
		}
		if err != nil {
			return nil, br.blocks, err
		}
		return got, nil, nil
	}
	if want := br.size(); int64(len(body)) != want {
		return nil, br.blocks, fmt.Errorf("%w: got %d bytes, want %d", format.ErrBlockHash, len(body), want)
	}
	for _, b := range br.blocks {
		raw := body[:b.ref.Range.Length]
		body = body[len(raw):]
		if len(br.blocks) > 1 {
			// Records point into their block, and must not keep the others.
			raw = bytes.Clone(raw)
		}
		blk, failed := b.ref.Open(b.part, raw)
		if failed != nil {
			bad, err = append(bad, b), cmp.Or(err, failed)
			continue
		}
		got = append(got, readBlock{BlockKey{object, b.ref.Range.Offset, b.ref.Range.Length, b.ref.SHA256}, blk.Records})
	}
	return got, bad, err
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
			out = append(out, readBlock{BlockKey{object: key, length: uint32(len(b.Data)), sha: b.SHA256}, blk.Records})
		}
	}
	return out, nil
}

func (r *Reader) keep(blocks []readBlock) {
	for _, b := range blocks {
		r.cache.Put(r.cacheKey(b.key), b.records)
	}
}

// damaged has the bad blocks of br read again, for they may be fine in the
// store. After a few times they are not.
func (r *Reader) damaged(br *blockRead, bad []planned, err error) {
	for blocks := range adjacent(bad) {
		var waiters []*fetch
		for _, f := range br.waiters {
			if r.needs(f, blocks) {
				waiters = append(waiters, f)
			}
		}
		again := &blockRead{blocks: blocks, waiters: waiters, corrupt: br.corrupt + 1}
		switch {
		case len(waiters) == 0:
		case br.corrupt < r.cfg.CorruptRetries:
			r.read(again)
		default:
			r.dropRead(again, fmt.Sprintf("corrupt %s: %v", r.readKey(blocks[0]), err))
		}
	}
}

// needs reports whether f still waits for a read of these blocks.
func (r *Reader) needs(f *fetch, blocks []planned) bool {
	if f.done || f.lost != "" {
		return false
	}
	for i, b := range f.plan {
		if f.parts[i] == nil && slices.ContainsFunc(blocks, func(c planned) bool { return r.readKey(c) == r.readKey(b) }) {
			return true
		}
	}
	return false
}

func (r *Reader) missing(br *blockRead) {
	r.forget(br)
	for _, f := range br.waiters {
		if !f.done && f.lost == "" {
			r.lose(f, r.readKey(br.blocks[0]))
		}
	}
}

// lose settles a block that is not there. It is lost, unless a trim this
// reader has not seen let garbage collection take it, so the head is read
// again before anyone hears of it.
func (r *Reader) lose(f *fetch, k BlockKey) {
	r.clock++
	f.lost, f.arrived, f.plan, f.parts = "segment "+k.object, r.clock, nil, nil
	if k.length == 0 {
		f.lost = "record " + k.object
	}
	r.wait(f)
}

func (r *Reader) dropRead(br *blockRead, why string) {
	r.forget(br)
	for _, f := range br.waiters {
		r.fail(f, why)
	}
}

// delivered hands the blocks that br brought to the fetches that wait for
// them. A record without a block that a checkpoint has seen there is another
// record.
func (r *Reader) delivered(br *blockRead, got []readBlock) {
	records := make(map[BlockKey][]format.Record, len(got))
	for _, b := range got {
		records[b.key] = b.records
	}
	record := br.blocks[0]
	for _, f := range br.waiters {
		if f.done || f.lost != "" {
			continue
		}
		missed := false
		for i, b := range f.plan {
			if f.parts[i] != nil {
				continue
			}
			if recs, ok := records[r.keyOf(b)]; ok {
				f.parts[i] = recs
				f.ready++
			} else if b.ref.IsInline() && record.ref.IsInline() && b.gen == record.gen {
				missed = true
				break
			}
		}
		switch {
		case missed:
			r.lose(f, r.readKey(record))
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
