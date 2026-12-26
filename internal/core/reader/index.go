package reader

import (
	"slices"
	"sort"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// partIndex maps a partition's committed offsets to blocks, in order. It has
// one for every append for as long as the log is kept, which makes up most of
// an agent's memory. So they are small, have no pointers for the garbage
// collector to follow, and lie in chunks that go as a whole.
type partIndex struct {
	ref    format.PartitionRef
	chunks []chunk
	// gone is how many blocks of the first chunk are trimmed.
	gone int
}

const perChunk = 256

type chunk struct {
	blocks []block
	// stems are what the keys of its segments begin with. Blocks that were
	// written in the same hour by the same agent share one.
	stems []string
}

type block struct {
	first, gen uint64
	createdMs  int64
	sha        format.Hash
	producer   format.UUID
	seq        uint64
	// at is where in the segment it is. Its key is a stem and the tail, or
	// nothing if the block is inline.
	at      uint64
	length  uint32
	records uint32
	stem    uint16
	tail    [30]byte
}

func (b *block) last() uint64 { return b.first + uint64(b.records) - 1 }

func (pi *partIndex) add(gen uint64, createdMs int64, e *format.Entry) {
	first := e.Offsets.First
	for i := range e.Blocks {
		ref := &e.Blocks[i]
		if n := len(pi.chunks); n == 0 {
			// Most partitions of a large cluster never fill one.
			pi.chunks = append(pi.chunks, chunk{})
		} else if len(pi.chunks[n-1].blocks) == perChunk {
			pi.chunks = append(pi.chunks, chunk{blocks: make([]block, 0, perChunk)})
		}
		c := &pi.chunks[len(pi.chunks)-1]
		b := block{
			first: first, gen: gen, createdMs: createdMs, sha: ref.SHA256, producer: ref.Producer.ID, seq: ref.Producer.Seq,
			at: ref.Range.Offset, length: uint32(ref.Size()), records: ref.Records,
		}
		b.stem, b.tail = c.split(ref.Segment)
		c.blocks = append(c.blocks, b)
		first += uint64(ref.Records)
	}
}

func (c *chunk) split(key string) (stem uint16, tail [30]byte) {
	if n := len(key) - len(tail); n > 0 {
		copy(tail[:], key[n:])
		key = key[:n]
	}
	i := slices.Index(c.stems, key)
	if i < 0 {
		i = len(c.stems)
		c.stems = append(c.stems, strings.Clone(key))
	}
	return uint16(i), tail
}

func (c *chunk) key(b *block) string {
	if b.tail[0] == 0 {
		return c.stems[b.stem]
	}
	return c.stems[b.stem] + string(b.tail[:])
}

func (pi *partIndex) len() int {
	n := len(pi.chunks)
	if n == 0 {
		return 0
	}
	return (n-1)*perChunk + len(pi.chunks[n-1].blocks) - pi.gone
}

func (pi *partIndex) at(i int) *block {
	i += pi.gone
	return &pi.chunks[i/perChunk].blocks[i%perChunk]
}

// planned is block i as a fetch wants it.
func (pi *partIndex) planned(i int) planned {
	b := pi.at(i)
	p := planned{first: b.first, last: b.last(), gen: b.gen, createdMs: b.createdMs, part: pi.ref}
	p.ref = format.BlockRef{SHA256: b.sha, Records: b.records, Producer: format.ProducerSeq{ID: b.producer, Seq: b.seq}}
	if key := pi.chunks[(i+pi.gone)/perChunk].key(b); key != "" {
		p.ref.Segment, p.ref.Range = key, format.ByteRange{Offset: b.at, Length: b.length}
	} else {
		p.ref.Inline = b.length
	}
	return p
}

// find returns the first block that reaches offset.
func (pi *partIndex) find(offset uint64) int {
	return sort.Search(pi.len(), func(i int) bool { return pi.at(i).last() >= offset })
}

// commit returns the first block of the commit that block i is from.
func (pi *partIndex) commit(i int) int {
	for i > 0 && i < pi.len() && pi.at(i-1).gen == pi.at(i).gen {
		i--
	}
	return i
}

// blocksFrom returns the blocks holding offset and those after it, up to
// budget bytes and always at least one.
func (pi *partIndex) blocksFrom(offset uint64, budget int) []planned {
	var out []planned
	for i := pi.find(offset); i < pi.len(); i++ {
		size := int(pi.at(i).length)
		if len(out) > 0 && budget < size {
			break
		}
		out = append(out, pi.planned(i))
		budget -= size
	}
	return out
}

// trim lets go of the commits that end below logStart.
func (pi *partIndex) trim(logStart uint64) {
	n := pi.commit(pi.find(logStart))
	if n == pi.len() {
		pi.chunks, pi.gone = nil, 0
		return
	}
	pi.gone += n
	pi.chunks = slices.Delete(pi.chunks, 0, pi.gone/perChunk)
	pi.gone %= perChunk
}

// expired returns where the log starts once the commits that p does not keep
// are gone, or 0 if it keeps all.
func (pi *partIndex) expired(p Retain, cutoff int64) uint64 {
	n := 0
	if p.Bytes > 0 {
		var kept int64
		for n = pi.len(); n > 0; {
			first := pi.commit(n - 1)
			for i := first; i < n; i++ {
				kept += int64(pi.at(i).length)
			}
			if kept > p.Bytes && n < pi.len() {
				break
			}
			n = first
		}
	}
	for p.Ms > 0 && n < pi.len() && pi.at(n).createdMs < cutoff {
		n++
	}
	if n == 0 {
		return 0
	}
	return pi.at(n-1).last() + 1
}
