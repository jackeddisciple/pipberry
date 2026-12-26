package reader

import (
	"hash/maphash"
	"math/bits"
	"reflect"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// Cache keeps decoded blocks for repeat reads. Segments and records never
// change and every block was checked against its hash, so an entry never goes
// stale. A key names the object, so readers of any group may share one.
// Nobody may change the records.
type Cache interface {
	Get(BlockKey) ([]format.Record, bool)
	Put(BlockKey, []format.Record)
}

// CacheUse is what a cache holds, and what was asked of it so far.
type CacheUse struct {
	Hits, Misses, Evictions uint64
	Blocks                  int
	Bytes, Limit            int64
}

// LRU is a Cache that lets go of the blocks nobody has read for longest. Its
// limit is on the memory they take.
type LRU struct {
	use CacheUse
	// ring goes from the block that was read last to the one to let go of.
	ring cached
	// chains find a block by the hash of its key. A Go map takes ever more
	// memory if keys come and go all day, in the end several times its need.
	chains []*cached
	seed   maphash.Seed
}

type cached struct {
	key        BlockKey
	records    []format.Record
	next, prev *cached
	chained    *cached
}

func NewLRU(limit int64) *LRU {
	c := &LRU{use: CacheUse{Limit: limit}, chains: make([]*cached, 1), seed: maphash.MakeSeed()}
	c.ring.next, c.ring.prev = &c.ring, &c.ring
	return c
}

func (c *LRU) Get(k BlockKey) ([]format.Record, bool) {
	e := *c.find(&k)
	if e == nil {
		c.use.Misses++
		return nil, false
	}
	c.use.Hits++
	e.leave()
	c.lead(e)
	return e.records, true
}

func (c *LRU) Put(k BlockKey, recs []format.Record) {
	size := weight(k, recs)
	if size > c.use.Limit || *c.find(&k) != nil {
		return
	}
	for c.use.Bytes+size > c.use.Limit {
		c.evict()
	}
	if c.use.Blocks == len(c.chains) {
		c.split()
	}
	e := &cached{key: k, records: recs}
	c.chain(e)
	c.lead(e)
	c.use.Bytes += size
	c.use.Blocks++
}

func (c *LRU) evict() {
	e := c.ring.prev
	e.leave()
	*c.find(&e.key) = e.chained
	c.use.Bytes -= weight(e.key, e.records)
	c.use.Blocks--
	c.use.Evictions++
}

func (c *LRU) lead(e *cached) {
	e.prev, e.next = &c.ring, c.ring.next
	e.prev.next, e.next.prev = e, e
}

func (e *cached) leave() { e.prev.next, e.next.prev = e.next, e.prev }

// find returns the link to k, or the one at the end of the chain it is not in.
func (c *LRU) find(k *BlockKey) **cached {
	at := c.head(k)
	for *at != nil && (*at).key != *k {
		at = &(*at).chained
	}
	return at
}

func (c *LRU) chain(e *cached) {
	at := c.head(&e.key)
	e.chained, *at = *at, e
}

// head is where the chain of k starts. With n chains those from the last power
// of two on are split off from the first ones, and the others still wait.
func (c *LRU) head(k *BlockKey) **cached {
	h, n := maphash.Comparable(c.seed, *k), uint64(len(c.chains))
	mask := uint64(1)<<bits.Len64(n) - 1
	if h&mask >= n {
		mask >>= 1
	}
	return &c.chains[h&mask]
}

// split adds a chain, so that there is one for every block. Nobody has to wait
// for all of them to move at once.
func (c *LRU) split() {
	n := len(c.chains)
	from := n - 1<<(bits.Len(uint(n))-1)
	e := c.chains[from]
	c.chains[from] = nil
	c.chains = append(c.chains, nil)
	for e != nil {
		next := e.chained
		c.chain(e)
		e = next
	}
}

func (c *LRU) Use() CacheUse { return c.use }

// entrySize is about what the entry, its chain and the key take per block.
const entrySize = 200

var (
	recordSize = int64(reflect.TypeFor[format.Record]().Size())
	headerSize = int64(reflect.TypeFor[format.RecordHeader]().Size())
)

// weight is the memory a block takes: its bytes, which the records point
// into, and the records, which are larger than their bytes if those are few.
func weight(k BlockKey, recs []format.Record) int64 {
	n := entrySize + int64(k.length) + int64(len(recs))*recordSize
	for i := range recs {
		for j := range recs[i].Headers {
			n += headerSize + int64(len(recs[i].Headers[j].Key))
		}
	}
	return n
}
