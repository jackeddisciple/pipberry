package reader

import (
	"container/list"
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
	use   CacheUse
	order *list.List
	items map[BlockKey]*list.Element
}

type cached struct {
	key     BlockKey
	records []format.Record
}

func NewLRU(limit int64) *LRU {
	return &LRU{use: CacheUse{Limit: limit}, order: list.New(), items: map[BlockKey]*list.Element{}}
}

func (c *LRU) Get(k BlockKey) ([]format.Record, bool) {
	e, ok := c.items[k]
	if !ok {
		c.use.Misses++
		return nil, false
	}
	c.use.Hits++
	c.order.MoveToFront(e)
	return e.Value.(*cached).records, true
}

func (c *LRU) Put(k BlockKey, recs []format.Record) {
	size := weight(k, recs)
	if _, ok := c.items[k]; ok || size > c.use.Limit {
		return
	}
	c.items[k] = c.order.PushFront(&cached{key: k, records: recs})
	c.use.Bytes += size
	for c.use.Bytes > c.use.Limit {
		last := c.order.Back()
		v := last.Value.(*cached)
		c.order.Remove(last)
		delete(c.items, v.key)
		c.use.Bytes -= weight(v.key, v.records)
		c.use.Evictions++
	}
	c.use.Blocks = len(c.items)
}

func (c *LRU) Use() CacheUse { return c.use }

// entrySize is about what the list, the map and the key take per block.
const entrySize = 400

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
