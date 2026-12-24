package reader

import (
	"container/list"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// blockCache holds decoded blocks by where they were read from. Segments and
// records are immutable and every block is hash-checked, so an entry never
// goes stale; it is charged its encoded size.
type blockCache struct {
	max, used int64
	lru       *list.List
	items     map[blockKey]*list.Element
}

type cached struct {
	key     blockKey
	records []format.Record
}

func newBlockCache(maxBytes int64) *blockCache {
	return &blockCache{max: maxBytes, lru: list.New(), items: map[blockKey]*list.Element{}}
}

func (c *blockCache) get(k blockKey) ([]format.Record, bool) {
	e, ok := c.items[k]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(e)
	return e.Value.(*cached).records, true
}

func (c *blockCache) put(k blockKey, recs []format.Record) {
	size := int64(k.length)
	if size > c.max {
		return
	}
	if _, ok := c.items[k]; ok {
		return
	}
	c.items[k] = c.lru.PushFront(&cached{key: k, records: recs})
	c.used += size
	for c.used > c.max {
		last := c.lru.Back()
		v := last.Value.(*cached)
		c.lru.Remove(last)
		delete(c.items, v.key)
		c.used -= int64(v.key.length)
	}
}

func (c *blockCache) len() int { return len(c.items) }
