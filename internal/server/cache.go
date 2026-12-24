package server

import (
	"sync"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

// BlockCache is the read cache of an agent. The readers of all its groups run
// at once and share it, so that its limit holds however many there are.
type BlockCache struct {
	mu  sync.Mutex
	lru *reader.LRU
}

func NewBlockCache(limit int64) *BlockCache { return &BlockCache{lru: reader.NewLRU(limit)} }

func (c *BlockCache) Get(k reader.BlockKey) ([]format.Record, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Get(k)
}

func (c *BlockCache) Put(k reader.BlockKey, recs []format.Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru.Put(k, recs)
}

func (c *BlockCache) Use() reader.CacheUse {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Use()
}

// CacheUse are the metrics of a read cache.
func CacheUse(c *BlockCache) metrics.Source {
	return func(w *metrics.Writer) {
		use := c.Use()
		for _, m := range []struct {
			name, help string
			n          uint64
		}{
			{"pipberry_cache_hits_total", "Blocks that fetches found in the read cache.", use.Hits},
			{"pipberry_cache_misses_total", "Blocks that fetches did not find there.", use.Misses},
			{"pipberry_cache_evictions_total", "Blocks the read cache let go of for others.", use.Evictions},
		} {
			w.Counter(m.name, m.help)
			w.Sample(m.name, float64(m.n))
		}
		for _, m := range []struct {
			name, help string
			n          int64
		}{
			{"pipberry_cache_bytes", "Memory the blocks in the read cache take.", use.Bytes},
			{"pipberry_cache_limit_bytes", "Memory they may take.", use.Limit},
		} {
			w.Gauge(m.name, m.help)
			w.Sample(m.name, float64(m.n))
		}
	}
}
