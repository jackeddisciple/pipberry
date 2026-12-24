package server

import (
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func readSegments(sent *store.Tally) (n uint64) {
	sent.Each(func(op store.Op, k store.Kind, _ store.Outcome, c uint64) {
		if op == store.OpGet && k == store.KindSegment {
			n += c
		}
	})
	return n
}

// The groups of an agent have one cache between them. With room for every
// block nothing is read twice, and with too little the limit still holds.
func TestAllGroupsShareTheReadCache(t *testing.T) {
	const partitions, batches = 6, 5
	s := memory.New(memory.Config{})
	w := startTuned(t, s, func(*AgentConfig) {})
	mustCreate(t, w, "orders", partitions)
	for p := range uint32(partitions) {
		for seq := range uint64(batches) {
			mustProduce(t, w, writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: []format.Record{{Value: []byte(strings.Repeat("x", 10_000))}}}, core.Committed)
		}
	}
	for _, c := range []struct {
		limit int64
		fits  bool
	}{{1 << 20, true}, {100_000, false}, {0, false}} {
		var sent store.Tally
		cache := NewBlockCache(c.limit)
		r := startTuned(t, store.Counted(s, &sent), func(cfg *AgentConfig) { cfg.Agent, cfg.Reader.Cache = "agent-b", cache })
		readAll := func() {
			var wg sync.WaitGroup
			for p := range uint32(partitions) {
				wg.Go(func() {
					if got := fetchAll(t, r, "orders", p); len(got) != batches {
						t.Errorf("partition %d has %d records", p, len(got))
					}
				})
			}
			wg.Wait()
		}
		readAll()
		first := readSegments(&sent)
		readAll()
		use, again := cache.Use(), readSegments(&sent)-first
		if first != partitions*batches || use.Bytes > c.limit || use.Hits+use.Misses != 2*partitions*batches || again != use.Misses-first {
			t.Errorf("limit %d: %d and %d blocks read, use %+v", c.limit, first, again, use)
		}
		if c.fits != (again == 0) || c.fits != (use.Evictions == 0 && use.Blocks == partitions*batches) {
			t.Errorf("limit %d: %d blocks read again, use %+v", c.limit, again, use)
		}
	}
}

func TestAScrapeShowsTheHitRatio(t *testing.T) {
	cache := NewBlockCache(1 << 20)
	a := startTuned(t, memory.New(memory.Config{}), func(c *AgentConfig) { c.Reader.Cache = cache })
	srv := httptest.NewServer(NewHandler(a, HTTPConfig{Metrics: []metrics.Source{CacheUse(cache)}}))
	defer srv.Close()
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("r", 3)}, core.Committed)
	for range 4 {
		fetchAll(t, a, "orders", 0)
	}
	got := scrape(t, srv.URL, "")
	if got["pipberry_cache_hits_total"] != 3 || got["pipberry_cache_misses_total"] != 1 || got["pipberry_cache_bytes"] < 300 || got["pipberry_cache_limit_bytes"] != 1<<20 || got["pipberry_cache_evictions_total"] != 0 {
		t.Fatalf("got %v", got)
	}
}
