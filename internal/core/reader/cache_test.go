package reader

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
)

func records(n, size int) []format.Record {
	body := make([]byte, n*size)
	out := make([]format.Record, n)
	for i := range out {
		out[i].Value = body[i*size : (i+1)*size]
	}
	return out
}

// The cache answers like one that looks through a list of everything it was
// ever given, newest use first.
func TestTheCacheKeepsWhatWasReadLast(t *testing.T) {
	type entry struct {
		key  BlockKey
		recs []format.Record
	}
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(seed, 0xcac4e))
		limit := int64(r.IntN(8000))
		c := NewLRU(limit)
		var model []entry
		var want CacheUse
		for range 400 {
			k := BlockKey{object: fmt.Sprintf("seg/%d", r.IntN(3)), offset: uint64(r.IntN(6)), length: uint32(1 + r.IntN(900))}
			if len(model) > 0 && r.IntN(3) > 0 {
				k = model[r.IntN(len(model))].key
			}
			at := slices.IndexFunc(model, func(e entry) bool { return e.key == k })
			if r.IntN(2) == 0 {
				got, ok := c.Get(k)
				if ok != (at >= 0) || ok && &got[0] != &model[at].recs[0] {
					t.Fatalf("seed %d: got %v for %v, which is at %d", seed, ok, k, at)
				}
				if want.Misses++; ok {
					want.Misses--
					want.Hits++
					e := model[at]
					model = slices.Insert(slices.Delete(model, at, at+1), 0, e)
				}
				continue
			}
			recs := records(1+r.IntN(4), 10)
			c.Put(k, recs)
			if at >= 0 || weight(k, recs) > limit {
				continue
			}
			model = slices.Insert(model, 0, entry{k, recs})
			used := func() (n int64) {
				for _, e := range model {
					n += weight(e.key, e.recs)
				}
				return n
			}
			for used() > limit {
				model = model[:len(model)-1]
				want.Evictions++
			}
			want.Blocks, want.Bytes, want.Limit = len(model), used(), limit
			if got := c.Use(); got != want {
				t.Fatalf("seed %d: use %+v, want %+v", seed, got, want)
			}
		}
	}
}

func TestACacheOfNothingKeepsNothing(t *testing.T) {
	c, k := NewLRU(0), BlockKey{object: "seg/x"}
	c.Put(k, records(1, 1))
	if _, ok := c.Get(k); ok || c.Use() != (CacheUse{Misses: 1}) {
		t.Fatalf("it has %+v", c.Use())
	}
}

// The limit is on memory. Ten bytes of a record need a hundred once decoded.
func TestTheCacheCountsTheMemoryItTakes(t *testing.T) {
	headers := []format.RecordHeader{{Key: "trace", Value: []byte("0af7651916cd43dd8448eb211c80319c")}, {Key: "n", Value: []byte("1")}}
	for name, rec := range map[string]format.Record{
		"tiny":    {Value: []byte("0123456789")},
		"keyed":   {Key: []byte("user-1"), Value: bytes.Repeat([]byte("x"), 200)},
		"headers": {Value: []byte("0123456789"), Headers: headers},
		"large":   {Value: bytes.Repeat([]byte("x"), 100_000)},
	} {
		for _, n := range []int{1, 50} {
			raw, sum, err := format.EncodeBlock(&format.Block{Topic: "orders", Producer: format.UUID{1}, Records: slices.Repeat([]format.Record{rec}, n)})
			if err != nil {
				t.Fatal(err)
			}
			const limit = 24 << 20
			c := NewLRU(limit)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := 0; c.Use().Evictions == 0; i++ {
				blk, err := format.DecodeBlock(bytes.Clone(raw), sum)
				if err != nil {
					t.Fatal(err)
				}
				c.Put(BlockKey{object: fmt.Sprintf("seg/2026/12/24/10/agent-a-%020d.seg", i), length: uint32(len(raw)), sha: sum}, blk.Records)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			took := float64(after.HeapAlloc) - float64(before.HeapAlloc)
			if use := c.Use(); took > 1.15*limit || took < 0.75*limit || use.Bytes > limit {
				t.Errorf("%d %s records a block: %d blocks take %.1f MiB and count %.1f", n, name, use.Blocks, took/(1<<20), float64(use.Bytes)/(1<<20))
			}
			runtime.KeepAlive(c)
		}
	}
}

func BenchmarkCacheHit(b *testing.B) {
	c := NewLRU(DefaultCacheBytes)
	keys := make([]BlockKey, 10_000)
	for i := range keys {
		keys[i] = BlockKey{object: fmt.Sprintf("seg/2026/12/24/10/agent-a-%020d.seg", i), length: 1000}
		c.Put(keys[i], records(10, 100))
	}
	b.ReportAllocs()
	for i := range b.N {
		if _, ok := c.Get(keys[i*7919%len(keys)]); !ok {
			b.Fatal("missed")
		}
	}
}
