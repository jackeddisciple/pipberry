package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// tarpit lets every call for some keys run into its timeout.
type tarpit struct {
	store.Store
	keys    atomic.Pointer[[]string]
	timeout time.Duration
}

func (s *tarpit) stuck(ctx context.Context, key string) (store.Result, bool) {
	keys := s.keys.Load()
	if keys == nil {
		return store.Result{}, false
	}
	for _, k := range *keys {
		if strings.HasPrefix(key, k) {
			select {
			case <-ctx.Done():
			case <-time.After(s.timeout):
			}
			return store.Result{Outcome: store.Ambiguous}, true
		}
	}
	return store.Result{}, false
}

func (s *tarpit) Get(ctx context.Context, req store.GetRequest) store.Result {
	if r, ok := s.stuck(ctx, req.Key); ok {
		return r
	}
	return s.Store.Get(ctx, req)
}

func (s *tarpit) Put(ctx context.Context, req store.PutRequest) store.Result {
	if r, ok := s.stuck(ctx, req.Key); ok {
		return r
	}
	return s.Store.Put(ctx, req)
}

func (s *tarpit) List(ctx context.Context, req store.ListRequest) store.Result {
	if r, ok := s.stuck(ctx, req.Prefix); ok {
		return r
	}
	return s.Store.List(ctx, req)
}

// One partition, some topics and one consumer group whose keys hang: clients
// of all others notice nothing, on an agent that has to open everything.
func TestAFaultInOneGroupLeavesTheOthersAlone(t *testing.T) {
	const partitions = 4
	mem := memory.New(memory.Config{})
	first := startAgent(t, mem, "agent-a")
	for _, topic := range []string{"orders", "users"} {
		mustCreate(t, first, topic, partitions)
		for p := range uint32(partitions) {
			mustProduce(t, first, writer.Produce{Topic: topic, Partition: p, Producer: producerA, Records: recs("x", 3)}, core.Committed)
		}
	}
	first.Close()

	s := &tarpit{Store: mem, timeout: 20 * time.Second}
	s.keys.Store(&[]string{"cg/orders.g1/", "topics/stuck", "groups/stuck/"})
	a := startTuned(t, s, func(c *AgentConfig) {
		c.Workers = runtime.Workers{SegmentPuts: 3, Puts: 3, Gets: 3, Lists: 3}
	})
	stuck, cancel := context.WithCancel(testCtx(t))
	var bad sync.WaitGroup
	for i := range 40 {
		chain := format.OffsetChain{Group: "stuck", Topic: "users", Partition: uint32(i % partitions)}
		on := gen(0)
		if i%8 < 4 {
			on = nil
		}
		for _, call := range []func(){
			func() {
				_, _ = a.Produce(stuck, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Seq: 1, Records: recs("y", 1)})
			},
			func() { _, _ = a.Fetch(stuck, reader.Fetch{Topic: "orders", Partition: 1, Mode: reader.Fresh}) },
			func() { _, _ = a.DescribeTopic(stuck, fmt.Sprintf("stuck%d", i%5)) },
			func() { _, _ = a.CommitOffset(stuck, offsets.Commit{Chain: chain, Member: "m", On: on}) },
		} {
			bad.Go(call)
		}
	}
	defer bad.Wait()
	defer cancel()
	time.Sleep(20 * time.Millisecond)

	ctx, done := context.WithTimeout(testCtx(t), 5*time.Second)
	defer done()
	var good sync.WaitGroup
	for _, topic := range []string{"orders", "users"} {
		for p := range uint32(partitions) {
			if topic == "orders" && p == 1 {
				continue
			}
			good.Go(func() {
				where := fmt.Sprintf("%s/%d", topic, p)
				if res, err := a.Produce(ctx, writer.Produce{Topic: topic, Partition: p, Producer: producerA, Seq: 1, Records: recs("y", 1)}); err != nil || res.Code != core.Committed {
					t.Errorf("produce to %s: %+v %v", where, res, err)
				}
				if res, err := a.Fetch(ctx, reader.Fetch{Topic: topic, Partition: p, Mode: reader.Fresh}); err != nil || len(res.Records) != 4 {
					t.Errorf("fetch from %s: %d records, %v %v", where, len(res.Records), res.Code, err)
				}
				chain := format.OffsetChain{Group: "billing", Topic: topic, Partition: p}
				if res, err := a.CommitOffset(ctx, offsets.Commit{Chain: chain, Offset: 4, Member: "m"}); err != nil || res.Code != core.OK {
					t.Errorf("commit for %s: %+v %v", where, res, err)
				}
			})
		}
	}
	good.Wait()
}
