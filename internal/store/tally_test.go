package store_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestKindOf(t *testing.T) {
	for key, want := range map[string]store.Kind{
		format.SegmentKey(0, "a", 1, "01KDVDNMTKXPYQ3K99EP1D4ZM5"): store.KindSegment,
		format.LogKey("orders.g0", 7):                              store.KindCommit,
		format.CheckpointKey("orders.g0", 7):                       store.KindCheckpoint,
		format.HintKey("orders.g0"):                                store.KindHint,
		format.AgentKey("a"):                                       store.KindHeartbeat,
		format.TopicRevisionKey("orders", 1):                       store.KindTopic,
		format.OffsetKey("g", "orders", 0, 1):                      store.KindOffset,
		format.ClusterKey():                                        store.KindCluster,
		"seg/":                                                     store.KindSegment, "agents/": store.KindHeartbeat, "topics/": store.KindTopic, "cg/orders.g0/log/": store.KindCommit, "cg/orders.g0/ckpt/": store.KindCheckpoint,
		"": store.KindOther, "cg/": store.KindOther, "cg/orders.g0/hint.json.bak": store.KindOther, "segments/x": store.KindOther, "agents": store.KindOther,
	} {
		if got := store.KindOf(key); got != want {
			t.Errorf("%q is a %v, want %v", key, got, want)
		}
	}
}

func TestTheTallyTellsRequestsApart(t *testing.T) {
	ctx, tally := context.Background(), &store.Tally{}
	mem := memory.New(memory.Config{})
	s := store.Counted(mem, tally)
	put := store.PutRequest{Key: format.LogKey("g", 1), Body: []byte("x"), Cond: store.IfAbsent()}
	s.Put(ctx, put)
	s.Put(ctx, put)
	s.Get(ctx, store.GetRequest{Key: put.Key})
	s.Get(ctx, store.GetRequest{Key: format.LogKey("g", 2)})
	s.Head(ctx, put.Key)
	s.List(ctx, store.ListRequest{Prefix: "agents/"})
	s.Delete(ctx, format.HintKey("g"))
	var got []string
	tally.Each(func(op store.Op, k store.Kind, o store.Outcome, n uint64) {
		got = append(got, fmt.Sprint(op, " ", k, " ", o, " ", n))
	})
	want := "[put commit ok 1 put commit precondition_failed 1 get commit ok 1 get commit not_found 1 head commit ok 1 list heartbeat ok 1 delete hint ok 1]"
	if fmt.Sprint(got) != want {
		t.Fatalf("\n got %v\nwant %v", got, want)
	}
	if u := tally.Usage(); u != mem.Usage() || u.Total() != 7 {
		t.Fatalf("%v, the store says %v", u, mem.Usage())
	}
	var none *store.Tally
	none.Add(store.OpGet, store.KindOther, store.OK)
	if none.Usage().Total() != 0 {
		t.Fatal("a nil tally counts")
	}
}

func TestTheTallyLosesNothing(t *testing.T) {
	tally := &store.Tally{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				tally.Add(store.OpPut, store.KindSegment, store.OK)
			}
		})
	}
	wg.Wait()
	if n := tally.Usage().Put; n != 8000 {
		t.Fatal(n)
	}
}
