package bench

import (
	"context"
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/collect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// history is a topic with one partition that saw many commits.
type history struct {
	objects map[string][]byte
	head    uint64
}

var firstGroup = format.GroupID(topic, 0, 1)

// pruneAfter so many commits a log is pruned, so that it fits into memory. Not
// more often: each time reads every manifest there is.
const pruneAfter = 100_000

// write has a real writer make at least so many commits, with a checkpoint
// every so often, and stop right before the next one is due: nobody has more
// to read when it recovers. If stride says so the log is pruned as it goes.
// Segments are left out, since recovery does not look at them.
func write(ctx context.Context, commits, every uint64, stride format.Stride) (*history, error) {
	m := memory.New(memory.Config{})
	r := runtime.New(runtime.Config{Store: noSegments{m}})
	defer r.Close()
	w, err := writer.New(writer.Config{
		Cluster: cluster, CG: firstGroup, Agent: agentName(0), Partitions: []format.PartitionRef{{Topic: topic}},
		MaxBatchDelay: time.Nanosecond, CheckpointEvery: every, HintEvery: server.DefaultHintEvery, Stride: stride,
	}, nil)
	if err != nil {
		return nil, err
	}
	a, err := r.Spawn("writer", w)
	if err != nil {
		return nil, err
	}
	prune := func() error {
		if stride == 0 {
			return nil
		}
		_, err := collect.Logs(ctx, m, collect.Options{Cluster: cluster, Stride: stride})
		return err
	}
	var at writer.Status
	for seq := uint64(0); seq < commits || at.Head-at.Checkpoint != every-1; seq++ {
		res, err := a.Call(ctx, writer.Produce{Topic: topic, Producer: format.UUID{0x01, 0x95}, Seq: seq, Records: []format.Record{{Value: []byte("v")}}})
		if err != nil {
			return nil, err
		}
		if got := res.(writer.Result); got.Code != core.Committed {
			return nil, fmt.Errorf("commit %d: %+v", seq+1, got)
		}
		if seq%pruneAfter == pruneAfter-1 {
			if err := prune(); err != nil {
				return nil, err
			}
		}
		if seq >= commits-1 {
			if res, err = a.Call(ctx, writer.Describe{}); err != nil {
				return nil, err
			}
			at = res.(writer.Status)
		}
	}
	r.Close()
	if err := prune(); err != nil {
		return nil, err
	}
	h := &history{objects: m.Snapshot(), head: at.Head}
	if stride != 0 {
		if h.objects[format.ClusterKey()], err = format.EncodeClusterInfo(format.NewClusterInfo(cluster, env.Epoch.UnixMilli(), stride)); err != nil {
			return nil, err
		}
	}
	return h, audit.Complete(h.objects, cluster, producer.Config{}, sim.Topic{Name: topic, Partitions: 1, CGSize: 1})
}

type noSegments struct{ store.Store }

func (s noSegments) Put(ctx context.Context, req store.PutRequest) store.Result {
	if store.KindOf(req.Key) == store.KindSegment {
		return store.Result{Outcome: store.OK, ETag: `"-"`, Size: int64(len(req.Body))}
	}
	return s.Store.Put(ctx, req)
}

// upload writes the history to a store.
func (h *history) upload(ctx context.Context, s store.Store) error {
	keys := make(chan string)
	go func() {
		defer close(keys)
		for key := range h.objects {
			keys <- key
		}
	}()
	return drain(keys, func(key string) error { return h.put(ctx, s, key) })
}

func (h *history) put(ctx context.Context, s store.Store, key string) error {
	if r := s.Put(ctx, store.PutRequest{Key: key, Body: h.objects[key], Cond: store.Unconditional()}); r.Outcome != store.OK {
		return fmt.Errorf("put %s: %v", key, r)
	}
	return nil
}

// restore takes away what an agent has added since the upload.
func (h *history) restore(ctx context.Context, s store.Store) error {
	for _, req := range []store.ListRequest{
		{Prefix: "cg/" + firstGroup + "/log/", StartAfter: format.LogKey(firstGroup, h.head)},
		{Prefix: "cg/" + firstGroup + "/ckpt/"},
	} {
		found := store.ListAll(ctx, s, req)
		if found.Outcome != store.OK {
			return fmt.Errorf("list %s: %v", req.Prefix, found)
		}
		for _, o := range found.Objects {
			if h.objects[o.Key] == nil {
				if err := remove(ctx, s, o.Key); err != nil {
					return err
				}
			}
		}
	}
	hint := format.HintKey(firstGroup)
	if h.objects[hint] == nil {
		return remove(ctx, s, hint)
	}
	return h.put(ctx, s, hint)
}

// insist asks again if no answer comes.
func insist(ctx context.Context, ask func() store.Result) store.Result {
	for wait := 100 * time.Millisecond; ; wait *= 2 {
		r := ask()
		if !r.Outcome.Retryable() || wait > time.Second || sleepUntil(ctx, time.Now().Add(wait)) != nil {
			return r
		}
	}
}

func remove(ctx context.Context, s store.Store, key string) error {
	r := insist(ctx, func() store.Result { return s.Delete(ctx, key) })
	if r.Outcome != store.OK && r.Outcome != store.NotFound {
		return fmt.Errorf("delete %s: %v", key, r)
	}
	return nil
}

// Remove deletes everything in a store, again after late if there was
// anything: a request may still be on its way when the one who sent it is gone.
func Remove(ctx context.Context, s store.Store, late time.Duration) error {
	for {
		n, err := removeAll(ctx, s)
		if n == 0 || err != nil {
			return err
		}
		if err := sleepUntil(ctx, time.Now().Add(late)); err != nil {
			return err
		}
	}
}

func removeAll(ctx context.Context, s store.Store) (int, error) {
	keys, n := make(chan string, store.MaxListKeys), 0
	var listed store.Result
	go func() {
		defer close(keys)
		for req := (store.ListRequest{}); ; {
			listed = insist(ctx, func() store.Result { return s.List(ctx, req) })
			n += len(listed.Objects)
			for _, o := range listed.Objects {
				keys <- o.Key
				req.StartAfter = o.Key
			}
			if listed.Outcome != store.OK || !listed.Truncated {
				return
			}
		}
	}()
	err := drain(keys, func(key string) error { return remove(ctx, s, key) })
	if err == nil && listed.Outcome != store.OK {
		err = fmt.Errorf("list: %v", listed)
	}
	return n, err
}

// drain has 32 workers go through all keys, even after an error.
func drain(keys <-chan string, do func(key string) error) error {
	return each(32, func(int) error {
		var failed error
		for key := range keys {
			if err := do(key); err != nil {
				failed = err
			}
		}
		return failed
	})
}
