// Package bucket fills buckets with real writers for the benchmarks that run
// against a local S3 endpoint.
package bucket

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	rt "github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

const Cluster = "bench"

// Spec is a topic with one commit group per partition. Every append has two
// records and a segment of its own, the most objects a log can have.
type Spec struct {
	Groups, Commits int
	// Value is the size of a record's value.
	Value           int
	CheckpointEvery uint64
	// Stride makes the logs prunable.
	Stride format.Stride
	// Trimmed is how many percent of each partition are below its log start.
	Trimmed int
}

// Fill returns the objects the writers left behind.
func (s Spec) Fill(ctx context.Context) (map[string][]byte, error) {
	m := memory.New(memory.Config{})
	r := rt.New(rt.Config{Store: m, NewEnv: func(string) env.Env { return env.NewSystem() }})
	defer r.Close()
	errs := make([]error, s.Groups)
	var wg sync.WaitGroup
	for g := range s.Groups {
		wg.Go(func() { errs[g] = s.write(ctx, r, uint32(g)) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	r.Close()
	objects := m.Snapshot()
	if s.Stride != 0 {
		raw, err := format.EncodeClusterInfo(format.NewClusterInfo(Cluster, env.Epoch.UnixMilli(), s.Stride))
		if err != nil {
			return nil, err
		}
		objects[format.ClusterKey()] = raw
	}
	return objects, audit.Complete(objects, Cluster, producer.Config{}, sim.Topic{Name: "orders", Partitions: uint32(s.Groups), CGSize: 1})
}

func (s Spec) write(ctx context.Context, r *rt.Runtime, g uint32) error {
	w, err := writer.New(writer.Config{
		Cluster: Cluster, CG: fmt.Sprintf("orders.g%d", g), Agent: "bench-1", Partitions: []format.PartitionRef{{Topic: "orders", Partition: g}},
		MaxBatchDelay: time.Millisecond, CheckpointEvery: s.CheckpointEvery, Stride: s.Stride,
	}, nil)
	if err != nil {
		return err
	}
	a, err := r.Spawn(fmt.Sprintf("writer%d", g), w)
	if err != nil {
		return err
	}
	value := []byte(strings.Repeat("v", s.Value))
	for seq := range s.Commits {
		res, err := a.Call(ctx, writer.Produce{Topic: "orders", Partition: g, Producer: format.UUID{0x01, 0x95, 15: byte(g + 1)}, Seq: uint64(seq), Records: []format.Record{{Value: value}, {Value: value}}})
		if err != nil {
			return err
		}
		if got := res.(writer.Result); got.Code != core.Committed {
			return fmt.Errorf("append %d: %+v", seq, got)
		}
	}
	if s.Trimmed == 0 {
		return nil
	}
	res, err := a.Call(ctx, writer.Trim{Topic: "orders", Partition: g, Before: uint64(2 * s.Commits * s.Trimmed / 100)})
	if err != nil {
		return err
	}
	if got := res.(writer.TrimResult); got.Code != core.OK {
		return fmt.Errorf("trim: %+v", got)
	}
	return nil
}

// Local is a new prefix in the bucket of make minio-up. It refuses endpoints
// that could send a bill.
func Local(endpoint string) (s3.Config, error) {
	if !s3.Local(endpoint) {
		return s3.Config{}, fmt.Errorf("refusing non-local endpoint %q", endpoint)
	}
	return s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-test", PathStyle: true, AccessKey: "pipberry", SecretKey: "pipberry-local-only",
		Prefix: "bench/" + time.Now().UTC().Format("20060102T150405.000000000"),
	}, nil
}

func Upload(ctx context.Context, c s3.Config, objects map[string][]byte) (*s3.Store, error) {
	s, err := s3.New(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := s.EnsureBucket(ctx); err != nil {
		return nil, err
	}
	return s, each(objects, func(key string) error {
		if r := s.Put(ctx, store.PutRequest{Key: key, Body: objects[key], Cond: store.Unconditional()}); r.Outcome != store.OK {
			return fmt.Errorf("put %s: %v", key, r)
		}
		return nil
	})
}

// each calls do with every key, 64 at once, and returns the last error of each.
func each[V any](objects map[string]V, do func(key string) error) error {
	keys := make(chan string)
	errs := make([]error, 64)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			for key := range keys {
				if err := do(key); err != nil {
					errs[i] = err
				}
			}
		})
	}
	for key := range objects {
		keys <- key
	}
	close(keys)
	wg.Wait()
	return errors.Join(errs...)
}

// Remove deletes what a benchmark left under the prefix Local made for it.
func Remove(ctx context.Context, s *s3.Store) error {
	keys, err := List(ctx, s)
	if err != nil {
		return err
	}
	return each(keys, func(key string) error {
		if r := s.Delete(ctx, key); r.Outcome != store.OK {
			return fmt.Errorf("delete %s: %v", key, r)
		}
		return nil
	})
}

// List returns the keys that are there.
func List(ctx context.Context, s store.Store) (map[string]bool, error) {
	keys := map[string]bool{}
	for after := ""; ; {
		r := s.List(ctx, store.ListRequest{StartAfter: after})
		if r.Outcome != store.OK {
			return nil, fmt.Errorf("list: %v", r)
		}
		for _, o := range r.Objects {
			keys[o.Key], after = true, o.Key
		}
		if !r.Truncated {
			return keys, nil
		}
	}
}
