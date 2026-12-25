package bench

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// reads takes back what appends wrote before.
type reads struct {
	client *pipberry.Client
	point  *Point
	// Each partition has so many records.
	records uint64
	seed    uint64

	brought atomic.Int64
}

func (b *bed) fetches() *reads {
	return &reads{client: b.client, point: b.point, records: b.records, seed: b.seed}
}

// do makes one fetch, from anywhere in the log or for the last append.
func (r *reads) do(ctx context.Context, at request) error {
	offset := r.records - uint64(r.point.Records)
	if !r.point.AtEnd {
		offset = rand.New(rand.NewPCG(r.seed, uint64(at.n))).Uint64N(r.records)
	}
	c := r.consumer(at.partition, pipberry.FromOffset(offset), pipberry.StopAtEnd())
	once, cancel := context.WithCancel(ctx)
	defer cancel()
	if !c.Next(once) {
		return cmp.Or(c.Err(), errors.New("nothing there"))
	}
	// The rest of the answer is there already, and nothing more is asked for.
	cancel()
	for more := true; more; more = c.Next(once) {
		r.brought.Add(int64(len(c.Record().Value)))
	}
	return nil
}

func (r *reads) consumer(partition int, opts ...pipberry.ConsumerOption) *pipberry.Consumer {
	opts = append(opts, pipberry.MaxBytes(uint32(r.point.FetchBytes)))
	if r.point.Fresh {
		opts = append(opts, pipberry.Fresh())
	}
	return r.client.Consumer(topic, uint32(partition), opts...)
}

// whole reads a partition from its first record to its last.
func (r *reads) whole(ctx context.Context, partition int) error {
	c := r.consumer(partition, pipberry.FromBeginning(), pipberry.StopAtEnd())
	for c.Next(ctx) {
		r.brought.Add(int64(len(c.Record().Value)))
	}
	if c.Err() == nil && c.Offset() != r.records {
		return errors.New("the log ends too early")
	}
	return c.Err()
}

// follow has the point's consumers read what is appended from now on, until
// stop is called.
func (r *reads) follow(ctx context.Context) (stop func() error) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- each(r.point.Consumers*r.point.Partitions, func(i int) error {
			c := r.consumer(i%r.point.Partitions, pipberry.FromEnd())
			for c.Next(ctx) {
				r.brought.Add(int64(len(c.Record().Value)))
			}
			if ctx.Err() != nil {
				return nil
			}
			return c.Err()
		})
	}()
	return func() error { cancel(); return <-done }
}

// readAll has so many readers go through all partitions once, each through
// some of its own.
func readAll(ctx context.Context, readers, partitions int, read func(ctx context.Context, partition int) error) error {
	return each(readers, func(reader int) error {
		for p := reader; p < partitions; p += readers {
			if err := read(ctx, p); err != nil {
				return err
			}
		}
		return nil
	})
}
