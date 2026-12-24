package bench

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Log is what is written to: pipberry, or what it is compared with.
type Log interface {
	// Client is a producer of its own, with one append in flight at a time.
	Client() Client
}

type Client interface {
	// Append returns once the values are committed, or not.
	Append(ctx context.Context, partition uint32, values [][]byte) error
	Close()
}

// appends writes records of random bytes with as many clients as it takes
// to have none wait for another.
type appends struct {
	log            Log
	records, bytes int
	payload        []byte
	// observe, if set, hears of every append that was committed.
	observe func(r request, acked time.Time)

	mu      sync.Mutex
	idle    [][]Client
	clients atomic.Int64
}

const payloadBytes = 4 << 20

func newAppends(log Log, partitions, records, bytes int) *appends {
	a := &appends{log: log, records: records, bytes: bytes, idle: make([][]Client, partitions), payload: make([]byte, payloadBytes+bytes)}
	r := rand.New(rand.NewPCG(1, uint64(bytes)))
	for i := range a.payload {
		a.payload[i] = byte(r.Uint32())
	}
	return a
}

func (a *appends) do(ctx context.Context, r request) error {
	values := make([][]byte, a.records)
	for i := range values {
		at := (r.n*a.records + i) * a.bytes % payloadBytes
		values[i] = a.payload[at : at+a.bytes]
	}
	c := a.take(r.partition)
	if err := c.Append(ctx, uint32(r.partition), values); err != nil {
		// What its last append became is unknown, so it is not used again.
		c.Close()
		return err
	}
	if a.observe != nil {
		a.observe(r, time.Now())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.idle[r.partition] = append(a.idle[r.partition], c)
	return nil
}

// take returns the client that was idle for the shortest time, so that the
// pool stays as small as the load allows.
func (a *appends) take(p int) Client {
	a.mu.Lock()
	defer a.mu.Unlock()
	if n := len(a.idle[p]); n > 0 {
		c := a.idle[p][n-1]
		a.idle[p] = a.idle[p][:n-1]
		return c
	}
	a.clients.Add(1)
	return a.log.Client()
}

// fill makes n appends to every partition, so many of each at once.
func (a *appends) fill(ctx context.Context, n, atOnce int) error {
	partitions := len(a.idle)
	return each(partitions*atOnce, func(worker int) error {
		for i := worker; i < n*partitions; i += partitions * atOnce {
			if err := a.do(ctx, request{n: i, partition: i % partitions}); err != nil {
				return err
			}
		}
		return nil
	})
}

// each runs so many workers and returns one of their errors, if any.
func each(workers int, do func(worker int) error) error {
	var wg sync.WaitGroup
	failed := make(chan error, workers)
	for i := range workers {
		wg.Go(func() {
			if err := do(i); err != nil {
				failed <- err
			}
		})
	}
	wg.Wait()
	close(failed)
	return <-failed
}

func (a *appends) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for p, idle := range a.idle {
		for _, c := range idle {
			c.Close()
		}
		a.idle[p] = nil
	}
}
