package pipberry

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// serveAt runs an agent on addr until the returned stop is called.
func serveAt(t *testing.T, addr string, s store.Store) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := server.StartAgent(ctx, server.AgentConfig{
		Cluster: "c1", Agent: "agent-r", Store: s, Version: "test",
		Writer: writer.Config{MaxBatchDelay: 2 * time.Millisecond},
		Reader: reader.Config{RefreshInterval: 20 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	var ln net.Listener
	for range 100 {
		if ln, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewHTTPServer(addr, server.NewHandler(a, server.HTTPConfig{}))
	go func() { _ = srv.Serve(ln) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			_ = srv.Close()
			a.Close()
		})
	}
	t.Cleanup(stop)
	return stop
}

// restartUnderLoad sends records while the agent restarts on the same
// address and store. Every acknowledged record must be in the log once, at
// the offset it was acknowledged with.
func restartUnderLoad(t *testing.T, s store.Store, gap time.Duration) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	stop := serveAt(t, addr, s)
	ctx := testCtx(t)
	c, err := Dial(ctx, "http://"+addr, WithAttemptTimeout(3*time.Second), WithRetryBackoff(5*time.Millisecond, 100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	createTopic(t, c, "orders", TopicSpec{Partitions: 3})
	p := c.Producer("orders", ProducerOptions{MaxBatchDelay: 2 * time.Millisecond, RetryTimeout: time.Minute})

	const total = 600
	results := make([]*Result, total)
	var sent atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range total {
			results[i] = p.Send(ctx, Record{Key: fmt.Appendf(nil, "k%d", i%50), Value: fmt.Appendf(nil, "v%d", i)})
			sent.Add(1)
			if i%10 == 9 {
				time.Sleep(time.Millisecond)
			}
		}
	}()
	for sent.Load() < total/3 {
		time.Sleep(time.Millisecond)
	}
	stop()
	time.Sleep(gap)
	serveAt(t, addr, s)
	<-done
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}

	logs := map[uint32]map[uint64]string{}
	for part := range uint32(3) {
		logs[part] = map[uint64]string{}
		cons := c.Consumer("orders", part, StopAtEnd(), Fresh())
		for cons.Next(ctx) {
			r := cons.Record()
			logs[part][r.Offset] = string(r.Value)
		}
		if err := cons.Err(); err != nil {
			t.Fatal(err)
		}
	}
	stored := 0
	for _, l := range logs {
		stored += len(l)
	}
	for i, r := range results {
		off, err := r.Wait(ctx)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if got := logs[r.Partition()][off]; got != fmt.Sprintf("v%d", i) {
			t.Fatalf("record %d acknowledged at %d/%d, which holds %q", i, r.Partition(), off, got)
		}
	}
	if stored != total {
		t.Fatalf("log holds %d records for %d sent: something was written twice or lost", stored, total)
	}
}

func TestProducersRideOutAnAgentRestart(t *testing.T) {
	restartUnderLoad(t, memory.New(memory.Config{}), 10*time.Millisecond)
}
