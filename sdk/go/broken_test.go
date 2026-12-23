package pipberry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path"
	"sync"
	"syscall"
	"testing"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// breaking loses the connection under the first request to each RPC, as an
// agent that dies while it is being written to does.
type breaking struct {
	http.RoundTripper
	mu   sync.Mutex
	with error
	hit  map[string]int
}

func (b *breaking) RoundTrip(req *http.Request) (*http.Response, error) {
	rpc := path.Base(req.URL.Path)
	b.mu.Lock()
	b.hit[rpc]++
	first := b.hit[rpc] == 1
	b.mu.Unlock()
	if first {
		return nil, &net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", b.with)}
	}
	return b.RoundTripper.RoundTrip(req)
}

func TestABrokenConnectionIsNotTheCallerGivingUp(t *testing.T) {
	for _, with := range []error{syscall.EPIPE, syscall.ECONNRESET} {
		t.Run(with.Error(), func(t *testing.T) {
			a := startAgent(t, memory.New(memory.Config{}), "agent-a")
			var protocols http.Protocols
			protocols.SetUnencryptedHTTP2(true)
			b := &breaking{RoundTripper: &http.Transport{Protocols: &protocols}, with: with, hit: map[string]int{"DescribeAgent": 1}}
			c := dial(t, a.url, WithHTTPClient(&http.Client{Transport: b}))
			createTopic(t, c, "orders", TopicSpec{Partitions: 1})
			fill(t, c, 10)
			cons := c.Consumer("orders", 0, Group("billing", "m1"))
			read(t, cons, 4)
			if err := cons.Commit(testCtx(t)); err != nil {
				t.Fatal(err)
			}
			if got, _, err := c.FetchOffset(testCtx(t), "billing", "orders", 0); err != nil || got.Offset != 4 || got.Generation != 1 {
				t.Fatalf("%+v %v", got, err)
			}
			for _, rpc := range []string{"CreateTopic", "Produce", "Fetch", "CommitOffset", "FetchOffset"} {
				if b.hit[rpc] < 2 {
					t.Errorf("%s was sent %d times", rpc, b.hit[rpc])
				}
			}
		})
	}
}

func TestACallerThatGivesUpIsLeftAlone(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()
	if _, _, err := c.CreateTopic(ctx, "more", TopicSpec{Partitions: 1}); !errors.Is(err, context.Canceled) {
		t.Errorf("create: %v", err)
	}
	if _, err := c.CommitOffset(ctx, OffsetCommit{Group: "billing", Topic: "orders", Offset: 0, Member: "m1"}); !errors.Is(err, context.Canceled) && connect.CodeOf(err) != connect.CodeCanceled {
		t.Errorf("commit: %v", err)
	}
	cons := c.Consumer("orders", 0)
	if cons.Next(ctx) || !errors.Is(cons.Err(), context.Canceled) {
		t.Errorf("fetch: %v", cons.Err())
	}
}
