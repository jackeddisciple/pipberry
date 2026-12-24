package pipberry

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
)

// together answers once so many requests wait for it.
type together struct {
	pipberryv1connect.UnimplementedLogServiceHandler
	n int

	mu      sync.Mutex
	waiting []chan struct{}
}

func (s *together) DescribeAgent(ctx context.Context, _ *connect.Request[pipberryv1.DescribeAgentRequest]) (*connect.Response[pipberryv1.DescribeAgentResponse], error) {
	answer := make(chan struct{})
	s.mu.Lock()
	if s.waiting = append(s.waiting, answer); len(s.waiting) == s.n {
		for _, c := range s.waiting {
			close(c)
		}
		s.waiting = nil
	}
	s.mu.Unlock()
	select {
	case <-answer:
		return connect.NewResponse(&pipberryv1.DescribeAgentResponse{AgentId: "a"}), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Producers that all wait for the same flush send their next batches at once
// too. Connections closed in between would all have to be opened again.
func TestConnectionsAreKeptForTheNextRequests(t *testing.T) {
	const atOnce, rounds = 120, 5
	h := &together{n: 1}
	path, handler := pipberryv1connect.NewLogServiceHandler(h)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	c := dial(t, srv.URL)
	h.mu.Lock()
	h.n = atOnce
	h.mu.Unlock()
	for range rounds {
		var wg sync.WaitGroup
		for range atOnce {
			wg.Go(func() {
				if err := c.identify(testCtx(t), c.eps[0]); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
	if n := opened.Load(); n > atOnce+atOnce/10 {
		t.Fatalf("%d connections for %d requests at once", n, atOnce)
	}
}
