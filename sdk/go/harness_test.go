package pipberry

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func testCtx(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func h2cServer(t testing.TB, h http.Handler) *httptest.Server {
	srv := httptest.NewUnstartedServer(h)
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

type agent struct {
	*server.Agent
	url   string
	store store.Store
	srv   *httptest.Server
}

func accept(t testing.TB, tokens ...string) *server.Tokens {
	t.Helper()
	out, err := server.ReadTokens("", tokens, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func startAgent(t testing.TB, s store.Store, id string, tokens ...string) *agent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := server.StartAgent(ctx, server.AgentConfig{
		Cluster: "c1", Agent: id, Store: s, Version: "test",
		Writer: writer.Config{MaxBatchDelay: 2 * time.Millisecond},
		Reader: reader.Config{RefreshInterval: 20 * time.Millisecond}, RetentionInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	srv := h2cServer(t, server.NewHandler(a, server.HTTPConfig{Tokens: accept(t, tokens...)}))
	return &agent{Agent: a, url: srv.URL, store: s, srv: srv}
}

func newAgent(t testing.TB) *agent { return startAgent(t, memory.New(memory.Config{}), "agent-b") }

func dial(t testing.TB, addr string, opts ...Option) *Client {
	t.Helper()
	opts = append([]Option{WithRetryBackoff(time.Millisecond, 10*time.Millisecond)}, opts...)
	c, err := Dial(testCtx(t), addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func createTopic(t testing.TB, c *Client, name string, spec TopicSpec) {
	t.Helper()
	if _, _, err := c.CreateTopic(testCtx(t), name, spec); err != nil {
		t.Fatal(err)
	}
}

// front forwards to a real agent and lets a test rewrite Produce calls.
type front struct {
	pipberryv1connect.UnimplementedLogServiceHandler
	back pipberryv1connect.LogServiceClient
	url  string

	mu       sync.Mutex
	produce  func(n int, req *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error)
	requests []*pipberryv1.ProduceRequest
}

func newFront(t testing.TB, backURL, id string) *front {
	f := &front{back: pipberryv1connect.NewLogServiceClient(http.DefaultClient, backURL)}
	stamp := connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			if err != nil {
				var ce *connect.Error
				if errors.As(err, &ce) {
					ce.Meta().Set(AgentHeader, id)
				}
				return nil, err
			}
			res.Header().Set(AgentHeader, id)
			return res, nil
		}
	})
	path, h := pipberryv1connect.NewLogServiceHandler(f, connect.WithInterceptors(stamp))
	mux := http.NewServeMux()
	mux.Handle(path, h)
	f.url = h2cServer(t, mux).URL
	return f
}

func (f *front) setProduce(fn func(n int, req *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.produce = fn
}

func (f *front) seen() []*pipberryv1.ProduceRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*pipberryv1.ProduceRequest(nil), f.requests...)
}

func (f *front) Produce(ctx context.Context, req *connect.Request[pipberryv1.ProduceRequest]) (*connect.Response[pipberryv1.ProduceResponse], error) {
	f.mu.Lock()
	n := len(f.requests)
	f.requests = append(f.requests, req.Msg)
	hook := f.produce
	f.mu.Unlock()
	forward := func() (*pipberryv1.ProduceResponse, error) {
		res, err := f.back.Produce(ctx, connect.NewRequest(req.Msg))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	var msg *pipberryv1.ProduceResponse
	var err error
	if hook != nil {
		msg, err = hook(n, req.Msg, forward)
	} else {
		msg, err = forward()
	}
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(msg), nil
}

func (f *front) Fetch(ctx context.Context, req *connect.Request[pipberryv1.FetchRequest]) (*connect.Response[pipberryv1.FetchResponse], error) {
	return f.back.Fetch(ctx, connect.NewRequest(req.Msg))
}

func (f *front) DescribeTopic(ctx context.Context, req *connect.Request[pipberryv1.DescribeTopicRequest]) (*connect.Response[pipberryv1.DescribeTopicResponse], error) {
	return f.back.DescribeTopic(ctx, connect.NewRequest(req.Msg))
}

func (f *front) CreateTopic(ctx context.Context, req *connect.Request[pipberryv1.CreateTopicRequest]) (*connect.Response[pipberryv1.CreateTopicResponse], error) {
	return f.back.CreateTopic(ctx, connect.NewRequest(req.Msg))
}

func (f *front) DescribeAgent(context.Context, *connect.Request[pipberryv1.DescribeAgentRequest]) (*connect.Response[pipberryv1.DescribeAgentResponse], error) {
	return connect.NewResponse(&pipberryv1.DescribeAgentResponse{AgentId: "front", Cluster: "c1", Mode: server.Mode}), nil
}

// fetchAll reads a partition from the agent directly, bypassing the SDK.
func fetchAll(t testing.TB, url, topic string, partition uint32) []*pipberryv1.FetchedRecord {
	t.Helper()
	c := pipberryv1connect.NewLogServiceClient(http.DefaultClient, url)
	var out []*pipberryv1.FetchedRecord
	for {
		res, err := c.Fetch(testCtx(t), connect.NewRequest(&pipberryv1.FetchRequest{Topic: topic, Partition: partition, Offset: uint64(len(out)), Mode: pipberryv1.ReadMode_READ_MODE_FRESH}))
		if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_OK {
			t.Fatalf("fetch: %+v %v", res, err)
		}
		out = append(out, res.Msg.Records...)
		if uint64(len(out)) >= res.Msg.HighWatermark {
			return out
		}
	}
}
