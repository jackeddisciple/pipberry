package server

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/runtime"
)

// AgentHeader names the agent that answered, so clients can map owner hints
// to endpoints.
const AgentHeader = "Pipberry-Agent"

const DefaultMaxRequestBytes = 16 << 20

type HTTPConfig struct {
	Tokens          *Tokens
	MaxRequestBytes int
	// ForwardToOwner passes produces for groups of another agent on to it
	// instead of sending the client there.
	ForwardToOwner bool
	// TLS is how this agent serves and talks to others. Nil is without.
	TLS *TLS
	// Metrics are served at /metrics next to those of the agent.
	Metrics []metrics.Source
	// AllowOrigins are whose pages may call from a browser, see CORS.
	AllowOrigins []string
}

// NewHandler serves the Connect API (Connect, gRPC and gRPC-Web, binary or
// JSON) plus /metrics and an unauthenticated /healthz.
func NewHandler(a *Agent, cfg HTTPConfig) http.Handler {
	if cfg.MaxRequestBytes <= 0 {
		cfg.MaxRequestBytes = DefaultMaxRequestBytes
	}
	mux := http.NewServeMux()
	s := service{a: a}
	if cfg.ForwardToOwner {
		s.fwd = newForwarder(a.ID(), cfg.TLS)
	}
	path, h := pipberryv1connect.NewLogServiceHandler(s,
		connect.WithInterceptors(agentHeader(a.ID()), a.logChanges(), a.keepWithin()),
		connect.WithReadMaxBytes(cfg.MaxRequestBytes),
		connect.WithCompressMinBytes(1024),
	)
	mux.Handle(path, a.guard(cfg.Tokens, h))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(AgentHeader, a.ID())
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", cfg.Tokens.Scrape(a.meters.refuse, a.scraped(cfg.Metrics)...))
	return CORS(cfg.AllowOrigins, mux)
}

func agentHeader(id string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			if err != nil {
				ce := coded(err)
				ce.Meta().Set(AgentHeader, id)
				return nil, ce
			}
			res.Header().Set(AgentHeader, id)
			return res, nil
		}
	}
}

// coded is err as Connect knows it. A caller that ran out of time or hung up is
// told so: that is no error of the agent.
func coded(err error) *connect.Error {
	var ce *connect.Error
	switch {
	case errors.As(err, &ce):
		return ce
	case errors.Is(err, runtime.ErrClosed):
		return connect.NewError(connect.CodeUnavailable, errors.New("agent is shutting down"))
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	default:
		return connect.NewError(connect.CodeUnknown, err)
	}
}
