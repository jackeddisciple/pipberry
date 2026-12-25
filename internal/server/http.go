package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

// AgentHeader names the agent that answered, so clients can map owner hints
// to endpoints.
const AgentHeader = "Pipberry-Agent"

const DefaultMaxRequestBytes = 16 << 20

type HTTPConfig struct {
	// Tokens are the accepted bearer tokens. None means no authentication,
	// which suits local development only.
	Tokens          []string
	MaxRequestBytes int
	// ForwardToOwner passes produces for groups of another agent on to it
	// instead of sending the client there.
	ForwardToOwner bool
	// Metrics are served at /metrics next to those of the agent, to who has a
	// token if there are any.
	Metrics []metrics.Source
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
		s.fwd = newForwarder(a.ID())
	}
	path, h := pipberryv1connect.NewLogServiceHandler(s,
		connect.WithInterceptors(agentHeader(a.ID()), bearer(cfg.Tokens)),
		connect.WithReadMaxBytes(cfg.MaxRequestBytes),
	)
	mux.Handle(path, h)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(AgentHeader, a.ID())
		_, _ = w.Write([]byte("ok\n"))
	})
	scrape := metrics.Handler(a.scraped(cfg.Metrics)...)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(cfg.Tokens, r.Header) {
			http.Error(w, needsToken, http.StatusUnauthorized)
			return
		}
		scrape.ServeHTTP(w, r)
	})
	return mux
}

// NewHTTPServer speaks HTTP/1.1 and cleartext HTTP/2, so gRPC clients work
// without TLS on a local network. No write timeout: fetches long poll.
func NewHTTPServer(addr string, h http.Handler) *http.Server {
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{Addr: addr, Handler: h, Protocols: &p, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
}

func agentHeader(id string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			if err != nil {
				var ce *connect.Error
				if !errors.As(err, &ce) {
					ce = connect.NewError(connect.CodeOf(err), err)
				}
				ce.Meta().Set(AgentHeader, id)
				return nil, ce
			}
			res.Header().Set(AgentHeader, id)
			return res, nil
		}
	}
}

// bearer is the authentication stub: static tokens compared in constant time.
func bearer(tokens []string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		if len(tokens) == 0 {
			return next
		}
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if !authorized(tokens, req.Header()) {
				return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(needsToken))
			}
			return next(ctx, req)
		}
	}
}

const needsToken = "a valid bearer token is required"

func authorized(tokens []string, h http.Header) bool {
	got, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	return len(tokens) == 0 || ok && accepted(tokens, got)
}

func accepted(tokens []string, got string) bool {
	match := 0
	for _, t := range tokens {
		match |= subtle.ConstantTimeCompare([]byte(t), []byte(got))
	}
	return match == 1
}
