package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
)

// ForwardedHeader names the agent that passed a produce on to the owner. A
// request that carries it is not passed on again.
const ForwardedHeader = "Pipberry-Forwarded-By"

// forwarder sends produces to the agents that own their groups, over
// connections it keeps.
type forwarder struct {
	self string
	http *http.Client
	// secret is set if clients talk to this agent over TLS. What they send is
	// not passed on in the clear then.
	secret bool

	mu      sync.Mutex
	clients map[string]pipberryv1connect.LogServiceClient
}

func newForwarder(self string, secure *TLS) *forwarder {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	if secure != nil {
		tr.TLSClientConfig = secure.client.Clone()
	}
	return &forwarder{self: self, http: &http.Client{Transport: tr}, secret: secure.serves(), clients: map[string]pipberryv1connect.LogServiceClient{}}
}

// may reports whether f passes requests on to endpoint.
func (f *forwarder) may(endpoint string) bool {
	return f != nil && endpoint != "" && (!f.secret || strings.HasPrefix(endpoint, "https://"))
}

func (f *forwarder) client(endpoint string) pipberryv1connect.LogServiceClient {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.clients[endpoint]
	if !ok {
		c = pipberryv1connect.NewLogServiceClient(f.http, endpoint)
		f.clients[endpoint] = c
	}
	return c
}

// produce passes the owner's answer on. Once the request is on its way
// nothing short of an answer says it was not applied.
func (f *forwarder) produce(ctx context.Context, owner, endpoint string, in *connect.Request[pipberryv1.ProduceRequest]) (*connect.Response[pipberryv1.ProduceResponse], error) {
	req := connect.NewRequest(in.Msg)
	req.Header().Set(ForwardedHeader, f.self)
	for _, name := range []string{"Authorization", "Traceparent", "Tracestate"} {
		if v := in.Header().Get(name); v != "" {
			req.Header().Set(name, v)
		}
	}
	res, err := f.client(endpoint).Produce(ctx, req)
	if err == nil {
		return connect.NewResponse(res.Msg), nil
	}
	said := coded(err)
	later := said.Meta().Get(retryAfter)
	switch code := said.Code(); {
	case code == connect.CodeUnauthenticated || code == connect.CodePermissionDenied:
		return nil, connect.NewError(code, fmt.Errorf("owner %s does not accept this token: %s", owner, said.Message()))
	case code == connect.CodeResourceExhausted && later != "":
		no := connect.NewError(code, fmt.Errorf("owner %s: %s", owner, said.Message()))
		no.Meta().Set(retryAfter, later)
		return nil, no
	default:
		return connect.NewResponse(&pipberryv1.ProduceResponse{Result: ResultOf(core.UnknownResult), Reason: fmt.Sprintf("forwarded to owner %s: %v", owner, err)}), nil
	}
}
