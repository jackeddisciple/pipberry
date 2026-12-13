package pipberry

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
)

// AgentHeader is the response header that names the answering agent.
const AgentHeader = "Pipberry-Agent"

var (
	ErrTopicNotFound = errors.New("pipberry: topic not found")
	ErrTopicExists   = errors.New("pipberry: topic exists with a different configuration")
	ErrInvalid       = errors.New("pipberry: invalid request")
	ErrUnavailable   = errors.New("pipberry: unavailable")
	ErrConflict      = errors.New("pipberry: concurrent change, read and retry")
	// ErrNotOwner: the agent asked does not own the partition. The error
	// names the owner the chain shows.
	ErrNotOwner = errors.New("pipberry: not the owner")
	// ErrUnknownResult means a write may or may not have been committed and
	// retries stopped before finding out. The partition's producer state is
	// broken: start a new Producer.
	ErrUnknownResult = errors.New("pipberry: outcome unknown")
	// ErrSequence means the agent refused the producer's sequence; the
	// partition's producer state is broken. ErrOutOfOrderSequence and
	// ErrUnknownProducer say why, and both match it.
	ErrSequence = errors.New("pipberry: producer sequence refused")
	// ErrOutOfOrderSequence: the agent expected a different sequence.
	ErrOutOfOrderSequence = fmt.Errorf("%w: out of order", ErrSequence)
	// ErrUnknownProducer: the agent has no state for this producer, which
	// happens after 7 days without a write.
	ErrUnknownProducer = fmt.Errorf("%w: unknown producer", ErrSequence)
	ErrClosed          = errors.New("pipberry: producer closed")
	// ErrNotSent means the record never left the producer: an earlier batch
	// to the same partition broke the producer's state first. Sending it
	// again with a new Producer cannot duplicate it.
	ErrNotSent = errors.New("pipberry: not sent, the partition broke earlier")
	// ErrOffsetOutOfRange means a consumer asked for an offset the log does
	// not hold.
	ErrOffsetOutOfRange = errors.New("pipberry: offset out of range")
)

type options struct {
	endpoints      []string
	token          string
	httpClient     connect.HTTPClient
	grpc           bool
	attemptTimeout time.Duration
	retryBase      time.Duration
	retryMax       time.Duration
}

type Option func(*options)

// WithEndpoints adds more agents; NOT_OWNER hints route between them.
func WithEndpoints(urls ...string) Option {
	return func(o *options) { o.endpoints = append(o.endpoints, urls...) }
}

func WithToken(token string) Option { return func(o *options) { o.token = token } }

func WithHTTPClient(c connect.HTTPClient) Option { return func(o *options) { o.httpClient = c } }

// WithGRPC speaks gRPC (HTTP/2, cleartext for http:// URLs) instead of the
// Connect protocol over HTTP/1.1.
func WithGRPC() Option { return func(o *options) { o.grpc = true } }

// WithAttemptTimeout bounds each request; an attempt that times out is
// ambiguous and is retried. Fetches add their long-poll wait to it.
func WithAttemptTimeout(d time.Duration) Option { return func(o *options) { o.attemptTimeout = d } }

// WithRetryBackoff sets the jittered exponential backoff between retries.
func WithRetryBackoff(base, maxDelay time.Duration) Option {
	return func(o *options) { o.retryBase, o.retryMax = base, maxDelay }
}

type endpoint struct {
	url   string
	api   pipberryv1connect.LogServiceClient
	agent atomic.Pointer[string]
}

func (e *endpoint) agentID() string {
	if p := e.agent.Load(); p != nil {
		return *p
	}
	return ""
}

type partKey struct {
	topic     string
	partition uint32
}

// Client talks to one or more agents. It is safe for concurrent use.
type Client struct {
	opts options
	eps  []*endpoint

	mu     sync.Mutex
	routes map[partKey]int
}

// Dial checks that at least one agent answers and learns agent IDs for owner
// routing.
func Dial(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	o := options{attemptTimeout: 30 * time.Second, retryBase: 50 * time.Millisecond, retryMax: 2 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	if o.httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = 64
		if o.grpc {
			tr.Protocols = new(http.Protocols)
			tr.Protocols.SetHTTP2(true)
			tr.Protocols.SetUnencryptedHTTP2(true)
		}
		o.httpClient = &http.Client{Transport: tr}
	}
	c := &Client{opts: o, routes: map[partKey]int{}}
	for _, raw := range append([]string{addr}, o.endpoints...) {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("pipberry: %q is not an http or https URL", raw)
		}
		ep := &endpoint{url: raw}
		copts := []connect.ClientOption{connect.WithInterceptors(c.auth(), learn(ep))}
		if o.grpc {
			copts = append(copts, connect.WithGRPC())
		}
		ep.api = pipberryv1connect.NewLogServiceClient(o.httpClient, raw, copts...)
		c.eps = append(c.eps, ep)
	}
	var errs []error
	for _, ep := range c.eps {
		if err := c.identify(ctx, ep); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", ep.url, err))
		}
	}
	if len(errs) == len(c.eps) {
		return nil, fmt.Errorf("pipberry: no agent answered: %w", errors.Join(errs...))
	}
	return c, nil
}

func (c *Client) identify(ctx context.Context, ep *endpoint) error {
	ctx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
	defer cancel()
	res, err := ep.api.DescribeAgent(ctx, connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
	if err != nil {
		return err
	}
	id := res.Msg.AgentId
	ep.agent.Store(&id)
	return nil
}

func (c *Client) auth() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if c.opts.token != "" {
				req.Header().Set("Authorization", "Bearer "+c.opts.token)
			}
			return next(ctx, req)
		}
	}
}

// learn records which agent answered, from responses and errors alike.
func learn(ep *endpoint) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			id := ""
			var ce *connect.Error
			switch {
			case err == nil:
				id = res.Header().Get(AgentHeader)
			case errors.As(err, &ce):
				id = ce.Meta().Get(AgentHeader)
			}
			if id != "" && id != ep.agentID() {
				ep.agent.Store(&id)
			}
			return res, err
		}
	}
}

func (c *Client) route(k partKey) *endpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.eps[c.routes[k]]
}

// redirect follows a NOT_OWNER hint to the endpoint serving that agent, or
// tries the next endpoint when no known endpoint is the owner.
func (c *Client) redirect(ctx context.Context, k partKey, hint string, from *endpoint) {
	if hint != "" && c.routeTo(k, hint) {
		return
	}
	if hint != "" {
		for _, ep := range c.eps {
			if ep.agentID() == "" || ep.agentID() != hint {
				_ = c.identify(ctx, ep)
			}
		}
		if c.routeTo(k, hint) {
			return
		}
	}
	c.rotate(k, from)
}

func (c *Client) routeTo(k partKey, agent string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, ep := range c.eps {
		if ep.agentID() == agent {
			c.routes[k] = i
			return true
		}
	}
	return false
}

// rotate moves k off a failing endpoint, unless another caller already did.
func (c *Client) rotate(k partKey, from *endpoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.eps[c.routes[k]] == from {
		c.routes[k] = (c.routes[k] + 1) % len(c.eps)
	}
}

func (c *Client) backoff(attempt int) time.Duration {
	d := c.opts.retryBase << min(attempt, 16)
	if d <= 0 || d > c.opts.retryMax {
		d = c.opts.retryMax
	}
	return d/2 + rand.N(d/2+1)
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// retryable is any error after which the request may or may not have been
// applied, or was refused before reaching a group.
func retryable(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable, connect.CodeUnknown, connect.CodeDeadlineExceeded, connect.CodeResourceExhausted, connect.CodeAborted, connect.CodeInternal:
		return true
	default:
		return false
	}
}

// NewProducerID returns a UUIDv7: 48 bits of Unix milliseconds, version and
// variant bits, the rest random.
func NewProducerID() [16]byte {
	var id [16]byte
	_, _ = crand.Read(id[6:])
	ms := uint64(time.Now().UnixMilli())
	for i := range 6 {
		id[i] = byte(ms >> (40 - 8*i))
	}
	id[6] = 0x70 | id[6]&0x0f
	id[8] = 0x80 | id[8]&0x3f
	return id
}
