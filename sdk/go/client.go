package pipberry

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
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
	// retries stopped before finding out. For a producer that breaks the
	// partition's state: start a new Producer.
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
	// ErrOverLimit means that the token has used up what it is good for, and
	// that waiting for more would take too long. Nothing was written.
	ErrOverLimit = errors.New("pipberry: over the limit of the token")
)

type options struct {
	endpoints      []string
	token          string
	httpClient     connect.HTTPClient
	tls            *tls.Config
	grpc           bool
	attemptTimeout time.Duration
	retryBase      time.Duration
	retryMax       time.Duration
}

type Option func(*options)

// WithEndpoints adds more agents to start from. The client learns about the
// others from the ones it reaches.
func WithEndpoints(urls ...string) Option {
	return func(o *options) { o.endpoints = append(o.endpoints, urls...) }
}

func WithToken(token string) Option { return func(o *options) { o.token = token } }

// WithTLS sets which CAs may vouch for agents at https URLs, and the
// certificate to show them if they want one. The default is to trust the CAs
// of the host and to show none.
func WithTLS(c *tls.Config) Option { return func(o *options) { o.tls = c } }

// WithHTTPClient replaces the client altogether, WithTLS included.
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
	// down is set while the last request got no answer from an agent.
	down atomic.Bool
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

// peersEvery is how often a client in use asks an agent who the others are.
const peersEvery = 30 * time.Second

// Client talks to one or more agents. It is safe for concurrent use.
type Client struct {
	opts options
	// eps are the endpoints the client was given.
	eps []*endpoint

	mu     sync.Mutex
	routes map[partKey]*endpoint
	// learned are the endpoints of agents that others told about, by ID.
	learned map[string]*endpoint
	asked   time.Time
}

// Dial checks that at least one agent answers and learns which agents there
// are and where, for owner routing and for when this one goes away.
func Dial(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	o := options{attemptTimeout: 30 * time.Second, retryBase: 50 * time.Millisecond, retryMax: 2 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	var wanted atomic.Bool
	if o.httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		// A request holds a connection while it waits for its commit. Those
		// closed after it would only be opened again for the next one.
		tr.MaxIdleConns, tr.MaxIdleConnsPerHost = 0, math.MaxInt
		if o.tls != nil {
			tr.TLSClientConfig = o.tls.Clone()
		} else {
			tr.TLSClientConfig = new(tls.Config)
		}
		if t := tr.TLSClientConfig; len(t.Certificates) == 0 && t.GetClientCertificate == nil {
			// An agent refuses only after the handshake, and HTTP/2 may lose why.
			t.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				wanted.Store(true)
				return new(tls.Certificate), nil
			}
		}
		if o.grpc {
			tr.Protocols = new(http.Protocols)
			tr.Protocols.SetHTTP2(true)
			tr.Protocols.SetUnencryptedHTTP2(true)
		}
		o.httpClient = &http.Client{Transport: tr}
	}
	c := &Client{opts: o, routes: map[partKey]*endpoint{}, learned: map[string]*endpoint{}}
	for _, raw := range append([]string{addr}, o.endpoints...) {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("pipberry: %q is not an http or https URL", raw)
		}
		c.eps = append(c.eps, c.endpoint(raw))
	}
	var errs []error
	var up *endpoint
	for _, ep := range c.eps {
		if err := c.identify(ctx, ep); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", ep.url, err))
		} else if up == nil {
			up = ep
		}
	}
	if up == nil {
		if wanted.Load() {
			errs = append(errs, errors.New("certificate required: the client was asked for one and has none"))
		}
		return nil, fmt.Errorf("pipberry: no agent answered: %w", errors.Join(errs...))
	}
	c.asked = time.Now()
	c.askPeers(ctx, up)
	return c, nil
}

func (c *Client) endpoint(url string) *endpoint {
	ep := &endpoint{url: url}
	copts := []connect.ClientOption{connect.WithInterceptors(c.auth(), learn(ep))}
	if c.opts.grpc {
		copts = append(copts, connect.WithGRPC())
	}
	ep.api = pipberryv1connect.NewLogServiceClient(c.opts.httpClient, url, copts...)
	return ep
}

func (c *Client) cluster(ctx context.Context, ep *endpoint) (*pipberryv1.DescribeClusterResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
	defer cancel()
	res, err := ep.api.DescribeCluster(ctx, connect.NewRequest(&pipberryv1.DescribeClusterRequest{}))
	if err != nil {
		return nil, err
	}
	return res.Msg, nil
}

// askPeers learns where the agents are that are up, and forgets the rest. An
// agent that cannot say changes nothing.
func (c *Client) askPeers(ctx context.Context, ep *endpoint) {
	res, err := c.cluster(ctx, ep)
	if err != nil {
		return
	}
	live := map[string]bool{}
	for _, a := range res.Agents {
		if a.State == pipberryv1.AgentState_AGENT_STATE_LIVE && trusted(ep.url, a.Endpoint) {
			live[a.AgentId] = true
			c.meet(a.AgentId, a.Endpoint, ep)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.learned {
		if !live[id] {
			delete(c.learned, id)
		}
	}
}

// meet notes where an agent says another one is.
func (c *Client) meet(agent, url string, from *endpoint) {
	if agent == "" || !trusted(from.url, url) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.learned[agent]; old != nil && old.url == url {
		return
	}
	ep := c.endpoint(url)
	ep.agent.Store(&agent)
	c.learned[agent] = ep
}

// trusted reports whether an endpoint learned from another may get the
// client's token and records: never in the clear if its source is not, and
// never on this host unless its source is.
func trusted(from, to string) bool {
	f, err := url.Parse(from)
	if err != nil {
		return false
	}
	t, err := url.Parse(to)
	if err != nil || t.Host == "" {
		return false
	}
	if t.Scheme != "https" && (t.Scheme != "http" || f.Scheme != "http") {
		return false
	}
	return !loopback(t.Hostname()) || loopback(f.Hostname())
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

func (c *Client) identify(ctx context.Context, ep *endpoint) error {
	ctx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
	defer cancel()
	res, err := ep.api.DescribeAgent(ctx, connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
	if comeBack(err) > 0 {
		return nil // It is there, and has said who it is.
	}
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

// learn records which agent answered, from responses and errors alike, or
// that none did.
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
			if err == nil || !errors.Is(err, context.Canceled) {
				ep.down.Store(id == "")
			}
			if id != "" && id != ep.agentID() {
				ep.agent.Store(&id)
			}
			return res, err
		}
	}
}

// route is where requests about k go now. Being asked is what keeps the
// list of agents fresh.
func (c *Client) route(k partKey) *endpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	ep := c.routes[k]
	if ep == nil {
		ep = c.eps[0]
	}
	if !c.asked.IsZero() && time.Since(c.asked) > peersEvery && !ep.down.Load() {
		c.asked = time.Now()
		go c.askPeers(context.Background(), ep)
	}
	return ep
}

// redirect follows a NOT_OWNER answer to the owner it names: to the endpoint
// the client was given for that agent, else to where the agents say it is.
// If neither works out it tries the next endpoint.
func (c *Client) redirect(ctx context.Context, k partKey, owner, url string, from *endpoint) {
	if owner == "" {
		c.rotate(k, from)
		return
	}
	c.meet(owner, url, from)
	to := c.serving(owner)
	if to == nil || to.down.Load() {
		for _, ep := range c.eps {
			if ep.agentID() != owner {
				_ = c.identify(ctx, ep)
			}
		}
		to = c.serving(owner)
	}
	if to == nil {
		c.rotate(k, from)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.routes[k] = to
}

// serving finds an agent's endpoint, one that answers if there is a choice.
func (c *Client) serving(agent string) *endpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found *endpoint
	for _, ep := range c.all() {
		if ep.agentID() == agent && (found == nil || found.down.Load()) {
			found = ep
		}
	}
	return found
}

// all lists the given endpoints, then the learned ones of agents that do not
// answer at a given one, such as one that came back elsewhere. Holds c.mu.
func (c *Client) all() []*endpoint {
	out := slices.Clone(c.eps)
	for _, id := range slices.Sorted(maps.Keys(c.learned)) {
		ep := c.learned[id]
		if !slices.ContainsFunc(c.eps, func(e *endpoint) bool { return e.agentID() == id && (e.url == ep.url || !e.down.Load()) }) {
			out = append(out, ep)
		}
	}
	return out
}

// rotate moves k off a failing endpoint, unless another caller already did.
func (c *Client) rotate(k partKey, from *endpoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if at := c.routes[k]; at != from && (at != nil || from != c.eps[0]) {
		return
	}
	all := c.all()
	c.routes[k] = all[(slices.Index(all, from)+1)%len(all)]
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
// applied, or was refused before reaching a group. Connect also says canceled
// when the connection broke, so whether the caller gave up is for its context
// to tell.
func retryable(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeCanceled, connect.CodeUnavailable, connect.CodeUnknown, connect.CodeDeadlineExceeded, connect.CodeResourceExhausted, connect.CodeAborted, connect.CodeInternal:
		return true
	default:
		return false
	}
}

// comeBack is how long an agent asks to be spared by a token that is over its
// limit. It is 0 if err is about anything else. Nothing was carried out then.
func comeBack(err error) time.Duration {
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != connect.CodeResourceExhausted {
		return 0
	}
	seconds, _ := strconv.ParseUint(ce.Meta().Get("Retry-After"), 10, 31)
	return time.Duration(seconds) * time.Second
}

// sitOut waits until a token that is over its limit may be used again. It
// reports whether err was about that, and fails if a request would take less
// time than the wait or if ctx ends before it.
func (c *Client) sitOut(ctx context.Context, err error, attempt int) (bool, error) {
	wait := comeBack(err)
	if wait == 0 {
		return false, nil
	}
	if end, ends := ctx.Deadline(); wait > c.opts.attemptTimeout || ends && time.Until(end) < wait {
		return true, adminError(err)
	}
	if !sleep(ctx, wait+c.backoff(attempt)) {
		return true, ctx.Err()
	}
	return true, nil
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
