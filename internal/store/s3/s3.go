package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/jackeddisciple/pipberry/internal/store"
)

type Config struct {
	// Endpoint is the provider URL, such as http://localhost:9000. Empty
	// uses the AWS resolver for Region.
	Endpoint string
	// Region defaults to "auto", which MinIO and R2 accept.
	Region string
	Bucket string
	// Prefix namespaces every key, such as pipberry/cluster-a.
	Prefix string
	// PathStyle addresses buckets in the path, as MinIO needs.
	PathStyle bool
	// AccessKey and SecretKey are static credentials. Empty means the
	// standard AWS credential chain.
	AccessKey, SecretKey string
	// RequestTimeout bounds each call, retries included (default 5s).
	RequestTimeout time.Duration
	// ReadAttempts bounds SDK attempts for GET, HEAD and LIST (default 3).
	// Writes always make exactly one attempt so the caller sees every outcome.
	ReadAttempts int
	// HTTPClient replaces the transport.
	HTTPClient aws.HTTPClient
	// ConnectTo is a host:port to connect to in place of the endpoint's own
	// address, such as a fault proxy. URL, TLS server name and signature
	// still name the endpoint.
	ConnectTo string
	// Meter, if set, counts and caps the requests of all clients sharing it.
	Meter *store.Meter
	// Tally, if set, counts them by kind of object and outcome.
	Tally *store.Tally
}

const (
	DefaultRegion         = "auto"
	DefaultRequestTimeout = 5 * time.Second
	DefaultReadAttempts   = 3
)

// Store implements store.Store over the S3 API.
type Store struct {
	client  *s3.Client
	bucket  string
	prefix  string
	timeout time.Duration
	usage   *store.Counter
}

var _ store.Store = (*Store)(nil)

func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3: bucket is required")
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix != "" {
		if err := store.ValidateKey(prefix); err != nil {
			return nil, fmt.Errorf("s3: prefix: %w", err)
		}
		prefix += "/"
	}
	if cfg.Region == "" {
		cfg.Region = DefaultRegion
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.ReadAttempts <= 0 {
		cfg.ReadAttempts = DefaultReadAttempts
	}
	if cfg.HTTPClient == nil {
		var err error
		if cfg.HTTPClient, err = httpClient(cfg); err != nil {
			return nil, err
		}
	}
	st := &Store{bucket: cfg.Bucket, prefix: prefix, timeout: cfg.RequestTimeout, usage: &store.Counter{}}
	opts := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.Region),
		config.WithHTTPClient(cfg.HTTPClient),
		config.WithCredentialsCacheOptions(func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = renewBefore }),
		config.WithRetryer(func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts = cfg.ReadAttempts
				o.MaxBackoff = time.Second
				o.RateLimiter = ratelimit.None
				o.Retryables = slices.Insert(o.Retryables, 0, retry.IsErrorRetryable(retry.IsErrorRetryableFunc(refusalIsFinal)))
			})
		}),
	}
	if cfg.AccessKey != "" || cfg.SecretKey != "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}
	// Loading put AWS_CA_BUNDLE into the client, and gave it to whoever fetches
	// credentials. Those requests are not the store's.
	sign := &signer{}
	awsCfg.HTTPClient = countingClient{inner: awsCfg.HTTPClient, usage: st.usage, meter: cfg.Meter, tally: cfg.Tally, signer: sign}
	awsCfg.Credentials = supplier{awsCfg.Credentials, cfg.Tally}
	st.client = s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			o.EndpointResolverV2 = ownEndpoint{s3.NewDefaultEndpointResolverV2()}
		}
		o.UsePathStyle = cfg.PathStyle
		o.HTTPSignerV4 = sign
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return st, nil
}

func refusalIsFinal(err error) aws.Ternary {
	if errors.Is(err, store.ErrBudget) {
		return aws.FalseTernary
	}
	return aws.UnknownTernary
}

func httpClient(cfg Config) (aws.HTTPClient, error) {
	c := awshttp.NewBuildableClient()
	if cfg.ConnectTo == "" {
		return c, nil
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("s3: connecting to %s needs an endpoint to stand in for", cfg.ConnectTo)
	}
	host := u.Hostname()
	return c.WithTransportOptions(func(tr *http.Transport) {
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			// Credential requests share this client and go where they mean to.
			if h, _, err := net.SplitHostPort(addr); err == nil && (h == host || strings.HasSuffix(h, "."+host)) {
				addr = cfg.ConnectTo
			}
			return dial(ctx, network, addr)
		}
		// One request per connection at a time, so that cutting one
		// connection loses one reply.
		tr.ForceAttemptHTTP2 = false
	}), nil
}

// Usage counts every HTTP request sent, SDK retries included.
func (s *Store) Usage() store.Usage { return s.usage.Usage() }

// Below is the part of the store with keys that begin with a prefix.
func (s *Store) Below(prefix string) *Store {
	part := *s
	part.prefix += strings.Trim(prefix, "/") + "/"
	return &part
}

// EnsureBucket creates the bucket unless we already own it. It is for local
// development and tests: production buckets are provisioned by their owner.
func (s *Store) EnsureBucket(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(s.bucket)})
	var api smithy.APIError
	if err == nil || errors.As(err, &api) && api.ErrorCode() == "BucketAlreadyOwnedByYou" {
		return nil
	}
	return fmt.Errorf("s3: creating bucket %q: %w", s.bucket, err)
}

// noRetries makes a write a single attempt: if the SDK retried a create
// whose first attempt landed, the 412 would hide the ambiguity from us.
func noRetries(o *s3.Options) { o.Retryer = aws.NopRetryer{} }

func (s *Store) Put(ctx context.Context, req store.PutRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	sum := req.SHA256
	if sum == [32]byte{} {
		sum = sha256.Sum256(req.Body)
	}
	in := &s3.PutObjectInput{
		Bucket:         aws.String(s.bucket),
		Key:            aws.String(s.prefix + req.Key),
		Body:           bytes.NewReader(req.Body),
		ContentLength:  aws.Int64(int64(len(req.Body))),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:])),
	}
	if etag, ok := req.Cond.ETag(); ok {
		in.IfMatch = aws.String(etag)
	} else if req.Cond.IsIfAbsent() {
		in.IfNoneMatch = aws.String("*")
	}
	ctx, cancel := s.call(ctx, purpose{key: req.Key, attempt: req.Attempt})
	defer cancel()
	out, err := s.client.PutObject(ctx, in, noRetries)
	if err != nil {
		return classify(err)
	}
	return store.Result{Outcome: store.OK, Status: 200, ETag: aws.ToString(out.ETag)}
}

func (s *Store) Get(ctx context.Context, req store.GetRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	in := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + req.Key)}
	if req.Range != nil {
		in.Range = aws.String(req.Range.Header())
	}
	ctx, cancel := s.call(ctx, purpose{key: req.Key, attempt: req.Attempt, reserved: req.Reserved})
	defer cancel()
	out, err := s.client.GetObject(ctx, in)
	if err != nil {
		return classify(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		return store.Result{Outcome: store.Ambiguous, Err: fmt.Errorf("s3: reading body: %w", err)}
	}
	if n := out.ContentLength; n != nil && *n != int64(len(body)) {
		return store.Result{Outcome: store.Ambiguous, Err: fmt.Errorf("s3: body has %d bytes, content-length %d", len(body), *n)}
	}
	r := store.Result{Outcome: store.OK, Status: 200, ETag: aws.ToString(out.ETag), Body: body, Size: int64(len(body))}
	if now, ok := middleware.GetServerTime(out.ResultMetadata); ok && out.LastModified != nil {
		// Both are cut to the second.
		r.Age = max(0, now.Sub(*out.LastModified)-time.Second)
	}
	if req.Range == nil {
		return r
	}
	return ranged(r, *req.Range, aws.ToString(out.ContentRange))
}

// ranged checks that the provider honored the range, or applies it locally
// when the provider ignored it and sent the whole object.
func ranged(r store.Result, want store.ByteRange, contentRange string) store.Result {
	if contentRange == "" {
		if want.Off >= r.Size {
			return store.Result{Outcome: store.Fatal, Status: 416, Code: "InvalidRange", Err: errors.New("s3: range starts past the end")}
		}
		r.Body = r.Body[want.Off:min(want.Off+want.Len, r.Size)]
		return r
	}
	first, last, total, ok := parseContentRange(contentRange)
	if !ok || first != want.Off || last < first || last > want.Off+want.Len-1 || last-first+1 != int64(len(r.Body)) || total <= last {
		return store.Result{Outcome: store.Fatal, Code: "RangeMismatch", Err: fmt.Errorf("s3: asked for %s, got content-range %q with %d bytes", want.Header(), contentRange, len(r.Body))}
	}
	r.Status, r.Size = 206, total
	return r
}

func parseContentRange(v string) (first, last, total int64, ok bool) {
	rest, found := strings.CutPrefix(v, "bytes ")
	if !found {
		return 0, 0, 0, false
	}
	span, size, found := strings.Cut(rest, "/")
	if !found {
		return 0, 0, 0, false
	}
	a, b, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, 0, false
	}
	var err1, err2, err3 error
	first, err1 = strconv.ParseInt(a, 10, 64)
	last, err2 = strconv.ParseInt(b, 10, 64)
	total, err3 = strconv.ParseInt(size, 10, 64)
	return first, last, total, err1 == nil && err2 == nil && err3 == nil
}

func (s *Store) Head(ctx context.Context, key string) store.Result {
	if err := store.ValidateKey(key); err != nil {
		return store.Invalid(err)
	}
	ctx, cancel := s.call(ctx, purpose{key: key})
	defer cancel()
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)})
	if err != nil {
		return classify(err)
	}
	return store.Result{Outcome: store.OK, Status: 200, ETag: aws.ToString(out.ETag), Size: aws.ToInt64(out.ContentLength)}
}

// some is nil for nothing, which leaves a parameter out.
func some(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (s *Store) List(ctx context.Context, req store.ListRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	in := &s3.ListObjectsV2Input{
		Bucket:  aws.String(s.bucket),
		Prefix:  some(s.prefix + req.Prefix),
		MaxKeys: aws.Int32(int32(req.Limit())),
	}
	if req.StartAfter != "" {
		in.StartAfter = aws.String(s.prefix + req.StartAfter)
	}
	ctx, cancel := s.call(ctx, purpose{key: req.Prefix})
	defer cancel()
	out, err := s.client.ListObjectsV2(ctx, in)
	if err != nil {
		return classify(err)
	}
	r := store.Result{Outcome: store.OK, Status: 200, Truncated: aws.ToBool(out.IsTruncated)}
	last := req.StartAfter
	for _, o := range out.Contents {
		key, ok := strings.CutPrefix(aws.ToString(o.Key), s.prefix)
		if !ok {
			return store.Result{Outcome: store.Fatal, Code: "ListOutsidePrefix", Err: fmt.Errorf("s3: listed %q outside prefix %q", aws.ToString(o.Key), s.prefix)}
		}
		// MinIO lists some objects twice in a row while others are written.
		if key == last {
			continue
		}
		last = key
		r.Objects = append(r.Objects, store.ObjectInfo{Key: key, Size: aws.ToInt64(o.Size), ETag: aws.ToString(o.ETag)})
	}
	return r
}

func (s *Store) Delete(ctx context.Context, key string) store.Result {
	if err := store.ValidateKey(key); err != nil {
		return store.Invalid(err)
	}
	ctx, cancel := s.call(ctx, purpose{key: key})
	defer cancel()
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)}, noRetries)
	if err != nil {
		if r := classify(err); r.Outcome != store.NotFound {
			return r
		}
	}
	return store.Result{Outcome: store.OK, Status: 204}
}

// classify turns an SDK error into a result. Without an HTTP response the
// request may or may not have been applied, so it is Ambiguous. A 2xx that
// still failed (a garbled body) is Ambiguous too, never OK.
func classify(err error) store.Result {
	if errors.Is(err, store.ErrBudget) {
		return store.Result{Outcome: store.Exhausted, Code: "BudgetExhausted", Err: err}
	}
	var resp interface{ HTTPStatusCode() int }
	if !errors.As(err, &resp) {
		return store.Result{Outcome: store.Ambiguous, Err: err}
	}
	status, code := resp.HTTPStatusCode(), ""
	var api smithy.APIError
	if errors.As(err, &api) {
		code = api.ErrorCode()
	}
	o := store.Classify(status, code)
	if o == store.OK {
		o = store.Ambiguous
	}
	return store.Result{Outcome: o, Status: status, Code: code, Err: err}
}

// countingClient counts each request as it is sent, so SDK retries and
// failed attempts are billed exactly as the provider would bill them.
type countingClient struct {
	inner  aws.HTTPClient
	usage  *store.Counter
	meter  *store.Meter
	tally  *store.Tally
	signer *signer
}

// purpose travels with a request's context to the client that counts it.
type purpose struct {
	key, attempt string
	// reserved reads may spend a meter's reserve.
	reserved bool
}

type purposeKey struct{}

func (s *Store) call(ctx context.Context, p purpose) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, purposeKey{}, p), s.timeout)
}

func (c countingClient) Do(req *http.Request) (*http.Response, error) {
	op := opOf(req)
	p, _ := req.Context().Value(purposeKey{}).(purpose)
	if c.meter != nil {
		if err := c.meter.Take(op, p.reserved); err != nil {
			return nil, err
		}
	}
	c.usage.Add(op)
	x := store.Exchange{Op: op, Kind: store.KindOf(p.key), Key: p.key, Attempt: p.attempt}
	if op == store.OpPut {
		c.tally.AddBytes(op, x.Kind, req.ContentLength)
	}
	began := time.Now()
	res, err := c.inner.Do(req)
	x.Took, x.Err = time.Since(began), err
	if err == nil {
		x.Status, x.ID = res.StatusCode, res.Header.Get("X-Amz-Request-Id")
		if op == store.OpGet && x.Status < 300 {
			c.tally.AddBytes(op, x.Kind, res.ContentLength)
		}
	}
	x.Outcome = store.Classify(x.Status, "")
	// Groups halt over a refusal, but new credentials may come at any time.
	if x.Outcome == store.Fatal && c.signer.outdated(req) {
		_ = res.Body.Close()
		res, err = nil, errOutdated
		x.Outcome, x.Err = store.Ambiguous, err
	}
	c.tally.Saw(x)
	return res, err
}

func opOf(r *http.Request) store.Op {
	switch r.Method {
	case http.MethodGet:
		if q := r.URL.Query(); q.Has("list-type") || q.Has("versions") || q.Has("uploads") {
			return store.OpList
		}
		return store.OpGet
	case http.MethodHead:
		return store.OpHead
	case http.MethodDelete:
		return store.OpDelete
	default:
		return store.OpPut
	}
}

// Local reports whether endpoint is on this machine. Anything else may be a
// paid provider, so tests and tools refuse it without an explicit opt-in.
func Local(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return false
	}
	host := u.Hostname()
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
