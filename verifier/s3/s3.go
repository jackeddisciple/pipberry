// Package s3 reads a bucket through any endpoint that speaks the S3 API. It
// can list and get, and nothing else.
package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/jackeddisciple/pipberry/verifier"
)

type Config struct {
	// Endpoint is empty for AWS itself.
	Endpoint string
	// Region defaults to auto, which MinIO and R2 accept.
	Region string
	Bucket string
	Prefix string
	// PathStyle addresses the bucket in the path, as MinIO needs.
	PathStyle bool
	// AccessKey and SecretKey are empty for the AWS credential chain.
	AccessKey, SecretKey string
	// Connections is how many to keep open.
	Connections int
	// Budget is the most requests to send of each class, 0 for no limit.
	Budget verifier.Requests
}

const (
	requestTimeout = 30 * time.Second
	attempts       = 5
	// maxObject is far above any object Pipberry writes.
	maxObject = 256 << 20
)

// ErrBudget stops an audit before the request that would exceed its budget.
var ErrBudget = errors.New("the request budget is used up")

var errNotRead = errors.New("the verifier only reads")

// Bucket is a verifier.Source.
type Bucket struct {
	api    *s3.Client
	http   *client
	bucket string
	prefix string
}

var _ verifier.Metered = (*Bucket)(nil)

func Open(ctx context.Context, cfg Config) (*Bucket, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("no bucket named")
	}
	if cfg.Region == "" {
		cfg.Region = "auto"
	}
	b := &Bucket{bucket: cfg.Bucket, prefix: strings.Trim(cfg.Prefix, "/")}
	if b.prefix != "" {
		b.prefix += "/"
	}
	opts := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.Region),
		config.WithHTTPClient(awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
			t.MaxIdleConnsPerHost = max(cfg.Connections, verifier.DefaultParallel)
			t.MaxIdleConns = t.MaxIdleConnsPerHost
		})),
		config.WithCredentialsCacheOptions(func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = renewBefore }),
		config.WithRetryer(func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts, o.MaxBackoff, o.RateLimiter = attempts, 2*time.Second, ratelimit.None
			})
		}),
	}
	if cfg.AccessKey != "" || cfg.SecretKey != "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")))
	}
	sdk, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	// Only now, so that credentials may be fetched with a POST, and through the
	// CA that AWS_CA_BUNDLE names.
	b.http = &client{budget: cfg.Budget, inner: sdk.HTTPClient}
	sdk.HTTPClient = b.http
	b.api = s3.NewFromConfig(sdk, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.PathStyle
		o.HTTPSignerV4 = &signer{}
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return b, nil
}

// Requests counts every request sent, retries included.
func (b *Bucket) Requests() verifier.Requests { return b.http.requests() }

func (b *Bucket) Budget() verifier.Requests { return b.http.budget }

func (b *Bucket) List(ctx context.Context, prefix, after string, visit func(verifier.Object) bool) error {
	in := &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket), Prefix: aws.String(b.prefix + prefix), EncodingType: types.EncodingTypeUrl}
	if after != "" {
		in.StartAfter = aws.String(b.prefix + after)
	}
	last := b.prefix + after
	for {
		page, err := b.page(ctx, in)
		if err != nil {
			return b.explain("listing "+b.prefix+prefix, err)
		}
		for _, o := range page.Contents {
			key, err := url.QueryUnescape(aws.ToString(o.Key))
			if err != nil {
				return fmt.Errorf("listing %s: key %q: %w", b.prefix+prefix, aws.ToString(o.Key), err)
			}
			// MinIO lists some objects twice in a row while others are written.
			if key == last {
				continue
			}
			last = key
			if !visit(verifier.Object{Key: strings.TrimPrefix(key, b.prefix), Size: aws.ToInt64(o.Size)}) {
				return nil
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		in.ContinuationToken, in.StartAfter = page.NextContinuationToken, nil
	}
}

func (b *Bucket) page(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return b.api.ListObjectsV2(ctx, in)
}

func (b *Bucket) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	in := &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.prefix + key)}
	switch {
	case size > 0:
		in.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))
	case offset > 0:
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	for attempt := 1; ; attempt++ {
		body, err := b.fetch(ctx, in)
		var api smithy.APIError
		switch {
		case err == nil:
			return body, nil
		case errors.As(err, &api) && api.ErrorCode() == "NoSuchKey":
			return nil, fmt.Errorf("%s: %w", key, verifier.ErrNotFound)
		case errors.As(err, &api) && api.ErrorCode() == "InvalidRange":
			return nil, nil
		case !errors.Is(err, errCut) || attempt == attempts || ctx.Err() != nil:
			return nil, b.explain("reading "+b.prefix+key, err)
		}
	}
}

// errCut marks a body that stopped early, which the SDK does not retry.
var errCut = errors.New("the response was cut off")

func (b *Bucket) fetch(ctx context.Context, in *s3.GetObjectInput) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	out, err := b.api.GetObject(ctx, in)
	if err != nil {
		return nil, err
	}
	defer func() { _ = out.Body.Close() }()
	n := aws.ToInt64(out.ContentLength)
	if n > maxObject {
		return nil, fmt.Errorf("%d bytes are too many for one object", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(out.Body, body); err != nil {
		return nil, fmt.Errorf("%w: %w", errCut, err)
	}
	return body, nil
}

// explain keeps the part of an SDK error that says what to do.
func (b *Bucket) explain(doing string, err error) error {
	if errors.Is(err, ErrBudget) {
		return fmt.Errorf("%s: %w", doing, ErrBudget)
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		return fmt.Errorf("%s in bucket %s: %s: %s", doing, b.bucket, api.ErrorCode(), api.ErrorMessage())
	}
	return fmt.Errorf("%s in bucket %s: %w", doing, b.bucket, err)
}

// client is the only way out of the process. It counts each request before
// sending it, and sends nothing but reads.
type client struct {
	inner  aws.HTTPClient
	budget verifier.Requests

	mu   sync.Mutex
	sent verifier.Requests
}

func (c *client) requests() verifier.Requests {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sent
}

func (c *client) Do(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet {
		return nil, fmt.Errorf("%w: %s refused", errNotRead, req.Method)
	}
	if err := c.count(req.URL.Query().Has("list-type")); err != nil {
		return nil, err
	}
	return c.inner.Do(req)
}

func (c *client) count(list bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, most := &c.sent.ClassB, c.budget.ClassB
	if list {
		n, most = &c.sent.ClassA, c.budget.ClassA
	}
	if most > 0 && *n >= most {
		return ErrBudget
	}
	*n++
	return nil
}

// Local is whether an endpoint is on this machine, where requests are free.
func Local(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return false
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	return host == "localhost" || strings.HasSuffix(host, ".localhost") || ip != nil && ip.IsLoopback()
}
