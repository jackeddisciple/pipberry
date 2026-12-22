package providerlab

import (
	"cmp"
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

// BucketConfig is a real provider to test.
type BucketConfig struct {
	Provider string
	// S3 names the bucket and the credentials. Its prefix goes in front of
	// every suite's.
	S3 s3.Config
	// Budget caps the requests of the whole run, cleaning up included.
	Budget store.Budget
	// Proxy forwards to the endpoint, if a fault proxy runs.
	Proxy *faultproxy.Proxy
	// Versioned says the bucket keeps versions, so cleaning up means
	// removing each of them.
	Versioned bool
	// AllowSpend lets the verifier at an endpoint that is not local. The
	// caller has already agreed to what the run may cost.
	AllowSpend bool
}

// Bucket is the target for a bucket of an S3 endpoint.
func Bucket(c BucketConfig) Target {
	meter := store.NewMeter(c.Budget)
	at := func(prefix string) s3.Config {
		cfg := c.S3
		cfg.Prefix, cfg.Meter = strings.Trim(c.S3.Prefix+"/"+prefix, "/"), meter
		return cfg
	}
	t := Target{Provider: c.Provider, Endpoint: c.S3.Endpoint, Local: s3.Local(c.S3.Endpoint), Meter: meter}
	if c.Versioned {
		t.Variant = "versioned"
	}
	if c.Proxy != nil {
		t.Faults = c.Proxy
	}
	t.Open = func(ctx context.Context, cc ClientConfig) (Client, error) {
		cfg := at(cc.Prefix)
		// Reads are sent once too: a suite has to see what each one said.
		cfg.RequestTimeout, cfg.ReadAttempts = cmp.Or(cc.Timeout, DefaultTimeout), 1
		if cc.Faulty {
			if c.Proxy == nil {
				return nil, errNoProxy
			}
			cfg.ConnectTo = c.Proxy.Addr
		}
		return s3.New(ctx, cfg)
	}
	t.Audit = func(ctx context.Context, program, prefix string) (*audit.Report, error) {
		left, ok := meter.Left()
		if !ok {
			return nil, store.ErrBudget
		}
		r, err := audit.S3(ctx, program, at(prefix), c.AllowSpend, "--deep", "--max-class-a", strconv.FormatUint(left.ClassA, 10), "--max-class-b", strconv.FormatUint(left.ClassB, 10))
		if err == nil {
			meter.Charge(store.Usage{List: r.Requests.ClassA, Get: r.Requests.ClassB})
		}
		return r, err
	}
	t.Clean = func(ctx context.Context, prefix string) (int, error) {
		s, err := s3.New(ctx, at(prefix))
		if err != nil {
			return 0, err
		}
		if c.Versioned {
			_, err := s.PurgeVersions(ctx)
			return 0, err
		}
		return clean(ctx, s)
	}
	return t
}

// clean deletes everything in s, a page at a time, and returns how much
// would not go.
func clean(ctx context.Context, s store.Store) (int, error) {
	left := 0
	for after := ""; ; {
		page := s.List(ctx, store.ListRequest{StartAfter: after})
		if page.Outcome != store.OK {
			return left, errors.New(page.String())
		}
		keys := make(chan string)
		failed := make(chan int, cleaners)
		for range cleaners {
			go func() {
				n := 0
				for k := range keys {
					if s.Delete(ctx, k).Outcome != store.OK {
						n++
					}
				}
				failed <- n
			}()
		}
		for _, k := range page.Keys() {
			keys <- k
			after = k
		}
		close(keys)
		for range cleaners {
			left += <-failed
		}
		if !page.Truncated {
			return left, nil
		}
	}
}

const cleaners = 16
