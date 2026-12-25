package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Store is an object store as Pipberry uses it. Keys are relative to the
// adapter's configured prefix. Every call returns a Result with a valid
// Outcome; errors never escape unclassified.
type Store interface {
	Put(ctx context.Context, req PutRequest) Result
	Get(ctx context.Context, req GetRequest) Result
	Head(ctx context.Context, key string) Result
	List(ctx context.Context, req ListRequest) Result
	Delete(ctx context.Context, key string) Result
}

type PutRequest struct {
	Key  string
	Body []byte
	Cond Condition
	// SHA256 of Body, sent as x-amz-checksum-sha256 so the store rejects
	// damaged bytes. Zero means the adapter computes it.
	SHA256 [32]byte
	// Attempt names the commit the request is for, if any. It goes no further
	// than an Exchange.
	Attempt string
}

func (p PutRequest) Validate() error {
	if err := ValidateKey(p.Key); err != nil {
		return err
	}
	return p.Cond.Validate()
}

type GetRequest struct {
	Key   string
	Range *ByteRange
	// Reserved marks a read that decides a write already sent: a budget
	// lets it spend the reserve the rest may not.
	Reserved bool
	Attempt  string
}

func (g GetRequest) Validate() error {
	if err := ValidateKey(g.Key); err != nil {
		return err
	}
	if g.Range != nil {
		return g.Range.Validate()
	}
	return nil
}

// MaxListKeys is the most keys one List call returns, as in ListObjectsV2.
const MaxListKeys = 1000

// ListRequest asks for keys under Prefix that sort strictly after StartAfter.
type ListRequest struct {
	Prefix     string
	StartAfter string
	Max        int
}

func (l ListRequest) Limit() int {
	if l.Max <= 0 || l.Max > MaxListKeys {
		return MaxListKeys
	}
	return l.Max
}

func (l ListRequest) Validate() error {
	if l.Max < 0 {
		return fmt.Errorf("store: negative list max %d", l.Max)
	}
	if err := ValidatePrefix(l.Prefix); err != nil {
		return err
	}
	return ValidatePrefix(l.StartAfter)
}

type ObjectInfo struct {
	Key  string
	Size int64
	ETag string
}

// Result is the answer to any store call.
type Result struct {
	Outcome Outcome
	ETag    string
	// Body is the object, or the requested range of it.
	Body []byte
	// Size is the full object size for Get and Head.
	Size int64
	// Age is how long ago the store at least says the object of a Get was
	// written, on its own clock. Zero if it does not say, or too recently.
	Age time.Duration
	// Objects are a List page in key order; Truncated says more follow.
	Objects   []ObjectInfo
	Truncated bool
	// Status and Code are the HTTP status and provider error code, when the
	// store answered with one. Err carries detail for logs only: decisions
	// are made on Outcome, never on Err.
	Status int
	Code   string
	Err    error
}

// Invalid is the result for a request rejected before it was sent.
func Invalid(err error) Result {
	return Result{Outcome: Fatal, Code: "InvalidRequest", Err: err}
}

func (r Result) Keys() []string {
	keys := make([]string, len(r.Objects))
	for i, o := range r.Objects {
		keys[i] = o.Key
	}
	return keys
}

func (r Result) String() string {
	var b strings.Builder
	b.WriteString(r.Outcome.String())
	if r.Outcome == OK {
		fmt.Fprintf(&b, " etag=%s size=%d", r.ETag, r.Size)
		return b.String()
	}
	if r.Status != 0 {
		fmt.Fprintf(&b, " status=%d", r.Status)
	}
	if r.Code != "" {
		fmt.Fprintf(&b, " code=%s", r.Code)
	}
	if r.Err != nil {
		fmt.Fprintf(&b, ": %v", r.Err)
	}
	return b.String()
}

// ListAll pages through every key under req.Prefix after req.StartAfter,
// req.Max keys per call. It refuses pages that are out of order or make no
// progress, since callers walk the chain by key order.
func ListAll(ctx context.Context, s Store, req ListRequest) Result {
	if err := req.Validate(); err != nil {
		return Invalid(err)
	}
	var all []ObjectInfo
	for {
		r := s.List(ctx, req)
		if r.Outcome != OK {
			return r
		}
		for _, o := range r.Objects {
			if o.Key <= req.StartAfter {
				return Result{Outcome: Fatal, Code: "ListOutOfOrder", Err: fmt.Errorf("store: list returned %q after %q", o.Key, req.StartAfter)}
			}
			req.StartAfter = o.Key
			all = append(all, o)
		}
		if !r.Truncated {
			r.Objects = all
			return r
		}
		if len(r.Objects) == 0 {
			return Result{Outcome: Fatal, Code: "ListNoProgress", Err: errors.New("store: truncated list page with no keys")}
		}
	}
}
