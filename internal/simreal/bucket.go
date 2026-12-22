package simreal

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

// Bucket is a scratch prefix in a bucket on the local MinIO.
type Bucket struct{ cfg s3.Config }

func NewBucket(ctx context.Context, endpoint, bucket string) (*Bucket, error) {
	if !s3.Local(endpoint) {
		return nil, fmt.Errorf("refusing non-local endpoint %q", endpoint)
	}
	b := &Bucket{s3.Config{
		Endpoint: endpoint, Bucket: bucket, PathStyle: true, Prefix: "simreal/" + strings.ToLower(rand.Text()[:10]),
		AccessKey: "pipberry", SecretKey: "pipberry-local-only",
	}}
	s, err := s3.New(ctx, b.cfg)
	if err != nil {
		return nil, err
	}
	return b, s.EnsureBucket(ctx)
}

// Open gives each run a prefix of its own.
func (b *Bucket) Open(run string) func(context.Context) (store.Store, error) {
	cfg := b.cfg
	cfg.Prefix += "/" + run
	return func(ctx context.Context) (store.Store, error) { return s3.New(ctx, cfg) }
}

// Clean removes everything the runs wrote.
func (b *Bucket) Clean() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	s, err := s3.New(ctx, b.cfg)
	if err != nil {
		return err
	}
	all := store.ListAll(ctx, s, store.ListRequest{})
	if all.Outcome != store.OK {
		return fmt.Errorf("simreal: listing %s to clean up: %v %w", b.cfg.Prefix, all.Outcome, all.Err)
	}
	var wg sync.WaitGroup
	left := make([]error, 8)
	for i := range left {
		wg.Go(func() {
			for j := i; j < len(all.Objects); j += len(left) {
				if r := s.Delete(ctx, all.Objects[j].Key); r.Outcome != store.OK {
					left[i] = fmt.Errorf("simreal: removing %s: %v", all.Objects[j].Key, r.Outcome)
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(left...)
}
