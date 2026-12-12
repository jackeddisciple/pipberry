//go:build integration

package e2e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

var (
	runID   = time.Now().UTC().Format("20060102T150405.000000000")
	prefix  atomic.Int64
	ensured sync.Once
)

func getenv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// minio returns a store under a fresh prefix. It refuses anything but a
// local endpoint: these tests never touch a paid provider.
func minio(t *testing.T) store.Store {
	t.Helper()
	endpoint := getenv("PIPBERRY_S3_ENDPOINT", "http://127.0.0.1:19000")
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	s, err := s3.New(context.Background(), s3.Config{
		Endpoint:  endpoint,
		Bucket:    "pipberry-test",
		Prefix:    fmt.Sprintf("e2e/%s/%d", runID, prefix.Add(1)),
		PathStyle: true,
		AccessKey: getenv("PIPBERRY_S3_ACCESS_KEY", "pipberry"),
		SecretKey: getenv("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only"),
	})
	if err != nil {
		t.Fatal(err)
	}
	var failed error
	ensured.Do(func() { failed = s.EnsureBucket(context.Background()) })
	if failed != nil {
		t.Fatalf("minio is not reachable, run make minio-up: %v", failed)
	}
	return s
}

func TestIntegrationMinIO(t *testing.T) {
	suite(t, minio, 2)
}
