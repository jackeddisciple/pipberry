//go:build integration

package main

import (
	"context"
	"os"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

// minioBucket makes sure the test bucket is there and returns the endpoint
// and a view of the bucket.
func minioBucket(t *testing.T) (string, *s3.Store) {
	t.Helper()
	endpoint := os.Getenv("PIPBERRY_S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:19000"
	}
	root, err := s3.New(context.Background(), s3.Config{Endpoint: endpoint, Bucket: "pipberry-test", Prefix: "it-cli", PathStyle: true, AccessKey: "pipberry", SecretKey: "pipberry-local-only"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.EnsureBucket(context.Background()); err != nil {
		t.Fatal(err)
	}
	return endpoint, root
}

func TestIntegrationStorageCheckOnMinIO(t *testing.T) {
	t.Setenv("PIPBERRY_S3_ACCESS_KEY", "pipberry")
	t.Setenv("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only")
	endpoint, root := minioBucket(t)
	code, res := checkJSON(t, "--profile", "../../profiles/minio.yaml", "--endpoint", endpoint, "--bucket", "pipberry-test", "--prefix", "it-cli", "--path-style")
	if code != 0 || !res.OK || res.Verdict != "compatible" || res.Leftover != 0 || len(res.Failures) != 0 {
		t.Fatalf("exit %d %+v", code, res)
	}
	skipped := 0
	for _, c := range res.Capabilities {
		skipped += c.Skip
	}
	if skipped != 3 {
		t.Fatalf("%d skipped, want the 3 quorum-loss cases", skipped)
	}
	// The probe sends the same requests to MinIO as to the memory store,
	// cleanup included, so the projection is exact.
	if res.Used != res.Projected {
		t.Fatalf("used %v, projected %v", res.Used, res.Projected)
	}
	if left := store.ListAll(context.Background(), root, store.ListRequest{Prefix: "storage-check/"}); left.Outcome != store.OK || len(left.Objects) != 0 {
		t.Fatalf("check left %d objects: %v", len(left.Objects), left)
	}
	t.Logf("minio: %s, used %v", res.Verdict, res.Used)
}
