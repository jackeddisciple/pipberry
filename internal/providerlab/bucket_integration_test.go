//go:build integration

package providerlab

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func getenv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// minio is a target on the local MinIO, never on anything that could bill.
func minio(t *testing.T, mod func(*BucketConfig)) Target {
	t.Helper()
	endpoint := getenv("PIPBERRY_S3_ENDPOINT", "http://127.0.0.1:19000")
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	c := BucketConfig{Provider: "minio", S3: s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-lab", PathStyle: true, Prefix: "test/" + t.Name() + "/" + time.Now().UTC().Format("20060102T150405.000000000"),
		AccessKey: getenv("PIPBERRY_S3_ACCESS_KEY", "pipberry"), SecretKey: getenv("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only"),
	}}
	upstream, err := faultproxy.UpstreamOf(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if c.Proxy, err = toxiproxy(t).Proxy(context.Background(), "store", upstream); err != nil {
		t.Fatal(err)
	}
	if mod != nil {
		mod(&c)
	}
	s, err := s3.New(context.Background(), c.S3)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureBucket(context.Background()); err != nil {
		t.Fatalf("minio is not reachable, run make minio-up: %v", err)
	}
	if c.Versioned {
		if err := s.EnableVersioning(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	return Bucket(c)
}

func toxiproxy(t *testing.T) *faultproxy.Server {
	t.Helper()
	path, err := faultproxy.Find("")
	if err != nil {
		path, err = faultproxy.Find("../../bin/" + faultproxy.Program)
	}
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := faultproxy.Start(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func integrationParams() Params { return Params{Trials: 60, Writers: 8, Ramp: 200, Seed: 1} }

// passes runs every suite on a real store: each passes or says why it was
// skipped, sends what it projected, and leaves nothing behind.
func passes(t *testing.T, tgt Target, p Params) {
	t.Helper()
	for id, r := range runOn(t, tgt, p) {
		t.Logf("%s %s: %d trials, %v, %v, %dms", id, r.Status, r.Trials, r.Counts, r.Used, r.TookMs)
		switch r.Status {
		case Pass:
			if r.Counts["conflict"]+r.Counts["throttled"]+r.Counts["transient"]+r.Counts["ambiguous"]+r.Counts["unanswered"] == 0 && r.Used != r.Projected {
				t.Errorf("%s used %v, projected %v", id, r.Used, r.Projected)
			}
			if len(r.Messages) > 0 {
				t.Errorf("%s: %q", id, r.Messages)
			}
		case Skipped:
		default:
			t.Errorf("%s: %s %q", id, r.Status, r.Messages)
		}
	}
	s, err := tgt.Open(context.Background(), ClientConfig{Prefix: "lab"})
	if err != nil {
		t.Fatal(err)
	}
	if left := s.List(context.Background(), store.ListRequest{}); left.Outcome != store.OK || len(left.Objects) > 0 {
		t.Errorf("left behind: %v %q", left, left.Keys())
	}
}

func TestIntegrationMinIOPasses(t *testing.T) {
	t.Parallel()
	passes(t, minio(t, nil), integrationParams())
}

func TestIntegrationVersionedBucketPasses(t *testing.T) {
	t.Parallel()
	tgt := minio(t, func(c *BucketConfig) { c.S3.Bucket, c.Versioned = "pipberry-lab-versioned", true })
	passes(t, tgt, integrationParams())
}

// PIPBERRY_CHAOS makes the run longer than a test should take.
func TestIntegrationTheLogSurvivesChaosOnMinIO(t *testing.T) {
	t.Parallel()
	lasts, err := time.ParseDuration(getenv("PIPBERRY_CHAOS", "10s"))
	if err != nil {
		t.Fatal(err)
	}
	tgt := minio(t, nil)
	r := chaos(t, tgt, lasts)
	t.Logf("%v used %v of %v, %dms", r.Counts, r.Used, r.Projected, r.TookMs)
	if r.Status != Pass || r.Counts["acknowledged"] == 0 || len(r.Messages) > 0 {
		t.Fatalf("%s %q", r.Status, r.Messages)
	}
	if r.Used.Put > r.Projected.Put || r.Used.Get > r.Projected.Get || r.Used.List > r.Projected.List {
		t.Errorf("used %v, projected at most %v", r.Used, r.Projected)
	}
}
