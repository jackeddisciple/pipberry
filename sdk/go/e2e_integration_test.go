//go:build integration

package pipberry

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func minio(t *testing.T) store.Store {
	t.Helper()
	endpoint := os.Getenv("PIPBERRY_S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:19000"
	}
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	c := s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-test", PathStyle: true,
		Prefix:    "sdk/" + time.Now().UTC().Format("20060102T150405.000000000"),
		AccessKey: "pipberry", SecretKey: "pipberry-local-only",
	}
	s, err := s3.New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureBucket(context.Background()); err != nil {
		t.Fatalf("minio is not reachable, run make minio-up: %v", err)
	}
	t.Cleanup(func() { audittest.Bucket(t, c) })
	return s
}

// The SDK end to end on MinIO: produce, consume, and ride out a restart.
func TestIntegrationSDKOnMinIO(t *testing.T) {
	s := minio(t)
	a := startAgent(t, s, "agent-b")
	c := dial(t, a.url)
	createTopic(t, c, "events", TopicSpec{Partitions: 2})
	p := c.Producer("events", ProducerOptions{})
	var rs []*Result
	for i := range 100 {
		rs = append(rs, p.Send(testCtx(t), Record{Key: []byte{byte(i % 7)}, Value: []byte{byte(i)}}))
	}
	if err := p.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	got := 0
	for part := range uint32(2) {
		cons := c.Consumer("events", part, StopAtEnd())
		for cons.Next(testCtx(t)) {
			got++
		}
		if err := cons.Err(); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range rs {
		if _, err := r.Wait(testCtx(t)); err != nil {
			t.Fatal(err)
		}
	}
	if got != 100 {
		t.Fatalf("consumed %d of 100", got)
	}
}

func TestIntegrationProducersRideOutARestartOnMinIO(t *testing.T) {
	restartUnderLoad(t, minio(t), 200*time.Millisecond, 2)
}
