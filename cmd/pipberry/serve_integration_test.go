//go:build integration

package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

func minioEnv(t *testing.T) string {
	endpoint := "http://127.0.0.1:19000"
	if e := os.Getenv("PIPBERRY_S3_ENDPOINT"); e != "" {
		endpoint = e
	}
	t.Setenv("PIPBERRY_S3_ENDPOINT", endpoint)
	t.Setenv("PIPBERRY_S3_ACCESS_KEY", "pipberry")
	t.Setenv("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only")
	return endpoint
}

func TestIntegrationStorageCheckFromConfigOnMinIO(t *testing.T) {
	endpoint := minioEnv(t)
	cfg := writeFile(t, "pipberry.yaml", "storage:\n  endpoint: "+endpoint+"\n  bucket: pipberry-test\n  prefix: it-cli-config\n")
	code, res := checkJSON(t, "--config", cfg)
	if code != 0 || !res.OK || res.Verdict != "compatible" || res.Leftover != 0 {
		t.Fatalf("exit %d %+v", code, res)
	}
}

// server start on MinIO: data written by one agent is served by the next.
func TestIntegrationServerStartOnMinIOAcrossRestarts(t *testing.T) {
	endpoint := minioEnv(t)
	prefix := "it-server/" + time.Now().UTC().Format("20060102T150405.000000000")
	cfg := writeFile(t, "pipberry.yaml", "cluster: it\nstorage:\n  endpoint: "+endpoint+"\n  bucket: pipberry-test\n  prefix: "+prefix+"\nserver:\n  agent_id: it-1\n")
	r := start(t, "server", "start", "--config", cfg, "--listen", "127.0.0.1:0")
	roundTrip(t, r.client(), "")
	if code := r.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, r.stderr.String())
	}
	r = start(t, "server", "start", "--config", cfg, "--listen", "127.0.0.1:0")
	got, err := r.client().Fetch(context.Background(), connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Partition: 1, Mode: pipberryv1.ReadMode_READ_MODE_FRESH}))
	if err != nil || len(got.Msg.Records) != 1 || string(got.Msg.Records[0].Value) != "hi" {
		t.Fatalf("after restart: %+v %v", got, err)
	}
}

func TestIntegrationDevOnMinIO(t *testing.T) {
	minioEnv(t)
	r := start(t, "dev", "--minio", "--listen", "127.0.0.1:0")
	if !strings.Contains(r.stdout.String(), "MinIO at") {
		t.Fatalf("serving %s", r.stdout.String())
	}
	ag, err := r.client().DescribeAgent(context.Background(), connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
	if err != nil || ag.Msg.AgentId != "dev" {
		t.Fatalf("agent %+v %v", ag, err)
	}
}
