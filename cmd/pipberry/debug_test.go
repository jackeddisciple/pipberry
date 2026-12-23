package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// TestDebugRecoverGivesUpOnAStoreThatKeepsFailing: recovery retries a
// failing store for as long as it takes, so the command bounds the wait.
func TestDebugRecoverGivesUpOnAStoreThatKeepsFailing(t *testing.T) {
	rev, err := os.ReadFile("../../testdata/formats/snapshot/topics/orders/rev-0000000001.json")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/topics/orders/rev-0000000001.json") {
			_, _ = w.Write(rev)
			return
		}
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`<Error><Code>SlowDown</Code><Message>slow down</Message></Error>`))
	}))
	defer srv.Close()
	cfg := filepath.Join(t.TempDir(), "pipberry.yaml")
	body := "cluster: c-golden\nstorage:\n  provider: s3\n  endpoint: " + srv.URL + "\n  bucket: b\n  prefix: p\n  path_style: true\n  request_timeout: 1s\n"
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PIPBERRY_S3_ACCESS_KEY", "k")
	t.Setenv("PIPBERRY_S3_SECRET_KEY", "s")
	var stdout, stderr bytes.Buffer
	start := time.Now()
	code := run([]string{"debug", "recover", "orders.g0", "--config", cfg, "--timeout", "2s"}, &stdout, &stderr)
	if took := time.Since(start); code != 1 || took > 20*time.Second || !strings.Contains(stderr.String(), "did not finish within 2s") {
		t.Fatalf("exit %d after %v\nstdout %q\nstderr %q", code, took, stdout.String(), stderr.String())
	}
}

// TestDebugChainReadsASnapshotWithoutAClusterRecord: only recovery needs
// the cluster ID, so a copy of a group's records is enough for the chain.
func TestDebugChainReadsASnapshotWithoutAClusterRecord(t *testing.T) {
	src := "../../testdata/formats/snapshot"
	dir := t.TempDir()
	for _, rel := range []string{"topics/orders/rev-0000000001.json", "cg/orders.g0/log/00000000000000000001.json", "cg/orders.g0/log/00000000000000000002.json"} {
		body, err := os.ReadFile(filepath.Join(src, rel))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, rel)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, rel), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"debug", "chain", "orders.g0", "--dir", dir}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), "head 2, epoch 1, owner agent-a") {
		t.Fatalf("exit %d\nstdout %q\nstderr %q", code, stdout.String(), stderr.String())
	}
	if code := run([]string{"debug", "recover", "orders.g0", "--dir", dir}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "cluster.json") {
		t.Fatalf("recover without a cluster record: exit %d, stderr %q", code, stderr.String())
	}
}

// On a pruned log both commands go on from a checkpoint, and say so.
func TestDebugReadsAPrunedLog(t *testing.T) {
	s := memory.New(memory.Config{})
	a, err := server.StartAgent(t.Context(), server.AgentConfig{Cluster: "c1", Agent: "agent-a", Store: s,
		Catalog: topics.Config{PruneStride: 8}, Writer: writer.Config{MaxBatchDelay: time.Millisecond, CheckpointEvery: 10}})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := a.CreateTopic(t.Context(), topics.Create{Name: "orders", Partitions: 1}); err != nil || r.Outcome != topics.OK {
		t.Fatalf("%+v, %v", r, err)
	}
	for i := range uint64(65) {
		r, err := a.Produce(t.Context(), writer.Produce{Topic: "orders", Producer: format.UUID{1, 6: 0x70, 8: 0x80}, Seq: i, Records: []format.Record{{Value: []byte("v")}}})
		if err != nil || r.Code != core.Committed {
			t.Fatalf("%+v, %v", r, err)
		}
	}
	a.Close()
	coretest.Prune(t, s, "orders.g0", 8, 30)
	dir := t.TempDir()
	if err := audit.WriteDir(dir, s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"debug", "chain", "orders.g0", "--dir", dir}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	if !strings.Contains(stdout.String(), "head 66, epoch 1, owner agent-a") || !strings.Contains(stderr.String(), "record 2 was pruned, going on after checkpoint 30") {
		t.Fatalf("printed %s\n%s", &stdout, &stderr)
	}
	stdout.Reset()
	if code := run([]string{"debug", "recover", "orders.g0", "--dir", dir}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), "next 65, log start 0") {
		t.Fatalf("exit %d: %s%s", code, &stdout, &stderr)
	}
	stderr.Reset()
	if code := run([]string{"debug", "recover", "orders.g0", "--dir", dir, "--from-genesis"}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "record 2 was pruned") {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	if err := os.Remove(filepath.Join(dir, "cg", "orders.g0", "log", "00000000000000000050.json")); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if code := run([]string{"debug", "chain", "orders.g0", "--dir", dir}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "record 50 of orders.g0 is missing although record 56 exists") {
		t.Fatalf("a hole went unseen: %s%s", &stdout, &stderr)
	}
}
