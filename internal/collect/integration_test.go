//go:build integration

package collect

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

// A collector whose keys MinIO lets read and delete, but not write, takes
// what an owner trimmed and what crashes left behind.
func TestIntegrationACollectorWithItsOwnKeys(t *testing.T) {
	const bucket = "pipberry-test"
	run := time.Now().UTC().Format("20060102T150405.000000000")
	prefix := "collect/" + run
	open := func(access, secret string) *s3.Store {
		endpoint := os.Getenv("PIPBERRY_S3_ENDPOINT")
		if !s3.Local(endpoint) {
			t.Fatalf("refusing non-local endpoint %q", endpoint)
		}
		s, err := s3.New(t.Context(), s3.Config{Endpoint: endpoint, Bucket: bucket, Prefix: prefix, PathStyle: true, AccessKey: access, SecretKey: secret})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	root := open("pipberry", "pipberry-local-only")
	if err := root.EnsureBucket(t.Context()); err != nil {
		t.Fatal(err)
	}
	stores := map[string]*s3.Store{}
	for _, role := range []string{"agent", "collector"} {
		user := role + "-go-" + run
		if out, err := exec.Command("bash", "../../scripts/minio-role.sh", role, user, user, bucket, prefix).CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		stores[role] = open(user, user)
	}

	rt := runtime.New(runtime.Config{Store: store.Protect(stores["agent"], store.RoleAgent)})
	defer rt.Close()
	p0 := format.PartitionRef{Topic: "orders"}
	w, err := writer.New(writer.Config{Cluster: "c1", CG: "orders.g0", Agent: "agent-a", Partitions: []format.PartitionRef{p0}, MaxBatchDelay: time.Millisecond, CheckpointEvery: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := rt.Spawn("w", w)
	if err != nil {
		t.Fatal(err)
	}
	call := func(body any) any {
		t.Helper()
		r, err := actor.Call(t.Context(), body)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for i := range uint64(12) {
		if r := call(writer.Produce{Topic: "orders", Producer: format.UUID{1, 6: 0x70, 8: 0x80}, Seq: i, Records: []format.Record{{Value: fmt.Appendf(nil, "v%d", i)}}}).(writer.Result); r.Code != core.Committed {
			t.Fatalf("append: %+v", r)
		}
	}
	if r := call(writer.Trim{Topic: "orders", Before: 5}).(writer.TrimResult); r.Code != core.OK {
		t.Fatalf("trim: %+v", r)
	}
	orphan := func(n byte, gen uint64) string {
		ms := time.Now().UnixMilli()
		body, _, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: 1, CreatedMs: ms, WriterAgent: "agent-b", Intents: []format.Intent{{CG: "orders.g0", Gen: gen}}},
			[]format.Block{{Topic: "orders", Producer: format.UUID{2, 6: 0x70, 8: 0x80}, Records: []format.Record{{Value: []byte("lost")}}}})
		if err != nil {
			t.Fatal(err)
		}
		key := format.SegmentKey(ms, "agent-b", 1, format.NewULID(uint64(ms), [10]byte{n}))
		if r := stores["agent"].Put(t.Context(), store.PutRequest{Key: key, Body: body}); r.Outcome != store.OK {
			t.Fatal(r)
		}
		return key
	}
	gone, kept := orphan(1, 7), orphan(2, 99)

	if r := stores["collector"].Put(t.Context(), store.PutRequest{Key: "seg/x"}); r.Outcome != store.Fatal || r.Status != 403 {
		t.Fatalf("the collector's keys can write: %v", r)
	}
	if r := stores["agent"].Delete(t.Context(), gone); r.Outcome != store.Fatal || r.Status != 403 {
		t.Fatalf("the agent's keys can delete: %v", r)
	}
	if r := stores["collector"].Delete(t.Context(), format.TopicRevisionKey("orders", 1)); r.Outcome != store.Fatal || r.Status != 403 {
		t.Fatalf("the collector's keys can delete a topic: %v", r)
	}

	var told []gc.Verdict
	rep, err := Segments(t.Context(), stores["collector"], Options{Cluster: "c1", OnVerdict: func(v gc.Verdict) { told = append(told, v) }})
	if err != nil || rep.Code != core.OK || rep.Trimmed.Segments != 5 || rep.Orphans.Segments != 1 || rep.Open.Segments != 1 || rep.Live.Segments != 7 || rep.Deleted != 6 {
		t.Fatalf("%+v, %v", rep, err)
	}
	if len(told) != 7 {
		t.Fatalf("told of %v", told)
	}
	all := store.ListAll(t.Context(), root, store.ListRequest{Prefix: "seg/"}).Keys()
	if len(all) != 8 || slices.Contains(all, gone) || !slices.Contains(all, kept) {
		t.Fatalf("left %s", strings.Join(all, "\n"))
	}
	if u := AbortUploads(t.Context(), stores["collector"], time.Now(), false, nil); u != (UploadReport{}) {
		t.Fatalf("uploads: %+v", u)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Segments(ctx, stores["collector"], Options{Cluster: "c1"}); err == nil {
		t.Fatal("a run nobody waits for went on")
	}
}
