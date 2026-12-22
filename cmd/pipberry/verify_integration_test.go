//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

// Objects an agent wrote are damaged where they are stored, one at a time,
// and pipberry verify names each. Put back, the bucket is clean again.
func TestIntegrationVerifyFindsDamageOnMinIO(t *testing.T) {
	endpoint := minioEnv(t)
	t.Setenv("PIPBERRY_VERIFY", audittest.Program(t))
	prefix := "it-verify/" + time.Now().UTC().Format("20060102T150405.000000000")
	cfg := writeFile(t, "pipberry.yaml", "cluster: it\nstorage:\n  endpoint: "+endpoint+"\n  bucket: pipberry-test\n  prefix: "+prefix+"\nserver:\n  agent_id: it-1\n")
	r := start(t, "server", "start", "--config", cfg, "--listen", "127.0.0.1:0")
	roundTrip(t, r.client(), "")
	if code := r.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, r.stderr.String())
	}
	s, err := s3.New(t.Context(), s3.Config{Endpoint: endpoint, Bucket: "pipberry-test", Prefix: prefix, PathStyle: true, AccessKey: "pipberry", SecretKey: "pipberry-local-only"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	verify := func(what string, want ...string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := run([]string{"verify", "--config", cfg, "--deep", "--json"}, &stdout, &stderr)
		var rep audit.Report
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
			t.Fatalf("%s: exit %d, %v: %s", what, code, err, stderr.String())
		}
		var got []string
		for _, f := range rep.Bad() {
			got = append(got, f.Code)
		}
		slices.Sort(got)
		if got = slices.Compact(got); !slices.Equal(got, want) || (code == 0) != (len(want) == 0) {
			t.Errorf("%s: exit %d with %q, want %q: %v", what, code, got, want, rep.Bad())
		}
		if rep.Requests.ClassA == 0 || rep.Requests.ClassB < rep.Summary.Records+rep.Summary.Segments {
			t.Errorf("%s: counted %+v for %+v", what, rep.Requests, rep.Summary)
		}
	}
	find := func(prefix string) string {
		t.Helper()
		l := store.ListAll(ctx, s, store.ListRequest{Prefix: prefix})
		if l.Outcome != store.OK || len(l.Objects) == 0 {
			t.Fatalf("nothing under %s: %v", prefix, l)
		}
		return l.Objects[0].Key
	}
	put := func(key string, body []byte) {
		t.Helper()
		if r := s.Put(ctx, store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()}); r.Outcome != store.OK {
			t.Fatalf("put %s: %v", key, r)
		}
	}

	verify("untouched")
	segment, record := find("seg/"), "cg/orders.g1/log/00000000000000000002.json"
	for _, d := range []struct {
		what, key string
		change    func([]byte) []byte
		codes     []string
	}{
		{"one bit of a block", segment, func(b []byte) []byte { b[len(b)/2] ^= 1; return b }, []string{"V-10"}},
		{"half a segment", segment, func(b []byte) []byte { return b[:len(b)/2] }, []string{"V-10", "V-11"}},
		{"an edited record", record, func(b []byte) []byte { return bytes.Replace(b, []byte(`"first":0`), []byte(`"first":1`), 1) }, []string{"V-08"}},
		{"half a record", record, func(b []byte) []byte { return b[:len(b)/2] }, []string{"V-22"}},
	} {
		orig := s.Get(ctx, store.GetRequest{Key: d.key})
		if orig.Outcome != store.OK {
			t.Fatalf("%s: %v", d.key, orig)
		}
		put(d.key, d.change(bytes.Clone(orig.Body)))
		verify(d.what, d.codes...)
		put(d.key, orig.Body)
	}
	verify("put back")

	orig := s.Get(ctx, store.GetRequest{Key: segment})
	if r := s.Delete(ctx, segment); r.Outcome != store.OK {
		t.Fatal(r)
	}
	verify("a deleted segment", "V-20")
	put(segment, orig.Body)

	var stdout, stderr bytes.Buffer
	if code := run([]string{"verify", "--config", cfg, "--max-class-b", "2"}, &stdout, &stderr); code != audit.ExitIncomplete || !strings.Contains(stdout.String()+stderr.String(), "budget") {
		t.Errorf("over budget: exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
}
