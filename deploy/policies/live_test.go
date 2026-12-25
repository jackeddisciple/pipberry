//go:build integration

package policies

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func open(t *testing.T, access, secret string) *s3.Store {
	t.Helper()
	endpoint := os.Getenv("PIPBERRY_S3_ENDPOINT")
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	s, err := s3.New(t.Context(), s3.Config{Endpoint: endpoint, Bucket: bucket, PathStyle: true, AccessKey: access, SecretKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// MinIO does with each role what the matrix says, which is what the tests
// next door read out of the policies.
func TestIntegrationMinIOHoldsEachRoleToItsPolicy(t *testing.T) {
	root := open(t, "pipberry", "pipberry-local-only")
	if err := root.EnsureBucket(t.Context()); err != nil {
		t.Fatal(err)
	}
	run := time.Now().UTC().Format("20060102T150405.000000000")
	for _, role := range roles {
		t.Run(role, func(t *testing.T) {
			t.Parallel()
			user := role + "-" + run
			if out, err := exec.Command("bash", "../../scripts/minio-role.sh", role, user, user, bucket, prefix+"/"+role).CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			s := open(t, user, user)
			for _, key := range keys() {
				// Each role has a prefix of its own, so that they can run at once.
				at := "role-" + role + "/" + key
				if own, inside := strings.CutPrefix(key, prefix+"/"); inside {
					at = prefix + "/" + role + "/" + own
				}
				for _, a := range acts {
					put := root.Put(t.Context(), store.PutRequest{Key: at, Body: []byte("before"), Cond: store.Unconditional()})
					if put.Outcome != store.OK {
						t.Fatal(put)
					}
					r := do(t.Context(), root, s, a, at, put.ETag)
					got := r.Status != 403
					if want := may("minio", role, a, key); got != want {
						t.Errorf("%s of %s: %v, want allowed %v", a, key, r, want)
					}
					if after := root.Get(t.Context(), store.GetRequest{Key: at}); !got && (after.Outcome != store.OK || string(after.Body) != "before") {
						t.Errorf("%s of %s was refused and still did something: %v", a, key, after)
					}
				}
				if r := root.Delete(t.Context(), at); r.Outcome != store.OK {
					t.Fatal(r)
				}
			}
		})
	}
}

func do(ctx context.Context, root, s *s3.Store, a act, key, etag string) store.Result {
	put := func(cond store.Condition) store.Result {
		return s.Put(ctx, store.PutRequest{Key: key, Body: []byte("after"), Cond: cond})
	}
	switch a {
	case read:
		return s.Get(ctx, store.GetRequest{Key: key})
	case create:
		return put(store.IfAbsent())
	case swap:
		return put(store.IfMatch(etag))
	case overwrite:
		return put(store.Unconditional())
	case remove:
		return s.Delete(ctx, key)
	case list:
		return s.List(ctx, store.ListRequest{Prefix: key[:strings.LastIndex(key, "/")+1]})
	case listAll:
		return s.List(ctx, store.ListRequest{Max: 1})
	case uploads:
		_, _, r := s.ListUploads(ctx, store.UploadMark{})
		return r
	default:
		id, r := root.CreateUpload(ctx, key)
		if r.Outcome != store.OK {
			return r
		}
		defer root.AbortUpload(ctx, key, id)
		return s.AbortUpload(ctx, key, id)
	}
}
