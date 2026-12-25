//go:build integration

package roles

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/deploy/policies"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/profiles"
)

// What the profile says that MinIO enforces is what it does.
func TestIntegrationTheProfileOfMinIOIsRightAboutRoles(t *testing.T) {
	endpoint := os.Getenv("PIPBERRY_S3_ENDPOINT")
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	prof, err := profiles.Load("minio")
	if err != nil {
		t.Fatal(err)
	}
	const bucket = "pipberry-roles"
	open := func(access, secret string) *s3.Store {
		s, err := s3.New(t.Context(), s3.Config{Endpoint: endpoint, Bucket: bucket, PathStyle: true, AccessKey: access, SecretKey: secret})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	root := open("pipberry", "pipberry-local-only")
	if err := root.EnsureBucket(t.Context()); err != nil {
		t.Fatal(err)
	}
	run := strings.ReplaceAll(time.Now().UTC().Format("20060102T150405.000000"), ".", "")
	for _, role := range []string{policies.Agent, policies.Collector, policies.Verifier} {
		user, prefix := "rights-"+role+"-"+run, "rights/"+run+"/"+role
		if out, err := exec.Command("bash", "../../scripts/minio-role.sh", role, user, user, bucket, prefix).CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		s := open(user, user)
		found, err := Check(t.Context(), role, "nobody", s, s.Below(prefix))
		if err != nil || len(found) != len(rules[role]) {
			t.Fatalf("%s: %+v %v", role, found, err)
		}
		for _, f := range found {
			if says := f.Claim(prof.Enforced); (says == store.ClaimYes) != f.Held || says == store.ClaimTBD {
				t.Errorf("%s %s: the profile says %v, MinIO %v %s", role, f.Says, says, f.Held, f.Through)
			}
		}
		if left := store.ListAll(t.Context(), root, store.ListRequest{Prefix: "rights/" + run + "/"}); left.Outcome != store.OK || len(left.Keys()) != 0 {
			t.Errorf("%s left %v %v", role, left, left.Keys())
		}
	}
}
