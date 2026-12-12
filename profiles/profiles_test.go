package profiles

import (
	"slices"
	"strings"
	"testing"
)

func TestEveryBuiltInProfileLoads(t *testing.T) {
	names := Names()
	if !slices.Equal(names, []string{"aws-s3", "cloudflare-r2", "minio"}) {
		t.Fatalf("names %v", names)
	}
	for _, n := range names {
		p, err := Load(n)
		if err != nil || p.Provider != n {
			t.Fatalf("%s: %+v %v", n, p, err)
		}
		byPath, err := Load("./" + n + ".yaml")
		if err != nil || byPath.Provider != p.Provider {
			t.Fatalf("%s by path: %v", n, err)
		}
	}
	if _, err := Load("gcs"); err == nil || !strings.Contains(err.Error(), "minio") {
		t.Fatalf("unknown profile: %v", err)
	}
	if _, err := Load("missing.yaml"); err == nil {
		t.Fatal("loaded a missing file")
	}
}
