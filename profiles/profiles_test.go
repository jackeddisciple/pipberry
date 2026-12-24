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

func TestTheEndpointGivesTheProviderAway(t *testing.T) {
	for endpoint, want := range map[string]string{
		"": "aws-s3", "https://s3.eu-west-1.amazonaws.com": "aws-s3", "https://acct.r2.cloudflarestorage.com": "cloudflare-r2", "https://acct.eu.r2.cloudflarestorage.com:443/x": "cloudflare-r2",
		"http://10.1.2.3:9000": "", "https://r2.cloudflarestorage.com.example.com": "", "https://amazonaws.com.evil.example": "",
	} {
		p, ok := At(endpoint)
		if ok != (want != "") || ok && p.Provider != want {
			t.Errorf("%q is taken for %+v", endpoint, p)
		}
	}
}
