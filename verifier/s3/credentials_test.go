package s3

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

// A role is assumed with a POST. It goes to STS, not to the bucket, so it is
// no write, and it takes nothing from the budget. Both are behind a private CA.
func TestAssumingARoleIsNoWrite(t *testing.T) {
	bucket, roles := &server{objects: map[string][]byte{"k": []byte("v")}, page: 2}, 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			roles++
			_, _ = w.Write([]byte(`<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>k</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>2100-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`))
			return
		}
		bucket.ServeHTTP(w, r)
	}))
	defer srv.Close()
	dir := t.TempDir()
	ca, token := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "token")
	for path, body := range map[string][]byte{ca: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), token: []byte("jwt")} {
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for k, v := range map[string]string{
		"AWS_CA_BUNDLE": ca, "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/verifier", "AWS_WEB_IDENTITY_TOKEN_FILE": token, "AWS_ENDPOINT_URL_STS": srv.URL,
		"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_PROFILE": "", "AWS_CONFIG_FILE": os.DevNull, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
	} {
		t.Setenv(k, v)
	}
	b, err := Open(t.Context(), Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "b", PathStyle: true, Budget: verifier.Requests{ClassA: 1, ClassB: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := b.Get(t.Context(), "k", 0, 0); err != nil || string(got) != "v" {
		t.Fatalf("%q %v", got, err)
	}
	if got := b.Requests(); roles != 1 || got != (verifier.Requests{ClassB: 1}) {
		t.Fatalf("%d roles, %+v counted", roles, got)
	}
}
