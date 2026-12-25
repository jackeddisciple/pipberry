package s3

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// A private CA is named as everywhere on AWS, and assuming a role is neither
// counted nor billed as a write to the store.
func TestPrivateCAsAndRequestsForCredentials(t *testing.T) {
	roles := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			roles++
			_, _ = w.Write([]byte(`<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>k</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>2100-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`))
			return
		}
		w.Header().Set("ETag", `"e"`)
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
		"AWS_CA_BUNDLE": ca, "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/agent", "AWS_WEB_IDENTITY_TOKEN_FILE": token, "AWS_ENDPOINT_URL_STS": srv.URL,
		"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_PROFILE": "", "AWS_CONFIG_FILE": os.DevNull, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
	} {
		t.Setenv(k, v)
	}
	m := store.NewMeter(store.Budget{ClassA: 1, ClassB: 1})
	s, err := New(ctx, Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "b", PathStyle: true, Meter: m})
	if err != nil {
		t.Fatal(err)
	}
	if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != store.OK {
		t.Fatal(r)
	}
	if want := (store.Usage{Put: 1}); roles != 1 || s.Usage() != want || m.Usage() != want {
		t.Fatalf("%d roles, %v counted, %v metered", roles, s.Usage(), m.Usage())
	}
}

// Temporary credentials come out of a file that somebody else renews.
func TestCredentialsThatAreRenewedInAFile(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("X-Amz-Security-Token")
		w.Header().Set("ETag", `"e"`)
	}))
	defer srv.Close()
	dir := t.TempDir()
	conf, creds := filepath.Join(dir, "config"), filepath.Join(dir, "creds.json")
	write := func(path, body string) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(conf, "[default]\ncredential_process = cat "+creds+"\n")
	for k, v := range map[string]string{
		"AWS_CONFIG_FILE": conf, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull, "AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_PROFILE": "", "AWS_WEB_IDENTITY_TOKEN_FILE": "",
	} {
		t.Setenv(k, v)
	}
	s, err := New(ctx, Config{Endpoint: srv.URL, Region: "auto", Bucket: "b", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct{ token, until, want string }{
		{"first", "2001-01-01T00:00:00Z", "first"}, {"second", "2100-01-01T00:00:00Z", "second"}, {"third", "2100-01-01T00:00:00Z", "second"},
	} {
		write(creds, `{"Version": 1, "AccessKeyId": "k", "SecretAccessKey": "s", "SessionToken": "`+step.token+`", "Expiration": "`+step.until+`"}`)
		if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != store.OK || got != step.want {
			t.Fatalf("%s: %v with the token %q, not %q", step.token, r, got, step.want)
		}
	}
}
