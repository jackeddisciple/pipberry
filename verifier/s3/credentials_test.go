package s3

import (
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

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

// signature is the one a request would have with these credentials.
func signature(t *testing.T, r *http.Request, c aws.Credentials) string {
	t.Helper()
	again := httptest.NewRequest(r.Method, "http://"+r.Host+r.URL.RequestURI(), nil)
	again.ContentLength = r.ContentLength
	_, signed, _ := strings.Cut(r.Header.Get("Authorization"), "SignedHeaders=")
	signed, _, _ = strings.Cut(signed, ",")
	for name := range strings.SplitSeq(signed, ";") {
		if v := r.Header.Values(name); len(v) > 0 {
			again.Header[http.CanonicalHeaderKey(name)] = v
		}
	}
	at, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
	if err != nil {
		t.Error(err)
	}
	if err := v4.NewSigner().SignHTTP(t.Context(), c, again, r.Header.Get("X-Amz-Content-Sha256"), "s3", "auto", at, func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }); err != nil {
		t.Error(err)
	}
	return again.Header.Get("Authorization")
}

// Temporary credentials come out of a file that somebody else renews. Those of
// R2 keep the access key and change the secret.
func TestCredentialsThatAreRenewedInAFile(t *testing.T) {
	bucket := &server{objects: map[string][]byte{"a key": []byte("v")}, page: 2}
	var got aws.Credentials
	secrets := map[string]string{"first": "a", "second": "b", "third": "c"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = aws.Credentials{AccessKeyID: "k", SessionToken: r.Header.Get("X-Amz-Security-Token")}
		got.SecretAccessKey = secrets[got.SessionToken]
		if r.Header.Get("Authorization") != signature(t, r, got) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		bucket.ServeHTTP(w, r)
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
	b, err := Open(t.Context(), Config{Endpoint: srv.URL, Region: "auto", Bucket: "b", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		token string
		left  time.Duration
		want  string
	}{
		{"first", renewBefore - time.Minute, "first"}, {"second", renewBefore + time.Minute, "second"}, {"third", time.Hour, "second"},
	} {
		write(creds, fmt.Sprintf(`{"Version": 1, "AccessKeyId": "k", "SecretAccessKey": %q, "SessionToken": %q, "Expiration": %q}`, secrets[step.token], step.token, time.Now().Add(step.left).UTC().Format(time.RFC3339)))
		if _, err := b.Get(t.Context(), "a key", 0, 0); err != nil || got.SessionToken != step.want {
			t.Fatalf("%s: %v with the token %q, not %q", step.token, err, got.SessionToken, step.want)
		}
	}
}
