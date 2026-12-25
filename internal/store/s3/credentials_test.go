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
	if err := v4.NewSigner().SignHTTP(ctx, c, again, r.Header.Get("X-Amz-Content-Sha256"), "s3", "auto", at, func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }); err != nil {
		t.Error(err)
	}
	return again.Header.Get("Authorization")
}

// renewable has the SDK take its credentials out of a file and returns what
// writes them. As with those of R2, the secret changes and the access key does
// not.
func renewable(t *testing.T) (renew func(token string, left time.Duration), file string) {
	t.Helper()
	dir := t.TempDir()
	conf, file := filepath.Join(dir, "config"), filepath.Join(dir, "creds.json")
	write := func(path, body string) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Error(err)
		}
	}
	write(conf, "[default]\ncredential_process = cat "+file+"\n")
	for k, v := range map[string]string{
		"AWS_CONFIG_FILE": conf, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull, "AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_PROFILE": "", "AWS_WEB_IDENTITY_TOKEN_FILE": "",
	} {
		t.Setenv(k, v)
	}
	return func(token string, left time.Duration) {
		write(file, fmt.Sprintf(`{"Version": 1, "AccessKeyId": "k", "SecretAccessKey": %q, "SessionToken": %q, "Expiration": %q}`, "of "+token, token, time.Now().Add(left).UTC().Format(time.RFC3339)))
	}, file
}

func TestCredentialsThatAreRenewed(t *testing.T) {
	var got aws.Credentials
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = aws.Credentials{AccessKeyID: "k", SessionToken: r.Header.Get("X-Amz-Security-Token")}
		got.SecretAccessKey = "of " + got.SessionToken
		if r.Header.Get("Authorization") != signature(t, r, got) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"e"`)
	}))
	defer srv.Close()
	renew, _ := renewable(t)
	s, err := New(ctx, Config{Endpoint: srv.URL, Region: "auto", Bucket: "b", PathStyle: true})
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
		renew(step.token, step.left)
		if r := s.Put(ctx, store.PutRequest{Key: "a key", Body: []byte("v")}); r.Outcome != store.OK || got.SessionToken != step.want {
			t.Fatalf("%s: %v with the token %q, not %q", step.token, r, got.SessionToken, step.want)
		}
	}
}

// A refusal is the last word, but not if the credentials were at their end. New
// ones may come at any time, so that is as good as no answer.
func TestCredentialsThatRunOut(t *testing.T) {
	refused, meanwhile := map[string]bool{}, func() {}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refused[r.Header.Get("X-Amz-Security-Token")] {
			meanwhile()
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"e"`)
	}))
	defer srv.Close()
	renew, file := renewable(t)
	var last store.Exchange
	tally := &store.Tally{See: func(x store.Exchange) { last = x }}
	open := func() *Store {
		s, err := New(ctx, Config{Endpoint: srv.URL, Region: "auto", Bucket: "b", PathStyle: true, Tally: tally})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	put := func(want store.Outcome, what string) {
		t.Helper()
		if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != want {
			t.Fatalf("%s: %v, not %v", what, r, want)
		}
	}

	renew("first", renewBefore-time.Second)
	put(store.OK, "good for some minutes")
	refused["first"] = true
	put(store.Ambiguous, "at their end")
	if last.Status != http.StatusForbidden || last.Outcome != store.Ambiguous || last.Err == nil || !strings.Contains(last.Err.Error(), "credentials") {
		t.Errorf("shown as %+v", last)
	}
	meanwhile = func() {
		meanwhile = func() {}
		renew("second", time.Hour)
		put(store.OK, "renewed while the refusal was on its way")
	}
	put(store.Ambiguous, "replaced before the refusal came")
	put(store.OK, "renewed")
	refused["second"] = true
	put(store.Fatal, "refused for another reason")

	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	s = open()
	before := tally.Usage()
	put(store.Ambiguous, "none to be had")
	if last.Op.Valid() || last.Key != "k" || last.Err == nil || !strings.Contains(last.Err.Error(), "credentials") || tally.Usage() != before {
		t.Errorf("without credentials: %+v, and %v were sent", last, tally.Usage())
	}
}
