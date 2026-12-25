package roles

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/deploy/policies"
)

const account = "https://acc0unt.eu.r2.cloudflarestorage.com"

func TestTemporaryCredentialsForR2(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 999, time.UTC)
	for role, never := range map[string][]string{
		policies.Agent:     {"DeleteObject", "DeleteObjects", "AbortMultipartUpload"},
		policies.Collector: {"PutObject", "CopyObject", "CreateMultipartUpload"},
		policies.Verifier:  {"PutObject", "DeleteObject", "DeleteObjects", "AbortMultipartUpload"},
	} {
		got, err := SignR2(role, "parent", "parent-secret", account, "logs", "/prod/a/", now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := base64.StdEncoding.DecodeString(got.SessionToken)
		if err != nil {
			t.Fatal(err)
		}
		jwt, ok := strings.CutPrefix(string(raw), "jwt/")
		part := strings.Split(jwt, ".")
		if !ok || len(part) != 3 {
			t.Fatalf("session token %s", raw)
		}
		secret := sha256.Sum256([]byte(jwt))
		if got.Version != 1 || got.AccessKeyID != "parent" || got.SecretAccessKey != hex.EncodeToString(secret[:]) || !got.Expiration.Equal(now.Add(time.Hour).Truncate(time.Second)) {
			t.Errorf("%+v", got)
		}
		mac := hmac.New(sha256.New, []byte("parent-secret"))
		mac.Write([]byte(part[0] + "." + part[1]))
		if sig, err := base64.RawURLEncoding.DecodeString(part[2]); err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
			t.Error("signed with something else")
		}
		var claims map[string]any
		body, _ := base64.RawURLEncoding.DecodeString(part[1])
		if err := json.Unmarshal(body, &claims); err != nil {
			t.Fatal(err)
		}
		if claims["bucket"] != "logs" || claims["sub"] != "acc0unt" || claims["iss"] != "parent" || claims["aud"] != "acc0unt.eu.r2.cloudflarestorage.com" || claims["exp"].(float64)-claims["iat"].(float64) != 3600 || claims["scope"] != nil {
			t.Errorf("%s", body)
		}
		if !strings.Contains(string(body), `"paths":{"prefixPaths":["prod/a/"],"objectPaths":[]}`) {
			t.Errorf("no limit to the prefix in %s", body)
		}
		for _, a := range never {
			if slices.Contains(claims["actions"].([]any), any(a)) {
				t.Errorf("%s may %s", role, a)
			}
		}
	}
}

func TestCredentialsThatCannotBeSigned(t *testing.T) {
	for name, f := range map[string]func() (Credentials, error){
		"another provider": func() (Credentials, error) {
			return SignR2(policies.Agent, "k", "s", "http://127.0.0.1:9000", "b", "p", time.Now(), time.Hour)
		},
		"no key": func() (Credentials, error) {
			return SignR2(policies.Agent, "k", "", account, "b", "p", time.Now(), time.Hour)
		},
		"no time": func() (Credentials, error) { return SignR2(policies.Agent, "k", "s", account, "b", "p", time.Now(), 0) },
		"more time than R2 gives": func() (Credentials, error) {
			return SignR2(policies.Agent, "k", "s", account, "b", "p", time.Now(), 7*24*time.Hour+time.Second)
		},
		"the lab": func() (Credentials, error) {
			return SignR2(policies.Lab, "k", "s", account, "b", "p", time.Now(), time.Hour)
		},
	} {
		if got, err := f(); err == nil {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
