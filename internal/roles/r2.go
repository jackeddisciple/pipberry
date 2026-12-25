package roles

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/deploy/policies"
)

// Credentials are temporary ones, the way AWS tools take them from a
// credential_process.
type Credentials struct {
	Version         int       `json:"Version"`
	AccessKeyID     string    `json:"AccessKeyId"`
	SecretAccessKey string    `json:"SecretAccessKey"`
	SessionToken    string    `json:"SessionToken"`
	Expiration      time.Time `json:"Expiration"`
}

var r2Actions = map[string][]string{
	policies.Agent:     {"GetObject", "HeadObject", "ListObjectsV2", "PutObject"},
	policies.Collector: {"GetObject", "HeadObject", "ListObjectsV2", "ListMultipartUploads", "DeleteObject", "AbortMultipartUpload"},
	policies.Verifier:  {"GetObject", "HeadObject", "ListObjectsV2"},
}

// longestR2 is how long Cloudflare's API makes temporary credentials last at
// most.
const longestR2 = 7 * 24 * time.Hour

type r2Claims struct {
	Bucket  string   `json:"bucket"`
	Actions []string `json:"actions"`
	Paths   *r2Paths `json:"paths,omitempty"`
	Subject string   `json:"sub"`
	Issuer  string   `json:"iss"`
	Aud     string   `json:"aud"`
	Issued  int64    `json:"iat"`
	Expires int64    `json:"exp"`
}

type r2Paths struct {
	Prefixes []string `json:"prefixPaths"`
	Objects  []string `json:"objectPaths"`
}

// R2 reports whether an endpoint is one of Cloudflare R2.
func R2(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".r2.cloudflarestorage.com")
}

// SignR2 makes credentials that can do what a role needs below a prefix, out
// of the key of an API token that can do at least that. API tokens of R2
// cannot tell deletes from other writes. These can, and are signed without
// asking Cloudflare, as developers.cloudflare.com/r2/api/s3/temporary-credentials
// has it.
func SignR2(role, accessKey, secretKey, endpoint, bucket, prefix string, now time.Time, ttl time.Duration) (Credentials, error) {
	actions := r2Actions[role]
	switch {
	case actions == nil:
		return Credentials{}, fmt.Errorf("no such role: %q", role)
	case !R2(endpoint):
		return Credentials{}, fmt.Errorf("%s is no endpoint of Cloudflare R2", endpoint)
	case accessKey == "" || secretKey == "":
		return Credentials{}, errors.New("there is no key to sign with")
	case ttl < time.Second || ttl > longestR2:
		return Credentials{}, fmt.Errorf("credentials are good for up to %v, not for %v", longestR2, ttl)
	}
	u, _ := url.Parse(endpoint)
	account, _, _ := strings.Cut(u.Hostname(), ".")
	until := now.Add(ttl).UTC().Truncate(time.Second)
	claims := r2Claims{Bucket: bucket, Actions: actions, Subject: account, Issuer: accessKey, Aud: u.Host, Issued: now.Unix(), Expires: until.Unix()}
	if p := strings.Trim(prefix, "/"); p != "" {
		claims.Paths = &r2Paths{Prefixes: []string{p + "/"}, Objects: []string{}}
	}
	body, err := json.Marshal(claims)
	if err != nil {
		return Credentials{}, err
	}
	enc := base64.RawURLEncoding
	jwt := enc.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + enc.EncodeToString(body)
	mac := hmac.New(sha256.New, []byte(secretKey))
	mac.Write([]byte(jwt))
	jwt += "." + enc.EncodeToString(mac.Sum(nil))
	secret := sha256.Sum256([]byte(jwt))
	return Credentials{
		Version: 1, AccessKeyID: accessKey, SecretAccessKey: hex.EncodeToString(secret[:]),
		SessionToken: base64.StdEncoding.EncodeToString([]byte("jwt/" + jwt)), Expiration: until,
	}, nil
}
