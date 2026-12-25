package policies

import (
	"encoding/json"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// strs is a string or a list of them.
type strs []string

func (s *strs) UnmarshalJSON(b []byte) error {
	var one string
	if json.Unmarshal(b, &one) == nil {
		*s = strs{one}
		return nil
	}
	return json.Unmarshal(b, (*[]string)(s))
}

type statement struct {
	Sid, Effect string
	Principal   strs
	Action      strs
	Resource    strs
	Condition   map[string]map[string]strs
}

type policy struct {
	Version   string
	Statement []statement
}

// request is what a policy is asked about. What context does not have was not
// in the request.
type request struct {
	action, resource string
	context          map[string]string
}

func like(patterns strs, s string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool {
		return regexp.MustCompile("^" + strings.ReplaceAll(regexp.QuoteMeta(p), `\*`, ".*") + "$").MatchString(s)
	})
}

func (s statement) applies(t *testing.T, r request) bool {
	if !like(s.Action, r.action) || !like(s.Resource, r.resource) {
		return false
	}
	for op, by := range s.Condition {
		for key, want := range by {
			got, there := r.context[key]
			ok := false
			switch op {
			case "StringLike":
				ok = there && like(want, got)
			case "StringLikeIfExists":
				ok = !there || like(want, got)
			case "StringNotEquals":
				ok = !there || !slices.Contains(want, got)
			case "Bool":
				ok = there && want[0] == got
			case "Null":
				ok = (want[0] == "true") == !there
			default:
				t.Fatalf("%s: what does %s do?", s.Sid, op)
			}
			if !ok {
				return false
			}
		}
	}
	return true
}

// allowed says yes if a policy does and none says no.
func allowed(t *testing.T, r request, all ...policy) bool {
	yes := false
	for _, p := range all {
		for _, s := range p.Statement {
			if !s.applies(t, r) {
				continue
			}
			if s.Effect == "Deny" {
				return false
			}
			yes = true
		}
	}
	return yes
}

func parse(t *testing.T, provider, name string) policy {
	t.Helper()
	raw, err := For(provider, name, bucket, prefix, arn+Collector)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var p policy
	if err := dec.Decode(&p); err != nil || p.Version != "2012-10-17" || len(p.Statement) == 0 {
		t.Fatalf("%s %s: %v\n%s", provider, name, err, raw)
	}
	return p
}

func ask(role string, a act, key string) request {
	r := request{resource: "arn:aws:s3:::" + bucket + "/" + key, context: map[string]string{"aws:PrincipalArn": arn + role, "aws:SecureTransport": "true"}}
	switch a {
	case read:
		r.action = "s3:GetObject"
	case create:
		r.action, r.context["s3:if-none-match"] = "s3:PutObject", "*"
	case swap:
		r.action, r.context["s3:if-match"] = "s3:PutObject", `"etag"`
	case overwrite:
		r.action = "s3:PutObject"
	case remove:
		r.action = "s3:DeleteObject"
	case abort:
		r.action = "s3:AbortMultipartUpload"
	case list:
		r.action, r.resource, r.context["s3:prefix"] = "s3:ListBucket", "arn:aws:s3:::"+bucket, path.Dir(key)+"/"
	case listAll:
		r.action, r.resource = "s3:ListBucket", "arn:aws:s3:::"+bucket
	case uploads:
		r.action, r.resource = "s3:ListBucketMultipartUploads", "arn:aws:s3:::"+bucket
	}
	return r
}

func TestWhatEachRoleMayDo(t *testing.T) {
	for _, provider := range []string{"minio", "aws-s3"} {
		var shared []policy
		if slices.Contains(Names(provider), Bucket) {
			shared = append(shared, parse(t, provider, Bucket))
		}
		for _, role := range roles {
			all := append(slices.Clone(shared), parse(t, provider, role))
			for _, key := range keys() {
				for _, a := range acts {
					want := may(provider, role, a, key)
					if role == Lab && len(shared) > 0 && strings.HasPrefix(key, prefix) {
						continue // It has no business in the bucket of a cluster.
					}
					if got := allowed(t, ask(role, a, key), all...); got != want {
						t.Errorf("%s: %s of %s by %s: %v", provider, a, key, role, got)
					}
				}
			}
		}
	}
}

func TestTheBucketOnAWSTalksTLSOnly(t *testing.T) {
	r := ask(Agent, read, keys()[0])
	r.context["aws:SecureTransport"] = "false"
	if allowed(t, r, parse(t, "aws-s3", Agent), parse(t, "aws-s3", Bucket)) {
		t.Error("answers in the clear")
	}
}

func TestPoliciesThatCannotBeWritten(t *testing.T) {
	for _, tc := range [][5]string{
		{"gcs", Agent, "b", "p", ""}, {"minio", "root", "b", "p", ""}, {"minio", Bucket, "b", "p", "arn:x"}, {"minio", Agent, "", "p", ""},
		{"minio", Agent, "b", "p*", ""}, {"minio", Agent, "b", "${aws:username}", ""}, {"aws-s3", Bucket, "b", "p", "pipberry-gc"},
	} {
		if got, err := For(tc[0], tc[1], tc[2], tc[3], tc[4]); err == nil {
			t.Errorf("%v: %s", tc, got)
		}
	}
	whole, err := For("minio", Agent, "b", "", "")
	if err != nil || !strings.Contains(whole, `"arn:aws:s3:::b/*"`) || !strings.Contains(whole, `"s3:prefix": "*"`) {
		t.Errorf("without a prefix: %v\n%s", err, whole)
	}
}
