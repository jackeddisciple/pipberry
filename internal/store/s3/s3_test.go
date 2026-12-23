package s3

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestNewValidatesAndNormalizes(t *testing.T) {
	ctx := context.Background()
	if _, err := New(ctx, Config{}); err == nil {
		t.Fatal("missing bucket accepted")
	}
	if _, err := New(ctx, Config{Bucket: "b", Prefix: "a//b"}); err == nil {
		t.Fatal("bad prefix accepted")
	}
	s, err := New(ctx, Config{Bucket: "b", Prefix: "/pipberry/cluster-a/", Endpoint: "http://localhost:9000", AccessKey: "k", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if s.prefix != "pipberry/cluster-a/" || s.timeout != DefaultRequestTimeout || s.bucket != "b" {
		t.Fatalf("store %+v", s)
	}
	if s, _ := New(ctx, Config{Bucket: "b", AccessKey: "k", SecretKey: "s"}); s.prefix != "" {
		t.Fatalf("empty prefix became %q", s.prefix)
	}
}

func TestRequestsAreBilledByClass(t *testing.T) {
	cases := map[string]store.Op{
		"PUT /b/k":                          store.OpPut,
		"POST /b/k?uploads":                 store.OpPut,
		"GET /b/k":                          store.OpGet,
		"GET /b?list-type=2&prefix=x":       store.OpList,
		"HEAD /b/k":                         store.OpHead,
		"DELETE /b/k":                       store.OpDelete,
		"PATCH /b/k":                        store.OpPut,
		"GET /b/k?partNumber=1&versionId=x": store.OpGet,
		"GET /b?versions&prefix=x":          store.OpList,
		"GET /b?uploads&prefix=x":           store.OpList,
	}
	for line, want := range cases {
		method, path, _ := strings.Cut(line, " ")
		req, err := http.NewRequest(method, "http://localhost:9000"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := opOf(req); got != want {
			t.Errorf("%s: %v, want %v", line, got, want)
		}
	}
}

func responseError(status int, code string) error {
	return &smithy.OperationError{ServiceID: "S3", OperationName: "PutObject", Err: &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      &smithy.GenericAPIError{Code: code, Message: "test"},
		},
	}}
}

func TestClassifyErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want store.Outcome
	}{
		{"412", responseError(412, "PreconditionFailed"), store.PreconditionFailed},
		{"409", responseError(409, "ConditionalRequestConflict"), store.Conflict},
		{"404 key", responseError(404, "NoSuchKey"), store.NotFound},
		{"404 bucket", responseError(404, "NoSuchBucket"), store.Fatal},
		{"503 slow down", responseError(503, "SlowDown"), store.Throttled},
		{"500", responseError(500, "InternalError"), store.Transient},
		{"403", responseError(403, "AccessDenied"), store.Fatal},
		{"400 digest", responseError(400, "XAmzContentChecksumMismatch"), store.Transient},
		{"retries exhausted", &retry.MaxAttemptsError{Attempt: 3, Err: responseError(503, "SlowDown")}, store.Throttled},
		{"garbled 200", responseError(200, ""), store.Ambiguous},
		{"timeout", fmt.Errorf("operation error S3: PutObject: %w", context.DeadlineExceeded), store.Ambiguous},
		{"reset", &smithy.OperationError{Err: &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}}, store.Ambiguous},
		{"refused", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, store.Ambiguous},
	}
	for _, c := range cases {
		r := classify(c.err)
		if r.Outcome != c.want || r.Err == nil {
			t.Errorf("%s: %v, want %v", c.name, r, c.want)
		}
	}
	if r := classify(responseError(412, "PreconditionFailed")); r.Status != 412 || r.Code != "PreconditionFailed" {
		t.Fatalf("status and code lost: %v", r)
	}
}

func TestRangedResponses(t *testing.T) {
	full := store.Result{Outcome: store.OK, Status: 200, Body: []byte("0123456789"), Size: 10}
	if r := ranged(full, store.ByteRange{Off: 2, Len: 3}, ""); string(r.Body) != "234" || r.Size != 10 {
		t.Fatalf("ignored range applied locally: %v %q", r, r.Body)
	}
	if r := ranged(full, store.ByteRange{Off: 10, Len: 3}, ""); r.Outcome != store.Fatal || r.Status != 416 {
		t.Fatalf("ignored range past the end: %v", r)
	}
	part := store.Result{Outcome: store.OK, Status: 200, Body: []byte("789"), Size: 3}
	if r := ranged(part, store.ByteRange{Off: 7, Len: 50}, "bytes 7-9/10"); r.Outcome != store.OK || r.Status != 206 || r.Size != 10 || string(r.Body) != "789" {
		t.Fatalf("clipped range: %v", r)
	}
	for _, cr := range []string{"bytes 6-8/10", "bytes 7-9/9", "bytes 7-8/10", "bytes */10", "items 7-9/10", "bytes 7-9", "garbage"} {
		if r := ranged(part, store.ByteRange{Off: 7, Len: 50}, cr); r.Outcome != store.Fatal || r.Code != "RangeMismatch" {
			t.Errorf("content-range %q: %v", cr, r)
		}
	}
}

func TestLocalEndpoints(t *testing.T) {
	local := []string{"http://localhost:9000", "http://127.0.0.1:9000", "http://[::1]:9000", "http://minio.localhost", "https://127.8.0.1"}
	remote := []string{"https://account.r2.cloudflarestorage.com", "https://s3.us-east-1.amazonaws.com", "http://10.0.0.5:9000", "http://minio:9000", "", "::bad", "localhost:9000"}
	for _, e := range local {
		if !Local(e) {
			t.Errorf("%q should be local", e)
		}
	}
	for _, e := range remote {
		if Local(e) {
			t.Errorf("%q should not be local", e)
		}
	}
}
