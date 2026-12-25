package s3

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// fake is a scripted S3 endpoint. Each request is answered by the next
// handler; the last one repeats.
type fake struct {
	*httptest.Server
	mu       sync.Mutex
	handlers []http.HandlerFunc
	seen     []*http.Request
}

func newFake(t *testing.T, handlers ...http.HandlerFunc) *fake {
	f := &fake{handlers: handlers}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.seen = append(f.seen, r.Clone(context.Background()))
		h := f.handlers[min(len(f.seen), len(f.handlers))-1]
		f.mu.Unlock()
		h(w, r)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fake) requests() []*http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

func (f *fake) store(t *testing.T, mods ...func(*Config)) *Store {
	t.Helper()
	cfg := Config{Endpoint: f.URL, Bucket: "b", Prefix: "pfx", PathStyle: true, AccessKey: "k", SecretKey: "s", RequestTimeout: 2 * time.Second}
	for _, m := range mods {
		m(&cfg)
	}
	s, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func s3Error(status int, code string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>scripted</Message><RequestId>r1</RequestId></Error>`, code)
	}
}

func object(body, etag string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		_, _ = w.Write([]byte(body))
	}
}

func reset(w http.ResponseWriter, _ *http.Request) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func oneAttempt(c *Config) { c.ReadAttempts = 1 }

var ctx = context.Background()

func TestPutSendsConditionsAndChecksumsAndNeverRetries(t *testing.T) {
	f := newFake(t, object("", `"e1"`), object("", `"e2"`), object("", `"e3"`), s3Error(503, "SlowDown"))
	s := f.store(t)
	body := []byte("record bytes")
	r := s.Put(ctx, store.PutRequest{Key: "cg/x/log/1.json", Body: body})
	if r.Outcome != store.OK || r.ETag != `"e1"` {
		t.Fatalf("create: %v", r)
	}
	s.Put(ctx, store.PutRequest{Key: "hint.json", Body: body, Cond: store.IfMatch(`"e1"`)})
	s.Put(ctx, store.PutRequest{Key: "agents/a.json", Body: body, Cond: store.Unconditional()})
	if r := s.Put(ctx, store.PutRequest{Key: "k", Body: body}); r.Outcome != store.Throttled || r.Status != 503 || r.Code != "SlowDown" {
		t.Fatalf("throttled put: %v", r)
	}
	reqs := f.requests()
	if len(reqs) != 4 || s.Usage() != (store.Usage{Put: 4}) {
		t.Fatalf("a throttled write was retried by the SDK: %d requests, usage %v", len(reqs), s.Usage())
	}
	sum := sha256.Sum256(body)
	for i, r := range reqs {
		if r.Method != http.MethodPut || r.Header.Get("X-Amz-Checksum-Sha256") != base64.StdEncoding.EncodeToString(sum[:]) {
			t.Errorf("request %d: %s checksum %q", i, r.Method, r.Header.Get("X-Amz-Checksum-Sha256"))
		}
	}
	if reqs[0].URL.Path != "/b/pfx/cg/x/log/1.json" || reqs[0].Header.Get("If-None-Match") != "*" || reqs[0].Header.Get("If-Match") != "" {
		t.Errorf("create: %s if-none-match %q if-match %q", reqs[0].URL.Path, reqs[0].Header.Get("If-None-Match"), reqs[0].Header.Get("If-Match"))
	}
	if reqs[1].Header.Get("If-Match") != `"e1"` || reqs[1].Header.Get("If-None-Match") != "" {
		t.Errorf("cas: if-match %q", reqs[1].Header.Get("If-Match"))
	}
	if reqs[2].Header.Get("If-Match") != "" || reqs[2].Header.Get("If-None-Match") != "" {
		t.Errorf("unconditional put carried a condition")
	}
}

func TestCallerChecksumIsSentAsIs(t *testing.T) {
	f := newFake(t, object("", `"e"`))
	s := f.store(t)
	wrong := sha256.Sum256([]byte("other"))
	s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("body"), SHA256: wrong})
	if got := f.requests()[0].Header.Get("X-Amz-Checksum-Sha256"); got != base64.StdEncoding.EncodeToString(wrong[:]) {
		t.Fatalf("checksum %q was recomputed instead of sent as given", got)
	}
}

func TestReadsRetryWithinTheirBudget(t *testing.T) {
	f := newFake(t, s3Error(500, "InternalError"), s3Error(503, "SlowDown"), object("hello", `"e"`))
	s := f.store(t)
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK || string(r.Body) != "hello" {
		t.Fatalf("get after two failures: %v", r)
	}
	if s.Usage().Get != 3 {
		t.Fatalf("every attempt must be counted: %v", s.Usage())
	}
	g := newFake(t, s3Error(503, "SlowDown"))
	s = g.store(t)
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Throttled {
		t.Fatalf("persistently throttled get: %v", r)
	}
	if n := len(g.requests()); n != DefaultReadAttempts || s.Usage().Get != uint64(n) {
		t.Fatalf("%d attempts, usage %v", n, s.Usage())
	}
}

func TestStatusesMapToOutcomes(t *testing.T) {
	type call func(*Store) store.Result
	put := func(s *Store) store.Result { return s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}) }
	get := func(s *Store) store.Result { return s.Get(ctx, store.GetRequest{Key: "k"}) }
	head := func(s *Store) store.Result { return s.Head(ctx, "k") }
	del := func(s *Store) store.Result { return s.Delete(ctx, "k") }
	lst := func(s *Store) store.Result { return s.List(ctx, store.ListRequest{Prefix: "p/"}) }
	cases := []struct {
		name   string
		status int
		code   string
		op     call
		want   store.Outcome
	}{
		{"create taken", 412, "PreconditionFailed", put, store.PreconditionFailed},
		{"concurrent conflict", 409, "ConditionalRequestConflict", put, store.Conflict},
		{"missing bucket", 404, "NoSuchBucket", put, store.Fatal},
		{"cas on absent key", 404, "NoSuchKey", put, store.NotFound},
		{"forbidden", 403, "AccessDenied", put, store.Fatal},
		{"clock skew", 403, "RequestTimeTooSkewed", put, store.Fatal},
		{"bad digest", 400, "BadDigest", put, store.Transient},
		{"minio checksum", 400, "XAmzContentChecksumMismatch", put, store.Transient},
		{"bad argument", 400, "InvalidArgument", put, store.Fatal},
		{"no conditional writes", 501, "NotImplemented", put, store.Fatal},
		{"internal error", 500, "InternalError", put, store.Transient},
		{"bad gateway", 502, "BadGateway", put, store.Transient},
		{"slow down", 503, "SlowDown", put, store.Throttled},
		{"too many", 429, "TooManyRequests", put, store.Throttled},
		{"missing key", 404, "NoSuchKey", get, store.NotFound},
		{"range past end", 416, "InvalidRange", get, store.Fatal},
		{"get forbidden", 403, "AccessDenied", get, store.Fatal},
		// HEAD has no body, so the SDK names the error after the status.
		{"head missing", 404, "NotFound", head, store.NotFound},
		{"head forbidden", 403, "Forbidden", head, store.Fatal},
		{"head unavailable", 503, "ServiceUnavailable", head, store.Transient},
		{"delete missing", 404, "NoSuchKey", del, store.OK},
		{"delete forbidden", 403, "AccessDenied", del, store.Fatal},
		{"list missing bucket", 404, "NoSuchBucket", lst, store.Fatal},
		{"list throttled", 503, "SlowDown", lst, store.Throttled},
	}
	for _, c := range cases {
		f := newFake(t, s3Error(c.status, c.code))
		r := c.op(f.store(t, oneAttempt))
		if r.Outcome != c.want {
			t.Errorf("%s (%d %s): %v, want %v", c.name, c.status, c.code, r, c.want)
		}
		if c.want != store.OK && (r.Status != c.status || r.Code != c.code || r.Err == nil) {
			t.Errorf("%s: status %d code %q err %v", c.name, r.Status, r.Code, r.Err)
		}
	}
}

func TestNoResponseIsAmbiguous(t *testing.T) {
	f := newFake(t, reset)
	s := f.store(t)
	if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != store.Ambiguous || r.Status != 0 {
		t.Fatalf("reset put: %v", r)
	}
	if s.Usage().Put != 1 {
		t.Fatalf("usage %v", s.Usage())
	}

	slow := newFake(t, func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	})
	s = slow.store(t, func(c *Config) { c.RequestTimeout = 150 * time.Millisecond })
	start := time.Now()
	if r := s.Put(ctx, store.PutRequest{Key: "k", Body: []byte("v")}); r.Outcome != store.Ambiguous {
		t.Fatalf("timed out put: %v", r)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("timeout not enforced: %v", d)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if r := s.Get(canceled, store.GetRequest{Key: "k"}); r.Outcome != store.Ambiguous {
		t.Fatalf("canceled get: %v", r)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	refused, err := New(ctx, Config{Endpoint: "http://" + addr, Bucket: "b", PathStyle: true, AccessKey: "k", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if r := refused.Head(ctx, "k"); r.Outcome != store.Ambiguous {
		t.Fatalf("refused head: %v", r)
	}
	if refused.Usage().Head != DefaultReadAttempts {
		t.Fatalf("connection attempts not counted: %v", refused.Usage())
	}
}

func TestBrokenResponseBodiesAreAmbiguous(t *testing.T) {
	short := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(200)
		_, _ = w.Write([]byte("only ten b"))
		w.(http.Flusher).Flush()
		reset(w, nil)
	})
	if r := short.store(t, oneAttempt).Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Ambiguous {
		t.Fatalf("truncated body: %v", r)
	}
	garbled := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte("<ListBucketResult><Contents><Key>"))
	})
	if r := garbled.store(t, oneAttempt).List(ctx, store.ListRequest{}); r.Outcome != store.Ambiguous {
		t.Fatalf("garbled 200 must never read as OK: %v", r)
	}
}

func TestRangesAreSentAndChecked(t *testing.T) {
	ignored := newFake(t, object("0123456789", `"e"`))
	r := ignored.store(t).Get(ctx, store.GetRequest{Key: "k", Range: &store.ByteRange{Off: 3, Len: 4}})
	if r.Outcome != store.OK || string(r.Body) != "3456" || r.Size != 10 {
		t.Fatalf("range ignored by the provider: %v %q", r, r.Body)
	}
	if got := ignored.requests()[0].Header.Get("Range"); got != "bytes=3-6" {
		t.Fatalf("range header %q", got)
	}
	honest := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", "bytes 3-6/10")
		w.Header().Set("ETag", `"e"`)
		w.WriteHeader(206)
		_, _ = w.Write([]byte("3456"))
	})
	if r := honest.store(t).Get(ctx, store.GetRequest{Key: "k", Range: &store.ByteRange{Off: 3, Len: 4}}); r.Outcome != store.OK || r.Status != 206 || r.Size != 10 || string(r.Body) != "3456" {
		t.Fatalf("honored range: %v", r)
	}
	liar := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.WriteHeader(206)
		_, _ = w.Write([]byte("0123"))
	})
	if r := liar.store(t).Get(ctx, store.GetRequest{Key: "k", Range: &store.ByteRange{Off: 3, Len: 4}}); r.Outcome != store.Fatal || r.Code != "RangeMismatch" {
		t.Fatalf("wrong range served: %v", r)
	}
}

// Both times come from the store, to the second, so the object is at least a
// second younger than they say.
func TestGetSaysHowOldAnObjectIs(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		written time.Time
		want    time.Duration
	}{
		"some seconds ago": {now.Add(-7 * time.Second), 6 * time.Second},
		"just now":         {now, 0},
		"in the future":    {now.Add(time.Hour), 0},
		"unknown":          {time.Time{}, 0},
	} {
		f := newFake(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Date", now.Format(http.TimeFormat))
			if !tc.written.IsZero() {
				w.Header().Set("Last-Modified", tc.written.Format(http.TimeFormat))
			}
			object("x", `"e"`)(w, r)
		})
		if r := f.store(t).Get(t.Context(), store.GetRequest{Key: "agents/a.json"}); r.Outcome != store.OK || r.Age != tc.want {
			t.Errorf("%s: %v, age %v, want %v", name, r, r.Age, tc.want)
		}
	}
}

func TestListUsesThePrefixBothWays(t *testing.T) {
	page := `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>b</Name><IsTruncated>true</IsTruncated>` +
		`<Contents><Key>pfx/log/1</Key><Size>3</Size><ETag>"a"</ETag></Contents>` +
		`<Contents><Key>pfx/log/2</Key><Size>0</Size><ETag>"b"</ETag></Contents></ListBucketResult>`
	f := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(page))
	})
	r := f.store(t).List(ctx, store.ListRequest{Prefix: "log/", StartAfter: "log/0", Max: 2})
	if r.Outcome != store.OK || !r.Truncated || !slices.Equal(r.Keys(), []string{"log/1", "log/2"}) || r.Objects[0].Size != 3 || r.Objects[0].ETag != `"a"` {
		t.Fatalf("list: %v %+v", r, r.Objects)
	}
	q := f.requests()[0].URL.Query()
	if q.Get("prefix") != "pfx/log/" || q.Get("start-after") != "pfx/log/0" || q.Get("max-keys") != "2" || q.Get("list-type") != "2" {
		t.Fatalf("query %v", q)
	}
	stray := newFake(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Replace(page, "pfx/log/2", "elsewhere/2", 1)))
	})
	if r := stray.store(t).List(ctx, store.ListRequest{Prefix: "log/"}); r.Outcome != store.Fatal {
		t.Fatalf("key outside the prefix: %v", r)
	}
}

func TestEnsureBucket(t *testing.T) {
	cases := []struct {
		h    http.HandlerFunc
		ok   bool
		name string
	}{
		{object("", ""), true, "created"},
		{s3Error(409, "BucketAlreadyOwnedByYou"), true, "already ours"},
		{s3Error(409, "BucketAlreadyExists"), false, "someone else's"},
		{s3Error(403, "AccessDenied"), false, "forbidden"},
	}
	for _, c := range cases {
		f := newFake(t, c.h)
		err := f.store(t).EnsureBucket(ctx)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
		if r := f.requests()[0]; r.Method != http.MethodPut || r.URL.Path != "/b" {
			t.Errorf("%s: %s %s", c.name, r.Method, r.URL.Path)
		}
	}
}

func TestUploadsArePagedAndAborted(t *testing.T) {
	page := func(truncated bool, uploads ...string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			body := `<?xml version="1.0" encoding="UTF-8"?><ListMultipartUploadsResult><Bucket>b</Bucket>`
			for _, u := range uploads {
				body += `<Upload><Key>pfx/` + u + `</Key><UploadId>id-` + u + `</UploadId><Initiated>2026-01-08T10:00:00.000Z</Initiated></Upload>`
			}
			if truncated {
				last := uploads[len(uploads)-1]
				body += `<IsTruncated>true</IsTruncated><NextKeyMarker>pfx/` + last + `</NextKeyMarker><NextUploadIdMarker>id-` + last + `</NextUploadIdMarker>`
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(body + `</ListMultipartUploadsResult>`))
		}
	}
	f := newFake(t, page(true, "seg/a", "seg/b"), page(false, "seg/c"), func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }, s3Error(404, "NoSuchUpload"), s3Error(500, "InternalError"))
	s := f.store(t)
	first, next, r := s.ListUploads(ctx, store.UploadMark{})
	if r.Outcome != store.OK || len(first) != 2 || next == nil || *next != (store.UploadMark{Key: "seg/b", ID: "id-seg/b"}) {
		t.Fatalf("first page %v, next %v: %v", first, next, r)
	}
	if first[0] != (store.Upload{Key: "seg/a", ID: "id-seg/a", Started: time.Date(2026, 1, 8, 10, 0, 0, 0, time.UTC)}) {
		t.Fatalf("got %+v", first[0])
	}
	second, next, r := s.ListUploads(ctx, *next)
	if r.Outcome != store.OK || len(second) != 1 || next != nil {
		t.Fatalf("second page %v, next %v: %v", second, next, r)
	}
	for i, want := range []store.Outcome{store.OK, store.OK, store.Transient} {
		if got := s.AbortUpload(ctx, "seg/a", "id-seg/a"); got.Outcome != want {
			t.Fatalf("abort %d: %v", i, got)
		}
	}
	q := f.requests()[1].URL.Query()
	if !q.Has("uploads") || q.Get("prefix") != "pfx/" || q.Get("key-marker") != "pfx/seg/b" || q.Get("upload-id-marker") != "id-seg/b" {
		t.Fatalf("query %v", q)
	}
	if u := s.Usage(); u.List != 2 || u.Delete != 3 {
		t.Fatalf("usage %v", u)
	}
}

// Everything in an agent shares one client.
func TestRequestsInParallel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"e"`)
		switch {
		case r.URL.Query().Has("list-type"):
			_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
		case r.Method == http.MethodGet:
			_, _ = io.WriteString(w, "body")
		}
	}))
	defer srv.Close()
	s, err := New(context.Background(), Config{Endpoint: srv.URL, Bucket: "logs", PathStyle: true, AccessKey: "a", SecretKey: "b"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for range 20 {
				for _, r := range []store.Result{
					s.Put(ctx, store.PutRequest{Key: fmt.Sprint("a/", i), Body: []byte("body")}),
					s.Get(ctx, store.GetRequest{Key: fmt.Sprint("a/", i)}),
					s.List(ctx, store.ListRequest{Prefix: "a/"}),
				} {
					if r.Outcome != store.OK {
						t.Errorf("%v: %v", r.Outcome, r.Err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}
