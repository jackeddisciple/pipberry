package s3

import (
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestConnectToKeepsTheEndpointsNameAndSignature(t *testing.T) {
	f := newFake(t, object("hello", `"e1"`))
	direct := strings.TrimPrefix(f.URL, "http://")
	s := f.store(t, func(c *Config) {
		c.Endpoint, c.ConnectTo = "http://bucket-host.example:9000", direct
	})
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK || string(r.Body) != "hello" {
		t.Fatalf("get: %v", r)
	}
	req := f.requests()[0]
	if req.Host != "bucket-host.example:9000" || !strings.Contains(req.Header.Get("Authorization"), "SignedHeaders=") {
		t.Fatalf("host %q, authorization %q", req.Host, req.Header.Get("Authorization"))
	}
}

func TestConnectToChecksTheEndpointsCertificate(t *testing.T) {
	srv := httptest.NewTLSServer(object("hello", `"e1"`))
	defer srv.Close()
	f := &fake{Server: srv}
	s := f.store(t, func(c *Config) {
		c.Endpoint, c.ConnectTo, c.ReadAttempts = "https://bucket-host.example", srv.Listener.Addr().String(), 1
	})
	r := s.Get(ctx, store.GetRequest{Key: "k"})
	if r.Outcome != store.Ambiguous || !strings.Contains(r.Err.Error(), "certificate") {
		t.Fatalf("a server with another name's certificate was accepted: %v", r)
	}
}

func TestConnectToNeedsAnEndpointAndLeavesOtherHostsAlone(t *testing.T) {
	if _, err := New(ctx, Config{Bucket: "b", ConnectTo: "127.0.0.1:1"}); err == nil {
		t.Fatal("no endpoint to stand in for")
	}
	other := newFake(t, object("other", `"o"`))
	c, err := httpClient(Config{Endpoint: "http://bucket-host.example", ConnectTo: "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, other.URL, nil)
	res, err := c.Do(req)
	if err != nil {
		t.Fatalf("a request to another host went to the proxy: %v", err)
	}
	defer res.Body.Close()
	if b, _ := io.ReadAll(res.Body); string(b) != "other" {
		t.Fatalf("got %q", b)
	}
}

func TestAMeterStopsClientsBeforeTheySend(t *testing.T) {
	f := newFake(t, object("x", `"e1"`))
	m := store.NewMeter(store.Budget{ClassA: 2, ClassB: 2, Reserve: 1})
	meter := func(c *Config) { c.Meter = m }
	a, b := f.store(t, meter), f.store(t, meter)
	for _, s := range []*Store{a, b} {
		if r := s.Put(ctx, store.PutRequest{Key: "k"}); r.Outcome != store.OK {
			t.Fatalf("put: %v", r)
		}
	}
	if r := a.Put(ctx, store.PutRequest{Key: "k"}); r.Outcome != store.Exhausted || !errors.Is(r.Err, store.ErrBudget) {
		t.Fatalf("a put past the shared cap: %v", r)
	}
	if r := a.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK {
		t.Fatalf("get: %v", r)
	}
	if r := b.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Exhausted {
		t.Fatalf("an ordinary read spent the reserve: %v", r)
	}
	if r := b.Get(ctx, store.GetRequest{Key: "k", Reserved: true}); r.Outcome != store.OK {
		t.Fatalf("a deciding read: %v", r)
	}
	if got := len(f.requests()); got != 4 || m.Usage() != (store.Usage{Put: 2, Get: 2}) || a.Usage().Total() != 2 {
		t.Fatalf("%d requests arrived, meter %v, one client %v", got, m.Usage(), a.Usage())
	}
}

// A refusal is final, so the SDK must not wait and ask again.
func TestARefusedReadIsNotRetried(t *testing.T) {
	f := newFake(t, object("x", `"e1"`))
	m := store.NewMeter(store.Budget{ClassB: 1})
	s := f.store(t, func(c *Config) { c.Meter, c.RequestTimeout = m, 5*time.Second })
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.OK {
		t.Fatalf("get: %v", r)
	}
	start := time.Now()
	for range 20 {
		if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Exhausted {
			t.Fatalf("past the cap: %v", r)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("20 refusals took %v", took)
	}
}

func TestAMeterCountsSDKRetries(t *testing.T) {
	f := newFake(t, s3Error(500, "InternalError"), s3Error(500, "InternalError"), object("x", `"e1"`))
	m := store.NewMeter(store.Budget{ClassB: 2})
	s := f.store(t, func(c *Config) { c.Meter, c.RequestTimeout = m, 5*time.Second })
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Exhausted {
		t.Fatalf("the third attempt went past the cap: %v", r)
	}
	if n := len(f.requests()); n != 2 {
		t.Fatalf("%d requests arrived", n)
	}
}

func TestTheTallyCountsEveryAttempt(t *testing.T) {
	f := newFake(t, s3Error(503, "SlowDown"), s3Error(500, "InternalError"), object("x", `"e1"`), s3Error(412, "PreconditionFailed"), s3Error(404, "NoSuchKey"))
	tally := &store.Tally{}
	s := f.store(t, func(c *Config) { c.Tally, c.RequestTimeout = tally, 5*time.Second })
	s.Get(ctx, store.GetRequest{Key: "cg/g/log/1.json"})
	s.Put(ctx, store.PutRequest{Key: "cg/g/log/1.json", Cond: store.IfAbsent()})
	s.Head(ctx, "seg/x")
	got := map[string]uint64{}
	tally.Each(func(op store.Op, k store.Kind, o store.Outcome, n uint64) {
		got[op.String()+" "+k.String()+" "+o.String()] = n
	})
	want := map[string]uint64{"get commit transient": 2, "get commit ok": 1, "put commit precondition_failed": 1, "head segment not_found": 1}
	if !maps.Equal(got, want) || tally.Usage() != s.Usage() {
		t.Fatalf("%v, want %v (%v)", got, want, s.Usage())
	}
}

// Whoever watches hears of each attempt by itself, with the name the store
// gave it, so that a slow or failed one can be asked about.
func TestEveryAttemptIsShownWithItsRequestID(t *testing.T) {
	named := func(id string, h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Amz-Request-Id", id)
			h(w, r)
		}
	}
	slow := func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		object("x", `"e1"`)(w, r)
	}
	f := newFake(t, named("one", s3Error(503, "SlowDown")), named("two", slow), named("three", s3Error(412, "PreconditionFailed")))
	var saw []store.Exchange
	s := f.store(t, func(c *Config) {
		c.Tally, c.RequestTimeout = &store.Tally{See: func(x store.Exchange) { saw = append(saw, x) }}, 5*time.Second
	})
	key := "cg/g/log/1.json"
	s.Get(ctx, store.GetRequest{Key: key})
	s.Put(ctx, store.PutRequest{Key: key, Cond: store.IfAbsent()})
	f.Close()
	s.Delete(ctx, key)
	if len(saw) != 4 || saw[1].Took < 30*time.Millisecond || saw[3].Err == nil {
		t.Fatalf("saw %+v", saw)
	}
	for i, want := range []store.Exchange{
		{Op: store.OpGet, Outcome: store.Transient, Status: 503, ID: "one"},
		{Op: store.OpGet, Outcome: store.OK, Status: 200, ID: "two"},
		{Op: store.OpPut, Outcome: store.PreconditionFailed, Status: 412, ID: "three"},
		{Op: store.OpDelete, Outcome: store.Ambiguous},
	} {
		got := saw[i]
		got.Took, got.Err, want.Kind, want.Key = 0, nil, store.KindCommit, key
		if got != want {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
}

func TestMultipartCallsAreConditionalAndSentOnce(t *testing.T) {
	xml := func(body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, body)
		}
	}
	f := newFake(t,
		xml(`<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`),
		object("", `"p1"`),
		xml(`<CompleteMultipartUploadResult><ETag>"whole-1"</ETag></CompleteMultipartUploadResult>`),
		s3Error(412, "PreconditionFailed"),
		s3Error(404, "NoSuchUpload"),
	)
	s := f.store(t)
	id, r := s.CreateUpload(ctx, "k")
	if r.Outcome != store.OK || id != "u1" {
		t.Fatalf("create: %q %v", id, r)
	}
	part := s.UploadPart(ctx, "k", id, 1, []byte("part"))
	if part.Outcome != store.OK || part.ETag != `"p1"` {
		t.Fatalf("part: %v", part)
	}
	if r := s.CompleteUpload(ctx, "k", id, []string{part.ETag}); r.Outcome != store.OK || r.ETag != `"whole-1"` {
		t.Fatalf("complete: %v", r)
	}
	if r := s.CompleteUpload(ctx, "k", id, []string{part.ETag}); r.Outcome != store.PreconditionFailed {
		t.Fatalf("a second completion: %v", r)
	}
	if r := s.AbortUpload(ctx, "k", id); r.Outcome != store.OK {
		t.Fatalf("aborting an upload that is gone: %v", r)
	}
	reqs := f.requests()
	if len(reqs) != 5 || reqs[2].Header.Get("If-None-Match") != "*" || reqs[2].URL.Query().Get("uploadId") != "u1" {
		t.Fatalf("%d requests, completion %v %v", len(reqs), reqs[2].URL, reqs[2].Header)
	}
	if got := s.Usage(); got != (store.Usage{Put: 4, Delete: 1}) {
		t.Fatalf("usage %v", got)
	}
}
