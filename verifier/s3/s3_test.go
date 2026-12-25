package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

// server is as much of S3 as reading a bucket takes. fault may answer a
// request first.
type server struct {
	objects map[string][]byte
	page    int
	twice   bool // list every object twice in a row
	fault   func(w http.ResponseWriter, r *http.Request) bool
	sent    atomic.Int64
}

type listing struct {
	XMLName     xml.Name `xml:"ListBucketResult"`
	IsTruncated bool
	Next        string `xml:"NextContinuationToken,omitempty"`
	Contents    []entry
}

type entry struct {
	Key  string
	Size int
}

func fail(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>no</Message></Error>", code)
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.sent.Add(1)
	if s.fault != nil && s.fault(w, r) {
		return
	}
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if bucket != "b" {
		fail(w, 404, "NoSuchBucket")
		return
	}
	q := r.URL.Query()
	if q.Get("list-type") == "2" {
		after := max(q.Get("start-after"), q.Get("continuation-token"))
		var out listing
		n := 0
		for _, k := range slices.Sorted(maps.Keys(s.objects)) {
			if !strings.HasPrefix(k, q.Get("prefix")) || k <= after {
				continue
			}
			if n == s.page {
				out.IsTruncated, out.Next = true, after
				break
			}
			n, after = n+1, k
			out.Contents = append(out.Contents, entry{url.QueryEscape(k), len(s.objects[k])})
			if s.twice {
				out.Contents = append(out.Contents, out.Contents[len(out.Contents)-1])
			}
		}
		_ = xml.NewEncoder(w).Encode(out)
		return
	}
	b, ok := s.objects[key]
	if !ok {
		fail(w, 404, "NoSuchKey")
		return
	}
	if rng := r.Header.Get("Range"); rng != "" {
		from, to, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
		lo, _ := strconv.Atoi(from)
		hi, err := strconv.Atoi(to)
		if err != nil || hi >= len(b) {
			hi = len(b) - 1
		}
		if lo >= len(b) {
			fail(w, 416, "InvalidRange")
			return
		}
		b = b[lo : hi+1]
		w.WriteHeader(206)
	}
	_, _ = w.Write(b)
}

func open(t *testing.T, s *server, cfg Config) *Bucket {
	t.Helper()
	if s.page == 0 {
		s.page = 2
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	cfg.Endpoint, cfg.PathStyle, cfg.AccessKey, cfg.SecretKey = srv.URL, true, "k", "s"
	if cfg.Bucket == "" {
		cfg.Bucket = "b"
	}
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func keys(t *testing.T, b *Bucket, prefix, after string, most int) []string {
	t.Helper()
	var out []string
	if err := b.List(t.Context(), prefix, after, func(o verifier.Object) bool {
		out = append(out, fmt.Sprintf("%s:%d", o.Key, o.Size))
		return len(out) != most
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// MinIO lists some objects twice in a row while others are written.
func TestListing(t *testing.T) {
	for _, twice := range []bool{false, true} {
		s := &server{objects: map[string][]byte{"p/a": []byte("1"), "p/b/1": nil, "p/b/2": []byte("22"), "p/b 3+é": nil, "p/c": nil, "px": nil, "q": nil}, twice: twice}
		b := open(t, s, Config{Prefix: "/p/"})
		for _, c := range []struct {
			prefix, after string
			most          int
			want          []string
		}{
			{"", "", 0, []string{"a:1", "b 3+é:0", "b/1:0", "b/2:2", "c:0"}},
			{"b/", "", 0, []string{"b/1:0", "b/2:2"}},
			{"", "b/1", 0, []string{"b/2:2", "c:0"}},
			{"", "b/\U0010FFFF", 0, []string{"c:0"}},
			{"", "", 1, []string{"a:1"}},
			{"x", "", 0, nil},
		} {
			if got := keys(t, b, c.prefix, c.after, c.most); !slices.Equal(got, c.want) {
				t.Errorf("twice %v: %+v: %q", twice, c, got)
			}
		}
		if u := b.Requests(); u.ClassA != 3+1+1+1+1+1 || u.ClassB != 0 || int64(u.ClassA) != s.sent.Load() {
			t.Errorf("counted %+v of %d", u, s.sent.Load())
		}
	}
}

func TestReading(t *testing.T) {
	s := &server{objects: map[string][]byte{"k": []byte("0123456789"), "empty": nil}}
	b := open(t, s, Config{})
	for _, c := range []struct {
		key          string
		offset, size int64
		want         string
	}{
		{"k", 0, 0, "0123456789"}, {"k", 2, 3, "234"}, {"k", 8, 5, "89"}, {"k", 7, 0, "789"}, {"k", 10, 5, ""}, {"empty", 0, 1, ""}, {"empty", 0, 0, ""},
	} {
		if got, err := b.Get(t.Context(), c.key, c.offset, c.size); err != nil || string(got) != c.want {
			t.Errorf("%+v: %q %v", c, got, err)
		}
	}
	if _, err := b.Get(t.Context(), "nothing", 0, 0); !errors.Is(err, verifier.ErrNotFound) {
		t.Errorf("a missing key: %v", err)
	}
	if u := b.Requests(); u.ClassB != 8 || u.ClassA != 0 {
		t.Errorf("counted %+v", u)
	}
}

func TestAMissingBucketIsNotAMissingKey(t *testing.T) {
	b := open(t, &server{}, Config{Bucket: "other"})
	if _, err := b.Get(t.Context(), "k", 0, 0); err == nil || errors.Is(err, verifier.ErrNotFound) {
		t.Errorf("got %v", err)
	}
}

func TestFaultsAreRetriedAndCounted(t *testing.T) {
	var n atomic.Int64
	s := &server{objects: map[string][]byte{"k": []byte("0123456789")}}
	s.fault = func(w http.ResponseWriter, _ *http.Request) bool {
		switch n.Add(1) {
		case 1:
			fail(w, 503, "SlowDown")
			return true
		case 2: // the body stops half way
			w.Header().Set("Content-Length", "10")
			_, _ = w.Write([]byte("01234"))
			return true
		}
		return false
	}
	b := open(t, s, Config{})
	got, err := b.Get(t.Context(), "k", 0, 0)
	if err != nil || string(got) != "0123456789" || b.Requests().ClassB != 3 {
		t.Errorf("%q %v after %+v", got, err, b.Requests())
	}

	denied := &server{fault: func(w http.ResponseWriter, _ *http.Request) bool { fail(w, 403, "AccessDenied"); return true }}
	b = open(t, denied, Config{})
	if _, err := b.Get(t.Context(), "k", 0, 0); err == nil || errors.Is(err, verifier.ErrNotFound) || b.Requests().ClassB != 1 {
		t.Errorf("a refusal: %v after %+v", err, b.Requests())
	}
}

func TestTheBudgetIsNeverExceeded(t *testing.T) {
	s := &server{objects: map[string][]byte{"a": nil, "b": nil, "c": nil}, page: 1}
	b := open(t, s, Config{Budget: verifier.Requests{ClassA: 2, ClassB: 1}})
	if err := b.List(t.Context(), "", "", func(verifier.Object) bool { return true }); !errors.Is(err, ErrBudget) {
		t.Errorf("list: %v", err)
	}
	if _, err := b.Get(t.Context(), "a", 0, 0); err != nil {
		t.Error(err)
	}
	if _, err := b.Get(t.Context(), "a", 0, 0); !errors.Is(err, ErrBudget) {
		t.Errorf("get: %v", err)
	}
	if s.sent.Load() != 3 || b.Requests() != (verifier.Requests{ClassA: 2, ClassB: 1}) {
		t.Errorf("sent %d, counted %+v", s.sent.Load(), b.Requests())
	}
}

func TestOnlyReadsLeaveTheProcess(t *testing.T) {
	c := &client{}
	for _, method := range []string{"PUT", "POST", "DELETE", "HEAD"} {
		req, err := http.NewRequestWithContext(context.Background(), method, "http://127.0.0.1:1/b/k", nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp, err := c.Do(req); !errors.Is(err, errNotRead) {
			_ = resp.Body.Close()
			t.Errorf("%s was sent", method)
		}
	}
}

func TestAuditOverHTTPMatchesTheFiles(t *testing.T) {
	const dir = "../../testdata/formats/snapshot"
	root, err := verifier.OpenDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	s := &server{objects: map[string][]byte{}}
	if err := root.List(t.Context(), "", "", func(o verifier.Object) bool {
		s.objects["p/"+o.Key], err = os.ReadFile(dir + "/" + o.Key)
		return err == nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []verifier.Mode{verifier.Quick, verifier.Standard, verifier.Deep} {
		for _, s.twice = range []bool{true, false} {
			b := open(t, s, Config{Prefix: "p"})
			got, want := verifier.Run(t.Context(), b, verifier.Options{Mode: mode}), verifier.Run(t.Context(), root, verifier.Options{Mode: mode})
			if got.Summary != want.Summary || len(got.Findings) != 0 || !got.Complete || got.Requests != b.Requests() || got.Requests.ClassB < got.ObjectsRead {
				t.Errorf("%s, twice %v: %+v", mode, s.twice, got)
			}
		}
	}
	b := open(t, s, Config{Prefix: "p", Budget: verifier.Requests{ClassB: 5}})
	r := verifier.Run(t.Context(), b, verifier.Options{})
	if r.Exit(false) != verifier.ExitIncomplete || r.Requests.ClassB > 2 || !strings.Contains(r.Reason, "budget") {
		t.Errorf("an audit that cannot fit its budget: %+v", r)
	}
}

func TestLocalEndpoints(t *testing.T) {
	for endpoint, want := range map[string]bool{
		"http://127.0.0.1:9000": true, "http://localhost:9000": true, "http://[::1]:9000": true, "http://minio.localhost": true,
		"": false, "https://x.r2.cloudflarestorage.com": false, "http://10.0.0.1:9000": false, "127.0.0.1:9000": false,
	} {
		if Local(endpoint) != want {
			t.Errorf("Local(%q) is %v", endpoint, !want)
		}
	}
}
