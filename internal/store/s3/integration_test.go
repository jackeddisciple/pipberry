//go:build integration

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/storetest"
)

const testBucket = "pipberry-test"

var (
	runID  = time.Now().UTC().Format("20060102T150405.000000000")
	prefix atomic.Int64
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// minio returns a store under a fresh prefix, so every case starts empty.
// It refuses anything but a local endpoint: these tests never touch a paid
// provider.
func minio(t interface {
	Helper()
	Fatalf(string, ...any)
}, client aws.HTTPClient) *Store {
	t.Helper()
	endpoint := env("PIPBERRY_S3_ENDPOINT", "http://127.0.0.1:19000")
	if !Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	s, err := New(context.Background(), Config{
		Endpoint:   endpoint,
		Bucket:     testBucket,
		Prefix:     fmt.Sprintf("it/%s/%d", runID, prefix.Add(1)),
		PathStyle:  true,
		AccessKey:  env("PIPBERRY_S3_ACCESS_KEY", "pipberry"),
		SecretKey:  env("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only"),
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("%v", err)
	}
	return s
}

func TestMain(m *testing.M) {
	if err := minio(fatal{}, nil).EnsureBucket(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "minio is not reachable, run make minio-up:", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

type fatal struct{}

func (fatal) Helper() {}

func (fatal) Fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func TestIntegrationConformance(t *testing.T) {
	rep := storetest.Suite{New: func(t storetest.T) storetest.Fixture {
		return storetest.Fixture{Store: minio(t, nil)}
	}}.Check(context.Background())
	for _, r := range rep.Results {
		if r.Status == storetest.Fail {
			t.Errorf("%s: %v", r.Name, r.Messages)
		}
	}
	// Only the cases that need a store able to lose quorum on demand skip.
	if n := rep.Count(storetest.Skip); n != 3 {
		t.Errorf("%d cases skipped, want 3", n)
	}
	t.Logf("minio: %d of %d cases pass, %d need quorum control", rep.Count(storetest.Pass), len(rep.Results), rep.Count(storetest.Skip))
}

// wire counts requests on the wire, independently of the adapter's counter.
type wire struct {
	inner aws.HTTPClient
	mu    sync.Mutex
	n     map[string]uint64
}

func (w *wire) Do(r *http.Request) (*http.Response, error) {
	w.mu.Lock()
	if w.n == nil {
		w.n = map[string]uint64{}
	}
	m := r.Method
	if r.URL.Query().Has("list-type") {
		m = "LIST"
	}
	w.n[m]++
	w.mu.Unlock()
	return w.inner.Do(r)
}

func TestIntegrationChainAndRequestCounts(t *testing.T) {
	w := &wire{inner: awshttp.NewBuildableClient()}
	s := minio(t, w)
	stats := storetest.Chain{Store: s, Commits: 30, Seed: 1}.Run(t)
	if stats.Commits != 31 || stats.Retries != 0 || stats.ReadBacks != 0 || stats.State.Head != 31 {
		t.Fatalf("%+v", stats)
	}
	u := s.Usage()
	want := store.Usage{Put: w.n["PUT"], Get: w.n["GET"], Head: w.n["HEAD"], List: w.n["LIST"], Delete: w.n["DELETE"]}
	if u != want {
		t.Fatalf("adapter counted %v, wire saw %v", u, want)
	}
	// Genesis plus a segment and a record per append, each sent once.
	if u.Put != 61 {
		t.Fatalf("puts %d, want 61", u.Put)
	}
	t.Logf("31 commits on minio: %v", u)
}

// lossy loses a share of write responses after MinIO has applied the write,
// and fails another share before anything is sent. The writer cannot tell
// the two apart and must settle each by retrying the identical bytes.
type lossy struct {
	inner          aws.HTTPClient
	mu             sync.Mutex
	rand           *rand.Rand
	lost, unsent   int
	lostN, unsentN atomic.Int64
}

func (l *lossy) Do(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodPut {
		return l.inner.Do(r)
	}
	l.mu.Lock()
	roll := l.rand.IntN(100)
	l.mu.Unlock()
	if roll < l.unsent {
		l.unsentN.Add(1)
		return nil, errors.New("lossy: connection reset before send")
	}
	resp, err := l.inner.Do(r)
	if err == nil && roll < l.unsent+l.lost {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		l.lostN.Add(1)
		return nil, errors.New("lossy: connection reset after apply")
	}
	return resp, err
}

func TestIntegrationChainOverLostResponses(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		l := &lossy{inner: awshttp.NewBuildableClient(), rand: rand.New(rand.NewPCG(seed, 1)), lost: 25, unsent: 10}
		s := minio(t, l)
		stats := storetest.Chain{Store: s, Commits: 20, Seed: seed}.Run(t)
		if stats.Commits != 21 {
			t.Fatalf("seed %d: %+v", seed, stats)
		}
		if l.lostN.Load() == 0 || stats.ReadBacks == 0 {
			t.Fatalf("seed %d: no response was lost after apply (%d) or nothing was read back (%d)", seed, l.lostN.Load(), stats.ReadBacks)
		}
		if r := store.ListAll(context.Background(), s, store.ListRequest{Prefix: "cg/"}); r.Outcome != store.OK || len(r.Objects) != 21 {
			t.Fatalf("seed %d: %v with %d log records, want exactly 21", seed, r, len(r.Objects))
		}
		t.Logf("seed %d: %d lost after apply, %d unsent, %d retries, %d read-backs", seed, l.lostN.Load(), l.unsentN.Load(), stats.Retries, stats.ReadBacks)
	}
}

func TestIntegrationAnUploadIsListedUntilAborted(t *testing.T) {
	// MinIO lists only the uploads of the key it is asked for, so the prefix
	// is that key.
	s := minio(t, nil)
	s.prefix = strings.TrimSuffix(s.prefix, "/")
	id, r := s.CreateUpload(t.Context(), "")
	if r.Outcome != store.OK {
		t.Fatal(r)
	}
	if r := s.UploadPart(t.Context(), "", id, 1, []byte("half")); r.Outcome != store.OK {
		t.Fatal(r)
	}
	for _, want := range []int{1, 0} {
		all, next, r := s.ListUploads(t.Context(), store.UploadMark{})
		if r.Outcome != store.OK || next != nil || len(all) != want {
			t.Fatalf("%d uploads, want %d: %v", len(all), want, r)
		}
		if want == 1 && (all[0].ID != id || time.Since(all[0].Started).Abs() > time.Hour) {
			t.Fatalf("got %+v", all[0])
		}
		if r := s.AbortUpload(t.Context(), "", id); r.Outcome != store.OK {
			t.Fatal(r)
		}
	}
}
