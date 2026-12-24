package bench

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The store has served what gets lost, and hears the host that was signed.
func TestRepliesAreLostAfterTheFact(t *testing.T) {
	var served, strange atomic.Int64
	var host atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		served.Add(1)
		if r.Host != host.Load() || r.URL.RawQuery != "x-id=PutObject" || string(body) != "body" {
			strange.Add(1)
		}
		_, _ = io.WriteString(w, "done")
	}))
	defer up.Close()
	for _, share := range []float64{0, 0.3} {
		served.Store(0)
		proxy, err := newLossy(up.URL, share, 7)
		if err != nil {
			t.Fatal(err)
		}
		host.Store(strings.TrimPrefix(proxy.URL, "http://"))
		const n = 1000
		lost := 0
		for range n {
			res, err := http.Post(proxy.URL+"/bucket/key?x-id=PutObject", "text/plain", strings.NewReader("body"))
			if err != nil {
				lost++
				continue
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || string(body) != "done" {
				t.Fatalf("%q %v", body, err)
			}
		}
		proxy.Close()
		if got := float64(lost) / n; got < share-0.05 || got > share+0.05 || served.Load() != n || strange.Load() != 0 {
			t.Errorf("%d of %d replies were lost and %d requests served, %d of them changed, want a share of %v", lost, n, served.Load(), strange.Load(), share)
		}
	}
}

// An append that was under way when the agent died may have been answered by
// it, so it does not tell that somebody else took over.
func TestAGapEndsWithAnAppendThatCameAfterTheCrash(t *testing.T) {
	at := time.Now()
	c := crashes{point: &Point{CGSize: 2}, since: map[int]time.Time{}}
	append := func(partition int, due, acked time.Duration) {
		c.observe(request{partition: partition, due: at.Add(due)}, at.Add(acked))
	}
	if !c.pending() {
		t.Fatal("over before it began")
	}
	c.mark([]int{0, 1}, at)
	append(0, -time.Millisecond, time.Millisecond)
	append(4, time.Second, 2*time.Second)
	if c.took.Count() != 0 {
		t.Fatal("too early")
	}
	append(1, time.Second, 5*time.Second)
	append(0, 2*time.Second, 6*time.Second)
	if c.took.Count() != 1 || c.took.Max() != 5*time.Second || c.left() == nil {
		t.Fatalf("%d gaps, the longest %v", c.took.Count(), c.took.Max())
	}
	// A crash of the next owner does not start the gap anew.
	c.mark([]int{1}, at.Add(7*time.Second))
	append(2, 8*time.Second, 9*time.Second)
	if c.took.Count() != 2 || c.took.Max() != 9*time.Second || c.left() != nil || c.n != 2 {
		t.Fatalf("%d gaps, the longest %v, %v", c.took.Count(), c.took.Max(), c.left())
	}
	if !c.pending() {
		t.Fatal("there may be another crash")
	}
	c.point.CrashEvery = 0
	if err := c.run(t.Context(), at, at); err != nil || c.pending() {
		t.Fatalf("no more crashes, but the load goes on: %v", err)
	}
}
