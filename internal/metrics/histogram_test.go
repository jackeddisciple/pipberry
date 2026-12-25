package metrics

import (
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAHistogramCountsUpToEachBound(t *testing.T) {
	h := NewHistogram(10*time.Millisecond, 100*time.Millisecond, time.Second)
	for _, d := range []time.Duration{-time.Second, 0, 10 * time.Millisecond, 10*time.Millisecond + 1, 250 * time.Millisecond, time.Minute} {
		h.Observe(d)
	}
	var b strings.Builder
	w := NewWriter(&b)
	w.Histogram("took_seconds", "How long it took.")
	w.Distribution("took_seconds", h, "op", "put")
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := `# HELP took_seconds How long it took.
# TYPE took_seconds histogram
took_seconds_bucket{op="put",le="0.01"} 3
took_seconds_bucket{op="put",le="0.1"} 4
took_seconds_bucket{op="put",le="1"} 5
took_seconds_bucket{op="put",le="+Inf"} 6
took_seconds_sum{op="put"} 60.27
took_seconds_count{op="put"} 6
`
	if b.String() != want {
		t.Fatalf("got\n%s\nwant\n%s", b.String(), want)
	}
	if got, err := Read(strings.NewReader(b.String())); err != nil || len(got) != 6 || got[3].Labels["le"] != "+Inf" || got[3].Value != 6 {
		t.Fatalf("reads back as %+v, %v", got, err)
	}
}

func TestAHistogramIsForManyAtOnce(t *testing.T) {
	h := NewHistogram(time.Millisecond, time.Second)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				h.Observe(500 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	var b strings.Builder
	w := NewWriter(&b)
	w.Distribution("took_seconds", h)
	_ = w.Flush()
	if want := "took_seconds_sum 4000\ntook_seconds_count 8000\n"; !strings.HasSuffix(b.String(), want) {
		t.Fatal(b.String())
	}
}

func TestBoundsThatDoNotRiseAreABug(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("they were taken")
		}
	}()
	NewHistogram(time.Second, time.Millisecond)
}

func BenchmarkObserve(b *testing.B) {
	h := NewHistogram(Latencies...)
	for b.Loop() {
		h.Observe(137 * time.Millisecond)
	}
}
