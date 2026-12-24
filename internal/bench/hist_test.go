package bench

import (
	"encoding/json"
	"math"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func TestBucketsFollowEachOther(t *testing.T) {
	next := uint64(0)
	for i := range 2000 {
		if bucketOf(next) != i || bucketOf(upper(i)) != i {
			t.Fatalf("bucket %d starts at %d and ends at %d: %d %d", i, next, upper(i), bucketOf(next), bucketOf(upper(i)))
		}
		if width := upper(i) - next + 1; width > max(1, next/64) {
			t.Fatalf("bucket %d at %d is %d wide", i, next, width)
		}
		next = upper(i) + 1
	}
	if got := bucketOf(math.MaxInt64 / 1000); upper(got) < math.MaxInt64/1000 {
		t.Fatal("the longest duration does not fit")
	}
}

func TestQuantiles(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		us := rapid.SliceOfN(rapid.Int64Range(0, 100_000_000), 1, 500).Draw(t, "us")
		var h Histogram
		for _, v := range us {
			h.Record(time.Duration(v) * time.Microsecond)
		}
		slices.Sort(us)
		for _, q := range []float64{0.001, 0.5, 0.95, 0.99, 0.999, 1} {
			want := us[int(math.Ceil(q*float64(len(us))))-1]
			got := h.Quantile(q).Microseconds()
			if got < want || float64(got) > float64(want)*(1+1.0/64)+1 {
				t.Fatalf("p%v of %d is %d, want %d", 100*q, len(us), got, want)
			}
		}
		if h.Max().Microseconds() != us[len(us)-1] || h.Count() != uint64(len(us)) {
			t.Fatalf("max %v of %d", h.Max(), h.Count())
		}
		raw, err := json.Marshal(&h)
		if err != nil {
			t.Fatal(err)
		}
		var back Histogram
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		if back.Quantile(0.5) != h.Quantile(0.5) || back.Quantile(1) != h.Quantile(1) || back.Mean() != h.Mean() || back.Count() != h.Count() {
			t.Fatalf("%s reads back as %+v", raw, back)
		}
	})
}

func TestAnEmptyHistogram(t *testing.T) {
	var h Histogram
	if h.Quantile(0.99) != 0 || h.Mean() != 0 || h.Max() != 0 {
		t.Fatal("something in nothing")
	}
	if err := json.Unmarshal([]byte(`{"buckets_us":"129:1"}`), &h); err != nil || h.Count() != 1 {
		t.Fatal(err)
	}
	for _, bad := range []string{"128:1", "129", "129:x", "18446744073709551615:1"} {
		if err := json.Unmarshal([]byte(`{"buckets_us":"`+bad+`"}`), &h); err == nil {
			t.Errorf("%s is a bucket", bad)
		}
	}
}
