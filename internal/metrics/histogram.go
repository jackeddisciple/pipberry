package metrics

import (
	"slices"
	"strconv"
	"sync/atomic"
	"time"
)

// Latencies are bounds for anything that waits on an object store, with most
// of them where a flush interval and one or two requests add up.
var Latencies = []time.Duration{
	time.Millisecond, 2500 * time.Microsecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond, 500 * time.Millisecond, 750 * time.Millisecond,
	time.Second, 1500 * time.Millisecond, 2500 * time.Millisecond, 5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute,
}

// Histogram counts durations by the first bound they do not pass. It is safe
// for concurrent use and takes no lock.
type Histogram struct {
	bounds []time.Duration
	// counts has one more than there are bounds, for what passes them all.
	counts []atomic.Uint64
	// micros do not overflow in any lifetime. Nanoseconds would.
	micros atomic.Uint64
}

func NewHistogram(bounds ...time.Duration) *Histogram {
	if !slices.IsSorted(bounds) {
		panic("metrics: the bounds of a histogram have to rise")
	}
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
}

func (h *Histogram) Observe(d time.Duration) {
	d = max(d, 0)
	i, _ := slices.BinarySearch(h.bounds, d)
	h.counts[i].Add(1)
	h.micros.Add(uint64(d.Microseconds()))
}

func (h *Histogram) Count() (n uint64) {
	for i := range h.counts {
		n += h.counts[i].Load()
	}
	return n
}

// Histogram introduces one. A Distribution for each set of labels follows.
func (w *Writer) Histogram(name, help string) { w.head(name, "histogram", help) }

func (w *Writer) Distribution(name string, h *Histogram, labels ...string) {
	with := append(slices.Clone(labels), "le", "")
	var n uint64
	for i := range h.counts {
		n += h.counts[i].Load()
		with[len(with)-1] = "+Inf"
		if i < len(h.bounds) {
			with[len(with)-1] = strconv.FormatFloat(h.bounds[i].Seconds(), 'g', -1, 64)
		}
		w.Sample(name+"_bucket", float64(n), with...)
	}
	w.Sample(name+"_sum", float64(h.micros.Load())/1e6, labels...)
	w.Sample(name+"_count", float64(n), labels...)
}
