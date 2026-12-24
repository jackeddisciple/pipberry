package bench

import (
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"strings"
	"time"
)

// Histogram counts durations by the microsecond, in buckets at most 1/64
// wider than what they hold. The zero value is ready.
type Histogram struct {
	n   []uint64
	all uint64
	sum time.Duration
	max time.Duration
}

const subBits = 6

func bucketOf(us uint64) int {
	shift := max(bits.Len64(us)-subBits-1, 0)
	return shift<<subBits + int(us>>shift)
}

// upper is the largest value a bucket holds.
func upper(bucket int) uint64 {
	shift := max(bucket>>subBits-1, 0)
	return uint64(bucket-shift<<subBits+1)<<shift - 1
}

func (h *Histogram) Record(d time.Duration) {
	d = max(d, 0)
	h.add(bucketOf(uint64(d.Microseconds())), 1)
	h.sum += d
	h.max = max(h.max, d)
}

func (h *Histogram) add(bucket int, n uint64) {
	if bucket >= len(h.n) {
		h.n = append(h.n, make([]uint64, bucket+1-len(h.n))...)
	}
	h.n[bucket] += n
	h.all += n
}

func (h *Histogram) Count() uint64 { return h.all }

func (h *Histogram) Max() time.Duration { return h.max }

func (h *Histogram) Mean() time.Duration {
	if h.all == 0 {
		return 0
	}
	return h.sum / time.Duration(h.all)
}

// Quantile is a duration that at least a share q of all are no longer than.
func (h *Histogram) Quantile(q float64) time.Duration {
	rank := uint64(math.Ceil(q * float64(h.all)))
	seen := uint64(0)
	for i, n := range h.n {
		if seen += n; n > 0 && seen >= rank {
			return min(time.Duration(upper(i))*time.Microsecond, h.max)
		}
	}
	return h.max
}

type histogramJSON struct {
	SumUs int64 `json:"sum_us"`
	MaxUs int64 `json:"max_us"`
	// Buckets has the largest value of each that is not empty and its count,
	// like 1023:5. It is text to stay on one line.
	Buckets string `json:"buckets_us"`
}

func (h *Histogram) MarshalJSON() ([]byte, error) {
	var buckets []string
	for i, n := range h.n {
		if n > 0 {
			buckets = append(buckets, fmt.Sprintf("%d:%d", upper(i), n))
		}
	}
	return json.Marshal(histogramJSON{SumUs: h.sum.Microseconds(), MaxUs: h.max.Microseconds(), Buckets: strings.Join(buckets, " ")})
}

func (h *Histogram) UnmarshalJSON(raw []byte) error {
	var in histogramJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return err
	}
	*h = Histogram{sum: time.Duration(in.SumUs) * time.Microsecond, max: time.Duration(in.MaxUs) * time.Microsecond}
	for b := range strings.FieldsSeq(in.Buckets) {
		var end, n uint64
		if _, err := fmt.Sscanf(b, "%d:%d", &end, &n); err != nil || end > math.MaxInt64/1000 || upper(bucketOf(end)) != end {
			return fmt.Errorf("bench: no bucket is %q", b)
		}
		h.add(bucketOf(end), n)
	}
	return nil
}
