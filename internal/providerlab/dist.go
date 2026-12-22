package providerlab

import (
	"slices"
	"time"
)

// Quantiles are the points a distribution is kept at, in parts per ten
// thousand.
var Quantiles = [...]int{0, 1000, 2500, 5000, 7500, 9000, 9500, 9900, 9990, 10000}

// Dist is a latency distribution: how many samples, and its Quantiles in
// microseconds.
type Dist struct {
	N  int                    `json:"n"`
	Us [len(Quantiles)]uint64 `json:"us"`
}

// At is the quantile q, which must be one of Quantiles.
func (d Dist) At(q int) time.Duration {
	i, ok := slices.BinarySearch(Quantiles[:], q)
	if !ok {
		panic("providerlab: that quantile is not kept")
	}
	return time.Duration(d.Us[i]) * time.Microsecond
}
