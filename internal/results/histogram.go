package results

import (
	"slices"
	"time"
)

// latencyBounds are the latency histogram's bucket upper bounds: 100 µs
// doubling to about 13 s, the same as statement_duration_seconds.
var latencyBounds = func() []time.Duration {
	bounds := make([]time.Duration, 18)
	bound := 100 * time.Microsecond
	for i := range bounds {
		bounds[i] = bound
		bound *= 2
	}
	return bounds
}()

// Histogram counts durations into latencyBounds. Counts has one more entry
// than Bounds: the last counts durations above every bound.
type Histogram struct {
	Bounds []time.Duration
	Counts []int64
}

// NewHistogram returns an empty latency histogram.
func NewHistogram() Histogram {
	return Histogram{Bounds: latencyBounds, Counts: make([]int64, len(latencyBounds)+1)}
}

// Observe counts one duration in the first bucket whose bound is at least
// d.
func (h *Histogram) Observe(d time.Duration) {
	bucket, _ := slices.BinarySearch(h.Bounds, d)
	h.Counts[bucket]++
}

// Total is the number of durations counted.
func (h Histogram) Total() int64 {
	var total int64
	for _, count := range h.Counts {
		total += count
	}
	return total
}

// Quantile returns the upper bound of the bucket holding quantile q (0 to
// 1), and false when the histogram is empty or q lands above every bound.
func (h Histogram) Quantile(q float64) (time.Duration, bool) {
	total := h.Total()
	if total == 0 {
		return 0, false
	}
	rank := int64(q * float64(total))
	if rank >= total {
		rank = total - 1
	}
	var below int64
	for i, count := range h.Counts {
		below += count
		if below > rank {
			if i == len(h.Bounds) {
				return 0, false
			}
			return h.Bounds[i], true
		}
	}
	return 0, false
}

func (h Histogram) clone() Histogram {
	return Histogram{Bounds: h.Bounds, Counts: slices.Clone(h.Counts)}
}
