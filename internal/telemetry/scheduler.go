package telemetry

import (
	"math"
	"runtime/metrics"

	"github.com/prometheus/client_golang/prometheus"
)

const schedulerLatencyName = "/sched/latencies:seconds"

// schedulerLatency exports the Go runtime's scheduling latency: how long
// goroutines waited, runnable, before a thread ran them. A session
// goroutine that waits here hasn't read its next message yet, so the wait
// is outside understudy_forward_delay_seconds; together the two cover the
// proxy's share of a client's latency.
//
// The Prometheus Go collector exports the same runtime metric, but in
// powers of 10. This collector uses the forward delay's buckets, so the two
// can be compared bucket for bucket.
type schedulerLatency struct {
	description *prometheus.Desc
	upperBounds []float64
}

func newSchedulerLatency(upperBounds []float64) *schedulerLatency {
	return &schedulerLatency{
		description: prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "scheduler_latency_seconds"),
			"Time goroutines spent runnable before running, from the Go runtime's "+schedulerLatencyName+".", nil, nil),
		upperBounds: upperBounds,
	}
}

// Describe implements prometheus.Collector.
func (s *schedulerLatency) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- s.description
}

// Collect implements prometheus.Collector.
func (s *schedulerLatency) Collect(collected chan<- prometheus.Metric) {
	samples := []metrics.Sample{{Name: schedulerLatencyName}}
	metrics.Read(samples)
	if samples[0].Value.Kind() != metrics.KindFloat64Histogram {
		return
	}
	cumulativeByBound, total, sum := rebucket(samples[0].Value.Float64Histogram(), s.upperBounds)
	collected <- prometheus.MustNewConstHistogram(s.description, total, sum, cumulativeByBound)
}

// rebucket moves a runtime histogram into Prometheus buckets with the given
// upper bounds. A runtime bucket covers [Buckets[i], Buckets[i+1]) and is
// counted under the first bound at or above its upper edge, so a count is
// never placed under a bound smaller than its values. Runtime buckets above
// the last bound count only toward the total. The runtime keeps no sum, so
// the sum is estimated from bucket midpoints, or the lower edge for an
// unbounded bucket.
func rebucket(histogram *metrics.Float64Histogram, upperBounds []float64) (cumulativeByBound map[float64]uint64, total uint64, sum float64) {
	perBound := make([]uint64, len(upperBounds))
	for i, count := range histogram.Counts {
		if count == 0 {
			continue
		}
		lower, upper := histogram.Buckets[i], histogram.Buckets[i+1]
		total += count
		switch {
		case math.IsInf(lower, -1):
			sum += 0
		case math.IsInf(upper, 1):
			sum += float64(count) * lower
		default:
			sum += float64(count) * (lower + upper) / 2
		}
		for j, bound := range upperBounds {
			if upper <= bound {
				perBound[j] += count
				break
			}
		}
	}
	cumulativeByBound = make(map[float64]uint64, len(upperBounds))
	var running uint64
	for j, bound := range upperBounds {
		running += perBound[j]
		cumulativeByBound[bound] = running
	}
	return cumulativeByBound, total, sum
}
