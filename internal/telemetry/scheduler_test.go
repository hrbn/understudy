package telemetry

import (
	"math"
	"runtime/metrics"
	"slices"
	"testing"
)

func TestRebucket(t *testing.T) {
	histogram := &metrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), 0, 1e-6, 1e-3, 2e-3, math.Inf(1)},
		Counts:  []uint64{0, 5, 3, 2, 1},
	}
	cumulativeByBound, total, sum := rebucket(histogram, []float64{1e-3, 1e-2})

	// [0, 1 µs) and [1 µs, 1 ms) end at or under 1 ms; [1 ms, 2 ms) ends
	// under 10 ms; [2 ms, +Inf) is above every bound.
	if got := cumulativeByBound[1e-3]; got != 8 {
		t.Errorf("le 1 ms = %d, want 8", got)
	}
	if got := cumulativeByBound[1e-2]; got != 10 {
		t.Errorf("le 10 ms = %d, want 10", got)
	}
	if total != 11 {
		t.Errorf("total = %d, want 11", total)
	}
	wantSum := 5*0.5e-6 + 3*(1e-6+1e-3)/2 + 2*1.5e-3 + 1*2e-3
	if math.Abs(sum-wantSum) > 1e-12 {
		t.Errorf("sum = %g, want %g", sum, wantSum)
	}
}

func TestSchedulerLatencyUsesTheForwardDelayBuckets(t *testing.T) {
	metricFamilies, err := NewMetrics().Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range metricFamilies {
		if family.GetName() != "understudy_scheduler_latency_seconds" {
			continue
		}
		histogram := family.GetMetric()[0].GetHistogram()
		var upperBounds []float64
		var previous uint64
		for _, bucket := range histogram.GetBucket() {
			upperBounds = append(upperBounds, bucket.GetUpperBound())
			if bucket.GetCumulativeCount() < previous {
				t.Errorf("bucket %g count %d is below the previous bucket's %d", bucket.GetUpperBound(), bucket.GetCumulativeCount(), previous)
			}
			previous = bucket.GetCumulativeCount()
		}
		if !slices.Equal(upperBounds, delayBuckets) {
			t.Errorf("upper bounds %v, want %v", upperBounds, delayBuckets)
		}
		if histogram.GetSampleCount() < previous {
			t.Errorf("sample count %d is below the last bucket's %d", histogram.GetSampleCount(), previous)
		}
		return
	}
	t.Fatal("understudy_scheduler_latency_seconds is not registered")
}
