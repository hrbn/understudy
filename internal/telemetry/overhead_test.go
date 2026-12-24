package telemetry

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestOverheadCountsByKind(t *testing.T) {
	metrics := NewMetrics()
	overhead := NewOverhead(metrics)
	overhead.Charge("sampler", 300*time.Microsecond)
	overhead.Charge("sampler", 200*time.Microsecond)
	overhead.Charge("catalog", 4*time.Millisecond)
	overhead.Charge("catalog", -time.Millisecond)

	totals := overhead.Totals()
	if got := totals["sampler"]; got.Queries != 2 || got.Time != 500*time.Microsecond {
		t.Errorf("sampler %+v, want 2 queries and 500µs", got)
	}
	if got := totals["catalog"]; got.Queries != 2 || got.Time != 4*time.Millisecond {
		t.Errorf("catalog %+v, want 2 queries and 4ms (a negative time counts as zero)", got)
	}
	if got := testutil.ToFloat64(metrics.OverheadQueries.WithLabelValues("sampler")); got != 2 {
		t.Errorf("primary_overhead_queries_total{kind=sampler} = %v", got)
	}
	if got := testutil.ToFloat64(metrics.OverheadSeconds.WithLabelValues("catalog")); got != 0.004 {
		t.Errorf("primary_overhead_seconds_total{kind=catalog} = %v", got)
	}
	totals["sampler"] = OverheadTotal{}
	if overhead.Totals()["sampler"].Queries != 2 {
		t.Error("Totals returned the counter's own map")
	}
}
