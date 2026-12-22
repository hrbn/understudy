package telemetry

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricNamesUsePrefix(t *testing.T) {
	metrics := NewMetrics()
	metrics.Statements.WithLabelValues("skipped", "not_select").Inc()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var ours int
	for _, family := range families {
		name := family.GetName()
		if strings.HasPrefix(name, "go_") || strings.HasPrefix(name, "process_") {
			continue
		}
		ours++
		if !strings.HasPrefix(name, "understudy_") {
			t.Errorf("metric %s lacks the understudy_ prefix", name)
		}
	}
	if ours == 0 {
		t.Fatal("no understudy metrics gathered")
	}
}

func TestUsageChargerCountsUsedTime(t *testing.T) {
	metrics := NewMetrics()
	charger := UsageCharger{Metrics: metrics}
	charger.Charge("sampler", 250*time.Millisecond)
	charger.Charge("catalog", 250*time.Millisecond)
	if got := testutil.ToFloat64(metrics.BudgetSeconds.WithLabelValues("used")); got != 0.5 {
		t.Fatalf("budget used = %v, want 0.5", got)
	}
}
