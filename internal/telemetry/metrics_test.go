package telemetry

import (
	"strings"
	"testing"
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
