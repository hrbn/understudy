package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/lifecycle"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestStartupFailuresExitOne(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.yaml")
	invalid := filepath.Join(t.TempDir(), "invalid.yaml")
	if err := os.WriteFile(invalid, []byte("listen: :6432\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{"unknown flag", []string{"-no-such-flag"}, "flag provided but not defined"},
		{"bad log level", []string{"-log-level", "loud"}, "-log-level"},
		{"missing config", []string{"-config", missing}, "loading the config"},
		{"invalid config", []string{"-config", invalid}, "primary.address is required"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			if code := run(test.args, &output); code != lifecycle.ExitStartupFailure {
				t.Fatalf("exit code %d, want %d", code, lifecycle.ExitStartupFailure)
			}
			if !strings.Contains(output.String(), test.want) {
				t.Errorf("output %q doesn't mention %q", output.String(), test.want)
			}
		})
	}
}

func TestStatementDiscarderCountsEachStatementOnce(t *testing.T) {
	metrics := telemetry.NewMetrics()
	counter := &outcomeCounter{metrics: metrics}
	discarder := statementDiscarder{outcomes: counter}
	discarder.Send(model.StatementRecord{Kind: model.RecordStatement})
	discarder.Send(model.StatementRecord{Kind: model.RecordStatement, Reason: outcome.TooLarge})
	discarder.Send(model.StatementRecord{Kind: model.RecordQueryEnd})
	discarder.SendFinal(t.Context(), model.StatementRecord{Kind: model.RecordSessionEnd})

	for reason, want := range map[outcome.Reason]float64{outcome.CatalogNotLoaded: 1, outcome.TooLarge: 1} {
		got := testutil.ToFloat64(metrics.Statements.WithLabelValues(reason.Outcome().String(), reason.String()))
		if got != want {
			t.Errorf("statements_total{reason=%q} = %v, want %v", reason, got, want)
		}
	}
	if counter.StatementsShadowed() != 0 {
		t.Errorf("%d shadowed, want 0 before the shadow path exists", counter.StatementsShadowed())
	}
}
