package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/lifecycle"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/wal"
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

func TestUnverifiedCandidates(t *testing.T) {
	recorder := &classRecorder{}
	unverifiedCandidates{outcomes: recorder}.Offer(model.Candidate{Query: model.Query{Shape: "shape"}})
	if len(recorder.classes) != 1 || recorder.classes[0] != outcome.UnverifiedBudget {
		t.Errorf("classes = %v, want [unverified_budget]", recorder.classes)
	}
}

type classRecorder struct {
	classes []outcome.Class
}

func (r *classRecorder) Seen()                                                         {}
func (r *classRecorder) Outcome(string, outcome.Kind, outcome.Outcome, outcome.Reason) {}
func (r *classRecorder) Class(_ string, class outcome.Class, _ *model.Example) {
	r.classes = append(r.classes, class)
}

func TestProgressWaitsForTheShadowCatalog(t *testing.T) {
	var snapshot *catalog.Snapshot
	progress := &lazySubscriptionProgress{
		querier: valueQuerier{value: "0/16B3748"}, subscription: "understudy",
		snapshots: func() *catalog.Snapshot { return snapshot },
	}
	if _, err := progress.Applied(t.Context()); !errors.Is(err, wal.ErrNoProgress) {
		t.Fatalf("before the shadow catalog loads: err = %v, want ErrNoProgress", err)
	}
	snapshot = catalog.NewSnapshot(catalog.Parts{ID: 1, ServerVersionNum: 180001})
	applied, err := progress.Applied(t.Context())
	if err != nil || applied.String() != "0/16B3748" {
		t.Errorf("Applied = %v, %v", applied, err)
	}
}

type valueQuerier struct {
	value string
}

func (q valueQuerier) QueryValue(context.Context, string, ...string) (string, bool, error) {
	return q.value, true, nil
}
