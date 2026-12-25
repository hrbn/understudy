package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/lifecycle"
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

func TestHealthcheckMode(t *testing.T) {
	statusByPath := map[string]int{"/readyz": http.StatusOK, "/notready": http.StatusServiceUnavailable}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(statusByPath[request.URL.Path])
	}))
	defer server.Close()
	for _, test := range []struct {
		url  string
		want int
	}{
		{server.URL + "/readyz", 0},
		{server.URL + "/notready", 1},
		{"http://127.0.0.1:1/readyz", 1},
	} {
		var output bytes.Buffer
		if code := run([]string{"-healthcheck", test.url}, &output); code != test.want {
			t.Errorf("%s: exit code %d, want %d (%s)", test.url, code, test.want, output.String())
		}
	}
}

// -markdown renders a JSON report's Markdown beside it, matching what the
// run wrote.
func TestMarkdownMode(t *testing.T) {
	golden := filepath.Join("..", "..", "internal", "report", "testdata")
	source, err := os.ReadFile(filepath.Join(golden, "report.golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	jsonPath := filepath.Join(t.TempDir(), "report.json")
	if err := os.WriteFile(jsonPath, source, 0o600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if code := run([]string{"-markdown", jsonPath}, &output); code != 0 {
		t.Fatalf("exit code %d: %s", code, output.String())
	}
	got, err := os.ReadFile(strings.TrimSuffix(jsonPath, ".json") + ".md")
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(filepath.Join(golden, "report.golden.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Error("the Markdown rendered from the golden JSON differs from the golden Markdown")
	}
	if code := run([]string{"-markdown", filepath.Join(t.TempDir(), "report.txt")}, &output); code != 1 {
		t.Errorf("a non-JSON path gave exit code %d, want 1", code)
	}
}
