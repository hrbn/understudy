package telemetry

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
)

func TestAdminEndpoints(t *testing.T) {
	metrics := NewMetrics()
	metrics.Sessions.Set(3)
	admin := NewAdmin(metrics)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = admin.Serve(listener) }()
	t.Cleanup(func() { _ = admin.Shutdown(context.Background()) })
	base := "http://" + listener.Addr().String()

	get := func(path string) (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		body, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(body)
	}

	if status, _ := get("/healthz"); status != http.StatusOK {
		t.Errorf("/healthz = %d", status)
	}
	if status, _ := get("/readyz"); status != http.StatusServiceUnavailable {
		t.Errorf("/readyz before ready = %d", status)
	}
	admin.SetReady(true)
	if status, _ := get("/readyz"); status != http.StatusOK {
		t.Errorf("/readyz when ready = %d", status)
	}
	admin.SetReady(false)
	if status, _ := get("/readyz"); status != http.StatusServiceUnavailable {
		t.Errorf("/readyz after drain = %d", status)
	}
	status, body := get("/metrics")
	if status != http.StatusOK || !strings.Contains(body, "understudy_sessions 3") || !strings.Contains(body, "go_goroutines") {
		t.Errorf("/metrics = %d, missing series", status)
	}
	if status, _ := get("/debug/pprof/"); status != http.StatusOK {
		t.Errorf("/debug/pprof/ = %d", status)
	}
}
