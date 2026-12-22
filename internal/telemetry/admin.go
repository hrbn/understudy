package telemetry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/pprof"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Admin serves /metrics, /healthz, /readyz and /debug/pprof on the admin
// address, which is localhost by default.
type Admin struct {
	server  *http.Server
	isReady atomic.Bool
}

// NewAdmin builds the admin server. It starts not ready.
func NewAdmin(metrics *Metrics) *Admin {
	admin := &Admin{}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(writer http.ResponseWriter, _ *http.Request) {
		if !admin.isReady.Load() {
			http.Error(writer, "not ready\n", http.StatusServiceUnavailable)
			return
		}
		_, _ = writer.Write([]byte("ready\n"))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	admin.server = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return admin
}

// SetReady sets what /readyz reports: ready while the listener accepts
// connections and the proxy isn't draining.
func (a *Admin) SetReady(isReady bool) { a.isReady.Store(isReady) }

// Serve serves until Shutdown. It returns nil after Shutdown.
func (a *Admin) Serve(listener net.Listener) error {
	if err := a.server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Shutdown stops the server, waiting for requests in flight until ctx ends.
func (a *Admin) Shutdown(ctx context.Context) error { return a.server.Shutdown(ctx) }
