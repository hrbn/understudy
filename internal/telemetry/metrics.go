// Package telemetry holds the Prometheus metrics and, from milestone 1, the
// logger and the admin HTTP listener.
package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const namespace = "understudy"

// Metrics is every metric in the design document's Telemetry table. No
// metric is labelled by query shape, because the number of shapes is
// unbounded.
type Metrics struct {
	Registry *prometheus.Registry

	ForwardDelay       *prometheus.HistogramVec
	Sessions           prometheus.Gauge
	Statements         *prometheus.CounterVec
	StatementsSeen     prometheus.Counter
	GateJobs           prometheus.Gauge
	GateBytes          prometheus.Gauge
	ShadowLagBytes     prometheus.Gauge
	ShadowLagSeconds   prometheus.Gauge
	StatementDuration  *prometheus.HistogramVec
	Comparisons        *prometheus.CounterVec
	Rechecks           *prometheus.CounterVec
	BudgetSeconds      *prometheus.CounterVec
	BreakerState       prometheus.Gauge
	BreakerTransitions *prometheus.CounterVec
	SubscriptionErrors prometheus.Gauge
	SubscriptionWorker prometheus.Gauge
}

// delayBuckets doubles from about 8 µs to 128 ms. It has a bound at exactly
// 1 ms, the line the G2 check in test/integration draws.
var delayBuckets = prometheus.ExponentialBuckets(1e-3/128, 2, 15)

// NewMetrics registers every metric, plus the scheduler latency and the Go
// runtime and process collectors, on a new registry.
func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	metrics := &Metrics{
		Registry: registry,
		ForwardDelay: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "forward_delay_seconds",
			Help:    "Time a message spends in the proxy, by direction.",
			Buckets: delayBuckets,
		}, []string{"direction"}),
		Sessions: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "sessions", Help: "Open client sessions.",
		}),
		Statements: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "statements_total",
			Help: "Statements by outcome and reason.",
		}, []string{"outcome", "reason"}),
		StatementsSeen: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "statements_seen_total",
			Help: "Statements the proxy saw, counted as each completes. Once outcomes catch up, statements_total sums to this.",
		}),
		GateJobs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "gate_jobs", Help: "Shadow jobs waiting in the gate and the ready queue.",
		}),
		GateBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "gate_bytes", Help: "Bytes held by shadow jobs in the gate and the ready queue.",
		}),
		ShadowLagBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "shadow_lag_bytes",
			Help: "Newest WAL sample minus the shadow's applied position.",
		}),
		ShadowLagSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "shadow_lag_seconds",
			Help: "Age of the oldest WAL sample the shadow hasn't applied.",
		}),
		StatementDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "statement_duration_seconds",
			Help:    "Statement duration by side.",
			Buckets: prometheus.ExponentialBuckets(100e-6, 2, 18),
		}, []string{"side"}),
		Comparisons: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "comparisons_total", Help: "First-pass comparisons by result.",
		}, []string{"result"}),
		Rechecks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "rechecks_total", Help: "Recheck rounds and final results by outcome.",
		}, []string{"outcome"}),
		BudgetSeconds: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "budget_seconds_total",
			Help: "Recheck budget earned (available) and primary time spent by the proxy (used).",
		}, []string{"kind"}),
		BreakerState: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "breaker_state",
			Help: "Admission state: 0 Normal, 1 Tripped, 2 HalfOpen, 3 Draining.",
		}),
		BreakerTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "breaker_transitions_total", Help: "Admission state transitions.",
		}, []string{"to"}),
		SubscriptionErrors: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "subscription_apply_errors", Help: "Apply errors reported by the subscription.",
		}),
		SubscriptionWorker: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "subscription_worker_up", Help: "1 while the subscription's apply worker runs.",
		}),
	}
	for _, collector := range []prometheus.Collector{
		metrics.ForwardDelay, metrics.Sessions, metrics.Statements, metrics.StatementsSeen, metrics.GateJobs, metrics.GateBytes,
		metrics.ShadowLagBytes, metrics.ShadowLagSeconds, metrics.StatementDuration, metrics.Comparisons,
		metrics.Rechecks, metrics.BudgetSeconds, metrics.BreakerState, metrics.BreakerTransitions,
		metrics.SubscriptionErrors, metrics.SubscriptionWorker,
		newSchedulerLatency(delayBuckets),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	} {
		registry.MustRegister(collector)
	}
	return metrics
}

// UsageCharger is the model.Charger used until the recheck budget exists
// (milestone 3): it only adds each charge to budget_seconds_total{kind="used"}.
type UsageCharger struct {
	Metrics *Metrics
}

// Charge adds the duration to the budget's used time, whatever its kind.
func (c UsageCharger) Charge(_ string, d time.Duration) {
	c.Metrics.BudgetSeconds.WithLabelValues("used").Add(d.Seconds())
}
