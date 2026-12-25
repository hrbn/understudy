package telemetry

import (
	"maps"
	"sync"
	"time"
)

// Overhead counts the proxy's own queries on the primary that the recheck
// budget doesn't pay for: WAL samples, catalog refreshes and, with the slot
// progress source, progress polls. Each is a small catalog or function
// query, bounded by its interval, so the report states their count and time
// apart from the 1% the rechecks may spend. It implements model.Charger.
type Overhead struct {
	metrics *Metrics

	mutex  sync.Mutex
	byKind map[string]OverheadTotal
}

// OverheadTotal is one kind's queries and the time they took, measured by
// the proxy, so it includes the network round trip.
type OverheadTotal struct {
	Queries int64
	Time    time.Duration
}

// NewOverhead returns an empty counter. metrics may be nil in tests.
func NewOverhead(metrics *Metrics) *Overhead {
	return &Overhead{metrics: metrics, byKind: map[string]OverheadTotal{}}
}

// Charge counts one query of kind that took d.
func (o *Overhead) Charge(kind string, d time.Duration) {
	d = max(d, 0)
	if o.metrics != nil {
		o.metrics.OverheadQueries.WithLabelValues(kind).Inc()
		o.metrics.OverheadSeconds.WithLabelValues(kind).Add(d.Seconds())
	}
	o.mutex.Lock()
	defer o.mutex.Unlock()
	total := o.byKind[kind]
	total.Queries++
	total.Time += d
	o.byKind[kind] = total
}

// Totals returns the counts so far, by kind.
func (o *Overhead) Totals() map[string]OverheadTotal {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return maps.Clone(o.byKind)
}
