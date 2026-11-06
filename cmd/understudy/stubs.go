package main

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
)

// The classifier and the results store arrive in milestone 2. Until then
// these stand-ins count statements in the metrics and discard the records.

// outcomeCounter is the milestone 1 OutcomeSink: it increments
// statements_total and keeps the run-wide counts that run.max_statements and
// run.max_shadowed use.
type outcomeCounter struct {
	metrics  *telemetry.Metrics
	seen     atomic.Int64
	shadowed atomic.Int64
}

func (c *outcomeCounter) Seen() { c.seen.Add(1) }

func (c *outcomeCounter) Outcome(_ string, _ outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	if result == outcome.Shadowed {
		c.shadowed.Add(1)
	}
	c.metrics.Statements.WithLabelValues(result.String(), reason.String()).Inc()
}

func (c *outcomeCounter) Class(string, outcome.Class, *model.Example) {}

func (c *outcomeCounter) StatementsSeen() int64     { return c.seen.Load() }
func (c *outcomeCounter) StatementsShadowed() int64 { return c.shadowed.Load() }

// statementDiscarder is the milestone 1 RecordSink. A statement record
// counts as skipped with catalog_not_loaded, unless the session already
// gave it a reason (too_large, large_message), which it keeps.
type statementDiscarder struct {
	outcomes *outcomeCounter
}

func (d statementDiscarder) Send(record model.StatementRecord) bool {
	if record.Kind != model.RecordStatement {
		return true
	}
	reason := record.Reason
	if reason == 0 {
		reason = outcome.CatalogNotLoaded
	}
	d.outcomes.Outcome("", outcome.Unknown, reason.Outcome(), reason)
	return true
}

func (d statementDiscarder) SendFinal(_ context.Context, record model.StatementRecord) {
	d.Send(record)
}

// primaryTimeDiscarder is the PrimaryTimeObserver until the recheck budget
// exists (milestone 3).
type primaryTimeDiscarder struct{}

func (primaryTimeDiscarder) ObservePrimary(time.Duration) {}
