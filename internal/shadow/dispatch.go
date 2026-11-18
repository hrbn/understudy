package shadow

import (
	"errors"
	"log/slog"
	"sync"

	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
)

// JobReporter is admission, as the dispatcher reports to it.
type JobReporter interface {
	JobFinished(job model.Job, isSuccess bool)
}

// Dispatcher decides what happens to a job after the shadow ran it, and
// counts it. The worker calls Dispatch before it takes its next job, so a
// job is never between components.
type Dispatcher struct {
	outcomes   model.OutcomeSink
	candidates model.CandidateSink
	breaker    JobReporter
	types      *TypeMapper
	allowed    compare.AllowFunc
	logger     *slog.Logger
	metrics    *telemetry.Metrics

	// loggedShapes holds the shapes whose permission_denied was logged.
	loggedShapes sync.Map
}

// NewDispatcher returns a dispatcher. allowed may be nil, which allows no
// column-shape difference.
func NewDispatcher(outcomes model.OutcomeSink, candidates model.CandidateSink, breaker JobReporter,
	types *TypeMapper, allowed compare.AllowFunc, logger *slog.Logger, metrics *telemetry.Metrics,
) *Dispatcher {
	return &Dispatcher{
		outcomes: outcomes, candidates: candidates, breaker: breaker, types: types, allowed: allowed,
		logger: logger, metrics: metrics,
	}
}

// Dispatch handles one finished job: it reports the attempt to the breaker,
// then answers a recheck's S′ or counts the statement and runs the first
// pass.
func (d *Dispatcher) Dispatch(job model.Job, result model.Result, err error) {
	if errors.Is(err, ErrDrained) {
		dropJob(d.outcomes, job, outcome.Drain)
		return
	}
	isInfrastructure := err != nil ||
		(result.SQLSTATE.Failed() && compare.Classify(result.SQLSTATE) == compare.Infrastructure)
	d.breaker.JobFinished(job, !isInfrastructure)
	if err == nil {
		result.Digest.Columns = d.types.PrimaryColumns(result.Digest.Columns)
	}
	if job.IsRecheck() {
		sendReply(job, model.JobReply{Result: result, Err: err})
		return
	}
	shape := job.Query.Shape
	if err != nil {
		d.logger.Debug("shadow job failed", "shape", shape, "err", err)
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Dropped, outcome.ShadowFailed)
		return
	}
	if result.SQLSTATE.Failed() {
		if category := compare.Classify(result.SQLSTATE); category != compare.QueryError {
			d.countShadowFailure(shape, category, result.SQLSTATE)
			return
		}
	}

	decision := compare.FirstPass(job.P0.Digest, result.Digest, job.P0.SQLSTATE, result.SQLSTATE, d.allowed)
	switch decision.Result {
	case compare.PrimaryFailure:
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Skipped, outcome.PrimaryFailed)
		return
	case compare.ShadowFailure:
		d.countShadowFailure(shape, decision.Category, result.SQLSTATE)
		return
	}
	d.outcomes.Outcome(shape, outcome.Eligible, outcome.Shadowed, 0)
	d.outcomes.ObserveLatency(job.P0.Duration, result.Duration)
	if d.metrics != nil {
		d.metrics.StatementDuration.WithLabelValues("primary").Observe(job.P0.Duration.Seconds())
		d.metrics.StatementDuration.WithLabelValues("shadow").Observe(result.Duration.Seconds())
		label := decision.Result.String()
		if decision.Result == compare.Match && decision.Class == outcome.Representation {
			label = "representation"
		}
		d.metrics.Comparisons.WithLabelValues(label).Inc()
	}
	switch decision.Result {
	case compare.Match:
		d.outcomes.Class(shape, decision.Class, nil)
	case compare.ColumnShapeMismatch:
		d.outcomes.Class(shape, outcome.ColumnShape, &model.Example{Primary: job.P0, Shadow: result})
	case compare.Candidate:
		d.candidates.Offer(model.Candidate{Query: job.Query, P0: job.P0, S: result, Stamp: job.Stamp})
	}
}

// countShadowFailure counts S failing outside the query-error category,
// as the SQLSTATE classes table says.
func (d *Dispatcher) countShadowFailure(shape string, category compare.Category, code model.SQLSTATE) {
	switch category {
	case compare.TimeoutOrLock:
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Dropped, outcome.ShadowTimeout)
	case compare.Configuration:
		if _, isLogged := d.loggedShapes.LoadOrStore(shape, true); !isLogged {
			d.logger.Warn("shadow role can't run a statement", "shape", shape, "sqlstate", string(code))
		}
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Skipped, outcome.PermissionDenied)
	case compare.ReadOnlyViolation:
		d.logger.Error("a shadowed statement tried to write: classifier bug", "shape", shape, "sqlstate", string(code))
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Skipped, outcome.WriteBlocked)
	default:
		d.outcomes.Outcome(shape, outcome.Eligible, outcome.Dropped, outcome.ShadowFailed)
	}
}

// dropJob counts a job dropped before or instead of running, or tells the
// recheck that sent it.
func dropJob(outcomes model.OutcomeSink, job model.Job, reason outcome.Reason) {
	if job.IsRecheck() {
		sendReply(job, model.JobReply{Dropped: reason})
		return
	}
	outcomes.Outcome(job.Query.Shape, outcome.Eligible, outcome.Dropped, reason)
}

// sendReply never blocks: the recheck makes the channel with room for its
// one reply.
func sendReply(job model.Job, reply model.JobReply) {
	select {
	case job.Reply <- reply:
	default:
	}
}
