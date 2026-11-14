package model

import (
	"context"
	"time"

	"github.com/hrbn/understudy/internal/outcome"
)

// Charger records time the proxy spent on the primary for its own work:
// WAL samples, catalog refreshes, progress polls and rechecks. Kind is
// "sampler", "catalog", "progress" or "recheck".
type Charger interface {
	Charge(kind string, d time.Duration)
}

// PrimaryTimeObserver receives the primary duration of each client
// statement, which funds the recheck budget.
type PrimaryTimeObserver interface {
	ObservePrimary(d time.Duration)
}

// OutcomeSink counts what happened to each statement. An empty shape means
// the statement was counted before the classifier computed one.
type OutcomeSink interface {
	Seen()
	Outcome(shape string, kind outcome.Kind, result outcome.Outcome, reason outcome.Reason)
	Class(shape string, class outcome.Class, example *Example)
	// DescribeShape gives a shape's normalized SQL, for the report. The
	// classifier calls it once per shape it parses.
	DescribeShape(shape, sql string)
	// ObserveLatency gives both sides' durations of one shadowed statement.
	ObserveLatency(primary, shadow time.Duration)
}

// CandidateSink receives first-pass differences for recheck.
type CandidateSink interface {
	Offer(candidate Candidate)
}

// Example is the evidence kept for a confirmed mismatch: P2's rows and S's
// rows, both up to the example byte limit.
type Example struct {
	Primary Result
	Shadow  Result
}

// RecordSink receives statement records from sessions. Send never blocks: it
// returns false when the record was dropped (a full channel or the in-flight
// byte limit), and the session counts it as dropped with
// classifier_backlog. SendFinal delivers the end-of-session record and may
// wait, until ctx ends.
type RecordSink interface {
	Send(record StatementRecord) bool
	SendFinal(ctx context.Context, record StatementRecord)
}

// JobSink receives shadow jobs. Submit never blocks: a job it can't take is
// dropped and counted with its reason.
type JobSink interface {
	Submit(job Job)
}

// BreakerReporter receives the result of every attempt on the shadow: a job a
// worker ran, a progress poll, a shadow catalog refresh or a reconnect. ok is
// false only for an infrastructure failure. ForceTrip holds the breaker open
// until Release is called with the same reason, as preflight does while a
// table resynchronizes.
type BreakerReporter interface {
	Attempt(ok bool)
	ForceTrip(reason string)
	Release(reason string)
}

// RunHealth receives what preflight learns about the subscription during the
// run, for the verdict and the report.
type RunHealth interface {
	SetSubscriptionError(isFailing bool)
	AddWarning(text string)
}

// Drainer is a session that can be asked to close at its next idle point,
// and to close regardless at the deadline.
type Drainer interface {
	Drain(deadline time.Time)
}

// SessionRegistry tracks live sessions for drain.
type SessionRegistry interface {
	Add(id uint64, session Drainer)
	Remove(id uint64)
}
