package model

import (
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
