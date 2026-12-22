// Package recheck decides whether a first-pass difference is real or caused
// by the shadow lagging. Milestone 0 has the round state machine; the budget,
// scheduler and connection pool come in milestone 3.
package recheck

import (
	"context"
	"time"

	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// PrimaryQuerier runs a confirming read (P2) on the primary under the recheck
// role, inside BEGIN READ ONLY with the query's settings and the given
// statement timeout. An error means the read didn't complete (connection
// lost, context ended); a server-side error is reported in Result.SQLSTATE.
type PrimaryQuerier interface {
	Query(ctx context.Context, query model.Query, timeout time.Duration) (model.Result, error)
}

// ShadowQuerier runs the query on the shadow (S′) and returns only after the
// shadow has applied past stamp.
type ShadowQuerier interface {
	Query(ctx context.Context, query model.Query, stamp model.LSN) (model.Result, error)
}

// Stamper returns a primary WAL insert position sampled after the given time.
type Stamper interface {
	Stamp(ctx context.Context, after time.Time) (model.LSN, error)
}

// Budget limits the primary time spent on rechecks. Run is the only caller
// of TryAcquire, once per round.
type Budget interface {
	TryAcquire(estimate time.Duration) bool
	Timeout(p0Duration time.Duration) (time.Duration, bool)
	Charge(actual time.Duration)
}

// Resolution is how a candidate ended.
type Resolution struct {
	Class       outcome.Class
	Rounds      int
	PrimaryTime time.Duration
	// Example holds P2 and S for a confirmed mismatch, and nil otherwise.
	Example *model.Example
	// Reason explains an unresolved or unverified result, for logs.
	Reason string
}

// Round runs the recheck procedure.
type Round struct {
	Primary   PrimaryQuerier
	Shadow    ShadowQuerier
	Stamper   Stamper
	Budget    Budget
	Clock     model.Clock
	MaxRounds int
}

// Run rechecks one candidate. For each round, with first primary result P0
// and shadow result S:
//
//   - P2 is run on the primary.
//   - S differs and P2 equals P0: confirmed.
//   - S equals P2: not reproduced; the shadow agrees with a later primary
//     state, which is what lag looks like.
//   - P2 differs from both: the data is changing. P2 becomes the new P0, a new
//     stamp is taken, S′ runs after the shadow has applied past it, and the
//     next round starts.
//
// A timeout or infrastructure error on either side ends the candidate as
// unresolved, and so does reaching MaxRounds.
func (r *Round) Run(ctx context.Context, candidate model.Candidate) Resolution {
	primaryResult, shadowResult := candidate.P0, candidate.S
	var resolution Resolution
	// A first pass that failed for a reason other than the query itself (a
	// timeout, a lock, a lost connection) says nothing about the data, so it
	// can't be confirmed. Dispatch shouldn't offer one; this guards the
	// verdict if it does.
	for _, firstPass := range []struct {
		side   string
		result model.Result
	}{{"primary", primaryResult}, {"shadow", shadowResult}} {
		if isInfrastructureFailure(firstPass.result) {
			return r.end(resolution, outcome.Unresolved, "first "+firstPass.side+" read failed with "+string(firstPass.result.SQLSTATE))
		}
	}
	for round := 1; round <= r.MaxRounds; round++ {
		resolution.Rounds = round
		if !r.Budget.TryAcquire(primaryResult.Duration) {
			return r.end(resolution, outcome.UnverifiedBudget, "budget refused round")
		}
		timeout, admitted := r.Budget.Timeout(primaryResult.Duration)
		if !admitted {
			return r.end(resolution, outcome.UnverifiedBudget, "budget below minimum timeout")
		}
		confirming, err := r.Primary.Query(ctx, candidate.Query, timeout)
		r.Budget.Charge(confirming.Duration)
		resolution.PrimaryTime += confirming.Duration
		if err != nil {
			return r.end(resolution, outcome.Unresolved, "primary recheck failed: "+err.Error())
		}
		if isInfrastructureFailure(confirming) {
			return r.end(resolution, outcome.Unresolved, "primary recheck failed with "+string(confirming.SQLSTATE))
		}

		if SameResult(shadowResult, confirming) {
			return r.end(resolution, outcome.NotReproduced, "")
		}
		if SameResult(confirming, primaryResult) {
			resolution.Class = ConfirmedClass(confirming, shadowResult)
			resolution.Example = &model.Example{Primary: confirming, Shadow: shadowResult}
			return resolution
		}
		if round == r.MaxRounds {
			break
		}

		stamp, err := r.Stamper.Stamp(ctx, r.completedAt(confirming))
		if err != nil {
			return r.end(resolution, outcome.Unresolved, "stamp failed: "+err.Error())
		}
		nextShadow, err := r.Shadow.Query(ctx, candidate.Query, stamp)
		if err != nil {
			return r.end(resolution, outcome.Unresolved, "shadow recheck failed: "+err.Error())
		}
		if isInfrastructureFailure(nextShadow) {
			return r.end(resolution, outcome.Unresolved, "shadow recheck failed with "+string(nextShadow.SQLSTATE))
		}
		if SameResult(nextShadow, confirming) {
			return r.end(resolution, outcome.NotReproduced, "")
		}
		primaryResult, shadowResult = confirming, nextShadow
	}
	return r.end(resolution, outcome.Unresolved, "data kept changing")
}

// isInfrastructureFailure reports a failed read whose error isn't the
// query's own (division by zero and the like are compared as results).
func isInfrastructureFailure(result model.Result) bool {
	return result.SQLSTATE.Failed() && compare.Classify(result.SQLSTATE) != compare.QueryError
}

func (r *Round) end(resolution Resolution, class outcome.Class, reason string) Resolution {
	resolution.Class = class
	resolution.Reason = reason
	return resolution
}

// completedAt is when a result finished, so the next stamp covers every
// commit it saw.
func (r *Round) completedAt(result model.Result) time.Time {
	if !result.Completed.IsZero() {
		return result.Completed
	}
	return r.Clock.Now()
}

// SameResult reports whether two results are equal: both failed with the
// same SQLSTATE, or both succeeded with equal digests.
func SameResult(left, right model.Result) bool {
	if left.SQLSTATE.Failed() || right.SQLSTATE.Failed() {
		return left.SQLSTATE == right.SQLSTATE
	}
	return digest.Equal(left.Digest, right.Digest)
}

// ConfirmedClass names a confirmed difference between the primary and the
// shadow: Error when either failed, Row count when the counts differ, and
// Value otherwise.
func ConfirmedClass(primary, shadow model.Result) outcome.Class {
	switch {
	case primary.SQLSTATE.Failed() || shadow.SQLSTATE.Failed():
		return outcome.Error
	case primary.Digest.RowCount != shadow.Digest.RowCount:
		return outcome.RowCount
	}
	return outcome.Value
}
