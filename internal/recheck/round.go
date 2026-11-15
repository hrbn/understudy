// Package recheck decides whether a first-pass difference is real or caused
// by the shadow lagging: the round state machine (Round), the time budget
// that pays for confirming reads (TimeBudget), the per-shape scheduler that
// decides which candidate is rechecked next (Scheduler), and the connections
// to the primary under the recheck role (Pool).
package recheck

import (
	"context"
	"time"

	"github.com/hrbn/understudy/internal/compare"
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

// Budget limits the primary time spent on rechecks. Each primary read
// reserves its timeout before it starts and settles when it ends.
type Budget interface {
	Reserve(p0Duration time.Duration) (timeout time.Duration, isAdmitted bool)
	Settle(reserved, actual time.Duration)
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
	// IsDataStillChanging marks an unresolved result that used every round
	// because the primary's result kept changing. The scheduler counts these
	// to find churning shapes; a timeout or a failed read doesn't count.
	IsDataStillChanging bool
}

// Round runs the recheck procedure.
type Round struct {
	Primary   PrimaryQuerier
	Shadow    ShadowQuerier
	Stamper   Stamper
	Budget    Budget
	Clock     model.Clock
	MaxRounds int
	// Allowed is the compare.allow_column_shape list, the same one the first
	// pass uses; nil allows no difference.
	Allowed compare.AllowFunc
	// ConfirmDelay is the wait before the confirming reread
	// (recheck.confirm_delay).
	ConfirmDelay time.Duration
}

// Run rechecks one candidate. For each round, with first primary result P0
// and shadow result S:
//
//   - P2 is run on the primary.
//   - S equals P2: not reproduced; the shadow agrees with a later primary
//     state, which is what lag looks like.
//   - S differs and P2 equals P0: after ConfirmDelay the primary is read
//     again. If that read also equals P0, the mismatch is confirmed; if it
//     equals S, not reproduced; otherwise it takes P2's place below.
//   - P2 differs from both: the data is changing. P2 becomes the new P0, a new
//     stamp is taken, S′ runs after the shadow has applied past it, and the
//     next round starts.
//
// A timeout or infrastructure error on either side ends the candidate as
// unresolved, and so does reaching MaxRounds.
//
// reserved is a timeout the caller already reserved from the budget for the
// first primary read, as the scheduler does; Run uses it for that read, or
// returns it unused when it ends first. Zero means Run reserves its own.
func (r *Round) Run(ctx context.Context, candidate model.Candidate, reserved time.Duration) Resolution {
	primaryResult, shadowResult := candidate.P0, candidate.S
	var resolution Resolution
	defer func() {
		if reserved > 0 { // the first read never ran
			r.Budget.Settle(reserved, 0)
		}
	}()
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
		confirming, ended, hasEnded := r.readPrimary(ctx, &resolution, candidate.Query, primaryResult.Duration, &reserved, "recheck")
		if hasEnded {
			return ended
		}
		if compare.Equal(confirming, shadowResult, r.Allowed) {
			return r.end(resolution, outcome.NotReproduced, "")
		}
		if compare.Equal(confirming, primaryResult, compare.AllowNone) {
			// A commit is flushed, and can be applied on the shadow, before
			// the primary makes it visible to new snapshots. A confirming
			// read in that gap still sees P0's state. Reading again after
			// ConfirmDelay sees the commit unless the committing backend
			// was held up for longer.
			if !r.wait(ctx, r.ConfirmDelay) {
				return r.end(resolution, outcome.Unresolved, "stopped before the confirming reread")
			}
			reread, ended, hasEnded := r.readPrimary(ctx, &resolution, candidate.Query, primaryResult.Duration, nil, "confirming reread")
			if hasEnded {
				return ended
			}
			if compare.Equal(reread, primaryResult, compare.AllowNone) {
				resolution.Class = ConfirmedClass(reread, shadowResult)
				resolution.Example = &model.Example{Primary: reread, Shadow: shadowResult}
				return resolution
			}
			if compare.Equal(reread, shadowResult, r.Allowed) {
				return r.end(resolution, outcome.NotReproduced, "the primary's reread matched the shadow")
			}
			confirming = reread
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
		if compare.Equal(confirming, nextShadow, r.Allowed) {
			return r.end(resolution, outcome.NotReproduced, "")
		}
		primaryResult, shadowResult = confirming, nextShadow
	}
	resolution.IsDataStillChanging = true
	return r.end(resolution, outcome.Unresolved, "data kept changing")
}

// readPrimary runs one budgeted primary read. When reserved points to a
// timeout already reserved, the read uses it and sets it to zero;
// otherwise it reserves its own. When the read can't be used, hasEnded is
// true and ended is the candidate's resolution.
func (r *Round) readPrimary(ctx context.Context, resolution *Resolution, query model.Query, estimate time.Duration,
	reserved *time.Duration, purpose string,
) (result model.Result, ended Resolution, hasEnded bool) {
	timeout, isAdmitted := time.Duration(0), false
	if reserved != nil && *reserved > 0 {
		timeout, isAdmitted = *reserved, true
		*reserved = 0
	} else {
		timeout, isAdmitted = r.Budget.Reserve(estimate)
	}
	if !isAdmitted {
		return model.Result{}, r.end(*resolution, outcome.UnverifiedBudget, "budget refused the "+purpose), true
	}
	result, err := r.Primary.Query(ctx, query, timeout)
	r.Budget.Settle(timeout, result.Duration)
	resolution.PrimaryTime += result.Duration
	if err != nil {
		return model.Result{}, r.end(*resolution, outcome.Unresolved, "primary "+purpose+" failed: "+err.Error()), true
	}
	if isInfrastructureFailure(result) {
		return model.Result{}, r.end(*resolution, outcome.Unresolved, "primary "+purpose+" failed with "+string(result.SQLSTATE)), true
	}
	return result, Resolution{}, false
}

// wait sleeps for delay on the round's clock, and returns false when ctx
// ends first.
func (r *Round) wait(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := r.Clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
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
