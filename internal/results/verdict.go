package results

import (
	"encoding/json"
	"slices"

	"github.com/hrbn/understudy/internal/outcome"
)

// VerdictResult is the run's verdict.
type VerdictResult uint8

const (
	// Pass means no failing class, enough coverage and few enough
	// unverified candidates.
	Pass VerdictResult = iota + 1
	// Fail means at least one shape has a failing class.
	Fail
	// NotEnoughEvidence means nothing failed, but the run can't support a
	// pass.
	NotEnoughEvidence
)

var verdictNames = map[VerdictResult]string{Pass: "pass", Fail: "fail", NotEnoughEvidence: "not_enough_evidence"}

func (r VerdictResult) String() string { return verdictNames[r] }

// MarshalJSON writes the verdict as its name.
func (r VerdictResult) MarshalJSON() ([]byte, error) { return json.Marshal(r.String()) }

// VerdictReason is one rule that decided the verdict.
type VerdictReason string

// The verdict reasons, in the order Compute lists them.
const (
	ConfirmedMismatch VerdictReason = "confirmed_mismatch"
	ColumnShapeChange VerdictReason = "column_shape"
	LowCoverage       VerdictReason = "low_coverage"
	TooManyUnverified VerdictReason = "too_many_unverified"
	SubscriptionError VerdictReason = "subscription_error"
)

// VerdictConfig holds the verdict.* thresholds.
type VerdictConfig struct {
	MinSamplesPerShape    int
	MinCoverage           float64
	MaxUnverifiedFraction float64
}

// Verdict is the run's verdict and the figures it was decided from.
type Verdict struct {
	Result  VerdictResult
	Reasons []VerdictReason
	// FailingShapes are the shapes with a failing class, sorted.
	FailingShapes []string
	// EligibleReads counts statements of eligible or unknown kind after the
	// warm-up; CoveredReads, the eligible ones in shapes with at least
	// MinSamplesPerShape shadowed executions.
	EligibleReads int64
	CoveredReads  int64
	Coverage      float64
	// Candidates counts first-pass differences after the warm-up, by how
	// they ended; Unverified, those in a class that counts toward the
	// unverified fraction.
	Candidates         int64
	Unverified         int64
	UnverifiedFraction float64
	Config             VerdictConfig
}

// Compute applies the verdict rules in the design (Mismatch classes and
// verdict) to the steady-state counts of summary. The warm-up is ignored.
//
// Coverage is CoveredReads over EligibleReads. A statement whose kind is
// unknown (dropped before classification, or from another database or
// before the catalog loaded) is in the denominator and never covered, even
// in a shape that has enough shadowed executions, so a run that can't
// classify many statements can't report high coverage.
// The other and unknown shapes are never covered: neither is one query
// shape. A run with no eligible reads has no coverage.
func Compute(summary Summary, config VerdictConfig) Verdict {
	verdict := Verdict{Config: config}
	hasConfirmed, hasColumnShape := false, false
	for _, shape := range summary.Shapes {
		eligible := shape.Counts.ByKind[outcome.Eligible]
		verdict.EligibleReads += eligible + shape.Counts.ByKind[outcome.Unknown]
		isOneShape := shape.Fingerprint != OtherShape && shape.Fingerprint != UnknownShape
		if isOneShape && shape.Counts.Shadowed >= int64(config.MinSamplesPerShape) {
			verdict.CoveredReads += eligible
		}
		isFailing := false
		for class, count := range shape.Classes {
			if count == 0 {
				continue
			}
			if class.IsCandidateEnding() {
				verdict.Candidates += count
				if class.Unverified() {
					verdict.Unverified += count
				}
			}
			switch class.Effect() {
			case outcome.EffectFail:
				hasConfirmed, isFailing = true, true
			case outcome.EffectFailUnlessAllowed:
				// An allowed difference compares as a match, so a recorded
				// Column shape class wasn't allowed.
				hasColumnShape, isFailing = true, true
			}
		}
		if isFailing {
			verdict.FailingShapes = append(verdict.FailingShapes, shape.Fingerprint)
		}
	}
	slices.Sort(verdict.FailingShapes)
	if verdict.EligibleReads > 0 {
		verdict.Coverage = float64(verdict.CoveredReads) / float64(verdict.EligibleReads)
	}
	if verdict.Candidates > 0 {
		verdict.UnverifiedFraction = float64(verdict.Unverified) / float64(verdict.Candidates)
	}

	if hasConfirmed {
		verdict.Reasons = append(verdict.Reasons, ConfirmedMismatch)
	}
	if hasColumnShape {
		verdict.Reasons = append(verdict.Reasons, ColumnShapeChange)
	}
	if len(verdict.Reasons) > 0 {
		verdict.Result = Fail
		return verdict
	}
	if verdict.EligibleReads == 0 || verdict.Coverage < config.MinCoverage {
		verdict.Reasons = append(verdict.Reasons, LowCoverage)
	}
	if verdict.UnverifiedFraction > config.MaxUnverifiedFraction {
		verdict.Reasons = append(verdict.Reasons, TooManyUnverified)
	}
	if summary.HasSubscriptionError {
		verdict.Reasons = append(verdict.Reasons, SubscriptionError)
	}
	verdict.Result = Pass
	if len(verdict.Reasons) > 0 {
		verdict.Result = NotEnoughEvidence
	}
	return verdict
}
