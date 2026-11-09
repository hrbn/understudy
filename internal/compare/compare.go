package compare

import (
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// AllowFunc reports whether a column-shape difference between a P0 column and
// the shadow column in the same position is allowed by the config's
// compare.allow_column_shape list. The shadow dispatcher builds it from the
// catalog.
type AllowFunc func(primaryColumn, shadowColumn model.Column) bool

// AllowNone allows no column-shape difference.
func AllowNone(model.Column, model.Column) bool { return false }

// FirstPassResult is what the first pass decided.
type FirstPassResult uint8

const (
	// Match means the results are equal, or failed with the same SQLSTATE.
	// Decision.Class is Match or, for a raw-only difference, Representation.
	Match FirstPassResult = iota + 1
	// ColumnShapeMismatch means the column shapes differ in a way the allow
	// list doesn't cover. It needs no recheck: logical replication doesn't
	// copy DDL, so the difference doesn't depend on data.
	ColumnShapeMismatch
	// ShadowFailure means S failed outside the query-error category.
	// Decision.Category says which category; the dispatcher counts it.
	ShadowFailure
	// PrimaryFailure means P0 failed outside the query-error category. The
	// classifier skips such statements with primary_failed, so the dispatcher
	// sees this only if a caller passes one by mistake.
	PrimaryFailure
	// Candidate means the results differ in a way lag could explain.
	// Decision.Class is Value, RowCount or Error, the class a confirmation
	// would record.
	Candidate
)

func (r FirstPassResult) String() string {
	switch r {
	case Match:
		return "match"
	case ColumnShapeMismatch:
		return "column_shape"
	case ShadowFailure:
		return "shadow_failure"
	case PrimaryFailure:
		return "primary_failure"
	case Candidate:
		return "candidate"
	}
	return "invalid"
}

// Decision is the first pass's answer for one statement.
type Decision struct {
	Result FirstPassResult
	// Class is set for Match (Match or Representation), ColumnShapeMismatch
	// (ColumnShape) and Candidate (Value, RowCount or Error).
	Class outcome.Class
	// Category is set for ShadowFailure and PrimaryFailure.
	Category Category
	// AllowedColumns counts column-shape differences the allow list
	// accepted, so the report can say the run relied on it.
	AllowedColumns int
}

// FirstPass implements the first-pass table in the design (Comparison), row
// for row and in order. p0 and s are the two digests; a non-empty SQLSTATE
// means that side failed, and its digest is ignored.
func FirstPass(p0, s model.Digest, p0Err, sErr model.SQLSTATE, allowed AllowFunc) Decision {
	if allowed == nil {
		allowed = AllowNone
	}
	if p0Err.Failed() && Classify(p0Err) != QueryError {
		return Decision{Result: PrimaryFailure, Category: Classify(p0Err)}
	}
	if !p0Err.Failed() && !sErr.Failed() {
		allowedColumns, isSame := compareShape(p0.Columns, s.Columns, allowed)
		if !isSame {
			return Decision{Result: ColumnShapeMismatch, Class: outcome.ColumnShape}
		}
		return compareRows(p0, s, allowedColumns)
	}
	switch {
	case p0Err.Failed() && p0Err == sErr:
		return Decision{Result: Match, Class: outcome.Match}
	case sErr.Failed() && Classify(sErr) != QueryError:
		return Decision{Result: ShadowFailure, Category: Classify(sErr)}
	}
	// Exactly one side failed, or both failed with different SQLSTATEs, all
	// in the query-error category.
	return Decision{Result: Candidate, Class: outcome.Error}
}

func compareRows(p0, s model.Digest, allowedColumns int) Decision {
	decision := Decision{AllowedColumns: allowedColumns}
	switch {
	case p0.RowCount != s.RowCount:
		decision.Result, decision.Class = Candidate, outcome.RowCount
	case p0.Canonical != s.Canonical:
		decision.Result, decision.Class = Candidate, outcome.Value
	case p0.Raw != s.Raw:
		decision.Result, decision.Class = Match, outcome.Representation
	default:
		decision.Result, decision.Class = Match, outcome.Match
	}
	return decision
}

// compareShape reports whether the column lists have the same shape, with
// differences the allow list accepts counted as the same, and how many such
// differences there were.
func compareShape(primaryColumns, shadowColumns []model.Column, allowed AllowFunc) (allowedColumns int, isSame bool) {
	if len(primaryColumns) != len(shadowColumns) {
		return 0, false
	}
	for i := range primaryColumns {
		if primaryColumns[i].SameShape(shadowColumns[i]) {
			continue
		}
		if !allowed(primaryColumns[i], shadowColumns[i]) {
			return 0, false
		}
		allowedColumns++
	}
	return allowedColumns, true
}

// Equal reports whether two results are equal by the first pass's
// definition: both failed with the same SQLSTATE, or both succeeded with the
// same row count, canonical multiset hash and column shape, where allowed
// column-shape differences count as the same. The raw hash only produces a
// warning, so it isn't compared.
func Equal(left, right model.Result, allowed AllowFunc) bool {
	if left.SQLSTATE.Failed() || right.SQLSTATE.Failed() {
		return left.SQLSTATE == right.SQLSTATE
	}
	if allowed == nil {
		allowed = AllowNone
	}
	if _, isSame := compareShape(left.Digest.Columns, right.Digest.Columns, allowed); !isSame {
		return false
	}
	return left.Digest.RowCount == right.Digest.RowCount && left.Digest.Canonical == right.Digest.Canonical
}
