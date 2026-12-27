// Package compare decides what a difference between two results means: the
// first-pass table and the SQLSTATE classes table, both from the design's
// Comparison section.
package compare

import (
	"strings"

	"github.com/hrbn/understudy/internal/model"
)

// Category is a row of the SQLSTATE classes table.
type Category uint8

const (
	// QueryError covers every SQLSTATE not in another category. Two results
	// that fail with query errors are compared like any other results.
	QueryError Category = iota + 1
	// Infrastructure covers classes 08, 53, 57P and 58, and errors with no
	// SQLSTATE: connection errors, pool acquire timeouts and context
	// deadlines.
	Infrastructure
	// TimeoutOrLock covers 57014, 55P03, 40P01 and 40001.
	TimeoutOrLock
	// Configuration is 42501: the role lacks a grant. The rest of class 42,
	// such as an undefined function or a datatype mismatch, is a query error,
	// because a new version or schema rejecting a query is a finding.
	Configuration
	// ReadOnlyViolation is 25006, a write the classifier failed to catch.
	ReadOnlyViolation
)

func (c Category) String() string {
	switch c {
	case QueryError:
		return "query_error"
	case Infrastructure:
		return "infrastructure"
	case TimeoutOrLock:
		return "timeout_or_lock"
	case Configuration:
		return "configuration"
	case ReadOnlyViolation:
		return "read_only_violation"
	}
	return "invalid"
}

// Classify returns the category of a failed statement's SQLSTATE. It must be
// called only for a failure; an empty code means the error carried no
// SQLSTATE, which is an infrastructure failure.
func Classify(code model.SQLSTATE) Category {
	text := string(code)
	switch {
	case text == "":
		return Infrastructure
	case text == "57014", text == "55P03", text == "40P01", text == "40001":
		return TimeoutOrLock
	case text == "25006":
		return ReadOnlyViolation
	case text == "42501":
		return Configuration
	case strings.HasPrefix(text, "08"), strings.HasPrefix(text, "53"),
		strings.HasPrefix(text, "57P"), strings.HasPrefix(text, "58"):
		return Infrastructure
	}
	return QueryError
}
