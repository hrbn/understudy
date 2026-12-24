// Package outcome holds the shared vocabulary for what happened to a
// statement: its outcome, the reason for a skip or drop, the comparison class
// and the coverage kind. Metrics, the results store and the report all use
// these strings, so they must stay stable.
package outcome

import (
	"encoding/json"
	"fmt"
)

// Outcome is what happened to a statement the proxy saw.
type Outcome uint8

// Outcomes, in the order the report lists them.
const (
	Shadowed Outcome = iota + 1
	Skipped
	Dropped
)

var outcomeNames = map[Outcome]string{
	Shadowed: "shadowed",
	Skipped:  "skipped",
	Dropped:  "dropped",
}

func (o Outcome) String() string { return name(outcomeNames, o) }

// MarshalJSON writes the value as its name.
func (o Outcome) MarshalJSON() ([]byte, error) { return marshal(outcomeNames, o) }

// UnmarshalJSON reads a name written by MarshalJSON.
func (o *Outcome) UnmarshalJSON(data []byte) error { return unmarshal(outcomeNames, data, o) }

// Kind assigns a statement to the coverage denominator (Mismatch classes and
// verdict). The classifier sets it from rule 1. A statement stopped before
// rule 1, or counted by the session before the classifier saw it, is Unknown.
// Jobs carry Eligible.
type Kind uint8

// Kinds of statement, by whether the classifier found them eligible.
const (
	Eligible Kind = iota + 1
	Unknown
	NotEligible
)

var kindNames = map[Kind]string{
	Eligible:    "eligible",
	Unknown:     "unknown",
	NotEligible: "not_eligible",
}

func (k Kind) String() string { return name(kindNames, k) }

// MarshalJSON writes the value as its name.
func (k Kind) MarshalJSON() ([]byte, error) { return marshal(kindNames, k) }

// UnmarshalJSON reads a name written by MarshalJSON.
func (k *Kind) UnmarshalJSON(data []byte) error { return unmarshal(kindNames, data, k) }

// Reason explains a skip or a drop.
type Reason uint8

// Reasons, grouped by the outcome they carry; see the design's skip table.
const (
	NotSelect Reason = iota + 1
	LockingRead
	SelectInto
	Cursor
	VolatileFunction
	DeniedFunction
	TimeLiteral
	RelationNotPublished
	RowSecurity
	MaterializedView
	UnloggedOrTemp
	SystemCatalog
	SystemColumn
	DeniedView
	OpaqueFunction
	OtherDatabase
	PartialPublication
	DependencyLimit
	NondeterministicAggregate
	FloatAggregate
	DistinctOn
	Tablesample
	WindowFunction
	LimitNotUnique
	SessionTainted
	AfterWrite
	OwnWrite
	Isolation
	FailedTransaction
	BinaryCustomType
	Unparseable
	SplitMismatch
	Copy
	EmptyQuery
	CatalogNotLoaded
	NoRowDescription
	ProtocolDesync
	LargeMessage
	TooLarge
	PrimaryFailed
	PermissionDenied
	WriteBlocked
	ClassifierBacklog
	HoldFull
	QueueFull
	LagExceededGateWindow
	BreakerOpen
	Drain
	ShadowFailed
	ShadowTimeout
)

type reasonInfo struct {
	name    string
	outcome Outcome
}

// reasons follows the Outcomes and reasons table in the design document.
var reasons = map[Reason]reasonInfo{
	NotSelect:                 {"not_select", Skipped},
	LockingRead:               {"locking_read", Skipped},
	SelectInto:                {"select_into", Skipped},
	Cursor:                    {"cursor", Skipped},
	VolatileFunction:          {"volatile_function", Skipped},
	DeniedFunction:            {"denied_function", Skipped},
	TimeLiteral:               {"time_literal", Skipped},
	RelationNotPublished:      {"relation_not_published", Skipped},
	RowSecurity:               {"row_security", Skipped},
	MaterializedView:          {"materialized_view", Skipped},
	UnloggedOrTemp:            {"unlogged_or_temp", Skipped},
	SystemCatalog:             {"system_catalog", Skipped},
	SystemColumn:              {"system_column", Skipped},
	DeniedView:                {"denied_view", Skipped},
	OpaqueFunction:            {"opaque_function", Skipped},
	OtherDatabase:             {"other_database", Skipped},
	PartialPublication:        {"partial_publication", Skipped},
	DependencyLimit:           {"dependency_limit", Skipped},
	NondeterministicAggregate: {"nondeterministic_aggregate", Skipped},
	FloatAggregate:            {"float_aggregate", Skipped},
	DistinctOn:                {"distinct_on", Skipped},
	Tablesample:               {"tablesample", Skipped},
	WindowFunction:            {"window_function", Skipped},
	LimitNotUnique:            {"limit_not_unique", Skipped},
	SessionTainted:            {"session_tainted", Skipped},
	AfterWrite:                {"after_write", Skipped},
	OwnWrite:                  {"own_write", Skipped},
	Isolation:                 {"isolation", Skipped},
	FailedTransaction:         {"failed_transaction", Skipped},
	BinaryCustomType:          {"binary_custom_type", Skipped},
	Unparseable:               {"unparseable", Skipped},
	SplitMismatch:             {"split_mismatch", Skipped},
	Copy:                      {"copy", Skipped},
	EmptyQuery:                {"empty_query", Skipped},
	CatalogNotLoaded:          {"catalog_not_loaded", Skipped},
	NoRowDescription:          {"no_row_description", Skipped},
	ProtocolDesync:            {"protocol_desync", Skipped},
	LargeMessage:              {"large_message", Skipped},
	TooLarge:                  {"too_large", Skipped},
	PrimaryFailed:             {"primary_failed", Skipped},
	PermissionDenied:          {"permission_denied", Skipped},
	WriteBlocked:              {"write_blocked", Skipped},
	ClassifierBacklog:         {"classifier_backlog", Dropped},
	HoldFull:                  {"hold_full", Dropped},
	QueueFull:                 {"queue_full", Dropped},
	LagExceededGateWindow:     {"lag_exceeded_gate_window", Dropped},
	BreakerOpen:               {"breaker_open", Dropped},
	Drain:                     {"drain", Dropped},
	ShadowFailed:              {"shadow_failed", Dropped},
	ShadowTimeout:             {"shadow_timeout", Dropped},
}

var reasonNames = func() map[Reason]string {
	names := make(map[Reason]string, len(reasons))
	for reason, info := range reasons {
		names[reason] = info.name
	}
	return names
}()

func (r Reason) String() string { return name(reasonNames, r) }

// Outcome is the outcome every statement with this reason gets.
func (r Reason) Outcome() Outcome { return reasons[r].outcome }

// MarshalJSON writes the value as its name.
func (r Reason) MarshalJSON() ([]byte, error) { return marshal(reasonNames, r) }

// UnmarshalJSON reads a name written by MarshalJSON.
func (r *Reason) UnmarshalJSON(data []byte) error { return unmarshal(reasonNames, data, r) }

// AllReasons returns every reason, in declaration order.
func AllReasons() []Reason {
	all := make([]Reason, 0, len(reasons))
	for reason := NotSelect; reason <= ShadowTimeout; reason++ {
		all = append(all, reason)
	}
	return all
}

// Class is the result of comparing a shadowed statement.
type Class uint8

// Classes, from a clean match to the unverified kinds.
const (
	Match Class = iota + 1
	Value
	RowCount
	Error
	ColumnShape
	Representation
	NotReproduced
	Unresolved
	UnverifiedBudget
	UnverifiedShapeFailing
	// UnverifiedChurning is a candidate of a shape whose rechecks kept
	// ending unresolved because its data kept changing, so the scheduler
	// stopped spending budget on it.
	UnverifiedChurning
)

// Effect is a class's effect on the run's verdict.
type Effect uint8

// Effects on the verdict.
const (
	EffectNone Effect = iota + 1
	EffectFail
	EffectFailUnlessAllowed
	EffectWarn
	EffectConfidence
)

type classInfo struct {
	name       string
	effect     Effect
	unverified bool
}

// classes follows the Mismatch classes table in the design document.
var classes = map[Class]classInfo{
	Match:                  {"match", EffectNone, false},
	Value:                  {"value", EffectFail, false},
	RowCount:               {"row_count", EffectFail, false},
	Error:                  {"error", EffectFail, false},
	ColumnShape:            {"column_shape", EffectFailUnlessAllowed, false},
	Representation:         {"representation", EffectWarn, false},
	NotReproduced:          {"not_reproduced", EffectNone, false},
	Unresolved:             {"unresolved", EffectConfidence, true},
	UnverifiedBudget:       {"unverified_budget", EffectConfidence, true},
	UnverifiedShapeFailing: {"unverified_shape_failing", EffectNone, false},
	UnverifiedChurning:     {"unverified_churning", EffectConfidence, true},
}

var classNames = func() map[Class]string {
	names := make(map[Class]string, len(classes))
	for class, info := range classes {
		names[class] = info.name
	}
	return names
}()

func (c Class) String() string { return name(classNames, c) }

// Effect is the class's effect on the verdict.
func (c Class) Effect() Effect { return classes[c].effect }

// Unverified reports whether the class counts toward the unverified fraction.
func (c Class) Unverified() bool { return classes[c].unverified }

// IsCandidateEnding reports whether the class is how a recheck candidate
// ended. The first pass decides Match, Representation and Column shape
// itself; every other class comes from the recheck or the scheduler, and
// all of them are the denominator of the unverified fraction.
func (c Class) IsCandidateEnding() bool {
	switch c {
	case Match, Representation, ColumnShape:
		return false
	}
	_, isKnown := classes[c]
	return isKnown
}

// MarshalJSON writes the value as its name.
func (c Class) MarshalJSON() ([]byte, error) { return marshal(classNames, c) }

// UnmarshalJSON reads a name written by MarshalJSON.
func (c *Class) UnmarshalJSON(data []byte) error { return unmarshal(classNames, data, c) }

// AllClasses returns every class, in declaration order.
func AllClasses() []Class {
	all := make([]Class, 0, len(classes))
	for class := Match; class <= UnverifiedShapeFailing; class++ {
		all = append(all, class)
	}
	return all
}

func name[T comparable](names map[T]string, value T) string {
	if text, ok := names[value]; ok {
		return text
	}
	return fmt.Sprintf("invalid(%d)", any(value))
}

func marshal[T comparable](names map[T]string, value T) ([]byte, error) {
	text, ok := names[value]
	if !ok {
		return nil, fmt.Errorf("outcome: invalid value %d", any(value))
	}
	return json.Marshal(text)
}

func unmarshal[T comparable](names map[T]string, data []byte, dst *T) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	for value, candidate := range names {
		if candidate == text {
			*dst = value
			return nil
		}
	}
	return fmt.Errorf("outcome: unknown name %q", text)
}
