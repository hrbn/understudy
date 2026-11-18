// Package report builds the run report from the results store and writes it
// as JSON and as Markdown rendered from that JSON (design items 63 to 65).
package report

import "time"

// SchemaVersion is the report's schema_version. It changes when a field is
// removed or changes meaning; adding a field doesn't change it.
const SchemaVersion = 1

// Report is the JSON report.
type Report struct {
	SchemaVersion int  `json:"schema_version"`
	Run           Run  `json:"run"`
	Interim       bool `json:"interim"`
	// Verdict covers the steady state only: statements decided after the
	// warm-up.
	Verdict    Verdict    `json:"verdict"`
	Coverage   Coverage   `json:"coverage"`
	Candidates Candidates `json:"candidates"`
	// Counts are the steady-state statement counts and Warmup the warm-up's;
	// the accounting identity (seen = shadowed + skipped + dropped) holds for
	// their sum.
	Counts  Counts  `json:"counts"`
	Warmup  Counts  `json:"warmup"`
	Latency Latency `json:"latency"`
	// PrimaryLoad is the work the proxy added to the primary over the
	// whole run, warm-up included.
	PrimaryLoad PrimaryLoad `json:"primary_load"`
	// Shapes are every shape the run counted, busiest first.
	Shapes []Shape `json:"shapes"`
}

// Run describes the run.
type Run struct {
	ID             string    `json:"id"`
	PrimaryVersion string    `json:"primary_version"`
	ShadowVersion  string    `json:"shadow_version"`
	StartedAt      time.Time `json:"started_at"`
	EndedAt        time.Time `json:"ended_at"`
	// ShowValues says whether examples hold row values or their masks.
	ShowValues bool `json:"show_values"`
	// Settings are the run's effective settings, by config key.
	Settings map[string]string `json:"settings"`
}

// Verdict is the run's verdict and why.
type Verdict struct {
	// Result is pass, fail or not_enough_evidence.
	Result string `json:"result"`
	// Reasons are the rules that decided Result: confirmed_mismatch,
	// column_shape, low_coverage, too_many_unverified, subscription_error.
	Reasons []string `json:"reasons"`
	// Warnings never change Result.
	Warnings      []string   `json:"warnings"`
	FailingShapes []string   `json:"failing_shapes"`
	Thresholds    Thresholds `json:"thresholds"`
}

// Thresholds are the verdict.* settings the verdict was decided with.
type Thresholds struct {
	MinSamplesPerShape    int     `json:"min_samples_per_shape"`
	MinCoverage           float64 `json:"min_coverage"`
	MaxUnverifiedFraction float64 `json:"max_unverified_fraction"`
}

// Coverage is how much of the read traffic the verdict rests on.
type Coverage struct {
	// EligibleKind counts reads the classifier found eligible; UnknownKind,
	// statements dropped before it could tell. Both are in the denominator.
	EligibleKind int64 `json:"eligible_kind"`
	UnknownKind  int64 `json:"unknown_kind"`
	// Covered counts those in shapes with at least
	// verdict.min_samples_per_shape shadowed executions.
	Covered int64 `json:"covered"`
	// Fraction is Covered over EligibleKind plus UnknownKind.
	Fraction float64 `json:"fraction"`
	// ShadowedShare is the share of that denominator that was shadowed.
	ShadowedShare float64 `json:"shadowed_share"`
}

// Candidates are the first-pass differences and how their rechecks ended.
type Candidates struct {
	Total int64 `json:"total"`
	// Unverified counts those whose class counts toward
	// verdict.max_unverified_fraction.
	Unverified         int64            `json:"unverified"`
	UnverifiedFraction float64          `json:"unverified_fraction"`
	ByClass            map[string]int64 `json:"by_class"`
}

// Counts are statement counts by outcome; Skipped and Dropped are by
// reason.
type Counts struct {
	Seen     int64            `json:"seen"`
	Shadowed int64            `json:"shadowed"`
	Skipped  map[string]int64 `json:"skipped"`
	Dropped  map[string]int64 `json:"dropped"`
}

// Latency holds both sides' durations for shadowed statements after the
// warm-up.
type Latency struct {
	Primary Histogram `json:"primary"`
	Shadow  Histogram `json:"shadow"`
}

// Histogram is a latency histogram. Le are the bucket upper bounds in
// seconds; Counts has one more entry than Le, the last counting durations
// above every bound. Counts aren't cumulative.
type Histogram struct {
	Le     []float64 `json:"le"`
	Counts []int64   `json:"counts"`
}

// PrimaryLoad is the work the proxy added to the primary. Times are
// measured by the proxy, so they include the network round trip.
type PrimaryLoad struct {
	// ClientSeconds is the client statements' primary time.
	ClientSeconds float64 `json:"client_seconds"`
	// RecheckSeconds is the time the rechecks' primary reads took. The
	// budget holds it to recheck.budget_fraction of ClientSeconds.
	RecheckSeconds  float64 `json:"recheck_seconds"`
	RecheckFraction float64 `json:"recheck_fraction"`
	// Overhead are the proxy's other queries on the primary, which the
	// budget doesn't pay for, by kind.
	Overhead []OverheadQueries `json:"overhead"`
}

// OverheadQueries is one kind of the proxy's own primary queries: sampler
// (pg_current_wal_insert_lsn), catalog (refreshes) or progress (slot
// polls).
type OverheadQueries struct {
	Kind             string  `json:"kind"`
	Queries          int64   `json:"queries"`
	QueriesPerSecond float64 `json:"queries_per_second"`
	Seconds          float64 `json:"seconds"`
}

// Shape is one query shape's results.
type Shape struct {
	Fingerprint string `json:"fingerprint"`
	// SQL is the normalized statement, literals replaced by $n and comments
	// removed. It's empty for the unknown and other shapes, for shapes only
	// seen from sessions with standard_conforming_strings off, and when the
	// normalized text still holds a literal.
	SQL       string           `json:"sql"`
	IsFailing bool             `json:"failing"`
	Counts    Counts           `json:"counts"`
	Classes   map[string]int64 `json:"classes"`
	Examples  []Example        `json:"examples,omitempty"`
}

// Example is one kept example of a mismatch class. For value, row_count and
// error, it holds the confirming primary read P2 and the shadow read S; for
// column_shape, the first read P0 and S's column types.
type Example struct {
	Class           string `json:"class"`
	PrimaryRowCount int64  `json:"primary_row_count"`
	ShadowRowCount  int64  `json:"shadow_row_count"`
	PrimarySQLSTATE string `json:"primary_sqlstate,omitempty"`
	ShadowSQLSTATE  string `json:"shadow_sqlstate,omitempty"`
	// ColumnNames are the primary's result columns, for the rows below.
	ColumnNames []string `json:"column_names,omitempty"`
	// PrimaryRows and ShadowRows are the kept rows. Without show_values,
	// each value is its column's type and a number: equal values in a column
	// share a number, so a differing column is visible without its data. A
	// null is always null.
	PrimaryRows [][]*string `json:"primary_rows,omitempty"`
	ShadowRows  [][]*string `json:"shadow_rows,omitempty"`
	Diff        *Diff       `json:"diff,omitempty"`
	// Columns lists both sides' column types, for column_shape.
	Columns []ColumnChange `json:"columns,omitempty"`
	// Truncated is set when rows were cut to report.max_example_bytes or the
	// diff to its row limit, so the example doesn't show every row.
	Truncated bool `json:"truncated"`
}

// Diff is the multiset difference of the kept rows, on canonical values.
type Diff struct {
	OnlyPrimary [][]*string `json:"only_primary"`
	OnlyShadow  [][]*string `json:"only_shadow"`
}

// ColumnChange is one result column's type on each side.
type ColumnChange struct {
	Name        string `json:"name"`
	PrimaryType string `json:"primary_type"`
	ShadowType  string `json:"shadow_type"`
	IsChanged   bool   `json:"changed"`
}
