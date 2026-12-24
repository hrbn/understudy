// Package results keeps what happened to every statement in memory: the
// run-wide counts, per-shape counts by outcome, reason and class, and a few
// examples per class. It implements model.OutcomeSink and model.RunHealth.
package results

import (
	"maps"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
)

// UnknownShape holds outcomes counted before the classifier computed a
// shape, such as classifier_backlog drops. OtherShape holds the statements of
// shapes past results.max_shapes. Fingerprints are hex, so neither name can
// collide with one.
const (
	UnknownShape = "unknown"
	OtherShape   = "other"
)

// Counts is how many statements had each outcome. The accounting identity
// is Shadowed + skipped + dropped = Seen, run-wide; a shape's Seen is the sum
// of its outcomes, because the session counts seen before any shape exists.
type Counts struct {
	Seen     int64
	Shadowed int64
	Skipped  map[outcome.Reason]int64
	Dropped  map[outcome.Reason]int64
	// ByKind counts outcomes by coverage kind, for the coverage denominator.
	ByKind map[outcome.Kind]int64
}

func newCounts() Counts {
	return Counts{
		Skipped: map[outcome.Reason]int64{},
		Dropped: map[outcome.Reason]int64{},
		ByKind:  map[outcome.Kind]int64{},
	}
}

// SkippedTotal is the number of skipped statements.
func (c Counts) SkippedTotal() int64 { return sum(c.Skipped) }

// DroppedTotal is the number of dropped statements.
func (c Counts) DroppedTotal() int64 { return sum(c.Dropped) }

// Decided is the number of statements with a final outcome.
func (c Counts) Decided() int64 { return c.Shadowed + c.SkippedTotal() + c.DroppedTotal() }

func sum(byReason map[outcome.Reason]int64) int64 {
	var total int64
	for _, count := range byReason {
		total += count
	}
	return total
}

func (c *Counts) add(other Counts) {
	c.Seen += other.Seen
	c.Shadowed += other.Shadowed
	for reason, count := range other.Skipped {
		c.Skipped[reason] += count
	}
	for reason, count := range other.Dropped {
		c.Dropped[reason] += count
	}
	for kind, count := range other.ByKind {
		c.ByKind[kind] += count
	}
}

func (c Counts) clone() Counts {
	clone := Counts{Seen: c.Seen, Shadowed: c.Shadowed,
		Skipped: maps.Clone(c.Skipped), Dropped: maps.Clone(c.Dropped), ByKind: maps.Clone(c.ByKind)}
	return clone
}

func (c *Counts) record(kind outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	c.ByKind[kind]++
	switch result {
	case outcome.Shadowed:
		c.Shadowed++
	case outcome.Skipped:
		c.Skipped[reason]++
	case outcome.Dropped:
		c.Dropped[reason]++
	}
}

// Example is one kept example of a class. IsTruncated is set when its rows
// were dropped, or cut short, to stay within report.max_example_bytes.
type Example struct {
	Primary     model.Result
	Shadow      model.Result
	IsTruncated bool
}

// Shape is everything kept about one query shape.
type Shape struct {
	Fingerprint string
	// SQL is the shape's normalized statement, literals replaced by $n, cut
	// to maxShapeSQLBytes. It's empty for UnknownShape and OtherShape.
	SQL     string
	Counts  Counts
	Warmup  Counts
	Classes map[outcome.Class]int64
	// WarmupClasses are the classes recorded during the warm-up, which the
	// verdict ignores.
	WarmupClasses map[outcome.Class]int64
	Examples      map[outcome.Class][]Example
}

// Config holds the store's limits.
type Config struct {
	MaxShapes        int
	ExamplesPerClass int
	MaxExampleBytes  int
	// WarmupEnds is when the warm-up period ends. Statements decided before
	// it are counted in Warmup, which the verdict ignores.
	WarmupEnds time.Time
}

// Store is the in-memory results. It's safe for concurrent writers; one
// mutex guards everything, because each call does a few map updates.
type Store struct {
	config  Config
	clock   model.Clock
	metrics *telemetry.Metrics

	mutex             sync.Mutex
	run               Counts
	warmup            Counts
	shapes            map[string]*Shape
	exampleBytes      int
	isSubscriptionBad bool
	warnings          []string
	primaryLatency    Histogram
	shadowLatency     Histogram
}

// NewStore returns an empty store. metrics may be nil in tests.
func NewStore(config Config, clock model.Clock, metrics *telemetry.Metrics) *Store {
	if config.MaxShapes <= 0 {
		config.MaxShapes = 10000
	}
	return &Store{
		config: config, clock: clock, metrics: metrics,
		run: newCounts(), warmup: newCounts(),
		shapes:         map[string]*Shape{},
		primaryLatency: NewHistogram(), shadowLatency: NewHistogram(),
	}
}

// WarmupEnds returns when the warm-up ends; zero means no warm-up.
func (s *Store) WarmupEnds() time.Time { return s.config.WarmupEnds }

func (s *Store) isWarmup() bool {
	return !s.config.WarmupEnds.IsZero() && s.clock.Now().Before(s.config.WarmupEnds)
}

// Seen counts one statement the proxy saw. The session calls it once per
// completed statement, before the statement has a shape.
func (s *Store) Seen() {
	if s.metrics != nil {
		s.metrics.StatementsSeen.Inc()
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.isWarmup() {
		s.warmup.Seen++
		return
	}
	s.run.Seen++
}

// Outcome counts a statement's final outcome under its shape. An empty shape
// counts under UnknownShape.
func (s *Store) Outcome(shape string, kind outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	if s.metrics != nil {
		s.metrics.Statements.WithLabelValues(result.String(), reasonLabel(result, reason)).Inc()
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	entry := s.shapeLocked(shape)
	if s.isWarmup() {
		s.warmup.record(kind, result, reason)
		entry.Warmup.record(kind, result, reason)
		entry.Warmup.Seen++
		return
	}
	s.run.record(kind, result, reason)
	entry.Counts.record(kind, result, reason)
	entry.Counts.Seen++
}

// reasonLabel is the reason label of statements_total. A shadowed statement
// has no reason; the label is empty.
func reasonLabel(result outcome.Outcome, reason outcome.Reason) string {
	if result == outcome.Shadowed {
		return ""
	}
	return reason.String()
}

// Class records a comparison class for a shadowed statement or a
// candidate, with an example for a class that keeps one. Classes recorded
// during the warm-up are counted apart and keep no example. It increments no
// metric: the dispatcher and the recheck count comparisons and rechecks.
func (s *Store) Class(shape string, class outcome.Class, example *model.Example) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	entry := s.shapeLocked(shape)
	if s.isWarmup() {
		entry.WarmupClasses[class]++
		return
	}
	entry.Classes[class]++
	if example == nil || len(entry.Examples[class]) >= s.config.ExamplesPerClass {
		return
	}
	kept := Example{Primary: example.Primary, Shadow: example.Shadow}
	size := rowBytes(kept.Primary.Rows) + rowBytes(kept.Shadow.Rows)
	if s.exampleBytes+size > s.config.MaxExampleBytes {
		kept.Primary.Rows, kept.Shadow.Rows = nil, nil
		kept.IsTruncated = true
		size = 0
	}
	kept.IsTruncated = kept.IsTruncated || kept.Primary.Truncated || kept.Shadow.Truncated
	s.exampleBytes += size
	entry.Examples[class] = append(entry.Examples[class], kept)
}

// maxShapeSQLBytes bounds the SQL kept per shape, so a shape with a huge
// IN list can't fill the report.
const maxShapeSQLBytes = 2048

// DescribeShape records a shape's normalized SQL the first time it's
// given. The classifier calls it before the shape's first outcome.
func (s *Store) DescribeShape(fingerprint, sql string) {
	if fingerprint == "" || sql == "" {
		return
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	entry := s.shapeLocked(fingerprint)
	if entry.Fingerprint != fingerprint || entry.SQL != "" {
		return
	}
	entry.SQL = cutSQL(sql)
}

// cutSQL cuts sql to maxShapeSQLBytes on a character boundary.
func cutSQL(sql string) string {
	if len(sql) <= maxShapeSQLBytes {
		return sql
	}
	end := maxShapeSQLBytes
	for end > 0 && !utf8.RuneStart(sql[end]) {
		end--
	}
	return sql[:end] + "…"
}

// ObserveLatency records the primary's and the shadow's durations for one
// shadowed statement. The warm-up isn't recorded, so the report's latency
// figures cover the steady state only.
func (s *Store) ObserveLatency(primary, shadow time.Duration) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.isWarmup() {
		return
	}
	s.primaryLatency.Observe(primary)
	s.shadowLatency.Observe(shadow)
}

func rowBytes(rows [][][]byte) int {
	size := 0
	for _, row := range rows {
		for _, value := range row {
			size += len(value)
		}
	}
	return size
}

// shapeLocked returns the shape's entry, creating it, or OtherShape's once
// the store holds results.max_shapes shapes.
func (s *Store) shapeLocked(fingerprint string) *Shape {
	if fingerprint == "" {
		fingerprint = UnknownShape
	}
	if entry, found := s.shapes[fingerprint]; found {
		return entry
	}
	if len(s.shapes) >= s.config.MaxShapes {
		fingerprint = OtherShape
		if entry, found := s.shapes[fingerprint]; found {
			return entry
		}
	}
	entry := &Shape{
		Fingerprint: fingerprint,
		Counts:      newCounts(), Warmup: newCounts(),
		Classes: map[outcome.Class]int64{}, WarmupClasses: map[outcome.Class]int64{},
		Examples: map[outcome.Class][]Example{},
	}
	s.shapes[fingerprint] = entry
	return entry
}

// SetSubscriptionError records whether the subscription is failing: an
// apply error or a missing apply worker. Once set, the run keeps the
// failure for its verdict even if the subscription recovers.
func (s *Store) SetSubscriptionError(isFailing bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if isFailing {
		s.isSubscriptionBad = true
	}
}

// AddWarning records a warning for the report, once per text.
func (s *Store) AddWarning(text string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if !slices.Contains(s.warnings, text) {
		s.warnings = append(s.warnings, text)
	}
}

// StatementsSeen is the number of statements seen, warm-up included, for
// run.max_statements.
func (s *Store) StatementsSeen() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.run.Seen + s.warmup.Seen
}

// StatementsShadowed is the number of shadowed statements, warm-up
// included, for run.max_shadowed.
func (s *Store) StatementsShadowed() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.run.Shadowed + s.warmup.Shadowed
}

// Summary is a copy of the store's contents.
type Summary struct {
	Run    Counts
	Warmup Counts
	// Total is Run plus Warmup, the counts the accounting identity holds
	// for.
	Total                Counts
	Shapes               []Shape
	Warnings             []string
	HasSubscriptionError bool
	// PrimaryLatency and ShadowLatency are the durations of shadowed
	// statements after the warm-up.
	PrimaryLatency Histogram
	ShadowLatency  Histogram
}

// Summary copies the store's contents, with shapes sorted by fingerprint.
func (s *Store) Summary() Summary {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	summary := Summary{
		Run: s.run.clone(), Warmup: s.warmup.clone(), Total: newCounts(),
		Warnings: slices.Clone(s.warnings), HasSubscriptionError: s.isSubscriptionBad,
		PrimaryLatency: s.primaryLatency.clone(), ShadowLatency: s.shadowLatency.clone(),
	}
	summary.Total.add(s.run)
	summary.Total.add(s.warmup)
	for _, fingerprint := range slices.Sorted(maps.Keys(s.shapes)) {
		entry := s.shapes[fingerprint]
		copied := Shape{
			Fingerprint: entry.Fingerprint, SQL: entry.SQL,
			Counts: entry.Counts.clone(), Warmup: entry.Warmup.clone(),
			Classes: maps.Clone(entry.Classes), WarmupClasses: maps.Clone(entry.WarmupClasses),
			Examples: map[outcome.Class][]Example{},
		}
		for class, examples := range entry.Examples {
			copied.Examples[class] = slices.Clone(examples)
		}
		summary.Shapes = append(summary.Shapes, copied)
	}
	return summary
}
