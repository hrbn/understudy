package testutil

import (
	"context"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// RecordingRecordSink keeps every record. Set Refuse to make Send drop
// records, as a full classifier channel does.
type RecordingRecordSink struct {
	mu      sync.Mutex
	Refuse  bool
	records []model.StatementRecord
	final   []model.StatementRecord
}

// Send keeps the record unless Refuse is set.
func (s *RecordingRecordSink) Send(record model.StatementRecord) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Refuse {
		return false
	}
	s.records = append(s.records, record)
	return true
}

// SendFinal keeps the end-of-session record.
func (s *RecordingRecordSink) SendFinal(_ context.Context, record model.StatementRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.final = append(s.final, record)
}

// Records returns the records sent so far.
func (s *RecordingRecordSink) Records() []model.StatementRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.StatementRecord(nil), s.records...)
}

// Statements returns only the statement records.
func (s *RecordingRecordSink) Statements() []model.StatementRecord {
	statements := []model.StatementRecord{}
	for _, record := range s.Records() {
		if record.Kind == model.RecordStatement {
			statements = append(statements, record)
		}
	}
	return statements
}

// Final returns the end-of-session records.
func (s *RecordingRecordSink) Final() []model.StatementRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.StatementRecord(nil), s.final...)
}

// CountedOutcome is one OutcomeSink.Outcome call.
type CountedOutcome struct {
	Shape   string
	Kind    outcome.Kind
	Outcome outcome.Outcome
	Reason  outcome.Reason
}

// RecordedClass is one OutcomeSink.Class call.
type RecordedClass struct {
	Shape     string
	Class     outcome.Class
	HasSample bool
}

// RecordingOutcomes counts Seen calls and keeps Outcome and Class calls.
type RecordingOutcomes struct {
	mu         sync.Mutex
	seen       int
	outcomes   []CountedOutcome
	classes    []RecordedClass
	sqlByShape map[string]string
	latencies  []ObservedLatency
}

// ObservedLatency is one ObserveLatency call.
type ObservedLatency struct {
	Primary time.Duration
	Shadow  time.Duration
}

// Seen counts a statement.
func (s *RecordingOutcomes) Seen() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen++
}

// Outcome keeps the call.
func (s *RecordingOutcomes) Outcome(shape string, kind outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outcomes = append(s.outcomes, CountedOutcome{Shape: shape, Kind: kind, Outcome: result, Reason: reason})
}

// Class keeps the call.
func (s *RecordingOutcomes) Class(shape string, class outcome.Class, example *model.Example) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.classes = append(s.classes, RecordedClass{Shape: shape, Class: class, HasSample: example != nil})
}

// Classes returns the Class calls.
func (s *RecordingOutcomes) Classes() []RecordedClass {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]RecordedClass(nil), s.classes...)
}

// DescribeShape keeps the first SQL given for each shape.
func (s *RecordingOutcomes) DescribeShape(shape, sql string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sqlByShape == nil {
		s.sqlByShape = map[string]string{}
	}
	if _, found := s.sqlByShape[shape]; !found {
		s.sqlByShape[shape] = sql
	}
}

// ShapeSQL returns the SQL DescribeShape kept for shape.
func (s *RecordingOutcomes) ShapeSQL(shape string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sqlByShape[shape]
}

// ObserveLatency keeps the call.
func (s *RecordingOutcomes) ObserveLatency(primary, shadow time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latencies = append(s.latencies, ObservedLatency{Primary: primary, Shadow: shadow})
}

// Latencies returns the ObserveLatency calls in order.
func (s *RecordingOutcomes) Latencies() []ObservedLatency {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ObservedLatency(nil), s.latencies...)
}

// SeenCount returns the number of Seen calls.
func (s *RecordingOutcomes) SeenCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen
}

// Outcomes returns the Outcome calls.
func (s *RecordingOutcomes) Outcomes() []CountedOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]CountedOutcome(nil), s.outcomes...)
}

// PrimaryTimeTotal sums ObservePrimary calls.
type PrimaryTimeTotal struct {
	mu    sync.Mutex
	total time.Duration
	count int
}

// ObservePrimary adds d.
func (p *PrimaryTimeTotal) ObservePrimary(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total += d
	p.count++
}

// Count returns the number of calls.
func (p *PrimaryTimeTotal) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count
}
