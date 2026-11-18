package classify

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/testutil"
)

// testAllowlist and testIgnore are the config defaults (item 6).
var (
	testAllowlist = []string{
		"search_path", "TimeZone", "DateStyle", "IntervalStyle", "extra_float_digits",
		"bytea_output", "standard_conforming_strings", "client_encoding",
	}
	testIgnore = []string{
		"application_name", "client_min_messages", "statement_timeout", "lock_timeout",
		"idle_in_transaction_session_timeout",
	}
)

// decisionEvent is one decision the classifier reported, in order: a job,
// or a counted outcome.
type decisionEvent struct {
	job     *model.Job
	shape   string
	kind    outcome.Kind
	result  outcome.Outcome
	reason  outcome.Reason
	isFinal bool
}

func (e decisionEvent) name() string {
	if e.job != nil {
		return "shadowed"
	}
	return e.reason.String()
}

// recordingDecisions is the test's JobSink and OutcomeSink.
type recordingDecisions struct {
	mutex      sync.Mutex
	events     []decisionEvent
	sqlByShape map[string][]string
}

func (r *recordingDecisions) Submit(job model.Job) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.events = append(r.events, decisionEvent{job: &job})
}

func (r *recordingDecisions) Seen() {}

func (r *recordingDecisions) DescribeShape(shape, sql string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.sqlByShape == nil {
		r.sqlByShape = map[string][]string{}
	}
	r.sqlByShape[shape] = append(r.sqlByShape[shape], sql)
}

func (r *recordingDecisions) described(shape string) []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.sqlByShape[shape]...)
}

func (r *recordingDecisions) ObserveLatency(time.Duration, time.Duration) {}

func (r *recordingDecisions) Outcome(shape string, kind outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.events = append(r.events, decisionEvent{shape: shape, kind: kind, result: result, reason: reason})
}

func (r *recordingDecisions) Class(string, outcome.Class, *model.Example) {}

func (r *recordingDecisions) list() []decisionEvent {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]decisionEvent(nil), r.events...)
}

func (r *recordingDecisions) names() []string {
	var names []string
	for _, event := range r.list() {
		names = append(names, event.name())
	}
	return names
}

// harness drives one classifier worker synchronously, so tests see each
// decision as soon as the record is handled.
type harness struct {
	t          *testing.T
	classifier *Classifier
	worker     *worker
	decisions  *recordingDecisions

	mutex    sync.Mutex
	snapshot *catalog.Snapshot

	startup  *model.StartupInfo
	reported []model.Setting
	sequence uint64
	unitID   uint64
	status   byte
}

func loadFixtureCatalog(t testing.TB) *catalog.Snapshot {
	t.Helper()
	file, err := os.Open(filepath.Join("testdata", "catalog.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	snapshot, err := catalog.FromJSON(file)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func testConfig() Config {
	return Config{
		Workers: 1, WorkerChannel: 64, MaxInflightBytes: 1 << 20, MaxHeldBytes: 1 << 20, CacheEntries: 256,
		Allowlist: testAllowlist, Ignore: testIgnore,
		DeniedViews: []string{"public.internal_view"}, AllowedFunctions: []string{"public.trusted_score"},
	}
}

func newHarness(t *testing.T, snapshot *catalog.Snapshot) *harness {
	t.Helper()
	h := &harness{
		t: t, decisions: &recordingDecisions{}, snapshot: snapshot, unitID: 1, status: 'I',
		startup: &model.StartupInfo{Parameters: []model.Setting{{Name: "user", Value: "app"}, {Name: "database", Value: "app"}}},
	}
	h.classifier = New(testConfig(), h.currentSnapshot, h.decisions, h.decisions,
		testutil.NewManualClock(time.Unix(1_700_000_000, 0)), slog.New(slog.DiscardHandler))
	h.worker = &worker{classifier: h.classifier, sessions: map[uint64]*sessionState{}}
	return h
}

func (h *harness) currentSnapshot() *catalog.Snapshot {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.snapshot
}

func (h *harness) setSnapshot(snapshot *catalog.Snapshot) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.snapshot = snapshot
}

// state returns the session's state, creating it from the harness's
// startup message.
func (h *harness) state() *sessionState {
	state, found := h.worker.sessions[1]
	if !found {
		state = newSessionState(model.StatementRecord{SessionID: 1, Startup: h.startup}, h.classifier.lists)
		h.worker.sessions[1] = state
	}
	return state
}

var defaultColumns = func() []model.Column {
	columns := make([]model.Column, 16)
	for i := range columns {
		columns[i] = model.Column{Name: "column", TypeOID: 23}
	}
	return columns
}()

// statement builds the next statement record of the current unit.
func (h *harness) statement(sql string) model.StatementRecord {
	h.sequence++
	tag := commandTag(sql)
	return model.StatementRecord{
		Kind: model.RecordStatement, SessionID: 1, Sequence: h.sequence, UnitID: h.unitID, QueryIndex: -1,
		SQL: sql, Columns: defaultColumns, Startup: h.startup, Reported: h.reported, StatusBefore: h.status,
		CommandTag: tag, Size: len(sql), IsLastInUnit: h.isLastInUnit(tag),
	}
}

// isLastInUnit is what the session would set with each statement followed
// by its Sync: true from idle, except for a BEGIN, and for the COMMIT or
// ROLLBACK that ends a block.
func (h *harness) isLastInUnit(tag string) bool {
	switch tag {
	case "BEGIN":
		return false
	case "COMMIT", "ROLLBACK":
		return true
	}
	return h.status == 'I'
}

// pipelined returns a statement sent with others before one Sync, so the
// session didn't mark it last in its unit.
func (h *harness) pipelined(sql string) model.StatementRecord {
	record := h.statement(sql)
	record.IsLastInUnit = false
	return record
}

// commandTag guesses the tag the server would send, which only stubs and
// the state tracker read.
func commandTag(sql string) string {
	fields := strings.Fields(strings.ToUpper(sql))
	if len(fields) == 0 {
		return ""
	}
	switch fields[0] {
	case "SELECT", "WITH", "VALUES", "TABLE":
		return "SELECT 1"
	case "START":
		return "BEGIN"
	case "END":
		return "COMMIT"
	}
	return strings.TrimSuffix(fields[0], ";")
}

// skipRecord uses up a sequence number, as if the session dropped the
// record.
func (h *harness) skipRecord() { h.sequence++ }

func (h *harness) send(record model.StatementRecord) {
	h.worker.handle(record)
}

// run sends one extended-protocol statement and returns the decision.
func (h *harness) run(sql string) decisionEvent {
	h.t.Helper()
	return h.runRecord(h.statement(sql))
}

func (h *harness) runRecord(record model.StatementRecord) decisionEvent {
	h.t.Helper()
	before := len(h.decisions.list())
	h.send(record)
	events := h.decisions.list()
	if len(events) != before+1 {
		h.t.Fatalf("%q: %d decisions, want 1", record.SQL, len(events)-before)
	}
	return events[len(events)-1]
}

// runHeld sends a read in a transaction block and checks that it is held:
// no decision until the block ends.
func (h *harness) runHeld(sql string) {
	h.t.Helper()
	before := len(h.decisions.list())
	h.send(h.statement(sql))
	if after := len(h.decisions.list()); after != before {
		h.t.Fatalf("%q: %d decisions, want it held", sql, after-before)
	}
}

// endBlock sends a COMMIT or ROLLBACK and returns the decisions it
// released, without the statement's own.
func (h *harness) endBlock(sql string) []decisionEvent {
	h.t.Helper()
	before := len(h.decisions.list())
	h.send(h.statement(sql))
	events := h.decisions.list()[before:]
	if len(events) == 0 {
		h.t.Fatalf("%q: no decision", sql)
	}
	return events[1:]
}

// decideInBlock runs a read in a block and returns its decision: at once if
// it wasn't held, otherwise the one COMMIT releases.
func (h *harness) decideInBlock(sql string) decisionEvent {
	h.t.Helper()
	before := len(h.decisions.list())
	h.send(h.statement(sql))
	if events := h.decisions.list(); len(events) > before {
		return events[len(events)-1]
	}
	released := h.endBlock("COMMIT")
	if len(released) != 1 {
		h.t.Fatalf("%q: COMMIT released %d decisions, want 1", sql, len(released))
	}
	return released[0]
}

func eventNames(events []decisionEvent) []string {
	names := make([]string, len(events))
	for i, event := range events {
		names[i] = event.name()
	}
	return names
}

// runQuery sends a simple Query's statements and its end record, and
// returns their decisions.
func (h *harness) runQuery(sql string, results int) []decisionEvent {
	h.t.Helper()
	before := len(h.decisions.list())
	for i := range results {
		record := h.statement(sql)
		record.QueryIndex = i
		h.send(record)
	}
	h.sequence++
	h.send(model.StatementRecord{Kind: model.RecordQueryEnd, SessionID: 1, Sequence: h.sequence, UnitID: h.unitID, StatementCount: results})
	return h.decisions.list()[before:]
}

// newUnit starts the next transaction unit with the given status.
func (h *harness) newUnit(status byte) {
	h.unitID++
	h.status = status
}

func (h *harness) expect(event decisionEvent, want string) {
	h.t.Helper()
	if event.name() != want {
		h.t.Errorf("decision = %s, want %s", event.name(), want)
	}
}
