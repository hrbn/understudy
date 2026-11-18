package session

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/outcome"
)

func TestSimpleQueryOneStatement(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "SELECT id FROM ledger"})
	fixture.server(rowDescription("id"), textRow("1"), textRow("2"), complete("SELECT 2"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)

	statements := fixture.statements()
	if len(statements) != 1 {
		t.Fatalf("%d statement records, want 1", len(statements))
	}
	record := statements[0]
	if record.SQL != "SELECT id FROM ledger" || record.QueryIndex != 0 || record.CommandTag != "SELECT 2" ||
		record.Digest.RowCount != 2 || len(record.Columns) != 1 || record.Columns[0].Name != "id" {
		t.Fatalf("record = %+v", record)
	}
	if record.PrimaryDuration <= 0 {
		t.Errorf("primary duration %v", record.PrimaryDuration)
	}
	all := fixture.records.Records()
	if last := all[len(all)-1]; last.StatementCount != 1 {
		t.Errorf("end of Query record = %+v", last)
	}
	if fixture.outcomes.SeenCount() != 1 {
		t.Errorf("seen %d, want 1", fixture.outcomes.SeenCount())
	}
}

func TestSimpleQueryErrorEndsRemainingStatements(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "SELECT 1; SELECT 1/0; SELECT 2"})
	fixture.server(rowDescription("a"), textRow("1"), complete("SELECT 1"), errorResponse("22012"), readyFor('I'))
	fixture.expectObserving()

	statements := fixture.statements()
	if len(statements) != 2 || statements[1].SQLSTATE != "22012" || statements[1].QueryIndex != 1 {
		t.Fatalf("records = %+v", statements)
	}
	all := fixture.records.Records()
	if last := all[len(all)-1]; last.StatementCount != 2 {
		t.Errorf("end of Query counts %d statements, want 2", last.StatementCount)
	}
	if fixture.outcomes.SeenCount() != 2 {
		t.Errorf("seen %d; the statement after the error never ran", fixture.outcomes.SeenCount())
	}
}

func TestEmptyQuery(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: ""})
	fixture.server(&pgproto3.EmptyQueryResponse{}, readyFor('I'))
	fixture.expectObserving()
	if statements := fixture.statements(); len(statements) != 1 || statements[0].CommandTag != "" {
		t.Fatalf("records = %+v", statements)
	}
}

func TestExtendedPipeline(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Name: "", Query: "SELECT id FROM ledger WHERE id = $1", ParameterOIDs: []uint32{23}},
		&pgproto3.Bind{Parameters: [][]byte{[]byte("5")}, ResultFormatCodes: []int16{1}},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.expectQueue(5)
	description := rowDescription("id")
	description.Fields[0].Format = 1
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, description,
		&pgproto3.DataRow{Values: [][]byte{{0, 0, 0, 5}}}, complete("SELECT 1"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)

	statements := fixture.statements()
	if len(statements) != 1 {
		t.Fatalf("%d records", len(statements))
	}
	record := statements[0]
	if record.SQL != "SELECT id FROM ledger WHERE id = $1" || string(record.Params[0]) != "5" ||
		record.ParamOIDs[0] != 23 || record.Columns[0].Format != 1 || record.QueryIndex != -1 {
		t.Fatalf("record = %+v", record)
	}
}

func TestErrorUntilSync(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Name: "broken", Query: "SELEC 1"},
		&pgproto3.Bind{PreparedStatement: "broken"},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.server(errorResponse("42601"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)
	if _, exists := fixture.observer.statements.statementByName["broken"]; exists {
		t.Errorf("a failed Parse was committed")
	}
	if len(fixture.statements()) != 0 || fixture.outcomes.SeenCount() != 0 {
		t.Errorf("an Execute the server skipped was recorded")
	}
}

func TestFailingMiddleParseWithMessagesAfterTheError(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Name: "a", Query: "SELECT 1"},
		&pgproto3.Bind{PreparedStatement: "a"},
		&pgproto3.Execute{},
		&pgproto3.Parse{Name: "b", Query: "SELEC 2"},
		&pgproto3.Bind{PreparedStatement: "b"},
		&pgproto3.Execute{},
	)
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, textRow("1"), complete("SELECT 1"), errorResponse("42601"))
	// The client sends more after the error arrived, then Sync.
	fixture.client(
		&pgproto3.Bind{PreparedStatement: "a"},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.expectQueue(1)
	fixture.server(readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)

	if _, exists := fixture.observer.statements.statementByName["a"]; !exists {
		t.Errorf("statement a missing")
	}
	if _, exists := fixture.observer.statements.statementByName["b"]; exists {
		t.Errorf("failed statement b committed")
	}
	if statements := fixture.statements(); len(statements) != 1 || statements[0].SQL != "SELECT 1" {
		t.Fatalf("records = %+v", statements)
	}
}

func TestAsynchronousMessagesBetweenReplies(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	notice := &pgproto3.NoticeResponse{Severity: "NOTICE", Code: "00000", Message: "hello"}
	notification := &pgproto3.NotificationResponse{PID: 9, Channel: "jobs", Payload: "1"}
	fixture.client(
		&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{},
	)
	fixture.server(notice, &pgproto3.ParseComplete{}, notification, &pgproto3.BindComplete{},
		&pgproto3.ParameterStatus{Name: "application_name", Value: "x"}, textRow("1"), notice,
		complete("SELECT 1"), notification, readyFor('I'))
	fixture.expectObserving()
	if len(fixture.statements()) != 1 {
		t.Fatalf("records = %+v", fixture.statements())
	}
}

func TestNoticeAndSetTimeZoneInsidePipeline(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Query: "SELECT now()"}, &pgproto3.Bind{}, &pgproto3.Execute{},
		&pgproto3.Parse{Query: "SET TimeZone = 'Europe/Oslo'"}, &pgproto3.Bind{}, &pgproto3.Execute{},
		&pgproto3.Parse{Query: "SELECT now()"}, &pgproto3.Bind{}, &pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.server(
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, textRow("a"), complete("SELECT 1"),
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{},
		&pgproto3.NoticeResponse{Severity: "NOTICE", Code: "00000", Message: "raised"},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "Europe/Oslo"}, complete("SET"),
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, textRow("b"), complete("SELECT 1"),
		readyFor('I'),
	)
	fixture.expectObserving()
	statements := fixture.statements()
	if len(statements) != 3 {
		t.Fatalf("%d records", len(statements))
	}
	if zone := reportedValue(statements[0], "TimeZone"); zone != "UTC" {
		t.Errorf("first statement saw TimeZone %q", zone)
	}
	if zone := reportedValue(statements[2], "TimeZone"); zone != "Europe/Oslo" {
		t.Errorf("third statement saw TimeZone %q", zone)
	}
}

func TestCopyInSimple(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "COPY ledger FROM STDIN"})
	fixture.server(&pgproto3.CopyInResponse{})
	fixture.client(&pgproto3.CopyData{Data: []byte("1\n")}, &pgproto3.CopyData{Data: []byte("2\n")}, &pgproto3.CopyDone{})
	fixture.server(complete("COPY 2"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)
	if statements := fixture.statements(); len(statements) != 1 || statements[0].CommandTag != "COPY 2" {
		t.Fatalf("records = %+v", statements)
	}
}

func TestCopyInExtendedWithLibpqSyncs(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	// libpq sends Sync with the COPY, before it knows the command is COPY,
	// and another after CopyDone. The server ignores the first.
	fixture.client(&pgproto3.Parse{Query: "COPY ledger FROM STDIN"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, &pgproto3.CopyInResponse{})
	fixture.client(&pgproto3.CopyData{Data: []byte("1\n")}, &pgproto3.CopyDone{}, &pgproto3.Sync{})
	fixture.server(complete("COPY 1"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)
	if !fixture.observer.isIdle() {
		t.Errorf("session not idle after the COPY")
	}
}

func TestCopyInFailed(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "COPY ledger FROM STDIN"})
	fixture.server(&pgproto3.CopyInResponse{})
	fixture.client(&pgproto3.CopyFail{Message: "client gave up"})
	fixture.server(errorResponse("57014"), readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)
}

func TestCopyOut(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "COPY ledger TO STDOUT"})
	fixture.server(&pgproto3.CopyOutResponse{}, &pgproto3.CopyData{Data: []byte("1\n")},
		&pgproto3.CopyData{Data: []byte("2\n")}, &pgproto3.CopyDone{}, complete("COPY 2"), readyFor('I'))
	fixture.expectObserving()
	if statements := fixture.statements(); len(statements) != 1 || statements[0].CommandTag != "COPY 2" {
		t.Fatalf("records = %+v", statements)
	}
}

func TestFunctionCall(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.FunctionCall{Function: 1598})
	fixture.server(&pgproto3.FunctionCallResponse{Result: []byte("x")}, readyFor('I'))
	fixture.expectObserving()
	fixture.expectQueue(0)
	if statements := fixture.statements(); len(statements) != 1 || !statements[0].IsFunctionCall {
		t.Fatalf("records = %+v", statements)
	}
}

func TestFatalErrorIsNotMatched(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.server(&pgproto3.ErrorResponse{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "25P03", Message: "idle timeout"})
	fixture.expectObserving()
}

func TestMismatchSwitchesToPassThroughAndKeepsCounting(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.server(&pgproto3.ParseComplete{})
	if !fixture.observer.passThrough() {
		t.Fatalf("an unmatched ParseComplete didn't switch to pass-through")
	}
	fixture.client(&pgproto3.Query{String: "SELECT 1"})
	fixture.server(rowDescription("a"), textRow("1"), complete("SELECT 1"), errorResponse("22012"), readyFor('I'))
	if fixture.outcomes.SeenCount() != 2 {
		t.Fatalf("seen %d in pass-through, want 2", fixture.outcomes.SeenCount())
	}
	for _, counted := range fixture.outcomes.Outcomes() {
		if counted.Reason != outcome.ProtocolDesync || counted.Kind != outcome.Unknown || counted.Shape != "" {
			t.Errorf("outcome = %+v", counted)
		}
	}
	if len(fixture.statements()) != 0 {
		t.Errorf("records sent in pass-through")
	}
	if !fixture.observer.isIdle() {
		t.Errorf("pass-through session not idle after ReadyForQuery")
	}
}

func TestPanicSwitchesToPassThrough(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.observer.emitter.records = nil // Send on a nil sink panics
	fixture.client(&pgproto3.Query{String: "SELECT 1"})
	fixture.server(complete("SELECT 0"))
	if !fixture.observer.passThrough() {
		t.Fatalf("a panic didn't switch to pass-through")
	}
}

func TestClassifierBacklogIsCounted(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.records.Refuse = true
	fixture.client(&pgproto3.Query{String: "SELECT 1"})
	fixture.server(complete("SELECT 0"), readyFor('I'))
	counted := fixture.outcomes.Outcomes()
	if len(counted) != 1 || counted[0].Reason != outcome.ClassifierBacklog || counted[0].Outcome != outcome.Dropped {
		t.Fatalf("outcomes = %+v", counted)
	}
	if fixture.outcomes.SeenCount() != 1 {
		t.Fatalf("a dropped statement must still be seen")
	}
}

func TestQueueLimitSwitchesToPassThrough(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.observer.mu.Lock()
	for range maxPendingRequests {
		fixture.observer.queue.push(&request{kind: requestSync})
	}
	fixture.observer.mu.Unlock()
	fixture.client(&pgproto3.Sync{})
	if !fixture.observer.passThrough() {
		t.Fatalf("a full queue didn't switch to pass-through")
	}
}

// serverWork is how long the tests below let the primary work before it
// replies; the fixture's clock otherwise moves 1 ms per observation.
const serverWork = 50 * time.Millisecond

func TestPrimaryDurationCountsTheWorkBeforeABufferedReply(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Query: "SELECT id FROM ledger WHERE id = $1", ParameterOIDs: []uint32{23}},
		&pgproto3.Bind{Parameters: [][]byte{[]byte("5")}},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.clock = fixture.clock.Add(serverWork)
	// Postgres sends everything at the Sync, so ParseComplete, BindComplete
	// and RowDescription arrive with the row, after the work.
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, rowDescription("id"), textRow("5"),
		complete("SELECT 1"), readyFor('I'))

	statements := fixture.statements()
	if len(statements) != 1 {
		t.Fatalf("%d statement records, want 1", len(statements))
	}
	if got := statements[0].PrimaryDuration; got < serverWork {
		t.Errorf("primary duration %v, want at least the %v the server worked", got, serverWork)
	}
}

func TestPipelinedStatementsShareTheServerTime(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Name: "by_id", Query: "SELECT id FROM ledger WHERE id = $1", ParameterOIDs: []uint32{23}},
		&pgproto3.Bind{PreparedStatement: "by_id", Parameters: [][]byte{[]byte("1")}},
		&pgproto3.Execute{},
		&pgproto3.Bind{PreparedStatement: "by_id", Parameters: [][]byte{[]byte("2")}},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.clock = fixture.clock.Add(serverWork)
	fixture.server(&pgproto3.ParseComplete{},
		&pgproto3.BindComplete{}, textRow("1"), complete("SELECT 1"),
		&pgproto3.BindComplete{}, textRow("2"), complete("SELECT 1"),
		readyFor('I'))

	statements := fixture.statements()
	if len(statements) != 2 {
		t.Fatalf("%d statement records, want 2", len(statements))
	}
	first, second := statements[0].PrimaryDuration, statements[1].PrimaryDuration
	if first < serverWork {
		t.Errorf("first statement %v, want at least %v", first, serverWork)
	}
	// The second statement's start is the first's completion, so the batch's
	// server time isn't counted twice.
	if second >= serverWork {
		t.Errorf("second statement %v: the batch's time was counted twice", second)
	}
}
