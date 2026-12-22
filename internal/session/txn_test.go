package session

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/model"
)

type placement struct {
	unitID   uint64
	position int
	status   byte
}

func placements(records []model.StatementRecord) []placement {
	placed := []placement{}
	for _, record := range records {
		placed = append(placed, placement{record.UnitID, record.UnitPosition, record.StatusBefore})
	}
	return placed
}

func TestUnitsFromReadyForQuery(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	// A multi-statement Query is one implicit unit.
	fixture.client(&pgproto3.Query{String: "SELECT 1; SELECT 2"})
	fixture.server(complete("SELECT 0"), complete("SELECT 0"), readyFor('I'))
	// Two autocommit Queries are two units.
	fixture.client(&pgproto3.Query{String: "SELECT 3"})
	fixture.server(complete("SELECT 0"), readyFor('I'))
	// An explicit block is one unit across ReadyForQuery T.
	fixture.client(&pgproto3.Query{String: "BEGIN"})
	fixture.server(complete("BEGIN"), readyFor('T'))
	fixture.client(&pgproto3.Parse{Query: "SELECT 4"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, complete("SELECT 0"), readyFor('T'))
	fixture.client(&pgproto3.Query{String: "COMMIT"})
	fixture.server(complete("COMMIT"), readyFor('I'))
	// A pipeline with two Syncs is two units.
	fixture.client(
		&pgproto3.Parse{Query: "SELECT 5"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{},
		&pgproto3.Parse{Query: "SELECT 6"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{},
	)
	fixture.server(
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, complete("SELECT 0"), readyFor('I'),
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, complete("SELECT 0"), readyFor('I'),
	)
	fixture.expectObserving()

	want := []placement{
		{1, 1, 'I'}, {1, 2, 'I'},
		{2, 1, 'I'},
		{3, 1, 'I'}, {3, 2, 'T'}, {3, 3, 'T'},
		{4, 1, 'I'},
		{5, 1, 'I'},
	}
	got := placements(fixture.statements())
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("statement %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestSequenceNumbersCoverEveryRecord(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "SELECT 1; SELECT 2"})
	fixture.server(complete("SELECT 0"), complete("SELECT 0"), readyFor('I'))
	fixture.client(&pgproto3.Query{String: "SELECT 3"})
	fixture.server(complete("SELECT 0"), readyFor('I'))

	records := fixture.records.Records()
	kinds := []model.RecordKind{model.RecordStatement, model.RecordStatement, model.RecordQueryEnd, model.RecordStatement, model.RecordQueryEnd}
	if len(records) != len(kinds) {
		t.Fatalf("%d records", len(records))
	}
	for i, record := range records {
		if record.Sequence != uint64(i+1) || record.Kind != kinds[i] || record.SessionID != 7 {
			t.Errorf("record %d: sequence %d kind %d session %d", i, record.Sequence, record.Kind, record.SessionID)
		}
	}
	if final := fixture.observer.emitter.sessionEnd(); final.Sequence != 6 || final.Kind != model.RecordSessionEnd {
		t.Errorf("end of session = %+v", final)
	}
}

func TestFailedTransactionStatus(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "BEGIN"})
	fixture.server(complete("BEGIN"), readyFor('T'))
	fixture.client(&pgproto3.Query{String: "SELECT 1/0"})
	fixture.server(errorResponse("22012"), readyFor('E'))
	fixture.client(&pgproto3.Query{String: "SELECT 1"})
	fixture.server(errorResponse("25P02"), readyFor('E'))
	fixture.client(&pgproto3.Query{String: "ROLLBACK"})
	fixture.server(complete("ROLLBACK"), readyFor('I'))

	got := placements(fixture.statements())
	want := []placement{{1, 1, 'I'}, {1, 2, 'T'}, {1, 3, 'E'}, {1, 4, 'E'}}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("statement %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}
