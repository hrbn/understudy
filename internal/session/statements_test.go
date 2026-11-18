package session

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/outcome"
)

func TestPortalSuspendedMarksBothExecutes(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "BEGIN"})
	fixture.server(complete("BEGIN"), readyFor('T'))
	fixture.client(
		&pgproto3.Parse{Query: "SELECT id FROM ledger"},
		&pgproto3.Bind{DestinationPortal: "c1"},
		&pgproto3.Execute{Portal: "c1", MaxRows: 100},
		&pgproto3.Flush{},
	)
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, textRow("1"), textRow("2"), &pgproto3.PortalSuspended{})
	fixture.client(&pgproto3.Execute{Portal: "c1"}, &pgproto3.Sync{})
	fixture.server(textRow("3"), complete("SELECT 1"), readyFor('T'))
	fixture.expectObserving()

	statements := fixture.statements()[1:]
	if len(statements) != 2 {
		t.Fatalf("%d records", len(statements))
	}
	if statements[0].RowLimit != 100 || !statements[0].IsPortalSuspended || statements[0].Digest.RowCount != 2 {
		t.Errorf("first Execute = %+v", statements[0])
	}
	if statements[1].RowLimit != 0 || !statements[1].IsPortalSuspended {
		t.Errorf("second Execute on the suspended portal = %+v", statements[1])
	}
}

func TestStatementMapCommitsOnlyConfirmedEntries(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Parse{Name: "s1", Query: "SELECT 1"}, &pgproto3.Parse{Name: "s2", Query: "SELECT 2"})
	if len(fixture.observer.statements.statementByName) != 0 {
		t.Fatalf("Parse committed before ParseComplete")
	}
	fixture.client(&pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.ParseComplete{}, readyFor('I'))
	if len(fixture.observer.statements.statementByName) != 2 {
		t.Fatalf("statements = %v", fixture.observer.statements.statementByName)
	}

	fixture.client(&pgproto3.Close{ObjectType: 'S', Name: "s1"}, &pgproto3.Sync{})
	fixture.server(&pgproto3.CloseComplete{}, readyFor('I'))
	if _, exists := fixture.observer.statements.statementByName["s1"]; exists {
		t.Errorf("s1 survived CloseComplete")
	}

	fixture.client(&pgproto3.Query{String: "DEALLOCATE ALL"})
	fixture.server(complete("DEALLOCATE ALL"), readyFor('I'))
	if len(fixture.observer.statements.statementByName) != 0 {
		t.Errorf("DEALLOCATE ALL left %d statements", len(fixture.observer.statements.statementByName))
	}
	fixture.expectObserving()
}

func TestDiscardAllDropsStatementsAndPortals(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "BEGIN"})
	fixture.server(complete("BEGIN"), readyFor('T'))
	fixture.client(&pgproto3.Parse{Name: "s", Query: "SELECT 1"}, &pgproto3.Bind{DestinationPortal: "p", PreparedStatement: "s"}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, readyFor('T'))
	if len(fixture.observer.statements.portalByName) != 1 {
		t.Fatalf("portal not committed")
	}
	fixture.observer.statements.applyCommandTag("DISCARD ALL")
	if len(fixture.observer.statements.statementByName) != 0 || len(fixture.observer.statements.portalByName) != 0 {
		t.Errorf("DISCARD ALL left entries")
	}
}

func TestPortalsEndWithTheTransaction(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Bind{DestinationPortal: "p"}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.BindComplete{})
	if len(fixture.observer.statements.portalByName) != 1 {
		t.Fatalf("portal not committed")
	}
	fixture.server(readyFor('I'))
	if len(fixture.observer.statements.portalByName) != 0 {
		t.Errorf("a portal outlived its transaction")
	}
}

func TestUnnamedStatementIsReplaced(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Parse{Query: "SELECT 2"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, textRow("2"), complete("SELECT 1"), readyFor('I'))
	if statements := fixture.statements(); len(statements) != 1 || statements[0].SQL != "SELECT 2" {
		t.Fatalf("records = %+v", statements)
	}
}

func TestStatementDescriptionWithBindFormats(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	// pgx prepares with Describe of the statement, then executes with
	// binary results and no Describe.
	fixture.client(&pgproto3.Parse{Name: "q", Query: "SELECT a, b FROM t"}, &pgproto3.Describe{ObjectType: 'S', Name: "q"}, &pgproto3.Sync{})
	fixture.server(&pgproto3.ParseComplete{}, &pgproto3.ParameterDescription{}, rowDescription("a", "b"), readyFor('I'))
	fixture.client(&pgproto3.Bind{PreparedStatement: "q", ResultFormatCodes: []int16{1, 0}}, &pgproto3.Execute{}, &pgproto3.Sync{})
	fixture.server(&pgproto3.BindComplete{}, &pgproto3.DataRow{Values: [][]byte{{0, 0, 0, 1}, []byte("x")}}, complete("SELECT 1"), readyFor('I'))
	fixture.expectObserving()

	record := fixture.statements()[0]
	if len(record.Columns) != 2 || record.Columns[0].Format != 1 || record.Columns[1].Format != 0 {
		t.Fatalf("columns = %+v", record.Columns)
	}
	if fixture.observer.statements.statementByName["q"].columns[0].Format != 0 {
		t.Errorf("the cached statement description changed")
	}
}

func TestExecuteOnSQLCursorIsMarkedCursor(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Execute{Portal: "declared_cursor", MaxRows: 10}, &pgproto3.Sync{})
	fixture.server(textRow("1"), &pgproto3.PortalSuspended{}, readyFor('T'))
	if statements := fixture.statements(); len(statements) != 1 || statements[0].Reason != outcome.Cursor {
		t.Fatalf("records = %+v", statements)
	}
}

// An Execute that returns no rows sends no DataRow. Its columns come from
// the portal's Describe, so an empty result is compared like any other:
// it's where a row count difference shows when the shadow returns rows.
func TestEmptyExecuteResultKeepsTheDescribedColumns(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(
		&pgproto3.Parse{Query: "SELECT id, name FROM customers WHERE name BETWEEN $1 AND $2"},
		&pgproto3.Bind{Parameters: [][]byte{[]byte("a"), []byte("B")}},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Parse{Query: "INSERT INTO entries (amount) VALUES ($1)"},
		&pgproto3.Bind{Parameters: [][]byte{[]byte("1.5")}},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	)
	fixture.server(
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{},
		&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
			{Name: []byte("id"), DataTypeOID: 20, DataTypeSize: 8, TypeModifier: -1},
			{Name: []byte("name"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1},
		}},
		complete("SELECT 0"),
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, &pgproto3.NoData{},
		complete("INSERT 0 1"),
		readyFor('I'),
	)
	fixture.expectObserving()

	statements := fixture.statements()
	if len(statements) != 2 {
		t.Fatalf("%d records", len(statements))
	}
	empty := statements[0]
	if len(empty.Columns) != 2 || empty.Columns[1].Name != "name" {
		t.Errorf("empty SELECT columns = %+v, want the described id and name", empty.Columns)
	}
	if empty.Digest.RowCount != 0 {
		t.Errorf("empty SELECT row count = %d", empty.Digest.RowCount)
	}
	if insert := statements[1]; insert.Columns != nil {
		t.Errorf("INSERT with NoData has columns %+v", insert.Columns)
	}
}
