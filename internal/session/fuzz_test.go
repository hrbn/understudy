package session

import (
	"bytes"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/wire"
)

func encodeAll(t testing.TB, messages ...interface{ Encode([]byte) ([]byte, error) }) []byte {
	t.Helper()
	var stream []byte
	for _, message := range messages {
		encoded, err := message.Encode(stream)
		if err != nil {
			t.Fatal(err)
		}
		stream = encoded
	}
	return stream
}

// feed frames stream and hands each message to observe, as a relay loop
// would, until the framer stops. It returns the number of messages of
// countType it framed.
func feed(stream []byte, observe func(wire.Message), countType byte) int {
	reader := wire.NewReader(bytes.NewReader(stream), nil, 512)
	counted := 0
	for {
		message, err := reader.Next()
		if err != nil {
			return counted
		}
		if message.Type == countType {
			counted++
		}
		observe(message)
		if err := reader.CopyRest(bytes.NewBuffer(nil)); err != nil {
			return counted
		}
	}
}

func checkInvariants(t *testing.T, fixture *observerFixture, parseCompletes int) {
	t.Helper()
	if panics := fixture.observer.panics.Load(); panics > 0 {
		t.Fatalf("the observer panicked %d times", panics)
	}
	fixture.observer.mu.Lock()
	queueLength := fixture.observer.queue.len()
	fixture.observer.mu.Unlock()
	if queueLength < 0 || queueLength > maxPendingRequests {
		t.Fatalf("queue length %d", queueLength)
	}
	// Only a ParseComplete commits a statement.
	if statements := len(fixture.observer.statements.statementByName); statements > parseCompletes {
		t.Fatalf("%d statements committed with %d ParseCompletes", statements, parseCompletes)
	}
}

func FuzzFrontendMessage(f *testing.F) {
	f.Add(encodeAll(f, &pgproto3.Query{String: "SELECT 1"}))
	f.Add(encodeAll(f, &pgproto3.Parse{Name: "s", Query: "SELECT $1", ParameterOIDs: []uint32{23}},
		&pgproto3.Bind{PreparedStatement: "s", Parameters: [][]byte{[]byte("1")}}, &pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{MaxRows: 5}, &pgproto3.Close{ObjectType: 'S', Name: "s"}, &pgproto3.Sync{}))
	f.Add(encodeAll(f, &pgproto3.CopyData{Data: []byte("1\n")}, &pgproto3.CopyDone{}, &pgproto3.CopyFail{Message: "x"},
		&pgproto3.FunctionCall{Function: 1}, &pgproto3.Flush{}, &pgproto3.Terminate{}))
	f.Add([]byte{'B', 0, 0, 0, 5, 0})
	f.Fuzz(func(t *testing.T, stream []byte) {
		fixture := newObserverFixture(t).ready()
		feed(stream, fixture.observer.observeFrontend, 0)
		// A fixed reply sequence then exercises whatever was queued.
		replies := encodeAll(t, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, rowDescription("a"),
			textRow("1"), complete("SELECT 1"), errorResponse("22012"), readyFor('I'))
		parseCompletes := feed(replies, fixture.observer.observeBackend, '1')
		checkInvariants(t, fixture, parseCompletes)
	})
}

func FuzzBackendMessage(f *testing.F) {
	f.Add(encodeAll(f, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, rowDescription("a"), textRow("1"),
		complete("SELECT 1"), readyFor('I')))
	f.Add(encodeAll(f, errorResponse("42601"), readyFor('I'), &pgproto3.NoticeResponse{Message: "n"},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "UTC"}))
	f.Add(encodeAll(f, &pgproto3.CopyInResponse{}, &pgproto3.CopyOutResponse{}, &pgproto3.CopyData{Data: []byte("x")},
		&pgproto3.CopyDone{}, &pgproto3.PortalSuspended{}, &pgproto3.EmptyQueryResponse{}, &pgproto3.NoData{},
		&pgproto3.ParameterDescription{ParameterOIDs: []uint32{23}}, &pgproto3.FunctionCallResponse{Result: []byte("r")}))
	f.Add([]byte{'D', 0, 0, 0, 6, 0, 1})
	f.Fuzz(func(t *testing.T, stream []byte) {
		fixture := newObserverFixture(t).ready()
		fixture.client(
			&pgproto3.Parse{Name: "s", Query: "SELECT $1"}, &pgproto3.Describe{ObjectType: 'S', Name: "s"},
			&pgproto3.Bind{PreparedStatement: "s", Parameters: [][]byte{[]byte("1")}}, &pgproto3.Execute{MaxRows: 1},
			&pgproto3.Sync{}, &pgproto3.Query{String: "SELECT 1; COPY t FROM STDIN"}, &pgproto3.FunctionCall{},
		)
		parseCompletes := feed(stream, fixture.observer.observeBackend, '1')
		checkInvariants(t, fixture, parseCompletes)
	})
}
