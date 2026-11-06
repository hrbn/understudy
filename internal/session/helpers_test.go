package session

import (
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
	"github.com/hrbn/understudy/internal/wire"
)

// observerFixture drives an observer with encoded messages, as the relay
// loops would, without connections.
type observerFixture struct {
	t        *testing.T
	observer *observer
	records  *testutil.RecordingRecordSink
	outcomes *testutil.RecordingOutcomes
	clock    time.Time
}

func newObserverFixture(t *testing.T) *observerFixture {
	t.Helper()
	fixture := &observerFixture{
		t:        t,
		records:  &testutil.RecordingRecordSink{},
		outcomes: &testutil.RecordingOutcomes{},
		clock:    time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
	}
	startup := &model.StartupInfo{Parameters: []model.Setting{{Name: "user", Value: "app"}, {Name: "database", Value: "app"}}}
	fixture.observer = newObserver(slog.New(slog.DiscardHandler), recordEmitter{
		sessionID:      7,
		startup:        startup,
		maxRecordBytes: 64 << 10,
		records:        fixture.records,
		outcomes:       fixture.outcomes,
		primaryTime:    &testutil.PrimaryTimeTotal{},
	}, 4096)
	// Each observation advances the clock by 1 ms, so durations are exact.
	fixture.observer.now = func() time.Time {
		fixture.clock = fixture.clock.Add(time.Millisecond)
		return fixture.clock
	}
	t.Cleanup(fixture.observer.release)
	return fixture
}

func frame(t *testing.T, encoded []byte, err error) wire.Message {
	t.Helper()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return wire.Message{Type: encoded[0], BodyLength: len(encoded) - wire.HeaderSize, Raw: encoded}
}

// client observes frontend messages in order.
func (f *observerFixture) client(messages ...pgproto3.FrontendMessage) {
	f.t.Helper()
	for _, message := range messages {
		encoded, err := message.Encode(nil)
		f.observer.observeFrontend(frame(f.t, encoded, err))
	}
}

// server observes backend messages in order.
func (f *observerFixture) server(messages ...pgproto3.BackendMessage) {
	f.t.Helper()
	for _, message := range messages {
		encoded, err := message.Encode(nil)
		f.observer.observeBackend(frame(f.t, encoded, err))
	}
}

// ready runs authentication and startup.
func (f *observerFixture) ready() *observerFixture {
	f.server(
		&pgproto3.AuthenticationOk{},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "UTC"},
		&pgproto3.ParameterStatus{Name: "DateStyle", Value: "ISO, MDY"},
		&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{1, 2, 3, 4}},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	)
	return f
}

func (f *observerFixture) expectQueue(length int) {
	f.t.Helper()
	f.observer.mu.Lock()
	defer f.observer.mu.Unlock()
	if f.observer.queue.len() != length {
		f.t.Fatalf("queue length %d, want %d", f.observer.queue.len(), length)
	}
}

func (f *observerFixture) expectObserving() {
	f.t.Helper()
	if f.observer.passThrough() {
		f.t.Fatalf("observer switched to pass-through")
	}
}

func (f *observerFixture) statements() []model.StatementRecord { return f.records.Statements() }

func textRow(values ...string) *pgproto3.DataRow {
	row := &pgproto3.DataRow{}
	for _, value := range values {
		row.Values = append(row.Values, []byte(value))
	}
	return row
}

func rowDescription(names ...string) *pgproto3.RowDescription {
	description := &pgproto3.RowDescription{}
	for _, name := range names {
		description.Fields = append(description.Fields, pgproto3.FieldDescription{Name: []byte(name), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1})
	}
	return description
}

func complete(tag string) *pgproto3.CommandComplete {
	return &pgproto3.CommandComplete{CommandTag: []byte(tag)}
}

func errorResponse(code string) *pgproto3.ErrorResponse {
	return &pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: code, Message: "failed"}
}

func readyFor(status byte) *pgproto3.ReadyForQuery { return &pgproto3.ReadyForQuery{TxStatus: status} }

// reportedValue returns a ParameterStatus value as a record saw it.
func reportedValue(record model.StatementRecord, name string) string {
	for _, setting := range record.Reported {
		if setting.Name == name {
			return setting.Value
		}
	}
	return ""
}
