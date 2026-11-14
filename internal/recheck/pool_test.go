package recheck

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/jobconn"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
)

var errConnectionLost = errors.New("connection lost")

// dialRecorder hands out fake connections and counts dials. onDial runs
// before each dial and may fail it.
type dialRecorder struct {
	mutex       sync.Mutex
	connections []*testutil.FakeShadowConn
	configure   func(*testutil.FakeShadowConn)
	onDial      func() error
}

func (d *dialRecorder) dial(context.Context) (jobconn.Conn, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.onDial != nil {
		if err := d.onDial(); err != nil {
			return nil, err
		}
	}
	connection := &testutil.FakeShadowConn{}
	if d.configure != nil {
		d.configure(connection)
	}
	d.connections = append(d.connections, connection)
	return connection, nil
}

func (d *dialRecorder) dialed() []*testutil.FakeShadowConn {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]*testutil.FakeShadowConn(nil), d.connections...)
}

func newTestPool(t *testing.T, dialer *dialRecorder, clock *testutil.ManualClock) *Pool {
	t.Helper()
	pool := NewPool(dialer.dial, clock, 1, time.Second, slog.New(slog.DiscardHandler))
	t.Cleanup(pool.Close)
	return pool
}

func isSettingsQuery(query model.Query) bool {
	return strings.HasPrefix(query.SQL, "SELECT set_config")
}

func TestPoolRunsTheJobTransactionThenReleasesAdvisoryLocks(t *testing.T) {
	dialer := &dialRecorder{configure: func(connection *testutil.FakeShadowConn) {
		connection.OnQuery = func(query model.Query) (model.Result, error) {
			if isSettingsQuery(query) {
				return model.Result{}, nil
			}
			return model.Result{Duration: 5 * time.Millisecond}, nil
		}
	}}
	pool := newTestPool(t, dialer, testutil.NewManualClock(time.Unix(0, 0)))

	result, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if result.Duration != 5*time.Millisecond {
		t.Fatalf("duration %v, want the read's 5ms", result.Duration)
	}
	statements := dialer.dialed()[0].Statements()
	want := []string{"BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED", "set_config", "SELECT 1", "COMMIT", unlockAll}
	if len(statements) != len(want) {
		t.Fatalf("statements %q, want %d", statements, len(want))
	}
	for i, expected := range want {
		if !strings.Contains(statements[i], expected) {
			t.Fatalf("statement %d is %q, want it to contain %q", i, statements[i], expected)
		}
	}
	settings := dialer.dialed()[0].Queries()[0]
	if !strings.Contains(strings.Join(paramsText(settings), " "), "40ms") {
		t.Fatalf("settings parameters %q don't set the 40ms statement timeout", paramsText(settings))
	}
}

func paramsText(query model.Query) []string {
	values := make([]string, len(query.Params))
	for i, value := range query.Params {
		values[i] = string(value)
	}
	return values
}

func TestPoolReusesItsConnection(t *testing.T) {
	dialer := &dialRecorder{}
	pool := newTestPool(t, dialer, testutil.NewManualClock(time.Unix(0, 0)))
	for range 3 {
		if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(dialer.dialed()); got != 1 {
		t.Fatalf("dialed %d times, want 1", got)
	}
}

func TestPoolKeepsAServerErrorAsTheResult(t *testing.T) {
	dialer := &dialRecorder{configure: func(connection *testutil.FakeShadowConn) {
		connection.OnQuery = func(query model.Query) (model.Result, error) {
			if isSettingsQuery(query) {
				return model.Result{}, nil
			}
			return model.Result{SQLSTATE: "57014"}, nil
		}
	}}
	pool := newTestPool(t, dialer, testutil.NewManualClock(time.Unix(0, 0)))
	result, err := pool.Query(t.Context(), model.Query{SQL: "SELECT pg_sleep(1)"}, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if result.SQLSTATE != "57014" {
		t.Fatalf("SQLSTATE %q, want 57014", result.SQLSTATE)
	}
	connection := dialer.dialed()[0]
	if connection.IsClosed() {
		t.Fatal("a server error closed the connection")
	}
	statements := connection.Statements()
	if statements[len(statements)-2] != "ROLLBACK" || statements[len(statements)-1] != unlockAll {
		t.Fatalf("statements %q, want ROLLBACK then the unlock", statements)
	}
}

func TestPoolReplacesAFailedConnection(t *testing.T) {
	isFirst := true
	dialer := &dialRecorder{configure: func(connection *testutil.FakeShadowConn) {
		if isFirst {
			isFirst = false
			connection.OnQuery = func(model.Query) (model.Result, error) { return model.Result{}, errConnectionLost }
		}
	}}
	clock := testutil.NewManualClock(time.Unix(0, 0))
	pool := newTestPool(t, dialer, clock)
	if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); !errors.Is(err, errConnectionLost) {
		t.Fatalf("error %v, want the connection error", err)
	}
	if !dialer.dialed()[0].IsClosed() {
		t.Fatal("the failed connection wasn't closed")
	}
	if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := len(dialer.dialed()); got != 2 {
		t.Fatalf("dialed %d times, want 2", got)
	}
}

func TestPoolPingsAnIdleConnectionAndReplacesADeadOne(t *testing.T) {
	isFirst := true
	dialer := &dialRecorder{configure: func(connection *testutil.FakeShadowConn) {
		if isFirst {
			isFirst = false
			connection.OnPing = func() error { return errConnectionLost }
		}
	}}
	clock := testutil.NewManualClock(time.Unix(0, 0))
	pool := newTestPool(t, dialer, clock)
	if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := dialer.dialed()[0].Pings(); got != 0 {
		t.Fatalf("pinged %d times while the connection was in use", got)
	}

	clock.Advance(idleCheckAfter)
	if _, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second); err != nil {
		t.Fatalf("a dead idle connection must be replaced, not fail the read: %v", err)
	}
	connections := dialer.dialed()
	if len(connections) != 2 || !connections[0].IsClosed() || connections[0].Pings() != 1 {
		t.Fatalf("dialed %d, first closed %v after %d pings; want a ping, a close and a second dial",
			len(connections), connections[0].IsClosed(), connections[0].Pings())
	}
}

func TestPoolChargesTheTimeOfAFailedRead(t *testing.T) {
	clock := testutil.NewManualClock(time.Unix(0, 0))
	dialer := &dialRecorder{onDial: func() error {
		clock.Advance(30 * time.Millisecond)
		return errConnectionLost
	}}
	pool := newTestPool(t, dialer, clock)
	result, err := pool.Query(t.Context(), model.Query{SQL: "SELECT 1"}, time.Second)
	if !errors.Is(err, errConnectionLost) {
		t.Fatalf("error %v, want the dial error", err)
	}
	if result.Duration != 30*time.Millisecond {
		t.Fatalf("duration %v, want the 30ms the failed read took", result.Duration)
	}
}

func TestPoolWaitsForAFreeConnection(t *testing.T) {
	release := make(chan struct{})
	dialer := &dialRecorder{configure: func(connection *testutil.FakeShadowConn) {
		connection.OnQuery = func(query model.Query) (model.Result, error) {
			if query.SQL == "SELECT slow" {
				<-release
			}
			return model.Result{}, nil
		}
	}}
	pool := newTestPool(t, dialer, testutil.NewManualClock(time.Unix(0, 0)))
	finished := make(chan error, 1)
	go func() {
		_, err := pool.Query(context.Background(), model.Query{SQL: "SELECT slow"}, time.Second)
		finished <- err
	}()
	waitUntil(t, "the slow read takes the connection", func() bool { return len(dialer.dialed()) == 1 })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := pool.Query(ctx, model.Query{SQL: "SELECT 1"}, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v, want the deadline while the only connection is busy", err)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}
