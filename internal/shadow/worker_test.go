package shadow

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
	testclock "github.com/hrbn/understudy/internal/testutil"
)

// queueSource is a JobSource fed by the test.
type queueSource struct {
	jobs chan model.Job
}

func (q *queueSource) Next(ctx context.Context) (model.Job, bool) {
	select {
	case <-ctx.Done():
		return model.Job{}, false
	case job, ok := <-q.jobs:
		return job, ok
	}
}

type dispatched struct {
	job    model.Job
	result model.Result
	err    error
}

type recordingDispatcher struct {
	mutex sync.Mutex
	calls []dispatched
	added chan struct{}
}

func newRecordingDispatcher() *recordingDispatcher {
	return &recordingDispatcher{added: make(chan struct{}, 100)}
}

func (d *recordingDispatcher) Dispatch(job model.Job, result model.Result, err error) {
	d.mutex.Lock()
	d.calls = append(d.calls, dispatched{job: job, result: result, err: err})
	d.mutex.Unlock()
	d.added <- struct{}{}
}

func (d *recordingDispatcher) wait(t *testing.T) dispatched {
	t.Helper()
	select {
	case <-d.added:
	case <-time.After(5 * time.Second):
		t.Fatal("no job was dispatched")
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.calls[len(d.calls)-1]
}

var testWorkers = WorkerConfig{Workers: 1, StatementTimeout: 5 * time.Second, LockTimeout: time.Second}

type poolHarness struct {
	pool       *Pool
	source     *queueSource
	dispatcher *recordingDispatcher
	breaker    *countingBreaker
	mutex      sync.Mutex
	conns      []*testclock.FakeShadowConn
	dialErrors int
	newConn    func() *testclock.FakeShadowConn
}

func newPoolHarness(t *testing.T, newConn func() *testclock.FakeShadowConn, types *TypeMapper) *poolHarness {
	t.Helper()
	h := &poolHarness{
		source: &queueSource{jobs: make(chan model.Job, 10)}, dispatcher: newRecordingDispatcher(),
		breaker: &countingBreaker{}, newConn: newConn,
	}
	dialer := func(context.Context) (Conn, error) {
		h.mutex.Lock()
		defer h.mutex.Unlock()
		if h.dialErrors > 0 {
			h.dialErrors--
			return nil, errors.New("connection refused")
		}
		conn := h.newConn()
		h.conns = append(h.conns, conn)
		return conn, nil
	}
	if types == nil {
		types = NewTypeMapper(func() *catalog.Snapshot { return nil }, func() *catalog.Snapshot { return nil })
	}
	h.pool = NewPool(testWorkers, dialer, h.source, h.dispatcher, h.breaker, types, model.RealClock{}, slog.New(slog.DiscardHandler))
	return h
}

func (h *poolHarness) start(t *testing.T) {
	h.pool.Start(t.Context())
	t.Cleanup(func() { _ = h.pool.Stop(context.Background()) })
}

func (h *poolHarness) conn(i int) *testclock.FakeShadowConn {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.conns[i]
}

func (h *poolHarness) connCount() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return len(h.conns)
}

func testJob(id uint64) model.Job {
	return model.Job{ID: id, Query: model.Query{
		SQL: "SELECT id FROM accounts WHERE id = $1", Params: [][]byte{[]byte("7")}, ParamOIDs: []uint32{23},
		Settings: []model.Setting{{Name: "TimeZone", Value: "UTC"}}, Shape: "shape",
	}}
}

func TestJobTransaction(t *testing.T) {
	statementResult := model.Result{Digest: model.Digest{RowCount: 1}}
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		return &testclock.FakeShadowConn{OnQuery: func(query model.Query) (model.Result, error) {
			if strings.HasPrefix(query.SQL, "SELECT set_config") {
				return model.Result{}, nil
			}
			return statementResult, nil
		}}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	call := h.dispatcher.wait(t)
	if call.err != nil || call.result.Digest.RowCount != 1 {
		t.Fatalf("dispatched %+v", call)
	}
	want := []string{
		"BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED",
		"SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true), set_config($3, $4, true)",
		"SELECT id FROM accounts WHERE id = $1",
		"COMMIT",
	}
	if got := h.conn(0).Statements(); !slices.Equal(got, want) {
		t.Errorf("statements:\n%q\nwant\n%q", got, want)
	}
	settings := h.conn(0).Queries()[0]
	var params []string
	for _, param := range settings.Params {
		params = append(params, string(param))
	}
	if !slices.Equal(params, []string{"5000ms", "1000ms", "TimeZone", "UTC"}) {
		t.Errorf("settings params = %q", params)
	}
}

func TestJobServerErrorRollsBack(t *testing.T) {
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		return &testclock.FakeShadowConn{OnQuery: func(query model.Query) (model.Result, error) {
			if strings.HasPrefix(query.SQL, "SELECT set_config") {
				return model.Result{}, nil
			}
			return model.Result{SQLSTATE: "22012"}, nil
		}}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	call := h.dispatcher.wait(t)
	if call.err != nil || call.result.SQLSTATE != "22012" {
		t.Fatalf("dispatched %+v", call)
	}
	statements := h.conn(0).Statements()
	if statements[len(statements)-1] != "ROLLBACK" || h.conn(0).IsClosed() {
		t.Errorf("statements = %q, closed = %v", statements, h.conn(0).IsClosed())
	}
	h.source.jobs <- testJob(2)
	h.dispatcher.wait(t)
	if h.connCount() != 1 {
		t.Error("a server error replaced the connection")
	}
}

func TestJobSettingsFailure(t *testing.T) {
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		return &testclock.FakeShadowConn{OnQuery: func(model.Query) (model.Result, error) {
			return model.Result{SQLSTATE: "22023"}, nil
		}}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	if call := h.dispatcher.wait(t); call.result.SQLSTATE != "22023" {
		t.Errorf("dispatched %+v", call)
	}
	if got := h.conn(0).Statements(); len(got) != 3 || got[2] != "ROLLBACK" {
		t.Errorf("statements = %q", got)
	}
}

func TestJobCommitFailure(t *testing.T) {
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		return &testclock.FakeShadowConn{OnExec: func(sql string) error {
			if sql == "COMMIT" {
				return testclock.ServerError("57014")
			}
			return nil
		}}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	if call := h.dispatcher.wait(t); call.err != nil || call.result.SQLSTATE != "57014" {
		t.Errorf("dispatched %+v", call)
	}
	if got := h.conn(0).Statements(); got[len(got)-1] != "ROLLBACK" {
		t.Errorf("statements = %q", got)
	}
}

func TestBrokenConnectionIsReplaced(t *testing.T) {
	isFirst := true
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		failing := isFirst
		isFirst = false
		return &testclock.FakeShadowConn{OnQuery: func(model.Query) (model.Result, error) {
			if failing {
				return model.Result{}, errors.New("unexpected EOF")
			}
			return model.Result{}, nil
		}}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	if call := h.dispatcher.wait(t); call.err == nil {
		t.Fatal("a broken connection's error wasn't dispatched")
	}
	h.source.jobs <- testJob(2)
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Fatalf("the next job failed: %v", call.err)
	}
	if !h.conn(0).IsClosed() || h.connCount() != 2 {
		t.Errorf("connections = %d, first closed = %v", h.connCount(), h.conn(0).IsClosed())
	}
}

func TestReconnectFailuresReachTheBreaker(t *testing.T) {
	h := newPoolHarness(t, func() *testclock.FakeShadowConn { return &testclock.FakeShadowConn{} }, nil)
	h.dialErrors = 2
	h.start(t)
	h.source.jobs <- testJob(1)
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Fatalf("dispatched %+v", call)
	}
	if _, failures := h.breaker.counts(); failures != 2 {
		t.Errorf("breaker failures = %d, want 2", failures)
	}
}

func TestParamTypesMapToTheShadow(t *testing.T) {
	primary := catalog.NewSnapshot(catalog.Parts{ID: 1, Types: []catalog.Type{{OID: 20001, Schema: "public", Name: "money_amount"}}})
	shadow := catalog.NewSnapshot(catalog.Parts{ID: 1, Types: []catalog.Type{{OID: 30005, Schema: "public", Name: "money_amount"}}})
	types := NewTypeMapper(func() *catalog.Snapshot { return primary }, func() *catalog.Snapshot { return shadow })
	h := newPoolHarness(t, func() *testclock.FakeShadowConn { return &testclock.FakeShadowConn{} }, types)
	h.start(t)
	job := testJob(1)
	job.Query.ParamOIDs = []uint32{23, 20001, 20999}
	h.source.jobs <- job
	h.dispatcher.wait(t)
	sent := h.conn(0).Queries()[1].ParamOIDs
	if !slices.Equal(sent, []uint32{23, 30005, 0}) {
		t.Errorf("param OIDs = %v, want [23 30005 0]", sent)
	}
	if job.Query.ParamOIDs[1] != 20001 {
		t.Error("the job's OIDs were changed in place")
	}
}

func TestStopCutsShortWithDrain(t *testing.T) {
	started := make(chan struct{})
	h := newPoolHarness(t, nil, nil)
	h.pool.dialer = func(context.Context) (Conn, error) { return &blockingConn{started: started}, nil }
	h.pool.Start(t.Context())
	h.source.jobs <- testJob(1)
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := h.pool.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if call := h.dispatcher.wait(t); !errors.Is(call.err, ErrDrained) {
		t.Errorf("dispatched err = %v, want ErrDrained", call.err)
	}
}

func TestStopFinishesTheCurrentJob(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	h := newPoolHarness(t, nil, nil)
	h.pool.dialer = func(context.Context) (Conn, error) {
		return &blockingConn{started: started, release: release}, nil
	}
	h.pool.Start(t.Context())
	h.source.jobs <- testJob(1)
	<-started
	stopped := make(chan struct{})
	go func() {
		_ = h.pool.Stop(context.Background())
		close(stopped)
	}()
	close(release)
	<-stopped
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Errorf("the current job was cut short: %v", call.err)
	}
}

// blockingConn blocks the job's statement until release closes or the
// context ends.
type blockingConn struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingConn) Exec(context.Context, string) error { return nil }

func (c *blockingConn) Ping(context.Context) error { return nil }

func (c *blockingConn) Query(ctx context.Context, query model.Query) (model.Result, error) {
	if strings.HasPrefix(query.SQL, "SELECT set_config") {
		return model.Result{}, nil
	}
	c.once.Do(func() { close(c.started) })
	select {
	case <-ctx.Done():
		return model.Result{}, ctx.Err()
	case <-c.release:
		return model.Result{}, nil
	}
}

func (c *blockingConn) Close() error { return nil }

// deadOnPing returns a connection whose ping fails, as a connection
// closed by a shadow restart does.
func deadOnPing() *testclock.FakeShadowConn {
	return &testclock.FakeShadowConn{OnPing: func() error { return errors.New("unexpected EOF") }}
}

func TestDeadIdleConnectionIsReplaced(t *testing.T) {
	dialed := 0
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		dialed++
		if dialed == 1 {
			return deadOnPing()
		}
		return &testclock.FakeShadowConn{}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Fatalf("job 1: %v", call.err)
	}
	if pings := h.conn(0).Pings(); pings != 0 {
		t.Fatalf("a fresh connection was pinged %d times", pings)
	}
	time.Sleep(idleCheckAfter + 100*time.Millisecond)
	h.source.jobs <- testJob(2)
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Fatalf("job 2 after the idle connection died: %v", call.err)
	}
	if h.connCount() != 2 || !h.conn(0).IsClosed() || h.conn(0).Pings() != 1 {
		t.Fatalf("connections %d, first closed %v, pinged %d", h.connCount(), h.conn(0).IsClosed(), h.conn(0).Pings())
	}
	if len(h.conn(1).Statements()) != 4 {
		t.Errorf("job 2 didn't run on the new connection: %q", h.conn(1).Statements())
	}
	if h.breaker.failures != 0 {
		t.Errorf("a dead idle connection reported %d breaker failures", h.breaker.failures)
	}
}

func TestDeadIdleConnectionWithShadowDownFailsTheJob(t *testing.T) {
	dialed := 0
	h := newPoolHarness(t, func() *testclock.FakeShadowConn {
		dialed++
		if dialed == 1 {
			return deadOnPing()
		}
		return &testclock.FakeShadowConn{}
	}, nil)
	h.start(t)
	h.source.jobs <- testJob(1)
	h.dispatcher.wait(t)
	time.Sleep(idleCheckAfter + 100*time.Millisecond)
	h.mutex.Lock()
	h.dialErrors = 1
	h.mutex.Unlock()
	h.source.jobs <- testJob(2)
	if call := h.dispatcher.wait(t); call.err == nil || call.job.ID != 2 {
		t.Fatalf("job 2 with the shadow down: %+v", call)
	}
	h.source.jobs <- testJob(3)
	if call := h.dispatcher.wait(t); call.err != nil {
		t.Fatalf("job 3 after the shadow returned: %v", call.err)
	}
}

func TestBusyConnectionIsNotPinged(t *testing.T) {
	h := newPoolHarness(t, func() *testclock.FakeShadowConn { return &testclock.FakeShadowConn{} }, nil)
	h.start(t)
	for id := range uint64(5) {
		h.source.jobs <- testJob(id + 1)
		h.dispatcher.wait(t)
	}
	if pings := h.conn(0).Pings(); pings != 0 {
		t.Errorf("a connection in steady use was pinged %d times", pings)
	}
}
