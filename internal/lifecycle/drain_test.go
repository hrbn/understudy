package lifecycle

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
)

// The session-side drain behavior (a blocked Read wakes, a message after the
// close decision gets 57P01 without reaching the primary, a commit during
// drain closes on the next wake-up, no spinning while in a transaction) is
// tested against real sessions in internal/session/relay_test.go. These
// tests cover the sequence around them with fake sessions.

const drainDeadline = 20 * time.Second

var epoch = time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

// idleSession closes as soon as it's asked to drain.
type idleSession struct {
	id       uint64
	registry *Registry
	drained  atomic.Bool
}

func (s *idleSession) Drain(time.Time) {
	s.drained.Store(true)
	s.registry.Remove(s.id)
}

// transactionSession is inside a transaction: it closes when commit is
// closed (its next idle point) or, forced, at the drain deadline.
type transactionSession struct {
	id       uint64
	registry *Registry
	clock    model.Clock
	commit   chan struct{}
	isForced atomic.Bool
	drained  chan struct{}
}

func newTransactionSession(id uint64, registry *Registry, clock model.Clock) *transactionSession {
	return &transactionSession{id: id, registry: registry, clock: clock, commit: make(chan struct{}), drained: make(chan struct{})}
}

func (s *transactionSession) Drain(deadline time.Time) {
	close(s.drained)
	timer := s.clock.NewTimer(deadline.Sub(s.clock.Now()))
	go func() {
		defer s.registry.Remove(s.id)
		select {
		case <-s.commit:
			timer.Stop()
		case <-timer.C():
			s.isForced.Store(true)
		}
	}()
}

// stuckSession never closes.
type stuckSession struct{}

func (stuckSession) Drain(time.Time) {}

type fakeListener struct {
	isClosed atomic.Bool
	starting sync.WaitGroup
}

func (l *fakeListener) Close() error  { l.isClosed.Store(true); return nil }
func (l *fakeListener) WaitStarting() { l.starting.Wait() }

type fakeReadiness struct {
	mu      sync.Mutex
	changes []bool
}

func (r *fakeReadiness) SetReady(isReady bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.changes = append(r.changes, isReady)
}

func (r *fakeReadiness) history() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.changes...)
}

type fakeProgress struct {
	seen     atomic.Int64
	shadowed atomic.Int64
}

func (p *fakeProgress) StatementsSeen() int64     { return p.seen.Load() }
func (p *fakeProgress) StatementsShadowed() int64 { return p.shadowed.Load() }

type runFixture struct {
	clock     *testutil.ManualClock
	registry  *Registry
	listener  *fakeListener
	readiness *fakeReadiness
	signals   chan os.Signal
	errors    chan error
	options   Options
}

func newRunFixture() *runFixture {
	fixture := &runFixture{
		clock:     testutil.NewManualClock(epoch),
		registry:  NewRegistry(),
		listener:  &fakeListener{},
		readiness: &fakeReadiness{},
		signals:   make(chan os.Signal, 2),
		errors:    make(chan error, 1),
	}
	fixture.options = Options{
		InternalErrors: fixture.errors,
		Listener:       fixture.listener,
		Registry:       fixture.registry,
		Readiness:      fixture.readiness,
		DrainDeadline:  drainDeadline,
		Signals:        fixture.signals,
		Clock:          fixture.clock,
	}
	return fixture
}

// start runs Run in the background and returns its exit code channel.
func (f *runFixture) start(t *testing.T) <-chan int {
	t.Helper()
	exitCode := make(chan int, 1)
	go func() { exitCode <- Run(t.Context(), f.options) }()
	return exitCode
}

// waitForTimers waits until the code under test has armed count timers.
func (f *runFixture) waitForTimers(t *testing.T, count int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); f.clock.ActiveTimers() < count; {
		if time.Now().After(deadline) {
			t.Fatalf("%d timers armed, want %d", f.clock.ActiveTimers(), count)
		}
		time.Sleep(time.Millisecond)
	}
}

func expectExit(t *testing.T, exitCode <-chan int, want int) {
	t.Helper()
	select {
	case got := <-exitCode:
		if got != want {
			t.Fatalf("exit code %d, want %d", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Run didn't return; want exit code %d", want)
	}
}

func expectRunning(t *testing.T, exitCode <-chan int) {
	t.Helper()
	select {
	case got := <-exitCode:
		t.Fatalf("Run returned %d too early", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestIdleSessionsCloseAtOnce(t *testing.T) {
	fixture := newRunFixture()
	sessions := []*idleSession{{id: 1}, {id: 2}, {id: 3}}
	for _, session := range sessions {
		session.registry = fixture.registry
		fixture.registry.Add(session.id, session)
	}
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM

	expectExit(t, exitCode, ExitNormal)
	for _, session := range sessions {
		if !session.drained.Load() {
			t.Errorf("session %d wasn't drained", session.id)
		}
	}
	if !fixture.listener.isClosed.Load() {
		t.Error("listener still open")
	}
	if history := fixture.readiness.history(); len(history) != 2 || !history[0] || history[1] {
		t.Errorf("readiness changes %v, want [true false]", history)
	}
}

func TestTransactionSessionsCloseAtIdlePointOrDeadline(t *testing.T) {
	fixture := newRunFixture()
	committing := newTransactionSession(1, fixture.registry, fixture.clock)
	lingering := newTransactionSession(2, fixture.registry, fixture.clock)
	fixture.registry.Add(1, committing)
	fixture.registry.Add(2, lingering)
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM

	<-committing.drained
	<-lingering.drained
	close(committing.commit)
	expectRunning(t, exitCode)
	if fixture.registry.Len() != 1 {
		t.Fatalf("%d sessions open after one committed, want 1", fixture.registry.Len())
	}

	// The two sessions' deadline timers plus drain's own limit timer.
	fixture.waitForTimers(t, 2)
	fixture.clock.Advance(drainDeadline)
	expectExit(t, exitCode, ExitNormal)
	if committing.isForced.Load() {
		t.Error("the session that committed was forced")
	}
	if !lingering.isForced.Load() {
		t.Error("the session still in a transaction wasn't forced at the deadline")
	}
}

func TestSecondSignalExitsAtOnce(t *testing.T) {
	fixture := newRunFixture()
	fixture.registry.Add(1, stuckSession{})
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	expectRunning(t, exitCode)
	fixture.signals <- syscall.SIGINT
	expectExit(t, exitCode, ExitInterrupted)
}

func TestSecondSignalDuringComponentStopExitsAtOnce(t *testing.T) {
	fixture := newRunFixture()
	stopping := make(chan struct{})
	fixture.options.Components = []Component{{Name: "classifier", Stop: func(ctx context.Context) error {
		close(stopping)
		<-ctx.Done()
		return ctx.Err()
	}}}
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	<-stopping
	fixture.signals <- syscall.SIGTERM
	expectExit(t, exitCode, ExitInterrupted)
}

func TestSessionsStillOpenAfterGraceExitWithInternalError(t *testing.T) {
	fixture := newRunFixture()
	fixture.options.SessionCloseGrace = time.Second
	fixture.registry.Add(1, stuckSession{})
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	fixture.waitForTimers(t, 1)
	fixture.clock.Advance(drainDeadline + time.Second)
	expectExit(t, exitCode, ExitInternalError)
}

func TestPreflightFailureExitsBeforeServing(t *testing.T) {
	fixture := newRunFixture()
	isStarted := false
	fixture.options.Preflight = func(context.Context) error { return errors.New("subscription disabled") }
	fixture.options.Start = func(context.Context) error { isStarted = true; return nil }
	expectExit(t, fixture.start(t), ExitStartupFailure)
	if isStarted {
		t.Error("Start ran after a failed preflight")
	}
	if history := fixture.readiness.history(); len(history) != 0 {
		t.Errorf("readiness changed %v before serving", history)
	}
}

func TestStartFailureExitsWithStartupFailure(t *testing.T) {
	fixture := newRunFixture()
	fixture.options.Start = func(context.Context) error { return errors.New("address in use") }
	expectExit(t, fixture.start(t), ExitStartupFailure)
}

func TestInternalErrorDrainsAndExitsTwo(t *testing.T) {
	fixture := newRunFixture()
	session := &idleSession{id: 1, registry: fixture.registry}
	fixture.registry.Add(1, session)
	exitCode := fixture.start(t)
	fixture.errors <- errors.New("accept: too many open files")
	expectExit(t, exitCode, ExitInternalError)
	if !session.drained.Load() {
		t.Error("the session wasn't drained after the internal error")
	}
}

func TestComponentFailureExitsTwo(t *testing.T) {
	fixture := newRunFixture()
	fixture.options.Components = []Component{{Name: "gate", Stop: func(context.Context) error {
		return errors.New("worker panicked")
	}}}
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	expectExit(t, exitCode, ExitInternalError)
}

func TestComponentsStopInOrderAfterSessionsClose(t *testing.T) {
	fixture := newRunFixture()
	session := newTransactionSession(1, fixture.registry, fixture.clock)
	fixture.registry.Add(1, session)
	var mu sync.Mutex
	var stopped []string
	record := func(name string) Component {
		return Component{Name: name, Stop: func(ctx context.Context) error {
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				t.Errorf("%s stopped without a deadline", name)
			}
			if fixture.registry.Len() != 0 {
				t.Errorf("%s stopped while a session was open", name)
			}
			mu.Lock()
			defer mu.Unlock()
			stopped = append(stopped, name)
			return nil
		}}
	}
	fixture.options.Components = []Component{record("classifier"), record("gate"), record("admin")}
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	<-session.drained
	close(session.commit)
	expectExit(t, exitCode, ExitNormal)
	mu.Lock()
	defer mu.Unlock()
	if len(stopped) != 3 || stopped[0] != "classifier" || stopped[1] != "gate" || stopped[2] != "admin" {
		t.Errorf("stopped %v, want [classifier gate admin]", stopped)
	}
}

func TestSessionStartingDuringDrainIsDrained(t *testing.T) {
	fixture := newRunFixture()
	fixture.listener.starting.Add(1)
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	for !fixture.listener.isClosed.Load() {
		time.Sleep(time.Millisecond)
	}
	// The startup in progress finishes after the listener closed and
	// registers its session.
	late := newTransactionSession(9, fixture.registry, fixture.clock)
	fixture.registry.Add(9, late)
	fixture.listener.starting.Done()
	select {
	case <-late.drained:
	case <-time.After(5 * time.Second):
		t.Fatal("a session registered during drain wasn't drained")
	}
	expectRunning(t, exitCode)
	close(late.commit)
	expectExit(t, exitCode, ExitNormal)
}

func TestStopsOnDuration(t *testing.T) {
	fixture := newRunFixture()
	fixture.options.Limits.Duration = time.Hour
	exitCode := fixture.start(t)
	fixture.waitForTimers(t, 1)
	fixture.clock.Advance(59 * time.Minute)
	expectRunning(t, exitCode)
	fixture.clock.Advance(time.Minute)
	expectExit(t, exitCode, ExitNormal)
}

func TestStopsOnStatementLimits(t *testing.T) {
	for _, test := range []struct {
		name   string
		limits Limits
		count  func(*fakeProgress)
	}{
		{"max_statements", Limits{MaxStatements: 100}, func(progress *fakeProgress) { progress.seen.Store(100) }},
		{"max_shadowed", Limits{MaxShadowed: 10}, func(progress *fakeProgress) { progress.shadowed.Store(10) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newRunFixture()
			progress := &fakeProgress{}
			progress.seen.Store(99)
			progress.shadowed.Store(9)
			fixture.options.Progress = progress
			fixture.options.Limits = test.limits
			exitCode := fixture.start(t)

			fixture.waitForTimers(t, 1)
			fixture.clock.Advance(time.Second)
			expectRunning(t, exitCode)

			test.count(progress)
			fixture.waitForTimers(t, 1)
			fixture.clock.Advance(time.Second)
			expectExit(t, exitCode, ExitNormal)
		})
	}
}

func TestContextCancelStopsLikeASignal(t *testing.T) {
	fixture := newRunFixture()
	ctx, cancel := context.WithCancel(t.Context())
	exitCode := make(chan int, 1)
	go func() { exitCode <- Run(ctx, fixture.options) }()
	cancel()
	expectExit(t, exitCode, ExitNormal)
}

// DrainStarted runs once, after /readyz turns 503 and before the listener
// closes, so admission stops taking jobs while the last clients finish.
func TestDrainStartedRunsBetweenReadinessAndListenerClose(t *testing.T) {
	fixture := newRunFixture()
	var calls atomic.Int32
	var readinessAtCall []bool
	var wasListenerClosed bool
	fixture.options.DrainStarted = func() {
		calls.Add(1)
		readinessAtCall = fixture.readiness.history()
		wasListenerClosed = fixture.listener.isClosed.Load()
	}
	exitCode := fixture.start(t)
	fixture.signals <- syscall.SIGTERM
	expectExit(t, exitCode, ExitNormal)

	if calls.Load() != 1 {
		t.Fatalf("DrainStarted ran %d times, want 1", calls.Load())
	}
	if len(readinessAtCall) != 2 || readinessAtCall[1] {
		t.Errorf("readiness when DrainStarted ran %v, want [true false]", readinessAtCall)
	}
	if wasListenerClosed {
		t.Error("the listener closed before DrainStarted ran")
	}
}
