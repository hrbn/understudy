package recheck

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/testutil"
)

// scriptedRunner records the candidates it rechecks. resolutionFor decides
// each result; when isBlocking is set, a recheck waits for release or for
// its context, and with isIgnoringCancel set only for release.
type scriptedRunner struct {
	mutex            sync.Mutex
	rechecked        []model.Candidate
	resolutionFor    func(model.Candidate) Resolution
	isBlocking       bool
	isIgnoringCancel bool
	release          chan struct{}
	running          atomic.Int32
	mostRunning      atomic.Int32
}

func newScriptedRunner() *scriptedRunner {
	return &scriptedRunner{release: make(chan struct{})}
}

func (r *scriptedRunner) Run(ctx context.Context, candidate model.Candidate, _ time.Duration) Resolution {
	r.mutex.Lock()
	r.rechecked = append(r.rechecked, candidate)
	resolutionFor := r.resolutionFor
	r.mutex.Unlock()
	running := r.running.Add(1)
	defer r.running.Add(-1)
	for {
		most := r.mostRunning.Load()
		if running <= most || r.mostRunning.CompareAndSwap(most, running) {
			break
		}
	}
	if r.isBlocking && r.isIgnoringCancel {
		<-r.release
	} else if r.isBlocking {
		select {
		case <-r.release:
		case <-ctx.Done():
			return Resolution{Class: outcome.Unresolved, Reason: "stopped"}
		}
	}
	if resolutionFor == nil {
		return Resolution{Class: outcome.NotReproduced, Rounds: 1}
	}
	return resolutionFor(candidate)
}

func (r *scriptedRunner) recheckedSQL() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	statements := make([]string, len(r.rechecked))
	for i, candidate := range r.rechecked {
		statements[i] = candidate.Query.SQL
	}
	return statements
}

// settableBalance is a budget balance the test sets directly. Reserve
// takes the estimate from it; nothing is refunded.
type settableBalance struct {
	mutex     sync.Mutex
	available time.Duration
}

func (b *settableBalance) Reserve(estimate time.Duration) (time.Duration, bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	estimate = max(estimate, 0)
	if b.available < estimate {
		return 0, false
	}
	b.available -= estimate
	return estimate, true
}

func (b *settableBalance) set(available time.Duration) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.available = available
}

type schedulerFixture struct {
	scheduler *Scheduler
	runner    *scriptedRunner
	balance   *settableBalance
	outcomes  *testutil.RecordingOutcomes
	clock     *testutil.ManualClock
}

func newSchedulerFixture(t *testing.T, config SchedulerConfig) *schedulerFixture {
	t.Helper()
	if config.Concurrency == 0 {
		config.Concurrency = 1
	}
	if config.MaxWait == 0 {
		config.MaxWait = time.Minute
	}
	if config.MaxCandidateBytes == 0 {
		config.MaxCandidateBytes = 1 << 20
	}
	if config.ChurnLimit == 0 {
		config.ChurnLimit = 5
	}
	fixture := &schedulerFixture{
		runner: newScriptedRunner(), balance: &settableBalance{},
		outcomes: &testutil.RecordingOutcomes{}, clock: testutil.NewManualClock(time.Unix(1_700_000_000, 0)),
	}
	fixture.balance.set(time.Hour)
	fixture.scheduler = NewScheduler(fixture.runner, fixture.balance, fixture.outcomes, fixture.clock,
		config, slog.New(slog.DiscardHandler), nil)
	return fixture
}

func (f *schedulerFixture) start(t *testing.T) {
	t.Helper()
	f.scheduler.Start(t.Context())
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.scheduler.Stop(stopCtx); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
}

func (f *schedulerFixture) classCount(class outcome.Class) int {
	count := 0
	for _, recorded := range f.outcomes.Classes() {
		if recorded.Class == class {
			count++
		}
	}
	return count
}

func waitingFor(shape, sql string, primaryTime time.Duration) model.Candidate {
	return model.Candidate{
		Query: model.Query{Shape: shape, SQL: sql},
		P0:    model.Result{Duration: primaryTime},
	}
}

func waitUntil(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", description)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSchedulerRechecksShapesInArrivalOrder(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	for _, shape := range []string{"a", "b", "c"} {
		fixture.scheduler.Offer(waitingFor(shape, shape, time.Millisecond))
	}
	fixture.start(t)
	waitUntil(t, "three rechecks end", func() bool { return fixture.classCount(outcome.NotReproduced) == 3 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("rechecked %v, want [a b c]", got)
	}
}

func TestSchedulerNewerCandidateReplacesTheWaitingOneInPlace(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.scheduler.Offer(waitingFor("a", "a first", time.Millisecond))
	fixture.scheduler.Offer(waitingFor("b", "b", time.Millisecond))
	fixture.scheduler.Offer(waitingFor("a", "a second", time.Millisecond))
	if got := fixture.classCount(outcome.UnverifiedBudget); got != 1 {
		t.Fatalf("replaced candidates = %d, want 1", got)
	}
	fixture.start(t)
	waitUntil(t, "two rechecks end", func() bool { return fixture.classCount(outcome.NotReproduced) == 2 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[a second b]" {
		t.Fatalf("rechecked %v, want the newer a first, then b", got)
	}
}

func TestSchedulerWaitsUntilTheBalanceCoversTheHeadShape(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.balance.set(5 * time.Millisecond)
	fixture.scheduler.Offer(waitingFor("expensive", "expensive", 20*time.Millisecond))
	fixture.scheduler.Offer(waitingFor("cheap", "cheap", time.Millisecond))
	fixture.start(t)
	waitForTimer(t, fixture.clock)
	if got := fixture.runner.recheckedSQL(); len(got) != 0 {
		t.Fatalf("rechecked %v before the balance covered the head shape", got)
	}

	fixture.balance.set(25 * time.Millisecond) // the fake doesn't refund, so it pays for both
	fixture.clock.Advance(pollInterval)
	waitUntil(t, "both rechecks end", func() bool { return fixture.classCount(outcome.NotReproduced) == 2 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[expensive cheap]" {
		t.Fatalf("rechecked %v; a cheap shape must not pass an expensive one waiting at the head", got)
	}
}

func TestSchedulerRefusesWhileTheBudgetIsInDebt(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.balance.set(-time.Second)
	fixture.scheduler.Offer(waitingFor("a", "a", 0))
	fixture.start(t)
	waitForTimer(t, fixture.clock)
	fixture.clock.Advance(pollInterval)
	waitForTimer(t, fixture.clock)
	if got := fixture.runner.recheckedSQL(); len(got) != 0 {
		t.Fatalf("rechecked %v while the budget was in debt", got)
	}
}

func TestSchedulerExpiresCandidatesThatWaitTooLong(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{MaxWait: time.Second})
	fixture.balance.set(0)
	fixture.scheduler.Offer(waitingFor("a", "a", time.Millisecond))
	fixture.start(t)
	waitForTimer(t, fixture.clock)
	for range 11 {
		fixture.clock.Advance(pollInterval)
		waitForTimer(t, fixture.clock)
	}
	waitUntil(t, "the candidate expires", func() bool { return fixture.classCount(outcome.UnverifiedBudget) == 1 })

	fixture.balance.set(time.Hour)
	fixture.clock.Advance(pollInterval)
	waitForTimer(t, fixture.clock)
	if got := fixture.runner.recheckedSQL(); len(got) != 0 {
		t.Fatalf("rechecked %v after it expired", got)
	}
}

func TestSchedulerBoundsTheBytesOfWaitingCandidates(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{MaxCandidateBytes: 10})
	large := waitingFor("a", "a", time.Millisecond)
	large.P0.Rows = [][][]byte{{[]byte("12345678")}}
	other := waitingFor("b", "b", time.Millisecond)
	other.S.Rows = [][][]byte{{[]byte("12345678")}}
	fixture.scheduler.Offer(large)
	fixture.scheduler.Offer(other)
	if got := fixture.classCount(outcome.UnverifiedBudget); got != 1 {
		t.Fatalf("refused = %d, want 1: the second candidate would pass the byte bound", got)
	}
	fixture.start(t)
	waitUntil(t, "the kept candidate is rechecked", func() bool { return fixture.classCount(outcome.NotReproduced) == 1 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[a]" {
		t.Fatalf("rechecked %v, want [a]", got)
	}

	// The bytes are released when a candidate starts.
	fixture.scheduler.Offer(other)
	waitUntil(t, "the second candidate is rechecked", func() bool { return fixture.classCount(outcome.NotReproduced) == 2 })
}

func TestSchedulerStopsRecheckingAFailingShape(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.runner.resolutionFor = func(model.Candidate) Resolution {
		return Resolution{Class: outcome.Value, Rounds: 1, Example: &model.Example{}}
	}
	fixture.start(t)
	fixture.scheduler.Offer(waitingFor("a", "a", time.Millisecond))
	waitUntil(t, "the mismatch is confirmed", func() bool { return fixture.classCount(outcome.Value) == 1 })
	fixture.scheduler.Offer(waitingFor("a", "a again", time.Millisecond))
	if got := fixture.classCount(outcome.UnverifiedShapeFailing); got != 1 {
		t.Fatalf("shape-failing endings = %d, want 1", got)
	}
	if got := fixture.runner.recheckedSQL(); len(got) != 1 {
		t.Fatalf("rechecked %v; a failing shape must not be rechecked again", got)
	}
	for _, recorded := range fixture.outcomes.Classes() {
		if recorded.Class == outcome.Value && !recorded.HasSample {
			t.Fatal("the confirmed mismatch lost its example")
		}
	}
}

// A mismatch confirmed during warm-up doesn't count toward the verdict, so
// it mustn't stop the shape being rechecked: otherwise every later
// candidate would end shape-failing and the defect would never fail the
// run.
func TestSchedulerKeepsRecheckingAShapeConfirmedDuringWarmup(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	fixture := newSchedulerFixture(t, SchedulerConfig{WarmupEnds: start.Add(time.Minute)})
	fixture.runner.resolutionFor = func(model.Candidate) Resolution {
		return Resolution{Class: outcome.Value, Rounds: 1, Example: &model.Example{}}
	}
	fixture.start(t)
	fixture.scheduler.Offer(waitingFor("a", "a in warm-up", time.Millisecond))
	waitUntil(t, "the warm-up mismatch is confirmed", func() bool { return fixture.classCount(outcome.Value) == 1 })
	fixture.clock.Advance(time.Minute)
	fixture.scheduler.Offer(waitingFor("a", "a after warm-up", time.Millisecond))
	waitUntil(t, "the mismatch is confirmed again", func() bool { return fixture.classCount(outcome.Value) == 2 })
	fixture.scheduler.Offer(waitingFor("a", "a again", time.Millisecond))
	if got := fixture.classCount(outcome.UnverifiedShapeFailing); got != 1 {
		t.Fatalf("shape-failing endings = %d, want 1, after the confirmation that counts", got)
	}
}

func TestSchedulerMarksAShapeChurningAfterTheLimit(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{ChurnLimit: 3})
	var nextResolution atomic.Value
	nextResolution.Store(Resolution{Class: outcome.Unresolved, Rounds: 3, IsDataStillChanging: true})
	fixture.runner.resolutionFor = func(model.Candidate) Resolution { return nextResolution.Load().(Resolution) }
	fixture.start(t)

	recheck := func(sql string) {
		before := len(fixture.outcomes.Classes())
		fixture.scheduler.Offer(waitingFor("queue", sql, time.Millisecond))
		waitUntil(t, sql+" ends", func() bool { return len(fixture.outcomes.Classes()) == before+1 })
	}
	recheck("changing 1")
	recheck("changing 2")
	// A timeout ends unresolved without counting toward the limit.
	nextResolution.Store(Resolution{Class: outcome.Unresolved, Rounds: 1, Reason: "timeout"})
	recheck("timed out")
	// A resolved recheck resets the count.
	nextResolution.Store(Resolution{Class: outcome.NotReproduced, Rounds: 1})
	recheck("resolved")
	nextResolution.Store(Resolution{Class: outcome.Unresolved, Rounds: 3, IsDataStillChanging: true})
	recheck("changing 3")
	recheck("changing 4")
	if got := fixture.classCount(outcome.UnverifiedChurning); got != 0 {
		t.Fatalf("churning before the limit: %d", got)
	}
	recheck("changing 5")
	recheck("after the limit")
	if got := fixture.classCount(outcome.UnverifiedChurning); got != 1 {
		t.Fatalf("churning endings = %d, want 1", got)
	}
	if got := len(fixture.runner.recheckedSQL()); got != 7 {
		t.Fatalf("rechecks = %d, want 7: a churning shape must not be rechecked", got)
	}
}

func TestSchedulerRunsAtMostTheConcurrency(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{Concurrency: 2})
	fixture.runner.isBlocking = true
	for _, shape := range []string{"a", "b", "c"} {
		fixture.scheduler.Offer(waitingFor(shape, shape, time.Millisecond))
	}
	fixture.start(t)
	waitUntil(t, "two rechecks run", func() bool { return fixture.runner.running.Load() == 2 })
	time.Sleep(20 * time.Millisecond)
	if got := len(fixture.runner.recheckedSQL()); got != 2 {
		t.Fatalf("started %d rechecks with a concurrency of 2", got)
	}
	fixture.runner.release <- struct{}{}
	waitUntil(t, "the third recheck starts", func() bool { return len(fixture.runner.recheckedSQL()) == 3 })
	if most := fixture.runner.mostRunning.Load(); most > 2 {
		t.Fatalf("%d rechecks ran at once", most)
	}
}

// TestSchedulerGivesRareShapesATurn offers one busy shape between each of
// 50 rare shapes, with budget for 51 rechecks. Every rare shape is rechecked
// and the busy shape once, because it holds one place in line.
func TestSchedulerGivesRareShapesATurn(t *testing.T) {
	const rareShapes = 50
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	var startsLeft atomic.Int64
	startsLeft.Store(rareShapes + 1)
	fixture.balance.set(time.Hour)
	fixture.runner.resolutionFor = func(model.Candidate) Resolution {
		if startsLeft.Add(-1) == 0 {
			fixture.balance.set(0)
		}
		return Resolution{Class: outcome.NotReproduced, Rounds: 1}
	}
	for i := range rareShapes {
		fixture.scheduler.Offer(waitingFor("busy", fmt.Sprintf("busy %d", i), time.Millisecond))
		fixture.scheduler.Offer(waitingFor(fmt.Sprintf("rare %d", i), fmt.Sprintf("rare %d", i), time.Millisecond))
	}
	fixture.start(t)
	waitUntil(t, "51 rechecks end", func() bool { return fixture.classCount(outcome.NotReproduced) == rareShapes+1 })

	rechecked := fixture.runner.recheckedSQL()
	if rechecked[0] != fmt.Sprintf("busy %d", rareShapes-1) {
		t.Fatalf("first recheck %q, want the newest busy candidate", rechecked[0])
	}
	for i, sql := range rechecked[1:] {
		if want := fmt.Sprintf("rare %d", i); sql != want {
			t.Fatalf("recheck %d is %q, want %q", i+1, sql, want)
		}
	}
	if got := fixture.classCount(outcome.UnverifiedBudget); got != rareShapes-1 {
		t.Fatalf("replaced busy candidates = %d, want %d", got, rareShapes-1)
	}
}

func TestSchedulerStopEndsEverythingItHolds(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.runner.isBlocking = true
	fixture.scheduler.Offer(waitingFor("running", "running", time.Millisecond))
	fixture.scheduler.Offer(waitingFor("waiting", "waiting", time.Millisecond))
	fixture.scheduler.Start(t.Context())
	waitUntil(t, "a recheck runs", func() bool { return fixture.runner.running.Load() == 1 })

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := fixture.scheduler.Stop(stopCtx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	fixture.scheduler.Offer(waitingFor("late", "late", time.Millisecond))

	if got := fixture.classCount(outcome.Unresolved); got != 1 {
		t.Fatalf("unresolved = %d, want 1 for the recheck in flight", got)
	}
	if got := fixture.classCount(outcome.UnverifiedBudget); got != 2 {
		t.Fatalf("unverified (budget) = %d, want 2 for the waiting and the late candidate", got)
	}
	if got := len(fixture.runner.recheckedSQL()); got != 1 {
		t.Fatalf("rechecks = %d, want 1", got)
	}
}

// A recheck that hasn't returned by Stop's deadline is recorded as
// unresolved before Stop returns, so the final report counts it; its
// result, when it comes, is dropped.
func TestSchedulerStopRecordsRechecksStillRunningAtTheDeadline(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.runner.isBlocking, fixture.runner.isIgnoringCancel = true, true
	fixture.scheduler.Offer(waitingFor("stuck", "stuck", time.Millisecond))
	fixture.scheduler.Start(t.Context())
	waitUntil(t, "the recheck runs", func() bool { return fixture.runner.running.Load() == 1 })

	stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := fixture.scheduler.Stop(stopCtx); err == nil {
		t.Fatal("Stop returned no error while a recheck was still running")
	}
	if got := fixture.classCount(outcome.Unresolved); got != 1 {
		t.Fatalf("unresolved = %d when Stop returned, want 1 for the recheck still running", got)
	}
	fixture.runner.release <- struct{}{}
	waitUntil(t, "the recheck returns", func() bool { return fixture.runner.running.Load() == 0 })
	time.Sleep(10 * time.Millisecond)
	if got := len(fixture.outcomes.Classes()); got != 1 {
		t.Fatalf("endings = %d, want 1: the late result must be dropped", got)
	}
}

// While every worker is busy, waiting candidates stay in line: a newer one
// replaces the waiting one, and one that waits too long expires.
func TestSchedulerKeepsCandidatesInLineWhileWorkersAreBusy(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{MaxWait: time.Second})
	fixture.runner.isBlocking = true
	fixture.scheduler.Offer(waitingFor("busy", "busy", time.Millisecond))
	fixture.start(t)
	waitUntil(t, "the first recheck runs", func() bool { return fixture.runner.running.Load() == 1 })

	fixture.scheduler.Offer(waitingFor("b", "b first", time.Millisecond))
	fixture.scheduler.Offer(waitingFor("b", "b second", time.Millisecond))
	if got := fixture.classCount(outcome.UnverifiedBudget); got != 1 {
		t.Fatalf("replaced = %d, want 1: the waiting candidate must still be in line", got)
	}
	for range 11 {
		waitForTimer(t, fixture.clock)
		fixture.clock.Advance(pollInterval)
	}
	waitUntil(t, "the waiting candidate expires", func() bool { return fixture.classCount(outcome.UnverifiedBudget) == 2 })
	fixture.runner.release <- struct{}{}
	waitUntil(t, "the first recheck ends", func() bool { return fixture.classCount(outcome.NotReproduced) == 1 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[busy]" {
		t.Fatalf("rechecked %v, want only [busy]", got)
	}
}

// When a recheck confirms a mismatch, a candidate of the same shape
// waiting for a worker ends shape-failing instead of being rechecked.
func TestSchedulerEndsTheWaitingCandidateOfAShapeThatStartsFailing(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{})
	fixture.runner.isBlocking = true
	fixture.runner.resolutionFor = func(model.Candidate) Resolution {
		return Resolution{Class: outcome.Value, Rounds: 1, Example: &model.Example{}}
	}
	fixture.scheduler.Offer(waitingFor("a", "a first", time.Millisecond))
	fixture.start(t)
	waitUntil(t, "the first recheck runs", func() bool { return fixture.runner.running.Load() == 1 })
	fixture.scheduler.Offer(waitingFor("a", "a waiting", time.Millisecond))

	fixture.runner.release <- struct{}{}
	waitUntil(t, "the waiting candidate ends", func() bool { return fixture.classCount(outcome.UnverifiedShapeFailing) == 1 })
	time.Sleep(10 * time.Millisecond)
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[a first]" {
		t.Fatalf("rechecked %v; the waiting candidate of a failing shape must not run", got)
	}
}

// The scheduler keeps history only for shapes that have some, and at most
// MaxShapeRecords of them.
func TestSchedulerBoundsShapeHistory(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{MaxShapeRecords: 2})
	var nextResolution atomic.Value
	nextResolution.Store(Resolution{Class: outcome.NotReproduced, Rounds: 1})
	fixture.runner.resolutionFor = func(model.Candidate) Resolution { return nextResolution.Load().(Resolution) }
	fixture.start(t)
	recheckAll := func(prefix string, count int) {
		before := len(fixture.outcomes.Classes())
		for i := range count {
			fixture.scheduler.Offer(waitingFor(fmt.Sprintf("%s %d", prefix, i), prefix, time.Millisecond))
		}
		waitUntil(t, prefix+" ends", func() bool { return len(fixture.outcomes.Classes()) == before+count })
	}
	historyCount := func() int {
		fixture.scheduler.mutex.Lock()
		defer fixture.scheduler.mutex.Unlock()
		return len(fixture.scheduler.recordByShape)
	}

	recheckAll("resolved", 5)
	if got := historyCount(); got != 0 {
		t.Fatalf("history kept for %d shapes with none to keep", got)
	}
	nextResolution.Store(Resolution{Class: outcome.Unresolved, Rounds: 3, IsDataStillChanging: true})
	recheckAll("changing", 5)
	if got := historyCount(); got != 2 {
		t.Fatalf("history kept for %d shapes, want the bound of 2", got)
	}
}

// Two workers and a balance for one read: the second candidate stays in
// line until the budget can pay for it, instead of leaving the line and
// being refused.
func TestSchedulerReservesBeforeACandidateLeavesTheLine(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{Concurrency: 2})
	fixture.runner.isBlocking = true
	fixture.balance.set(10 * time.Millisecond)
	fixture.scheduler.Offer(waitingFor("a", "a", 10*time.Millisecond))
	fixture.scheduler.Offer(waitingFor("b", "b", 10*time.Millisecond))
	fixture.start(t)
	waitUntil(t, "one recheck runs", func() bool { return fixture.runner.running.Load() == 1 })
	waitForTimer(t, fixture.clock)
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[a]" {
		t.Fatalf("started %v with a balance for one read", got)
	}
	if got := len(fixture.outcomes.Classes()); got != 0 {
		t.Fatalf("%d candidates ended; b must still be waiting", got)
	}
	fixture.balance.set(10 * time.Millisecond)
	fixture.clock.Advance(pollInterval)
	waitUntil(t, "the second recheck starts", func() bool { return fixture.runner.running.Load() == 2 })
}

// A head shape the budget can't pay for leaves the line after MaxWait even
// while newer candidates keep replacing its waiting one, so the shapes
// behind it get the budget.
func TestSchedulerReplacementsDontHoldTheHeadPastMaxWait(t *testing.T) {
	fixture := newSchedulerFixture(t, SchedulerConfig{MaxWait: time.Second})
	fixture.balance.set(5 * time.Millisecond)
	fixture.scheduler.Offer(waitingFor("expensive", "expensive 0", 20*time.Millisecond))
	fixture.start(t)
	for i := 1; i <= 30 && fixture.classCount(outcome.NotReproduced) == 0; i++ {
		waitForTimer(t, fixture.clock)
		fixture.clock.Advance(pollInterval)
		if i == 5 { // half a second in, so it hasn't waited MaxWait when the head expires
			fixture.scheduler.Offer(waitingFor("cheap", "cheap", time.Millisecond))
		}
		if i%3 == 0 { // a replacement every 300 ms, much faster than MaxWait
			fixture.scheduler.Offer(waitingFor("expensive", fmt.Sprintf("expensive %d", i), 20*time.Millisecond))
		}
	}
	waitUntil(t, "the cheap shape is rechecked", func() bool { return fixture.classCount(outcome.NotReproduced) == 1 })
	if got := fixture.runner.recheckedSQL(); fmt.Sprint(got) != "[cheap]" {
		t.Fatalf("rechecked %v, want [cheap]", got)
	}
}
