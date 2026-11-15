package recheck

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// Runner rechecks one candidate; *Round is the implementation. reserved is
// the timeout already reserved for its first primary read, which the
// runner settles.
type Runner interface {
	Run(ctx context.Context, candidate model.Candidate, reserved time.Duration) Resolution
}

// Balance is the part of the budget the scheduler uses: it reserves the
// first primary read of a recheck before the candidate leaves the line, so
// two candidates can't start on the same balance.
type Balance interface {
	Reserve(p0Duration time.Duration) (timeout time.Duration, isAdmitted bool)
}

// SchedulerConfig holds the recheck.* scheduling settings.
type SchedulerConfig struct {
	// Concurrency is how many rechecks run at once (recheck.pool).
	Concurrency int
	// MaxWait is how long a candidate may wait before it ends as
	// unverified (budget).
	MaxWait time.Duration
	// MaxCandidateBytes bounds the rows kept by waiting candidates.
	MaxCandidateBytes int
	// ChurnLimit is how many rechecks of a shape in a row may end unresolved
	// because its data kept changing before the shape is Churning.
	ChurnLimit int
	// WarmupEnds is when the run's warm-up ends (run.warmup). A mismatch
	// confirmed before then is set aside with the warm-up counts and doesn't
	// fail the verdict, so it doesn't mark its shape Failing: the shape's
	// later candidates are still rechecked, and a confirmation after warm-up
	// counts. Zero means no warm-up.
	WarmupEnds time.Time
	// MaxShapeRecords bounds the shapes whose recheck history the scheduler
	// keeps (results.max_shapes). Past it, a new shape's history isn't
	// kept, so it can't become Failing or Churning and its later candidates
	// are still rechecked. Zero means no bound.
	MaxShapeRecords int
}

// pollInterval is how often the scheduler looks at the balance while the
// head shape waits for it to grow. It matches the budget's fold interval.
const pollInterval = earningSlot

type shapeState uint8

const (
	// shapeUnknown shapes are rechecked.
	shapeUnknown shapeState = iota
	// shapeFailing shapes have a confirmed mismatch; their later candidates
	// end as unverified (shape already failing).
	shapeFailing
	// shapeChurning shapes ended unresolved, with their data still
	// changing, ChurnLimit times in a row; their later candidates end as
	// unverified (churning) without spending budget.
	shapeChurning
)

// shapeRecord is a shape's recheck history. A shape has one only while
// it's Failing or Churning, or counting toward ChurnLimit.
type shapeRecord struct {
	state            shapeState
	unresolvedInARow int
}

func (r *shapeRecord) isNeutral() bool { return r.state == shapeUnknown && r.unresolvedInARow == 0 }

type waitingCandidate struct {
	candidate model.Candidate
	// queuedAt is when the shape took its place in line. A newer candidate
	// keeps it, so replacements can't hold the place past MaxWait.
	queuedAt time.Time
	bytes    int
}

// classEnding is a candidate's final class, recorded once the scheduler's
// lock is released.
type classEnding struct {
	shape   string
	class   outcome.Class
	example *model.Example
}

// Scheduler decides which candidate is rechecked next (Budget and
// scheduling in the design). Each shape holds at most one waiting
// candidate; a newer one replaces it and keeps its place in line. Shapes
// wait in arrival order, and the head shape starts when a worker is free
// and the budget admits its P0 duration, so a busy shape gets at most one
// recheck per turn through the waiting shapes and an expensive shape isn't
// starved. A candidate stays in line, where it can expire or be replaced,
// until it starts. It implements model.CandidateSink.
type Scheduler struct {
	runner   Runner
	balance  Balance
	outcomes model.OutcomeSink
	clock    model.Clock
	config   SchedulerConfig
	logger   *slog.Logger
	rechecks *prometheus.CounterVec

	mutex          sync.Mutex
	waitingByShape map[string]*waitingCandidate
	line           []string // shapes with a waiting candidate, oldest first
	recordByShape  map[string]*shapeRecord
	keptBytes      int
	isStopped      bool
	// shapeByFlight holds the rechecks running now. A recheck records its
	// ending only if it's still here; Stop ends the ones left at its
	// deadline and removes them.
	shapeByFlight map[uint64]string
	lastFlight    uint64
	recording     sync.WaitGroup // endings claimed under mutex and not yet recorded

	wake      chan struct{}
	slots     chan struct{}
	cancelRun context.CancelFunc
	running   sync.WaitGroup // the loop and every recheck it started
}

// NewScheduler returns a scheduler; Start runs it. rechecks may be nil.
func NewScheduler(runner Runner, balance Balance, outcomes model.OutcomeSink, clock model.Clock,
	config SchedulerConfig, logger *slog.Logger, rechecks *prometheus.CounterVec) *Scheduler {
	return &Scheduler{
		runner: runner, balance: balance, outcomes: outcomes, clock: clock, config: config,
		logger: logger, rechecks: rechecks,
		waitingByShape: map[string]*waitingCandidate{}, recordByShape: map[string]*shapeRecord{},
		shapeByFlight: map[uint64]string{}, wake: make(chan struct{}, 1),
		slots: make(chan struct{}, max(config.Concurrency, 1)),
	}
}

// Offer takes a first-pass difference. It never blocks.
func (s *Scheduler) Offer(candidate model.Candidate) {
	shape := candidate.Query.Shape
	var endings []classEnding
	s.mutex.Lock()
	switch record := s.recordByShape[shape]; {
	case s.isStopped:
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
	case record != nil && record.state != shapeUnknown:
		endings = append(endings, classEnding{shape: shape, class: record.state.ending()})
	default:
		endings = s.queueLocked(candidate)
	}
	s.mutex.Unlock()
	s.record(endings)
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// queueLocked puts candidate in its shape's waiting slot and returns the
// candidates that ended because of it.
func (s *Scheduler) queueLocked(candidate model.Candidate) []classEnding {
	shape := candidate.Query.Shape
	var endings []classEnding
	waiting := &waitingCandidate{candidate: candidate, queuedAt: s.clock.Now(), bytes: candidateBytes(candidate)}
	previous := s.waitingByShape[shape]
	if previous != nil {
		waiting.queuedAt = previous.queuedAt
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
		s.keptBytes -= previous.bytes
	}
	if s.keptBytes+waiting.bytes > s.config.MaxCandidateBytes {
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
		if previous != nil {
			delete(s.waitingByShape, shape)
			s.removeFromLineLocked(shape)
		}
		return endings
	}
	s.keptBytes += waiting.bytes
	s.waitingByShape[shape] = waiting
	if previous == nil {
		s.line = append(s.line, shape)
	}
	return endings
}

// Start runs the scheduling loop until Stop.
func (s *Scheduler) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	s.cancelRun = cancel
	s.running.Go(func() { s.loop(runCtx) })
}

// Stop cancels the rechecks in flight, which end as unresolved, and ends
// every waiting candidate as unverified (budget). Candidates offered after
// Stop end the same way. It waits for the rechecks by ctx's deadline; a
// recheck still running then is recorded as unresolved, and its result is
// dropped when it arrives. Every candidate has its ending recorded when
// Stop returns.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mutex.Lock()
	s.isStopped = true
	s.mutex.Unlock()
	if s.cancelRun != nil {
		s.cancelRun()
	}
	finished := make(chan struct{})
	go func() { s.running.Wait(); close(finished) }()
	var err error
	select {
	case <-finished:
	case <-ctx.Done():
		err = ctx.Err()
	}
	s.mutex.Lock()
	var endings []classEnding
	for flight, shape := range s.shapeByFlight {
		endings = append(endings, classEnding{shape: shape, class: outcome.Unresolved})
		delete(s.shapeByFlight, flight)
	}
	for _, shape := range s.line {
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
		delete(s.waitingByShape, shape)
	}
	s.line, s.keptBytes = nil, 0
	s.mutex.Unlock()
	s.record(endings)
	s.recording.Wait()
	return err
}

func (s *Scheduler) loop(ctx context.Context) {
	for {
		if !s.acquireSlot(ctx) {
			return
		}
		candidate, flight, reserved, shouldWait := s.next()
		if shouldWait {
			<-s.slots
			if !s.sleep(ctx) {
				return
			}
			continue
		}
		s.running.Go(func() {
			defer func() { <-s.slots }()
			s.recheck(ctx, flight, candidate, reserved)
		})
	}
}

// acquireSlot waits for a free worker, expiring waiting candidates every
// poll interval while every worker is busy. It returns false when ctx
// ends.
func (s *Scheduler) acquireSlot(ctx context.Context) bool {
	for {
		select {
		case s.slots <- struct{}{}:
			return true
		default:
		}
		timer := s.clock.NewTimer(pollInterval)
		select {
		case s.slots <- struct{}{}:
			timer.Stop()
			return true
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C():
			s.mutex.Lock()
			endings := s.expireLocked()
			s.mutex.Unlock()
			s.record(endings)
		}
	}
}

// next expires old candidates and takes the head shape's candidate if the
// budget reserves its first read, registering it as in flight. shouldWait
// is true when there's nothing to start yet.
func (s *Scheduler) next() (candidate model.Candidate, flight uint64, reserved time.Duration, shouldWait bool) {
	s.mutex.Lock()
	endings := s.expireLocked()
	if len(s.line) == 0 {
		s.mutex.Unlock()
		s.record(endings)
		return model.Candidate{}, 0, 0, true
	}
	head := s.waitingByShape[s.line[0]]
	reserved, isAdmitted := s.balance.Reserve(head.candidate.P0.Duration)
	if !isAdmitted {
		s.mutex.Unlock()
		s.record(endings)
		return model.Candidate{}, 0, 0, true
	}
	shape := head.candidate.Query.Shape
	s.line = s.line[1:]
	delete(s.waitingByShape, shape)
	s.keptBytes -= head.bytes
	s.lastFlight++
	flight = s.lastFlight
	s.shapeByFlight[flight] = shape
	s.mutex.Unlock()
	s.record(endings)
	return head.candidate, flight, reserved, false
}

// expireLocked ends the candidates of shapes that have held their place in
// line longer than MaxWait. A shape whose candidates keep being replaced
// still leaves the line after MaxWait, and its next candidate joins at the
// back, so a head shape the budget can't pay for doesn't block the others
// for good.
func (s *Scheduler) expireLocked() []classEnding {
	now := s.clock.Now()
	var endings []classEnding
	kept := s.line[:0]
	for _, shape := range s.line {
		waiting := s.waitingByShape[shape]
		if now.Sub(waiting.queuedAt) > s.config.MaxWait {
			endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
			delete(s.waitingByShape, shape)
			s.keptBytes -= waiting.bytes
			continue
		}
		kept = append(kept, shape)
	}
	s.line = kept
	return endings
}

// sleep waits for an Offer or one poll interval, and returns false when ctx
// ends.
func (s *Scheduler) sleep(ctx context.Context) bool {
	timer := s.clock.NewTimer(pollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-s.wake:
	case <-timer.C():
	}
	return true
}

func (s *Scheduler) recheck(ctx context.Context, flight uint64, candidate model.Candidate, reserved time.Duration) {
	resolution := s.runner.Run(ctx, candidate, reserved)
	shape := candidate.Query.Shape
	s.mutex.Lock()
	if _, isInFlight := s.shapeByFlight[flight]; !isInFlight {
		s.mutex.Unlock() // Stop has already recorded it as unresolved
		return
	}
	delete(s.shapeByFlight, flight)
	endings := []classEnding{{shape: shape, class: resolution.Class, example: resolution.Example}}
	endings = append(endings, s.updateRecordLocked(shape, resolution)...)
	s.recording.Add(1)
	s.mutex.Unlock()
	defer s.recording.Done()
	if resolution.Reason != "" {
		s.logger.Debug("recheck ended", "shape", shape, "class", resolution.Class.String(),
			"rounds", resolution.Rounds, "reason", resolution.Reason)
	}
	s.record(endings)
}

// updateRecordLocked adds a recheck's resolution to its shape's history.
// When the shape becomes Failing or Churning, its waiting candidate ends
// now, as later ones will, and is returned.
func (s *Scheduler) updateRecordLocked(shape string, resolution Resolution) []classEnding {
	record := s.recordByShape[shape]
	if record == nil {
		record = &shapeRecord{}
	}
	switch {
	case resolution.Class.Effect() == outcome.EffectFail:
		if !s.clock.Now().Before(s.config.WarmupEnds) {
			record.state = shapeFailing
		}
	case resolution.IsDataStillChanging:
		record.unresolvedInARow++
		if record.unresolvedInARow >= s.config.ChurnLimit && record.state == shapeUnknown {
			record.state = shapeChurning
			s.logger.Info("shape churning: its rechecks keep ending unresolved, so it won't be rechecked again",
				"shape", shape, "unresolved_in_a_row", record.unresolvedInARow)
		}
	case resolution.Class != outcome.Unresolved:
		record.unresolvedInARow = 0
	}
	s.storeRecordLocked(shape, record)
	waiting := s.waitingByShape[shape]
	if record.state == shapeUnknown || waiting == nil {
		return nil
	}
	delete(s.waitingByShape, shape)
	s.removeFromLineLocked(shape)
	s.keptBytes -= waiting.bytes
	return []classEnding{{shape: shape, class: record.state.ending()}}
}

// storeRecordLocked keeps record if it carries history and there's room,
// and forgets a neutral one.
func (s *Scheduler) storeRecordLocked(shape string, record *shapeRecord) {
	_, isKept := s.recordByShape[shape]
	switch {
	case record.isNeutral():
		delete(s.recordByShape, shape)
	case isKept:
	case s.config.MaxShapeRecords > 0 && len(s.recordByShape) >= s.config.MaxShapeRecords:
		s.logger.Debug("scheduler shape history full; not keeping this shape's", "shape", shape)
	default:
		s.recordByShape[shape] = record
	}
}

// ending is the class a later candidate of a shape in this state ends with.
func (state shapeState) ending() outcome.Class {
	if state == shapeFailing {
		return outcome.UnverifiedShapeFailing
	}
	return outcome.UnverifiedChurning
}

func (s *Scheduler) record(endings []classEnding) {
	for _, ending := range endings {
		s.outcomes.Class(ending.shape, ending.class, ending.example)
		if s.rechecks != nil {
			s.rechecks.WithLabelValues(ending.class.String()).Inc()
		}
	}
}

func (s *Scheduler) removeFromLineLocked(shape string) {
	for i, waiting := range s.line {
		if waiting == shape {
			s.line = append(s.line[:i], s.line[i+1:]...)
			return
		}
	}
}

// candidateBytes is the size of the rows a candidate keeps for its example.
func candidateBytes(candidate model.Candidate) int {
	total := 0
	for _, result := range []model.Result{candidate.P0, candidate.S} {
		for _, row := range result.Rows {
			for _, value := range row {
				total += len(value)
			}
		}
	}
	return total
}
