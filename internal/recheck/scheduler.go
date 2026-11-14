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

// Runner rechecks one candidate; *Round is the implementation.
type Runner interface {
	Run(ctx context.Context, candidate model.Candidate) Resolution
}

// Balance is the part of the budget the scheduler reads.
type Balance interface {
	Available() time.Duration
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

type shapeRecord struct {
	state            shapeState
	unresolvedInARow int
}

type waitingCandidate struct {
	candidate model.Candidate
	offeredAt time.Time
	bytes     int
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
// wait in arrival order, and the head shape starts when the balance covers
// its P0 duration, so a busy shape gets at most one recheck per turn
// through the waiting shapes and an expensive shape isn't starved. It
// implements model.CandidateSink.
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
		wake: make(chan struct{}, 1), slots: make(chan struct{}, max(config.Concurrency, 1)),
	}
}

// Offer takes a first-pass difference. It never blocks.
func (s *Scheduler) Offer(candidate model.Candidate) {
	shape := candidate.Query.Shape
	var endings []classEnding
	s.mutex.Lock()
	switch record := s.recordLocked(shape); {
	case s.isStopped:
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
	case record.state == shapeFailing:
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedShapeFailing})
	case record.state == shapeChurning:
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedChurning})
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
	waiting := &waitingCandidate{candidate: candidate, offeredAt: s.clock.Now(), bytes: candidateBytes(candidate)}
	previous := s.waitingByShape[shape]
	if previous != nil {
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

// Stop cancels the rechecks in flight, which end as unresolved, waits for
// them by ctx's deadline, and ends every waiting candidate as unverified
// (budget). Candidates offered after Stop end the same way.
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
	for _, shape := range s.line {
		endings = append(endings, classEnding{shape: shape, class: outcome.UnverifiedBudget})
		delete(s.waitingByShape, shape)
	}
	s.line, s.keptBytes = nil, 0
	s.mutex.Unlock()
	s.record(endings)
	return err
}

func (s *Scheduler) loop(ctx context.Context) {
	for {
		candidate, shouldWait := s.next()
		if shouldWait {
			if !s.sleep(ctx) {
				return
			}
			continue
		}
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			s.endCancelled(candidate)
			return
		}
		s.running.Go(func() {
			defer func() { <-s.slots }()
			s.recheck(ctx, candidate)
		})
	}
}

// next expires old candidates and takes the head shape's candidate if the
// balance covers its P0 duration. shouldWait is true when there's nothing
// to start yet.
func (s *Scheduler) next() (candidate model.Candidate, shouldWait bool) {
	s.mutex.Lock()
	endings := s.expireLocked()
	if len(s.line) == 0 {
		s.mutex.Unlock()
		s.record(endings)
		return model.Candidate{}, true
	}
	head := s.waitingByShape[s.line[0]]
	available := s.balance.Available()
	if available < 0 || available < head.candidate.P0.Duration {
		s.mutex.Unlock()
		s.record(endings)
		return model.Candidate{}, true
	}
	s.line = s.line[1:]
	delete(s.waitingByShape, head.candidate.Query.Shape)
	s.keptBytes -= head.bytes
	s.mutex.Unlock()
	s.record(endings)
	return head.candidate, false
}

// expireLocked ends candidates that have waited longer than MaxWait.
func (s *Scheduler) expireLocked() []classEnding {
	now := s.clock.Now()
	var endings []classEnding
	kept := s.line[:0]
	for _, shape := range s.line {
		waiting := s.waitingByShape[shape]
		if now.Sub(waiting.offeredAt) > s.config.MaxWait {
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

func (s *Scheduler) recheck(ctx context.Context, candidate model.Candidate) {
	resolution := s.runner.Run(ctx, candidate)
	shape := candidate.Query.Shape
	s.mutex.Lock()
	record := s.recordLocked(shape)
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
	s.mutex.Unlock()
	if resolution.Reason != "" {
		s.logger.Debug("recheck ended", "shape", shape, "class", resolution.Class.String(),
			"rounds", resolution.Rounds, "reason", resolution.Reason)
	}
	s.record([]classEnding{{shape: shape, class: resolution.Class, example: resolution.Example}})
}

// endCancelled records a candidate taken from the line just as the run
// ended.
func (s *Scheduler) endCancelled(candidate model.Candidate) {
	s.record([]classEnding{{shape: candidate.Query.Shape, class: outcome.UnverifiedBudget}})
}

func (s *Scheduler) record(endings []classEnding) {
	for _, ending := range endings {
		s.outcomes.Class(ending.shape, ending.class, ending.example)
		if s.rechecks != nil {
			s.rechecks.WithLabelValues(ending.class.String()).Inc()
		}
	}
}

func (s *Scheduler) recordLocked(shape string) *shapeRecord {
	record := s.recordByShape[shape]
	if record == nil {
		record = &shapeRecord{}
		s.recordByShape[shape] = record
	}
	return record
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
