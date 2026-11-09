// Package shadow runs the shadow path after classification: admission and
// the circuit breaker, the gate that holds each job until the shadow has
// applied the primary's WAL up to the job's stamp, the worker pool that runs
// jobs on the shadow, and the dispatcher that compares and counts each
// result.
package shadow

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
)

// State is the admission state. Its values are the breaker_state gauge's.
type State int

const (
	// Normal admits every job.
	Normal State = iota
	// Tripped drops every job with breaker_open until the open period ends.
	Tripped
	// HalfOpen admits a few trial jobs to test whether the shadow recovered.
	HalfOpen
	// Draining drops every job with drain; the process is shutting down.
	Draining
)

func (s State) String() string {
	switch s {
	case Normal:
		return "normal"
	case Tripped:
		return "tripped"
	case HalfOpen:
		return "half_open"
	case Draining:
		return "draining"
	}
	return "invalid"
}

// JobAdder is the gate, as admission sees it.
type JobAdder interface {
	Add(job model.Job)
}

// ReadyCheck runs the shadow checks from preflight before the breaker
// moves to half-open.
type ReadyCheck func(ctx context.Context) error

// Admission is the admission state machine and the shadow circuit
// breaker. It implements model.JobSink for the classifier and
// model.BreakerReporter for everything that touches the shadow.
type Admission struct {
	config     BreakerConfig
	gate       JobAdder
	outcomes   model.OutcomeSink
	readyCheck ReadyCheck
	clock      model.Clock
	logger     *slog.Logger
	metrics    *telemetry.Metrics

	mutex      sync.Mutex
	state      State
	window     failureWindow
	openPeriod time.Duration
	// deadline is when the current open period or half-open wait ends;
	// zero in Normal and Draining.
	deadline time.Time
	// isForced is set by ForceTrip: the breaker stays Tripped until
	// Release.
	isForced bool
	// trials holds the IDs of the half-open trial jobs in flight.
	trials          map[uint64]bool
	trialsAdmitted  int
	trialsSucceeded int
	trialsCompleted int

	changed chan struct{}
}

// NewAdmission returns admission in the Normal state.
func NewAdmission(config BreakerConfig, gate JobAdder, outcomes model.OutcomeSink, readyCheck ReadyCheck,
	clock model.Clock, logger *slog.Logger, metrics *telemetry.Metrics,
) *Admission {
	admission := &Admission{
		config: config, gate: gate, outcomes: outcomes, readyCheck: readyCheck, clock: clock,
		logger: logger, metrics: metrics, window: failureWindow{length: config.Window},
		openPeriod: config.OpenPeriod, trials: map[uint64]bool{}, changed: make(chan struct{}, 1),
	}
	if metrics != nil {
		metrics.BreakerState.Set(float64(Normal))
	}
	return admission
}

// SetGate connects the gate, which is built after admission because it
// reports to it. It must be called before the first Submit.
func (a *Admission) SetGate(gate JobAdder) {
	a.gate = gate
}

// State returns the current state.
func (a *Admission) State() State {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.state
}

// Submit admits a job to the gate or drops it with breaker_open or drain.
func (a *Admission) Submit(job model.Job) {
	if reason := a.admit(job); reason != 0 {
		dropJob(a.outcomes, job, reason)
		return
	}
	a.gate.Add(job)
}

func (a *Admission) admit(job model.Job) outcome.Reason {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	switch a.state {
	case Tripped:
		return outcome.BreakerOpen
	case Draining:
		return outcome.Drain
	case HalfOpen:
		if a.trialsAdmitted >= a.config.Trials {
			return outcome.BreakerOpen
		}
		a.trialsAdmitted++
		a.trials[job.ID] = true
	}
	return 0
}

// Attempt records a shadow attempt that isn't a job: a progress poll, a
// shadow catalog refresh or a reconnect.
func (a *Admission) Attempt(isSuccess bool) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	now := a.clock.Now()
	a.window.add(now, !isSuccess)
	switch a.state {
	case Normal:
		a.tripIfOverLimitLocked(now)
	case HalfOpen:
		if !isSuccess {
			a.reopenLocked(now, "a shadow attempt failed during half-open")
		}
	}
}

// JobFinished records a job a worker ran on the shadow. A half-open
// trial's result decides whether the breaker closes.
func (a *Admission) JobFinished(job model.Job, isSuccess bool) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	now := a.clock.Now()
	a.window.add(now, !isSuccess)
	isTrial := a.trials[job.ID]
	delete(a.trials, job.ID)
	switch {
	case a.state == Normal:
		a.tripIfOverLimitLocked(now)
	case a.state != HalfOpen:
	case !isSuccess:
		a.reopenLocked(now, "a trial job failed")
	case isTrial:
		a.trialsCompleted++
		a.trialsSucceeded++
		if a.trialsSucceeded >= a.config.Trials {
			a.window.reset()
			a.openPeriod = a.config.OpenPeriod
			a.moveLocked(Normal, time.Time{}, "every trial job succeeded")
		}
	}
}

// JobDropped frees a trial's slot when the job was dropped before a worker
// ran it, so the next job is admitted as a trial in its place.
func (a *Admission) JobDropped(job model.Job) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.trials[job.ID] {
		delete(a.trials, job.ID)
		a.trialsAdmitted--
	}
}

// ForceTrip holds the breaker Tripped until Release, as preflight does when
// the shadow checks fail at startup.
func (a *Admission) ForceTrip(reason string) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.state == Draining {
		return
	}
	a.isForced = true
	a.clearTrialsLocked()
	a.moveLocked(Tripped, time.Time{}, reason)
}

// Release ends a ForceTrip. The half-open check runs at once.
func (a *Admission) Release(reason string) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if !a.isForced {
		return
	}
	a.isForced = false
	if a.state == Tripped {
		a.deadline = a.clock.Now()
		a.logger.Info("breaker released", "reason", reason)
		a.notifyLocked()
	}
}

// Drain moves admission to Draining: every later job is dropped with
// drain. It's drain step 1.
func (a *Admission) Drain() {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.state != Draining {
		a.clearTrialsLocked()
		a.moveLocked(Draining, time.Time{}, "drain")
	}
}

// Run handles the timed transitions until ctx ends: the end of an open
// period, with the ready check, and a half-open wait with no completed
// trial.
func (a *Admission) Run(ctx context.Context) {
	for {
		a.mutex.Lock()
		deadline := a.deadline
		a.mutex.Unlock()
		var expired <-chan time.Time
		var timer model.Timer
		if !deadline.IsZero() {
			timer = a.clock.NewTimer(max(deadline.Sub(a.clock.Now()), 0))
			expired = timer.C()
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case <-a.changed:
			if timer != nil {
				timer.Stop()
			}
		case <-expired:
			a.expire(ctx)
		}
	}
}

func (a *Admission) expire(ctx context.Context) {
	a.mutex.Lock()
	now := a.clock.Now()
	if a.deadline.IsZero() || now.Before(a.deadline) {
		a.mutex.Unlock()
		return
	}
	switch a.state {
	case Tripped:
		if a.isForced {
			a.deadline = time.Time{}
			a.mutex.Unlock()
			return
		}
		a.mutex.Unlock()
		checkErr := error(nil)
		if a.readyCheck != nil {
			checkErr = a.readyCheck(ctx)
		}
		a.mutex.Lock()
		defer a.mutex.Unlock()
		if a.state != Tripped || a.isForced {
			return
		}
		now = a.clock.Now()
		if checkErr != nil {
			a.logger.Info("shadow not ready, breaker stays tripped", "error", checkErr)
			a.deadline = now.Add(a.openPeriod)
			return
		}
		a.trialsAdmitted, a.trialsSucceeded, a.trialsCompleted = 0, 0, 0
		a.moveLocked(HalfOpen, now.Add(a.openPeriod), "open period elapsed and the shadow checks passed")
	case HalfOpen:
		defer a.mutex.Unlock()
		if a.trialsCompleted == 0 {
			a.clearTrialsLocked()
			a.moveLocked(Tripped, now.Add(a.openPeriod), "no trial job completed")
			return
		}
		a.deadline = now.Add(a.openPeriod)
	default:
		a.mutex.Unlock()
	}
}

func (a *Admission) tripIfOverLimitLocked(now time.Time) {
	if a.window.isOverLimit(now, a.config.MinAttempts, a.config.FailureRatio) {
		a.openPeriod = a.config.OpenPeriod
		a.moveLocked(Tripped, now.Add(a.openPeriod), "infrastructure failures over the limit")
	}
}

// reopenLocked trips again from half-open with the open period doubled, up
// to breaker.max_open_period.
func (a *Admission) reopenLocked(now time.Time, reason string) {
	a.openPeriod = min(2*a.openPeriod, a.config.MaxOpenPeriod)
	a.clearTrialsLocked()
	a.moveLocked(Tripped, now.Add(a.openPeriod), reason)
}

func (a *Admission) clearTrialsLocked() {
	clear(a.trials)
	a.trialsAdmitted, a.trialsSucceeded, a.trialsCompleted = 0, 0, 0
}

func (a *Admission) moveLocked(to State, deadline time.Time, reason string) {
	from := a.state
	a.state = to
	a.deadline = deadline
	if from != to {
		a.logger.Info("breaker transition", "from", from.String(), "to", to.String(), "reason", reason,
			"open_period", a.openPeriod)
		if a.metrics != nil {
			a.metrics.BreakerState.Set(float64(to))
			a.metrics.BreakerTransitions.WithLabelValues(to.String()).Inc()
		}
	}
	a.notifyLocked()
}

func (a *Admission) notifyLocked() {
	select {
	case a.changed <- struct{}{}:
	default:
	}
}
