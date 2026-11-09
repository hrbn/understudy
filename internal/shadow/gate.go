package shadow

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
	"github.com/hrbn/understudy/internal/wal"
)

// GateConfig holds the gate.* settings.
type GateConfig struct {
	MaxBytes     int64
	MaxAge       time.Duration
	PollInterval time.Duration
	PollTimeout  time.Duration
	// AgeCheckInterval is how often waiting jobs are checked against
	// MaxAge.
	AgeCheckInterval time.Duration
}

// Stamper gives a job the first WAL sample that started after its
// primary response ended.
type Stamper interface {
	Stamp(ctx context.Context, after time.Time) (model.LSN, error)
}

// LagReader turns an applied position into the lag gauges' values.
type LagReader interface {
	Lag(applied model.LSN) (bytes uint64, seconds float64)
}

// TrialTracker is told when the gate drops a job, so a half-open trial's
// slot is freed.
type TrialTracker interface {
	JobDropped(job model.Job)
}

type gatedJob struct {
	job  model.Job
	size int64
}

// Gate holds each job until the shadow has applied the primary's WAL up to
// the job's stamp. A job is first pending a stamp, then waiting for the
// shadow, then ready for a worker. One byte bound covers all three.
type Gate struct {
	config   GateConfig
	stamper  Stamper
	progress wal.ProgressSource
	lag      LagReader
	breaker  model.BreakerReporter
	trials   TrialTracker
	outcomes model.OutcomeSink
	charger  model.Charger
	clock    model.Clock
	logger   *slog.Logger
	metrics  *telemetry.Metrics

	mutex sync.Mutex
	bytes int64
	// pending jobs wait for the next stamp; stamping jobs wait for the stamp
	// in progress.
	pending  []gatedJob
	stamping []gatedJob
	// waiting jobs have a stamp and wait for the shadow to pass it.
	waiting []gatedJob
	ready   []gatedJob
	// isClosed is set by DrainAll: later jobs are dropped with drain.
	isClosed     bool
	closedReason outcome.Reason

	pendingAdded chan struct{}
	waitingAdded chan struct{}
	idleSampled  chan struct{}
	// readyChanged is closed and replaced whenever ready gains a job or the
	// gate closes.
	readyChanged chan struct{}
}

// NewGate returns a gate. charger, when set, is charged for each progress
// poll (the slot source's polls cost primary time).
func NewGate(config GateConfig, stamper Stamper, progress wal.ProgressSource, lag LagReader,
	breaker model.BreakerReporter, outcomes model.OutcomeSink, charger model.Charger, clock model.Clock,
	logger *slog.Logger, metrics *telemetry.Metrics,
) *Gate {
	if config.AgeCheckInterval <= 0 {
		config.AgeCheckInterval = time.Second
	}
	return &Gate{
		config: config, stamper: stamper, progress: progress, lag: lag, breaker: breaker, outcomes: outcomes,
		charger: charger, clock: clock, logger: logger, metrics: metrics,
		pendingAdded: make(chan struct{}, 1), waitingAdded: make(chan struct{}, 1),
		idleSampled: make(chan struct{}, 1), readyChanged: make(chan struct{}),
	}
}

// SetTrialTracker connects admission, which is built after the gate.
func (g *Gate) SetTrialTracker(trials TrialTracker) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.trials = trials
}

// IdleSampled is the WAL sampler's OnIdleSample callback: with no job
// waiting, the gate polls once after each idle sample so the lag gauges
// stay current.
func (g *Gate) IdleSampled() {
	signal(g.idleSampled)
}

// Add takes an admitted job. It never blocks: a job that would pass the
// byte bound is dropped with queue_full. A job that already has a stamp (a
// recheck's S′) skips stamping.
func (g *Gate) Add(job model.Job) {
	entry := gatedJob{job: job, size: int64(job.Size())}
	g.mutex.Lock()
	switch {
	case g.isClosed:
		reason := g.closedReason
		g.mutex.Unlock()
		g.drop(entry, reason)
		return
	case g.bytes+entry.size > g.config.MaxBytes:
		g.mutex.Unlock()
		g.drop(entry, outcome.QueueFull)
		return
	}
	g.bytes += entry.size
	if job.Stamp != 0 {
		g.waiting = append(g.waiting, entry)
		g.updateGaugesLocked()
		g.mutex.Unlock()
		signal(g.waitingAdded)
		return
	}
	g.pending = append(g.pending, entry)
	g.updateGaugesLocked()
	g.mutex.Unlock()
	signal(g.pendingAdded)
}

// Next returns the next ready job, blocking until one is ready, ctx ends,
// or the gate closes.
func (g *Gate) Next(ctx context.Context) (model.Job, bool) {
	for {
		g.mutex.Lock()
		if len(g.ready) > 0 {
			entry := g.ready[0]
			g.ready[0] = gatedJob{}
			g.ready = g.ready[1:]
			g.bytes -= entry.size
			g.updateGaugesLocked()
			g.mutex.Unlock()
			return entry.job, true
		}
		if g.isClosed {
			g.mutex.Unlock()
			return model.Job{}, false
		}
		changed := g.readyChanged
		g.mutex.Unlock()
		select {
		case <-ctx.Done():
			return model.Job{}, false
		case <-changed:
		}
	}
}

// Run runs the stamper, the progress poller and the age check until ctx
// ends.
func (g *Gate) Run(ctx context.Context) {
	var group sync.WaitGroup
	group.Go(func() { g.runStamper(ctx) })
	group.Go(func() { g.runPoller(ctx) })
	group.Go(func() { g.runAgeCheck(ctx) })
	group.Wait()
}

// runStamper stamps pending jobs in batches: each call to Stamp covers the
// jobs pending when it started, with the latest primary completion among
// them.
func (g *Gate) runStamper(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.pendingAdded:
		}
		for {
			g.mutex.Lock()
			if len(g.pending) == 0 {
				g.mutex.Unlock()
				break
			}
			g.stamping = append(g.stamping, g.pending...)
			clear(g.pending)
			g.pending = g.pending[:0]
			var after time.Time
			for _, entry := range g.stamping {
				completed := entry.job.P0.Completed
				if completed.IsZero() {
					completed = entry.job.Created
				}
				if completed.After(after) {
					after = completed
				}
			}
			g.mutex.Unlock()

			stamp, err := g.stamper.Stamp(ctx, after)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				g.logger.Warn("WAL stamp failed", "err", err)
				g.mutex.Lock()
				g.pending = append(g.stamping, g.pending...)
				g.stamping = nil
				g.mutex.Unlock()
				if !g.sleep(ctx, g.config.PollInterval) {
					return
				}
				continue
			}
			g.mutex.Lock()
			for _, entry := range g.stamping {
				entry.job.Stamp = stamp
				g.waiting = append(g.waiting, entry)
			}
			clear(g.stamping)
			g.stamping = g.stamping[:0]
			g.mutex.Unlock()
			signal(g.waitingAdded)
		}
	}
}

// runPoller polls the progress source every PollInterval while jobs wait,
// and once after each idle WAL sample otherwise.
func (g *Gate) runPoller(ctx context.Context) {
	for {
		g.mutex.Lock()
		hasWaiting := len(g.waiting) > 0
		g.mutex.Unlock()
		if hasWaiting {
			if !g.sleep(ctx, g.config.PollInterval) {
				return
			}
		} else {
			select {
			case <-ctx.Done():
				return
			case <-g.waitingAdded:
				continue
			case <-g.idleSampled:
			}
		}
		g.poll(ctx)
	}
}

// poll reads the applied position once and releases every waiting job the
// shadow has passed.
func (g *Gate) poll(ctx context.Context) {
	pollCtx, cancel := context.WithTimeout(ctx, g.config.PollTimeout)
	started := g.clock.Now()
	applied, err := g.progress.Applied(pollCtx)
	cancel()
	if g.charger != nil {
		g.charger.Charge("progress", g.clock.Now().Sub(started))
	}
	switch {
	case ctx.Err() != nil:
		return
	case errors.Is(err, wal.ErrNoProgress):
		return
	case err != nil:
		g.logger.Debug("progress poll failed", "err", err)
		g.breaker.Attempt(false)
		return
	}
	g.breaker.Attempt(true)
	if g.lag != nil && g.metrics != nil {
		lagBytes, lagSeconds := g.lag.Lag(applied)
		g.metrics.ShadowLagBytes.Set(float64(lagBytes))
		g.metrics.ShadowLagSeconds.Set(lagSeconds)
	}
	g.release(applied)
}

// release moves every waiting job whose stamp the shadow has applied to the
// ready queue, in order. Stamps from the stamper only increase; a recheck's
// S′ may carry an older one, so the whole list is checked.
func (g *Gate) release(applied model.LSN) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	kept := g.waiting[:0]
	released := false
	for _, entry := range g.waiting {
		if entry.job.Stamp <= applied {
			g.ready = append(g.ready, entry)
			released = true
		} else {
			kept = append(kept, entry)
		}
	}
	clear(g.waiting[len(kept):])
	g.waiting = kept
	if released {
		g.notifyReadyLocked()
	}
}

func (g *Gate) runAgeCheck(ctx context.Context) {
	for g.sleep(ctx, g.config.AgeCheckInterval) {
		g.dropExpired()
	}
}

// dropExpired drops jobs that have waited longer than MaxAge for a stamp or
// for the shadow, with lag_exceeded_gate_window. Ready jobs wait only for a
// worker, so they stay.
func (g *Gate) dropExpired() {
	cutoff := g.clock.Now().Add(-g.config.MaxAge)
	g.mutex.Lock()
	var expired []gatedJob
	keep := func(entries []gatedJob) []gatedJob {
		kept := entries[:0]
		for _, entry := range entries {
			if entry.job.Created.Before(cutoff) {
				expired = append(expired, entry)
				g.bytes -= entry.size
			} else {
				kept = append(kept, entry)
			}
		}
		clear(entries[len(kept):])
		return kept
	}
	g.pending = keep(g.pending)
	g.stamping = keep(g.stamping)
	g.waiting = keep(g.waiting)
	g.updateGaugesLocked()
	g.mutex.Unlock()
	for _, entry := range expired {
		g.drop(entry, outcome.LagExceededGateWindow)
	}
}

// DrainAll drops every job in the gate with reason, and every job added
// later. Workers see the gate closed once the ready queue is empty.
func (g *Gate) DrainAll(reason outcome.Reason) {
	g.mutex.Lock()
	var dropped []gatedJob
	for _, entries := range [][]gatedJob{g.pending, g.stamping, g.waiting, g.ready} {
		dropped = append(dropped, entries...)
	}
	g.pending, g.stamping, g.waiting, g.ready = nil, nil, nil, nil
	g.bytes = 0
	g.isClosed, g.closedReason = true, reason
	g.notifyReadyLocked()
	g.updateGaugesLocked()
	g.mutex.Unlock()
	for _, entry := range dropped {
		g.drop(entry, reason)
	}
}

// Depth returns the jobs and bytes the gate holds.
func (g *Gate) Depth() (jobs int, bytes int64) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	return len(g.pending) + len(g.stamping) + len(g.waiting) + len(g.ready), g.bytes
}

func (g *Gate) drop(entry gatedJob, reason outcome.Reason) {
	g.mutex.Lock()
	trials := g.trials
	g.mutex.Unlock()
	if trials != nil {
		trials.JobDropped(entry.job)
	}
	dropJob(g.outcomes, entry.job, reason)
}

func (g *Gate) notifyReadyLocked() {
	close(g.readyChanged)
	g.readyChanged = make(chan struct{})
}

func (g *Gate) updateGaugesLocked() {
	if g.metrics == nil {
		return
	}
	g.metrics.GateJobs.Set(float64(len(g.pending) + len(g.stamping) + len(g.waiting) + len(g.ready)))
	g.metrics.GateBytes.Set(float64(g.bytes))
}

// sleep waits for d or ctx, and reports whether ctx is still live.
func (g *Gate) sleep(ctx context.Context, d time.Duration) bool {
	timer := g.clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

func signal(channel chan struct{}) {
	select {
	case channel <- struct{}{}:
	default:
	}
}
