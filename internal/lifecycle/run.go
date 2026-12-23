package lifecycle

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/hrbn/understudy/internal/model"
)

// Exit codes returned by Run.
const (
	ExitNormal         = 0
	ExitStartupFailure = 1
	ExitInternalError  = 2
	// ExitInterrupted follows the shell convention for SIGINT: 128 + 2.
	ExitInterrupted = 130
)

const (
	defaultLimitPollInterval = time.Second
	// defaultSessionCloseGrace is how long drain waits after the deadline
	// for forced sessions to finish closing. A forced session waits up to
	// 5 s for the primary to close after Terminate.
	defaultSessionCloseGrace = 10 * time.Second
)

// Progress reports the run-wide counts that the stop limits use.
type Progress interface {
	StatementsSeen() int64
	StatementsShadowed() int64
}

// Component is a part of the proxy that drain stops after the sessions
// close. Stop must return by the context's deadline; work it hasn't finished
// by then is dropped with reason drain.
type Component struct {
	Name string
	Stop func(ctx context.Context) error
}

// Listener is the part of frontend.Listener that drain uses.
type Listener interface {
	Close() error
	// WaitStarting returns once every accepted connection has been handed
	// to a session or closed.
	WaitStarting()
}

// Readiness is the admin server's /readyz switch.
type Readiness interface {
	SetReady(isReady bool)
}

// Limits are the stop conditions besides a signal. Zero means no limit.
type Limits struct {
	Duration      time.Duration
	MaxStatements int64
	MaxShadowed   int64
}

// Options configures Run. Preflight, Start, InternalErrors, Progress and
// Components are optional.
type Options struct {
	// Preflight runs first; an error ends the run with ExitStartupFailure
	// before anything listens.
	Preflight func(ctx context.Context) error
	// Start begins serving (the client and admin listeners). An error ends
	// the run with ExitStartupFailure.
	Start func(ctx context.Context) error
	// InternalErrors carries failures of the serving goroutines. The first
	// one stops the run, which drains and returns ExitInternalError.
	InternalErrors <-chan error

	// DrainStarted runs at drain step 1, before the listener closes.
	DrainStarted func()

	Listener   Listener
	Registry   *Registry
	Readiness  Readiness
	Components []Component
	Progress   Progress
	Limits     Limits

	DrainDeadline time.Duration
	// SessionCloseGrace is how long drain waits after the deadline for
	// forced sessions to close. Zero means 10 s.
	SessionCloseGrace time.Duration
	// LimitPollInterval is how often the statement limits are checked.
	// Zero means 1 s.
	LimitPollInterval time.Duration

	// Signals delivers SIGTERM and SIGINT. The first starts the drain and
	// the second returns ExitInterrupted at once.
	Signals <-chan os.Signal
	Clock   model.Clock
	Logger  *slog.Logger
}

// stopReason says why the steady state ended.
type stopReason int

const (
	stopSignal stopReason = iota
	stopContext
	stopDuration
	stopMaxStatements
	stopMaxShadowed
	stopInternalError
)

func (reason stopReason) String() string {
	switch reason {
	case stopSignal:
		return "signal"
	case stopContext:
		return "context cancelled"
	case stopDuration:
		return "run.duration reached"
	case stopMaxStatements:
		return "run.max_statements reached"
	case stopMaxShadowed:
		return "run.max_shadowed reached"
	case stopInternalError:
		return "internal error"
	}
	return "unknown"
}

// Run runs preflight, starts serving, waits for a stop condition, drains,
// and returns the exit code. Cancelling ctx stops the run like a first
// signal.
func Run(ctx context.Context, options Options) int {
	options = withDefaults(options)
	logger := options.Logger

	if options.Preflight != nil {
		if err := options.Preflight(ctx); err != nil {
			logger.Error("preflight failed", "error", err)
			return ExitStartupFailure
		}
	}
	if options.Start != nil {
		if err := options.Start(ctx); err != nil {
			logger.Error("startup failed", "error", err)
			return ExitStartupFailure
		}
	}
	options.Readiness.SetReady(true)
	logger.Info("serving")

	reason := waitForStop(ctx, options)
	logger.Info("stopping", "reason", reason.String())
	exitCode := drain(ctx, options)
	if reason == stopInternalError && exitCode == ExitNormal {
		return ExitInternalError
	}
	return exitCode
}

func withDefaults(options Options) Options {
	if options.Clock == nil {
		options.Clock = model.RealClock{}
	}
	if options.Logger == nil {
		options.Logger = slog.New(slog.DiscardHandler)
	}
	if options.SessionCloseGrace == 0 {
		options.SessionCloseGrace = defaultSessionCloseGrace
	}
	if options.LimitPollInterval == 0 {
		options.LimitPollInterval = defaultLimitPollInterval
	}
	if options.Readiness == nil {
		options.Readiness = noReadiness{}
	}
	return options
}

type noReadiness struct{}

func (noReadiness) SetReady(bool) {}

// waitForStop blocks in the steady state until a stop condition holds.
func waitForStop(ctx context.Context, options Options) stopReason {
	var durationExpired <-chan time.Time
	if options.Limits.Duration > 0 {
		durationTimer := options.Clock.NewTimer(options.Limits.Duration)
		defer durationTimer.Stop()
		durationExpired = durationTimer.C()
	}
	hasStatementLimit := options.Progress != nil && (options.Limits.MaxStatements > 0 || options.Limits.MaxShadowed > 0)
	for {
		var limitPoll <-chan time.Time
		var pollTimer model.Timer
		if hasStatementLimit {
			pollTimer = options.Clock.NewTimer(options.LimitPollInterval)
			limitPoll = pollTimer.C()
		}
		select {
		case <-options.Signals:
			stopTimer(pollTimer)
			return stopSignal
		case <-ctx.Done():
			stopTimer(pollTimer)
			return stopContext
		case <-durationExpired:
			stopTimer(pollTimer)
			return stopDuration
		case err := <-options.InternalErrors:
			stopTimer(pollTimer)
			options.Logger.Error("internal error", "error", err)
			return stopInternalError
		case <-limitPoll:
			if reason, isReached := statementLimitReached(options); isReached {
				return reason
			}
		}
	}
}

func stopTimer(timer model.Timer) {
	if timer != nil {
		timer.Stop()
	}
}

func statementLimitReached(options Options) (stopReason, bool) {
	limits := options.Limits
	if limits.MaxStatements > 0 && options.Progress.StatementsSeen() >= limits.MaxStatements {
		return stopMaxStatements, true
	}
	if limits.MaxShadowed > 0 && options.Progress.StatementsShadowed() >= limits.MaxShadowed {
		return stopMaxShadowed, true
	}
	return 0, false
}
