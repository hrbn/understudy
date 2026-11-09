package lifecycle

import (
	"context"
	"errors"
)

// drain runs the drain sequence and returns the exit code:
//
//  1. /readyz turns 503, DrainStarted runs (admission stops taking jobs)
//     and the listener closes.
//  2. Every session is asked to close at its next idle point.
//  3. At the deadline, sessions still open close with 57P01 (each session
//     enforces its deadline itself).
//  4. Components stop in order, each by the same deadline.
//  5. The run returns ExitNormal.
//
// A signal during any step returns ExitInterrupted at once.
func drain(ctx context.Context, options Options) int {
	logger := options.Logger
	clock := options.Clock
	options.Readiness.SetReady(false)
	if options.DrainStarted != nil {
		options.DrainStarted()
	}
	if options.Listener != nil {
		if err := options.Listener.Close(); err != nil {
			logger.Warn("closing the listener", "error", err)
		}
	}
	deadline := clock.Now().Add(options.DrainDeadline)
	if options.Registry != nil {
		logger.Info("draining sessions", "sessions", options.Registry.Len(), "deadline", deadline)
		options.Registry.DrainAll(deadline)
	}

	exitCode := ExitNormal
	switch waitForSessions(options) {
	case waitInterrupted:
		logger.Warn("second signal: exiting without finishing the drain")
		return ExitInterrupted
	case waitTimedOut:
		logger.Error("sessions still open after the drain deadline and grace period",
			"sessions", options.Registry.Len())
		exitCode = ExitInternalError
	}

	for _, component := range options.Components {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(0, deadline.Sub(clock.Now())))
		stopped := make(chan error, 1)
		go func() { stopped <- component.Stop(stopCtx) }()
		select {
		case err := <-stopped:
			cancel()
			if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				logger.Error("stopping component", "component", component.Name, "error", err)
				exitCode = ExitInternalError
			}
		case <-options.Signals:
			cancel()
			logger.Warn("second signal: exiting without finishing the drain", "component", component.Name)
			return ExitInterrupted
		}
	}
	logger.Info("stopped", "exit_code", exitCode)
	return exitCode
}

type waitResult int

const (
	waitClosed waitResult = iota
	waitInterrupted
	waitTimedOut
)

// waitForSessions waits until connections still in startup have been handed
// over or closed and every session has closed, up to the drain deadline
// plus the close grace period.
func waitForSessions(options Options) waitResult {
	if options.Registry == nil {
		return waitClosed
	}
	startupsDone := make(chan struct{})
	go func() {
		if options.Listener != nil {
			options.Listener.WaitStarting()
		}
		close(startupsDone)
	}()
	limit := options.Clock.NewTimer(options.DrainDeadline + options.SessionCloseGrace)
	defer limit.Stop()
	select {
	case <-startupsDone:
	case <-options.Signals:
		return waitInterrupted
	case <-limit.C():
		return waitTimedOut
	}
	// A startup that finished after DrainAll registered a session that Add
	// drained at once, so waiting for an empty registry now covers it.
	select {
	case <-options.Registry.emptiedOrNow():
		return waitClosed
	case <-options.Signals:
		return waitInterrupted
	case <-limit.C():
		return waitTimedOut
	}
}
