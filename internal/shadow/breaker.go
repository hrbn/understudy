package shadow

import "time"

// BreakerConfig holds the breaker.* settings.
type BreakerConfig struct {
	Window        time.Duration
	MinAttempts   int
	FailureRatio  float64
	OpenPeriod    time.Duration
	MaxOpenPeriod time.Duration
	Trials        int
}

// attempt is one shadow attempt in the failure window.
type attempt struct {
	at        time.Time
	isFailure bool
}

// failureWindow holds the attempts of the last breaker.window: jobs a
// worker ran, progress polls, shadow catalog refreshes and reconnects.
type failureWindow struct {
	length   time.Duration
	attempts []attempt
	failures int
}

func (w *failureWindow) add(at time.Time, isFailure bool) {
	w.prune(at)
	w.attempts = append(w.attempts, attempt{at: at, isFailure: isFailure})
	if isFailure {
		w.failures++
	}
}

func (w *failureWindow) prune(now time.Time) {
	cutoff := now.Add(-w.length)
	expired := 0
	for expired < len(w.attempts) && !w.attempts[expired].at.After(cutoff) {
		if w.attempts[expired].isFailure {
			w.failures--
		}
		expired++
	}
	if expired > 0 {
		w.attempts = append(w.attempts[:0], w.attempts[expired:]...)
	}
}

func (w *failureWindow) reset() {
	w.attempts = w.attempts[:0]
	w.failures = 0
}

// isOverLimit reports whether failures exceed the ratio of at least
// minAttempts attempts.
func (w *failureWindow) isOverLimit(now time.Time, minAttempts int, ratio float64) bool {
	w.prune(now)
	return len(w.attempts) >= minAttempts && float64(w.failures) > ratio*float64(len(w.attempts))
}
