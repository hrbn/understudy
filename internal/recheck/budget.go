package recheck

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hrbn/understudy/internal/model"
)

// BudgetConfig holds the recheck.* budget settings.
type BudgetConfig struct {
	// Fraction of client primary time the proxy may spend on its own
	// primary work.
	Fraction float64
	// Window bounds the balance: it holds at most Fraction times the client
	// primary time observed in the last Window.
	Window time.Duration
	// TimeoutFactor times the P0 duration is a confirming read's timeout.
	TimeoutFactor int
	// MinTimeout is the floor for a confirming read's timeout, and the
	// smallest balance that admits one.
	MinTimeout time.Duration
	// MaxTimeout caps a confirming read's timeout (the shadow's statement
	// timeout).
	MaxTimeout time.Duration
}

// BudgetMetrics are the counters the budget adds to: what it earned and
// what the proxy spent. Either may be nil.
type BudgetMetrics struct {
	Earned prometheus.Counter
	Used   prometheus.Counter
}

// TimeBudget is the token bucket from the design (Budget and scheduling). It
// earns Fraction of every client statement's primary duration, holds at
// most one Window of earnings, and pays for the rechecks' primary reads.
// A read is charged what it took, which can exceed the balance it was
// admitted with, so the balance can go negative, and nothing is admitted
// while it is. The sampler's and the catalog's queries aren't charged here:
// telemetry.Overhead counts them, and the report states them apart.
//
// ObservePrimary is on the hot path: it's one atomic add. Run folds the
// observed time into the balance every earningSlot, so each earning is
// dated to within earningSlot of when it was observed, and the window cap
// holds. A fold also happens whenever the budget is consulted.
type TimeBudget struct {
	config  BudgetConfig
	clock   model.Clock
	metrics BudgetMetrics

	observed atomic.Int64 // client primary time, in nanoseconds, ever observed
	spent    atomic.Int64 // recheck primary time, in nanoseconds, ever charged

	mutex        sync.Mutex
	folded       int64     // observed time already folded into the balance
	balance      float64   // in nanoseconds; may be negative
	earnings     []earning // folded earnings inside the window, oldest first
	windowEarned float64   // the sum of earnings
}

// earningSlot is how close two folds must be to share one entry in the
// window, so the window holds at most Window/earningSlot entries.
const earningSlot = 100 * time.Millisecond

type earning struct {
	at     time.Time
	amount float64
}

// NewTimeBudget returns an empty budget.
func NewTimeBudget(config BudgetConfig, clock model.Clock, metrics BudgetMetrics) *TimeBudget {
	return &TimeBudget{config: config, clock: clock, metrics: metrics}
}

// Run folds observed time into the balance every earningSlot until ctx
// ends.
func (b *TimeBudget) Run(ctx context.Context) {
	for {
		timer := b.clock.NewTimer(earningSlot)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
		b.mutex.Lock()
		b.foldLocked()
		b.mutex.Unlock()
	}
}

// ObservePrimary adds one client statement's primary duration. It
// implements model.PrimaryTimeObserver.
func (b *TimeBudget) ObservePrimary(d time.Duration) {
	if d > 0 {
		b.observed.Add(int64(d))
	}
}

// TryAcquire reports whether the balance covers estimate. It doesn't
// reserve anything: Charge pays for what the read actually took.
func (b *TimeBudget) TryAcquire(estimate time.Duration) bool {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	return b.balance >= 0 && b.balance >= float64(max(estimate, 0))
}

// Timeout returns a confirming read's statement_timeout: TimeoutFactor
// times p0Duration, capped at MaxTimeout and at the balance, and raised to
// MinTimeout when the P0 term is shorter. It returns false when the balance
// is below MinTimeout.
func (b *TimeBudget) Timeout(p0Duration time.Duration) (time.Duration, bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	if b.balance < float64(b.config.MinTimeout) {
		return 0, false
	}
	timeout := min(time.Duration(b.config.TimeoutFactor)*p0Duration, b.config.MaxTimeout)
	timeout = max(timeout, b.config.MinTimeout)
	return min(timeout, time.Duration(b.balance)), true
}

// Charge subtracts what a confirming read took.
func (b *TimeBudget) Charge(actual time.Duration) {
	b.spend(actual)
}

// Available returns the balance, which is negative while the budget is in
// debt. The scheduler reads it to decide when to start the next recheck.
func (b *TimeBudget) Available() time.Duration {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	return time.Duration(b.balance)
}

// Totals returns the client primary time observed and the primary time the
// rechecks spent, since the start, for the report.
func (b *TimeBudget) Totals() (client, rechecks time.Duration) {
	return time.Duration(b.observed.Load()), time.Duration(b.spent.Load())
}

func (b *TimeBudget) spend(d time.Duration) {
	if d <= 0 {
		return
	}
	b.mutex.Lock()
	b.foldLocked()
	b.balance -= float64(d)
	b.mutex.Unlock()
	b.spent.Add(int64(d))
	if b.metrics.Used != nil {
		b.metrics.Used.Add(d.Seconds())
	}
}

// foldLocked moves newly observed client time into the balance and drops
// earnings that have left the window. The balance never exceeds what the
// window earned.
func (b *TimeBudget) foldLocked() {
	now := b.clock.Now()
	total := b.observed.Load()
	if delta := total - b.folded; delta > 0 {
		b.folded = total
		amount := b.config.Fraction * float64(delta)
		if last := len(b.earnings) - 1; last >= 0 && now.Sub(b.earnings[last].at) < earningSlot {
			b.earnings[last].amount += amount
		} else {
			b.earnings = append(b.earnings, earning{at: now, amount: amount})
		}
		b.windowEarned += amount
		b.balance += amount
		if b.metrics.Earned != nil {
			b.metrics.Earned.Add(amount / float64(time.Second))
		}
	}
	expired := 0
	for expired < len(b.earnings) && now.Sub(b.earnings[expired].at) >= b.config.Window {
		b.windowEarned -= b.earnings[expired].amount
		expired++
	}
	b.earnings = b.earnings[expired:]
	if len(b.earnings) == 0 {
		b.windowEarned = 0 // no float drift once the window is empty
	}
	b.balance = min(b.balance, b.windowEarned)
}
