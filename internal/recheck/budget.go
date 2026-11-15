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
// Reserve takes a read's whole timeout from the balance before the read
// starts, so rechecks running at once can't spend the same earnings, and
// Settle refunds what the read didn't use. A read that overruns its
// timeout (the cancel takes a moment to land) can leave the balance
// negative, and nothing is admitted while it is. The sampler's and the catalog's queries aren't charged here:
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

// Admits reports whether Reserve would admit a read estimated to take
// estimate: the balance covers both estimate and MinTimeout. The scheduler
// asks before it takes a candidate out of line, so a candidate the budget
// can't pay for yet keeps waiting.
func (b *TimeBudget) Admits(estimate time.Duration) bool {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	return b.admitsLocked(estimate)
}

func (b *TimeBudget) admitsLocked(estimate time.Duration) bool {
	return b.balance >= float64(max(estimate, b.config.MinTimeout, 0))
}

// Reserve admits a confirming read whose P0 took p0Duration and takes its
// statement_timeout from the balance. The timeout is TimeoutFactor times
// p0Duration, raised to MinTimeout and capped at MaxTimeout and at the
// balance. It returns false, reserving nothing, when Admits would.
func (b *TimeBudget) Reserve(p0Duration time.Duration) (timeout time.Duration, isAdmitted bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	if !b.admitsLocked(p0Duration) {
		return 0, false
	}
	timeout = min(time.Duration(b.config.TimeoutFactor)*p0Duration, b.config.MaxTimeout)
	timeout = max(timeout, b.config.MinTimeout)
	timeout = min(timeout, time.Duration(b.balance))
	b.balance -= float64(timeout)
	return timeout, true
}

// ReserveOverdraft takes a confirming reread's statement_timeout from the
// balance even when the balance can't cover it, which can leave it in
// debt. The timeout is the one Reserve gives, without the cap at the
// balance. Only a candidate already admitted rereads, and only when P2
// equalled P0, so debt comes from candidates that are likely real
// mismatches. Nothing new is admitted until earnings repay it.
func (b *TimeBudget) ReserveOverdraft(p0Duration time.Duration) time.Duration {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.foldLocked()
	timeout := min(time.Duration(b.config.TimeoutFactor)*p0Duration, b.config.MaxTimeout)
	timeout = max(timeout, b.config.MinTimeout)
	b.balance -= float64(timeout)
	return timeout
}

// Settle ends a reservation: it returns reserved to the balance and charges
// what the read took.
func (b *TimeBudget) Settle(reserved, actual time.Duration) {
	actual = max(actual, 0)
	b.mutex.Lock()
	b.foldLocked()
	b.balance += float64(max(reserved, 0)) - float64(actual)
	b.mutex.Unlock()
	b.recordSpent(actual)
}

// Available returns the balance, which is negative while the budget is in
// debt.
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

func (b *TimeBudget) recordSpent(d time.Duration) {
	if d <= 0 {
		return
	}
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
