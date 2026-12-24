package recheck

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/testutil"
)

var testBudgetConfig = BudgetConfig{
	Fraction: 0.01, Window: 10 * time.Second, TimeoutFactor: 4,
	MinTimeout: 10 * time.Millisecond, MaxTimeout: 5 * time.Second,
}

func newTestBudget() (*TimeBudget, *testutil.ManualClock) {
	clock := testutil.NewManualClock(time.Unix(1_700_000_000, 0))
	return NewTimeBudget(testBudgetConfig, clock, BudgetMetrics{}), clock
}

// Under random interleavings, where each recheck charge follows a successful
// TryAcquire and Timeout and is at most the timeout, recheck spending stays
// within Fraction of the observed time plus one maximum timeout, and nothing
// is admitted while the balance is negative.
func TestBudgetSpendingStaysWithinTheFraction(t *testing.T) {
	for seed := range uint64(50) {
		random := rand.New(rand.NewPCG(seed, 1))
		budget, clock := newTestBudget()
		var observed, recheckSpent time.Duration
		for range 5_000 {
			switch random.IntN(3) {
			case 0:
				d := time.Duration(random.IntN(50_000)) * time.Microsecond
				budget.ObservePrimary(d)
				observed += d
			case 1:
				clock.Advance(time.Duration(random.IntN(500)) * time.Millisecond)
			default:
				p0 := time.Duration(random.IntN(20_000)) * time.Microsecond
				isNegative := budget.Available() < 0
				if !budget.TryAcquire(p0) {
					continue
				}
				if isNegative {
					t.Fatalf("seed %d: admitted with a negative balance", seed)
				}
				timeout, isAdmitted := budget.Timeout(p0)
				if !isAdmitted {
					continue
				}
				actual := time.Duration(random.Int64N(int64(timeout) + 1))
				budget.Charge(actual)
				recheckSpent += actual
			}
		}
		limit := time.Duration(testBudgetConfig.Fraction*float64(observed)) + testBudgetConfig.MaxTimeout
		if recheckSpent > limit {
			t.Fatalf("seed %d: rechecks spent %v of %v observed, over the limit %v", seed, recheckSpent, observed, limit)
		}
	}
}

func TestBudgetRefusesWhileInDebt(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(time.Second)   // earns 10 ms
	budget.Charge(30 * time.Millisecond) // a read that took longer than its balance
	if got := budget.Available(); got != -20*time.Millisecond {
		t.Fatalf("balance %v, want -20ms", got)
	}
	if budget.TryAcquire(0) {
		t.Error("admitted a zero estimate while in debt")
	}
	budget.ObservePrimary(3 * time.Second) // earns 30 ms
	if !budget.TryAcquire(10 * time.Millisecond) {
		t.Errorf("refused 10ms with balance %v", budget.Available())
	}
}

func TestBudgetTimeout(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(100 * time.Second) // earns 1 s
	for _, test := range []struct {
		p0, want time.Duration
	}{
		{time.Millisecond, 10 * time.Millisecond},      // 4 ms raised to the floor
		{20 * time.Millisecond, 80 * time.Millisecond}, // 4 × P0
		{300 * time.Millisecond, time.Second},          // capped at the balance
		{0, 10 * time.Millisecond},                     // never 0, which Postgres reads as no timeout
	} {
		timeout, isAdmitted := budget.Timeout(test.p0)
		if !isAdmitted || timeout != test.want {
			t.Errorf("Timeout(%v) = %v, %v, want %v, true", test.p0, timeout, isAdmitted, test.want)
		}
	}

	budget.Charge(time.Second - 5*time.Millisecond) // 5 ms left, under the floor
	if timeout, isAdmitted := budget.Timeout(time.Millisecond); isAdmitted {
		t.Errorf("admitted with 5ms left, timeout %v", timeout)
	}
}

func TestBudgetTimeoutCappedAtTheShadowTimeout(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(time.Hour) // earns 36 s
	if timeout, _ := budget.Timeout(10 * time.Second); timeout != testBudgetConfig.MaxTimeout {
		t.Errorf("timeout %v, want %v", timeout, testBudgetConfig.MaxTimeout)
	}
}

// The balance holds at most one window of earnings: an idle stretch longer
// than the window leaves nothing saved up.
func TestBudgetHoldsOneWindow(t *testing.T) {
	budget, clock := newTestBudget()
	budget.ObservePrimary(100 * time.Second) // earns 1 s
	if got := budget.Available(); got != time.Second {
		t.Fatalf("balance %v, want 1s", got)
	}
	clock.Advance(testBudgetConfig.Window)
	if got := budget.Available(); got != 0 {
		t.Fatalf("balance %v after a window with no client time, want 0", got)
	}
	for range 20 {
		budget.ObservePrimary(10 * time.Second) // earns 100 ms a second
		budget.Available()                      // a fold, as Run does every earningSlot
		clock.Advance(time.Second)
	}
	if got := budget.Available(); got > time.Second {
		t.Errorf("balance %v, more than one window's earnings (1s)", got)
	}
}

// Run folds on its own, so client time is dated when it's observed even if
// nothing consults the budget for longer than the window.
func TestBudgetRunFoldsEarningsAsTheyArrive(t *testing.T) {
	budget, clock := newTestBudget()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { budget.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	for range 200 { // 20 s in earningSlot steps, earning 100 ms a second
		budget.ObservePrimary(time.Second)
		waitForTimer(t, clock)
		clock.Advance(earningSlot)
	}
	waitForTimer(t, clock)
	if got := budget.Available(); got > time.Second+10*time.Millisecond {
		t.Errorf("balance %v after 20 s of steady load, want at most one window's earnings (1s)", got)
	}
}

// waitForTimer waits until Run has armed its next timer, so Advance fires it.
func waitForTimer(t *testing.T, clock *testutil.ManualClock) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for clock.ActiveTimers() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Run never armed a timer")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestBudgetTotals(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(2 * time.Second)
	budget.ObservePrimary(time.Second)
	budget.Charge(4 * time.Millisecond)
	budget.Charge(-time.Millisecond)
	client, rechecks := budget.Totals()
	if client != 3*time.Second || rechecks != 4*time.Millisecond {
		t.Errorf("totals %v and %v, want 3s and 4ms", client, rechecks)
	}
}
