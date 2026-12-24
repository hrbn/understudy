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

// Under random interleavings, with several reads reserved at once and each
// settled with at most its timeout, recheck spending stays within Fraction
// of the observed time, and nothing is admitted while the balance is
// negative.
func TestBudgetSpendingStaysWithinTheFraction(t *testing.T) {
	for seed := range uint64(50) {
		random := rand.New(rand.NewPCG(seed, 1))
		budget, clock := newTestBudget()
		var observed, recheckSpent time.Duration
		var open []time.Duration // timeouts of reads not yet settled
		for range 5_000 {
			switch random.IntN(4) {
			case 0:
				d := time.Duration(random.IntN(50_000)) * time.Microsecond
				budget.ObservePrimary(d)
				observed += d
			case 1:
				clock.Advance(time.Duration(random.IntN(500)) * time.Millisecond)
			case 2:
				p0 := time.Duration(random.IntN(20_000)) * time.Microsecond
				isNegative := budget.Available() < 0
				timeout, isAdmitted := budget.Reserve(p0)
				if !isAdmitted {
					continue
				}
				if isNegative {
					t.Fatalf("seed %d: admitted with a negative balance", seed)
				}
				open = append(open, timeout)
			default:
				if len(open) == 0 {
					continue
				}
				i := random.IntN(len(open))
				timeout := open[i]
				open = append(open[:i], open[i+1:]...)
				actual := time.Duration(random.Int64N(int64(timeout) + 1))
				budget.Settle(timeout, actual)
				recheckSpent += actual
			}
		}
		if limit := time.Duration(testBudgetConfig.Fraction * float64(observed)); recheckSpent > limit {
			t.Fatalf("seed %d: rechecks spent %v of %v observed, over the limit %v", seed, recheckSpent, observed, limit)
		}
	}
}

// Two rechecks that start together can't both be admitted on the same
// earnings: the first one's timeout is reserved before the second asks.
func TestBudgetReservationsDontShareEarnings(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(time.Second) // earns 10 ms
	first, isAdmitted := budget.Reserve(time.Millisecond)
	if !isAdmitted || first != 10*time.Millisecond {
		t.Fatalf("first Reserve = %v, %v, want 10ms, true", first, isAdmitted)
	}
	if timeout, isAdmitted := budget.Reserve(time.Millisecond); isAdmitted {
		t.Fatalf("second Reserve admitted with timeout %v while the first held the whole balance", timeout)
	}
	budget.Settle(first, 2*time.Millisecond) // the read took 2 ms; 8 ms comes back
	if got := budget.Available(); got != 8*time.Millisecond {
		t.Fatalf("balance %v after settling, want 8ms", got)
	}
	if _, isAdmitted := budget.Reserve(time.Millisecond); isAdmitted {
		t.Error("admitted with 8ms left, under the 10ms minimum timeout")
	}
}

func TestBudgetRefusesWhileInDebt(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(time.Second) // earns 10 ms
	timeout, _ := budget.Reserve(0)
	budget.Settle(timeout, 30*time.Millisecond) // a read that overran its timeout
	if got := budget.Available(); got != -20*time.Millisecond {
		t.Fatalf("balance %v, want -20ms", got)
	}
	if budget.Admits(0) {
		t.Error("admitted a zero estimate while in debt")
	}
	budget.ObservePrimary(3 * time.Second) // earns 30 ms
	if !budget.Admits(10 * time.Millisecond) {
		t.Errorf("refused 10ms with balance %v", budget.Available())
	}
}

// A confirming reread of an admitted candidate reserves even with nothing
// left, so the new candidates that spent the balance can't refuse it. The
// debt then holds new candidates back until earnings repay it.
func TestBudgetOverdraftReservesWithoutABalance(t *testing.T) {
	budget, _ := newTestBudget()
	timeout := budget.ReserveOverdraft(time.Millisecond)
	if timeout != 10*time.Millisecond {
		t.Fatalf("timeout %v, want the 10ms minimum", timeout)
	}
	if got := budget.Available(); got != -10*time.Millisecond {
		t.Fatalf("balance %v during the reread, want -10ms", got)
	}
	budget.Settle(timeout, 2*time.Millisecond)
	if got := budget.Available(); got != -2*time.Millisecond {
		t.Fatalf("balance %v after the reread, want -2ms", got)
	}
	if budget.Admits(0) {
		t.Error("admitted a new candidate while the reread's debt is unpaid")
	}
	budget.ObservePrimary(1200 * time.Millisecond) // earns 12 ms
	if !budget.Admits(time.Millisecond) {
		t.Errorf("refused a new candidate with balance %v", budget.Available())
	}
}

// Admits applies the minimum timeout, so a fast query waits until the
// balance covers it instead of being taken out of line and refused.
func TestBudgetAdmitsNeedsTheMinimumTimeout(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(200 * time.Millisecond) // earns 2 ms
	if budget.Admits(time.Millisecond) {
		t.Error("admitted a 1 ms P0 with 2 ms, under the 10 ms minimum timeout")
	}
	budget.ObservePrimary(800 * time.Millisecond) // 10 ms in all
	if !budget.Admits(time.Millisecond) {
		t.Errorf("refused a 1 ms P0 with balance %v", budget.Available())
	}
}

func TestBudgetTimeout(t *testing.T) {
	for _, test := range []struct {
		p0, want time.Duration
	}{
		{time.Millisecond, 10 * time.Millisecond},      // 4 ms raised to the floor
		{20 * time.Millisecond, 80 * time.Millisecond}, // 4 × P0
		{300 * time.Millisecond, time.Second},          // capped at the balance
		{0, 10 * time.Millisecond},                     // never 0, which Postgres reads as no timeout
	} {
		budget, _ := newTestBudget()
		budget.ObservePrimary(100 * time.Second) // earns 1 s
		timeout, isAdmitted := budget.Reserve(test.p0)
		if !isAdmitted || timeout != test.want {
			t.Errorf("Reserve(%v) = %v, %v, want %v, true", test.p0, timeout, isAdmitted, test.want)
		}
	}
}

func TestBudgetTimeoutCappedAtTheShadowTimeout(t *testing.T) {
	budget, _ := newTestBudget()
	budget.ObservePrimary(time.Hour) // earns 36 s
	if timeout, _ := budget.Reserve(10 * time.Second); timeout != testBudgetConfig.MaxTimeout {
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
	budget.Settle(0, 4*time.Millisecond)
	budget.Settle(0, -time.Millisecond)
	client, rechecks := budget.Totals()
	if client != 3*time.Second || rechecks != 4*time.Millisecond {
		t.Errorf("totals %v and %v, want 3s and 4ms", client, rechecks)
	}
}
