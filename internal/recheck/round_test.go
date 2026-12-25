package recheck

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/testutil"
)

var start = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

var columns = []model.Column{{Name: "balance", TypeOID: 1700}}

// rows returns a successful result whose digest is identified by version and
// whose row count is rowCount.
func rows(version uint64, rowCount int64) model.Result {
	return model.Result{
		Digest:    model.Digest{RowCount: rowCount, Canonical: model.Hash128{Lo: version}, Columns: columns},
		Duration:  2 * time.Millisecond,
		Completed: start,
	}
}

func failed(code model.SQLSTATE) model.Result {
	return model.Result{SQLSTATE: code, Duration: time.Millisecond, Completed: start}
}

type fixture struct {
	primary *testutil.ScriptedPrimary
	shadow  *testutil.ScriptedShadow
	stamper *testutil.CountingStamper
	budget  *testutil.RecordingBudget
	round   *Round
}

func newFixture(primary []testutil.Reply, shadow []testutil.Reply) *fixture {
	setup := &fixture{
		primary: &testutil.ScriptedPrimary{Replies: primary},
		shadow:  &testutil.ScriptedShadow{Replies: shadow},
		stamper: &testutil.CountingStamper{},
		budget:  &testutil.RecordingBudget{Rounds: -1, MinTimeout: 10 * time.Millisecond},
	}
	setup.round = &Round{
		Primary:   setup.primary,
		Shadow:    setup.shadow,
		Stamper:   setup.stamper,
		Budget:    setup.budget,
		Clock:     testutil.NewManualClock(start),
		MaxRounds: 3,
	}
	return setup
}

func candidate(p0, s model.Result) model.Candidate {
	return model.Candidate{Query: model.Query{SQL: "SELECT balance FROM accounts WHERE id = $1"}, P0: p0, S: s, Stamp: 50}
}

func reply(result model.Result) testutil.Reply { return testutil.Reply{Result: result} }

func TestConfirmedValue(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.Value || got.Rounds != 1 {
		t.Fatalf("got %s after %d rounds, want value after 1", got.Class, got.Rounds)
	}
	if got.Example == nil || got.Example.Primary.Digest.Canonical.Lo != 1 || got.Example.Shadow.Digest.Canonical.Lo != 2 {
		t.Fatal("a confirmed mismatch must keep the reread and S as its example")
	}
	if len(setup.budget.Charged) != 2 || got.PrimaryTime != 4*time.Millisecond {
		t.Fatalf("charged %v, primary time %v", setup.budget.Charged, got.PrimaryTime)
	}
}

func TestConfirmedRowCount(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 3)), reply(rows(1, 3))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 3), rows(2, 2)), 0)
	if got.Class != outcome.RowCount {
		t.Fatalf("got %s, want row_count", got.Class)
	}
}

func TestConfirmedError(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(failed("22012")), reply(failed("22012"))}, nil)
	got := setup.round.Run(context.Background(), candidate(failed("22012"), rows(2, 1)), 0)
	if got.Class != outcome.Error {
		t.Fatalf("got %s, want error", got.Class)
	}
}

func TestNotReproduced(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(2, 1))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.NotReproduced || got.Example != nil {
		t.Fatalf("got %s, want not_reproduced without an example", got.Class)
	}
}

func TestSecondRoundConfirms(t *testing.T) {
	// P2 differs from both P0 and S, so a second round runs with P2 as the new
	// P0. S′ still differs, and P3 and its reread equal P2.
	setup := newFixture(
		[]testutil.Reply{reply(rows(3, 1)), reply(rows(3, 1)), reply(rows(3, 1))},
		[]testutil.Reply{reply(rows(4, 1))},
	)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.Value || got.Rounds != 2 {
		t.Fatalf("got %s after %d rounds, want value after 2", got.Class, got.Rounds)
	}
	if len(setup.stamper.After) != 1 || !setup.stamper.After[0].Equal(start) {
		t.Fatalf("the second round must stamp after P2 completed, got %v", setup.stamper.After)
	}
	if len(setup.shadow.Stamps) != 1 || setup.shadow.Stamps[0] != 100 {
		t.Fatalf("S′ must wait for the new stamp, got %v", setup.shadow.Stamps)
	}
}

func TestSecondRoundShadowCatchesUp(t *testing.T) {
	setup := newFixture(
		[]testutil.Reply{reply(rows(3, 1))},
		[]testutil.Reply{reply(rows(3, 1))},
	)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.NotReproduced || got.Rounds != 1 {
		t.Fatalf("got %s after %d rounds, want not_reproduced", got.Class, got.Rounds)
	}
	if len(setup.primary.Timeouts) != 1 {
		t.Fatal("no P3 should run when S′ already equals P2")
	}
}

func TestMaxRoundsUnresolved(t *testing.T) {
	setup := newFixture(
		[]testutil.Reply{reply(rows(3, 1)), reply(rows(5, 1)), reply(rows(7, 1))},
		[]testutil.Reply{reply(rows(4, 1)), reply(rows(6, 1))},
	)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.Unresolved || got.Rounds != 3 || !got.IsDataStillChanging {
		t.Fatalf("got %s after %d rounds (data still changing %v), want unresolved after 3 with the data still changing",
			got.Class, got.Rounds, got.IsDataStillChanging)
	}
	if len(setup.shadow.Stamps) != 2 {
		t.Fatalf("expected 2 shadow rechecks, got %d", len(setup.shadow.Stamps))
	}
}

func TestPrimaryFailuresEndUnresolved(t *testing.T) {
	cases := map[string]testutil.Reply{
		"connection error":  {Err: errors.New("connection reset")},
		"statement timeout": reply(failed("57014")),
		"admin shutdown":    reply(failed("57P01")),
	}
	for name, primaryReply := range cases {
		t.Run(name, func(t *testing.T) {
			setup := newFixture([]testutil.Reply{primaryReply}, nil)
			got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
			if got.Class != outcome.Unresolved || got.IsDataStillChanging {
				t.Fatalf("got %s (data still changing %v), want unresolved by the failure", got.Class, got.IsDataStillChanging)
			}
		})
	}
}

func TestInfrastructureFailureInFirstPassIsNeverConfirmed(t *testing.T) {
	cases := map[string]model.Candidate{
		"shadow timeout":    candidate(rows(1, 1), failed("57014")),
		"shadow connection": candidate(rows(1, 1), failed("08006")),
		"primary timeout":   candidate(failed("57014"), rows(1, 1)),
	}
	for name, firstPass := range cases {
		t.Run(name, func(t *testing.T) {
			// P2 equals P0, which would confirm a real difference.
			setup := newFixture([]testutil.Reply{reply(firstPass.P0)}, nil)
			got := setup.round.Run(context.Background(), firstPass, 0)
			if got.Class != outcome.Unresolved || len(setup.budget.Charged) != 0 {
				t.Fatalf("got %s with %d primary reads, want unresolved with none", got.Class, len(setup.budget.Charged))
			}
		})
	}
}

func TestShadowAndStampFailuresEndUnresolved(t *testing.T) {
	t.Run("shadow timeout", func(t *testing.T) {
		setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, []testutil.Reply{reply(failed("57014"))})
		if got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0); got.Class != outcome.Unresolved {
			t.Fatalf("got %s, want unresolved", got.Class)
		}
	})
	t.Run("stamp error", func(t *testing.T) {
		setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, nil)
		setup.stamper.Err = errors.New("primary unreachable")
		if got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0); got.Class != outcome.Unresolved {
			t.Fatalf("got %s, want unresolved", got.Class)
		}
	})
}

func TestBudgetRefusalInLaterRound(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, []testutil.Reply{reply(rows(4, 1))})
	setup.budget.Rounds = 1
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.UnverifiedBudget || got.Rounds != 2 {
		t.Fatalf("got %s after %d rounds, want unverified_budget in round 2", got.Class, got.Rounds)
	}
}

func TestShortPrimaryGetsMinimumTimeout(t *testing.T) {
	fast := rows(1, 1)
	fast.Duration = time.Millisecond
	setup := newFixture([]testutil.Reply{reply(fast), reply(fast)}, nil)
	setup.round.Run(context.Background(), candidate(fast, rows(2, 1)), 0)
	if len(setup.primary.Timeouts) != 2 || setup.primary.Timeouts[0] != 10*time.Millisecond {
		t.Fatalf("a 1 ms P0 must get the 10 ms minimum timeout, got %v", setup.primary.Timeouts)
	}
}

func TestRereadThatMatchesTheShadowIsNotReproduced(t *testing.T) {
	// P2 equals P0 because the primary hadn't yet made visible a commit the
	// shadow had applied; the reread sees it.
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(2, 1))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.NotReproduced || got.Example != nil {
		t.Fatalf("got %s, want not_reproduced", got.Class)
	}
}

func TestRereadThatChangedStartsAnotherRound(t *testing.T) {
	setup := newFixture(
		[]testutil.Reply{reply(rows(1, 1)), reply(rows(3, 1)), reply(rows(3, 1)), reply(rows(3, 1))},
		[]testutil.Reply{reply(rows(4, 1))},
	)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.Value || got.Rounds != 2 {
		t.Fatalf("got %s after %d rounds, want value after 2", got.Class, got.Rounds)
	}
	if len(setup.stamper.After) != 1 || len(setup.shadow.Stamps) != 1 {
		t.Fatalf("stamps %v, shadow reads %v: the changed reread must start a round with S′", setup.stamper.After, setup.shadow.Stamps)
	}
}

func TestRereadWaitsForTheConfirmDelay(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1))}, nil)
	clock := testutil.NewManualClock(start)
	setup.round.Clock, setup.round.ConfirmDelay = clock, 100*time.Millisecond
	finished := make(chan Resolution, 1)
	go func() { finished <- setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)), 0) }()
	deadline := time.Now().Add(5 * time.Second)
	for clock.ActiveTimers() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the round never waited for the reread")
		}
		time.Sleep(time.Millisecond)
	}
	if reads := len(setup.budget.Charged); reads != 1 {
		t.Fatalf("%d primary reads before the delay ended, want 1", reads)
	}
	clock.Advance(100 * time.Millisecond)
	if got := <-finished; got.Class != outcome.Value {
		t.Fatalf("got %s, want value", got.Class)
	}
}

func TestStopBeforeTheRereadIsUnresolved(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1))}, nil)
	setup.round.ConfirmDelay = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	setup.round.Clock = testutil.NewManualClock(start)
	got := setup.round.Run(ctx, candidate(rows(1, 1), rows(2, 1)), 0)
	if got.Class != outcome.Unresolved {
		t.Fatalf("got %s, want unresolved", got.Class)
	}
}

// runAdvancingClock runs the round on a manual clock, advancing it past
// each wait as soon as the round starts one, and returns the resolution and
// the waits it saw, in order.
func runAdvancingClock(t *testing.T, setup *fixture, target model.Candidate) (Resolution, []time.Duration) {
	t.Helper()
	clock := testutil.NewManualClock(start)
	setup.round.Clock = clock
	finished := make(chan Resolution, 1)
	go func() { finished <- setup.round.Run(context.Background(), target, 0) }()
	var waits []time.Duration
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case resolution := <-finished:
			return resolution, waits
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the round didn't finish")
		}
		if clock.ActiveTimers() > 0 {
			delay := setup.round.ConfirmDelay
			if len(waits) == 1 {
				delay = setup.round.SecondConfirmDelay
			}
			waits = append(waits, delay)
			clock.Advance(delay)
			continue
		}
		time.Sleep(time.Millisecond)
	}
}

func TestConfirmationNeedsBothRereads(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1)), reply(rows(1, 1))}, nil)
	setup.round.ConfirmDelay, setup.round.SecondConfirmDelay = 100*time.Millisecond, time.Second
	got, waits := runAdvancingClock(t, setup, candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Value {
		t.Fatalf("got %s, want value", got.Class)
	}
	if reads := len(setup.budget.Charged); reads != 3 {
		t.Fatalf("%d primary reads, want P2 and two rereads", reads)
	}
	if len(waits) != 2 || waits[0] != 100*time.Millisecond || waits[1] != time.Second {
		t.Fatalf("waits %v, want 100ms then 1s", waits)
	}
}

// The rereads overdraw the budget: a candidate whose P2 was admitted
// finishes even when new candidates spent the balance while it waited.
func TestRereadsOverdrawTheBudget(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1)), reply(rows(1, 1))}, nil)
	setup.budget.Rounds = 1 // admits P2 and refuses every later Reserve
	setup.round.ConfirmDelay, setup.round.SecondConfirmDelay = 100*time.Millisecond, time.Second
	got, _ := runAdvancingClock(t, setup, candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Value {
		t.Fatalf("got %s (%s), want value", got.Class, got.Reason)
	}
	if setup.budget.Overdrafts != 2 || len(setup.budget.Charged) != 3 {
		t.Fatalf("%d overdrafts and %d charged reads, want 2 and 3", setup.budget.Overdrafts, len(setup.budget.Charged))
	}
}

// The second reread covers a commit the primary made visible more than
// ConfirmDelay after it reached the shadow, as on a primary starved for CPU.
func TestSecondRereadThatSeesTheCommitIsNotReproduced(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1)), reply(rows(2, 1))}, nil)
	setup.round.ConfirmDelay, setup.round.SecondConfirmDelay = 100*time.Millisecond, time.Second
	got, _ := runAdvancingClock(t, setup, candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.NotReproduced || got.Example != nil {
		t.Fatalf("got %s, want not_reproduced", got.Class)
	}
}

func TestSecondRereadThatChangedStartsAnotherRound(t *testing.T) {
	setup := newFixture(
		[]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1)), reply(rows(3, 1)), reply(rows(3, 1)), reply(rows(3, 1)), reply(rows(3, 1))},
		[]testutil.Reply{reply(rows(4, 1))},
	)
	setup.round.ConfirmDelay, setup.round.SecondConfirmDelay = 100*time.Millisecond, time.Second
	got, _ := runAdvancingClock(t, setup, candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Value || got.Rounds != 2 {
		t.Fatalf("got %s after %d rounds, want value after 2", got.Class, got.Rounds)
	}
	if len(setup.shadow.Stamps) != 1 {
		t.Fatalf("shadow reads %v: the changed second reread must start a round with S′", setup.shadow.Stamps)
	}
}

func TestSecondRereadFailureIsUnresolved(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 1)), reply(rows(1, 1)), {Result: model.Result{SQLSTATE: "57014"}}}, nil)
	setup.round.ConfirmDelay, setup.round.SecondConfirmDelay = 100*time.Millisecond, time.Second
	got, _ := runAdvancingClock(t, setup, candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Unresolved || got.Reason != "primary second confirming reread failed with 57014" {
		t.Fatalf("got %s (%q), want unresolved on the second reread", got.Class, got.Reason)
	}
}
