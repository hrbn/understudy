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
	setup := newFixture([]testutil.Reply{reply(rows(1, 1))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Value || got.Rounds != 1 {
		t.Fatalf("got %s after %d rounds, want value after 1", got.Class, got.Rounds)
	}
	if got.Example == nil || got.Example.Primary.Digest.Canonical.Lo != 1 || got.Example.Shadow.Digest.Canonical.Lo != 2 {
		t.Fatal("a confirmed mismatch must keep P2 and S as its example")
	}
	if len(setup.budget.Charged) != 1 || got.PrimaryTime != 2*time.Millisecond {
		t.Fatalf("charged %v, primary time %v", setup.budget.Charged, got.PrimaryTime)
	}
}

func TestConfirmedRowCount(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(1, 3))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 3), rows(2, 2)))
	if got.Class != outcome.RowCount {
		t.Fatalf("got %s, want row_count", got.Class)
	}
}

func TestConfirmedError(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(failed("22012"))}, nil)
	got := setup.round.Run(context.Background(), candidate(failed("22012"), rows(2, 1)))
	if got.Class != outcome.Error {
		t.Fatalf("got %s, want error", got.Class)
	}
}

func TestNotReproduced(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(2, 1))}, nil)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.NotReproduced || got.Example != nil {
		t.Fatalf("got %s, want not_reproduced without an example", got.Class)
	}
}

func TestSecondRoundConfirms(t *testing.T) {
	// P2 differs from both P0 and S, so a second round runs with P2 as the new
	// P0. S′ still differs, and P3 equals P2.
	setup := newFixture(
		[]testutil.Reply{reply(rows(3, 1)), reply(rows(3, 1))},
		[]testutil.Reply{reply(rows(4, 1))},
	)
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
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
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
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
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.Unresolved || got.Rounds != 3 {
		t.Fatalf("got %s after %d rounds, want unresolved after 3", got.Class, got.Rounds)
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
			got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
			if got.Class != outcome.Unresolved {
				t.Fatalf("got %s, want unresolved", got.Class)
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
			got := setup.round.Run(context.Background(), firstPass)
			if got.Class != outcome.Unresolved || len(setup.budget.Charged) != 0 {
				t.Fatalf("got %s with %d primary reads, want unresolved with none", got.Class, len(setup.budget.Charged))
			}
		})
	}
}

func TestShadowAndStampFailuresEndUnresolved(t *testing.T) {
	t.Run("shadow timeout", func(t *testing.T) {
		setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, []testutil.Reply{reply(failed("57014"))})
		if got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1))); got.Class != outcome.Unresolved {
			t.Fatalf("got %s, want unresolved", got.Class)
		}
	})
	t.Run("stamp error", func(t *testing.T) {
		setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, nil)
		setup.stamper.Err = errors.New("primary unreachable")
		if got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1))); got.Class != outcome.Unresolved {
			t.Fatalf("got %s, want unresolved", got.Class)
		}
	})
}

func TestBudgetRefusalInLaterRound(t *testing.T) {
	setup := newFixture([]testutil.Reply{reply(rows(3, 1))}, []testutil.Reply{reply(rows(4, 1))})
	setup.budget.Rounds = 1
	got := setup.round.Run(context.Background(), candidate(rows(1, 1), rows(2, 1)))
	if got.Class != outcome.UnverifiedBudget || got.Rounds != 2 {
		t.Fatalf("got %s after %d rounds, want unverified_budget in round 2", got.Class, got.Rounds)
	}
}

func TestShortPrimaryGetsMinimumTimeout(t *testing.T) {
	fast := rows(1, 1)
	fast.Duration = time.Millisecond
	setup := newFixture([]testutil.Reply{reply(fast)}, nil)
	setup.round.Run(context.Background(), candidate(fast, rows(2, 1)))
	if len(setup.primary.Timeouts) != 1 || setup.primary.Timeouts[0] != 10*time.Millisecond {
		t.Fatalf("a 1 ms P0 must get the 10 ms minimum timeout, got %v", setup.primary.Timeouts)
	}
}

func TestSameResultComparesShapeNotTableIdentity(t *testing.T) {
	primary := rows(1, 1)
	shadow := rows(1, 1)
	shadow.Digest.Columns = []model.Column{{Name: "balance", TypeOID: 1700, TableOID: 99999, AttributeNumber: 7}}
	if !SameResult(primary, shadow) {
		t.Fatal("results that differ only in table OID and attribute number must be equal")
	}
}
