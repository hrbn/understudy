package results

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
	testclock "github.com/hrbn/understudy/internal/testutil"
)

var start = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func newTestStore(config Config) (*Store, *testclock.ManualClock, *telemetry.Metrics) {
	clock := testclock.NewManualClock(start)
	metrics := telemetry.NewMetrics()
	if config.ExamplesPerClass == 0 {
		config.ExamplesPerClass = 3
	}
	if config.MaxExampleBytes == 0 {
		config.MaxExampleBytes = 1 << 20
	}
	return NewStore(config, clock, metrics), clock, metrics
}

// TestAccountingIdentityUnderConcurrentWriters has sessions, classifier
// workers and shadow workers write at once. Each statement is seen once and
// gets one final outcome, so shadowed + skipped + dropped = seen run-wide.
func TestAccountingIdentityUnderConcurrentWriters(t *testing.T) {
	store, _, _ := newTestStore(Config{})
	outcomes := []struct {
		kind   outcome.Kind
		result outcome.Outcome
		reason outcome.Reason
	}{
		{outcome.Eligible, outcome.Shadowed, 0},
		{outcome.NotEligible, outcome.Skipped, outcome.NotSelect},
		{outcome.Unknown, outcome.Dropped, outcome.ClassifierBacklog},
		{outcome.Eligible, outcome.Dropped, outcome.QueueFull},
		{outcome.Eligible, outcome.Skipped, outcome.AfterWrite},
	}
	const writers, statementsEach = 16, 2000
	var group sync.WaitGroup
	for writer := range writers {
		group.Go(func() {
			for i := range statementsEach {
				store.Seen()
				chosen := outcomes[(writer+i)%len(outcomes)]
				shape := fmt.Sprintf("%016x", i%7)
				if chosen.kind == outcome.Unknown {
					shape = ""
				}
				store.Outcome(shape, chosen.kind, chosen.result, chosen.reason)
			}
		})
	}
	group.Wait()
	summary := store.Summary()
	if summary.Total.Seen != writers*statementsEach {
		t.Fatalf("seen = %d, want %d", summary.Total.Seen, writers*statementsEach)
	}
	if summary.Total.Decided() != summary.Total.Seen {
		t.Fatalf("shadowed %d + skipped %d + dropped %d != seen %d", summary.Total.Shadowed,
			summary.Total.SkippedTotal(), summary.Total.DroppedTotal(), summary.Total.Seen)
	}
	var shapeTotal int64
	for _, shape := range summary.Shapes {
		shapeTotal += shape.Counts.Decided()
		if shape.Counts.Seen != shape.Counts.Decided() {
			t.Fatalf("shape %s: seen %d != decided %d", shape.Fingerprint, shape.Counts.Seen, shape.Counts.Decided())
		}
	}
	if shapeTotal != summary.Total.Seen {
		t.Fatalf("per-shape outcomes add up to %d, want %d", shapeTotal, summary.Total.Seen)
	}
}

func TestEmptyShapeCountsUnderUnknown(t *testing.T) {
	store, _, _ := newTestStore(Config{})
	store.Seen()
	store.Outcome("", outcome.Unknown, outcome.Dropped, outcome.ClassifierBacklog)
	summary := store.Summary()
	if len(summary.Shapes) != 1 || summary.Shapes[0].Fingerprint != UnknownShape {
		t.Fatalf("shapes = %+v, want only %q", summary.Shapes, UnknownShape)
	}
	if got := summary.Shapes[0].Counts.ByKind[outcome.Unknown]; got != 1 {
		t.Fatalf("unknown-kind count = %d, want 1", got)
	}
}

func TestOutcomeIncrementsStatementsTotalAndClassDoesNot(t *testing.T) {
	store, _, metrics := newTestStore(Config{})
	store.Seen()
	store.Seen()
	if got := testutil.ToFloat64(metrics.StatementsSeen); got != 2 {
		t.Fatalf("statements_seen_total = %v, want 2", got)
	}
	store.Outcome("ab", outcome.NotEligible, outcome.Skipped, outcome.NotSelect)
	store.Outcome("ab", outcome.Eligible, outcome.Shadowed, 0)
	store.Class("ab", outcome.Match, nil)
	if got := testutil.ToFloat64(metrics.Statements.WithLabelValues("skipped", "not_select")); got != 1 {
		t.Fatalf("statements_total{skipped,not_select} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.Statements.WithLabelValues("shadowed", "")); got != 1 {
		t.Fatalf("statements_total{shadowed} = %v, want 1", got)
	}
	if got := testutil.CollectAndCount(metrics.Statements); got != 2 {
		t.Fatalf("statements_total has %d series, want 2", got)
	}
	if got := testutil.CollectAndCount(metrics.Comparisons) + testutil.CollectAndCount(metrics.Rechecks); got != 0 {
		t.Fatalf("Class incremented %d comparison or recheck series, want 0", got)
	}
}

func TestShapesPastTheLimitCountUnderOther(t *testing.T) {
	store, _, _ := newTestStore(Config{MaxShapes: 3})
	for i := range 10 {
		store.Outcome(fmt.Sprintf("%016x", i), outcome.Eligible, outcome.Shadowed, 0)
	}
	summary := store.Summary()
	if len(summary.Shapes) != 4 {
		t.Fatalf("store holds %d shapes, want 3 plus %q", len(summary.Shapes), OtherShape)
	}
	for _, shape := range summary.Shapes {
		if shape.Fingerprint == OtherShape && shape.Counts.Shadowed != 7 {
			t.Fatalf("%q holds %d statements, want 7", OtherShape, shape.Counts.Shadowed)
		}
	}
}

func TestExamplesAreBoundedPerClassAndInBytes(t *testing.T) {
	store, _, _ := newTestStore(Config{ExamplesPerClass: 2, MaxExampleBytes: 10})
	rows := [][][]byte{{[]byte("12345")}}
	example := &model.Example{Primary: model.Result{Rows: rows}, Shadow: model.Result{Rows: rows}}
	for range 3 {
		store.Class("ab", outcome.Value, example)
	}
	store.Class("cd", outcome.Value, example)
	summary := store.Summary()
	byShape := map[string]Shape{}
	for _, shape := range summary.Shapes {
		byShape[shape.Fingerprint] = shape
	}
	first := byShape["ab"]
	if first.Classes[outcome.Value] != 3 || len(first.Examples[outcome.Value]) != 2 {
		t.Fatalf("shape ab: %d values with %d examples, want 3 with 2", first.Classes[outcome.Value], len(first.Examples[outcome.Value]))
	}
	if first.Examples[outcome.Value][0].IsTruncated || !first.Examples[outcome.Value][1].IsTruncated {
		t.Fatal("the first example should keep its 10 bytes of rows and the second should be truncated")
	}
	if kept := byShape["cd"].Examples[outcome.Value][0]; !kept.IsTruncated || kept.Primary.Rows != nil {
		t.Fatal("an example past the byte bound should keep no rows and be marked truncated")
	}
}

func TestWarmupCountsAreKeptSeparately(t *testing.T) {
	store, clock, _ := newTestStore(Config{WarmupEnds: start.Add(time.Minute)})
	store.Seen()
	store.Outcome("ab", outcome.Eligible, outcome.Shadowed, 0)
	clock.Advance(time.Minute)
	store.Seen()
	store.Outcome("ab", outcome.Eligible, outcome.Shadowed, 0)
	store.Seen()
	store.Outcome("ab", outcome.NotEligible, outcome.Skipped, outcome.NotSelect)
	summary := store.Summary()
	if summary.Warmup.Seen != 1 || summary.Run.Seen != 2 || summary.Total.Seen != 3 {
		t.Fatalf("seen: warm-up %d, run %d, total %d; want 1, 2, 3", summary.Warmup.Seen, summary.Run.Seen, summary.Total.Seen)
	}
	if store.StatementsShadowed() != 2 || store.StatementsSeen() != 3 {
		t.Fatalf("progress: shadowed %d, seen %d; want 2, 3", store.StatementsShadowed(), store.StatementsSeen())
	}
}

func TestRunHealth(t *testing.T) {
	store, _, _ := newTestStore(Config{})
	store.AddWarning("synchronous_standby_names is set")
	store.AddWarning("synchronous_standby_names is set")
	store.SetSubscriptionError(true)
	store.SetSubscriptionError(false)
	summary := store.Summary()
	if len(summary.Warnings) != 1 || !summary.HasSubscriptionError {
		t.Fatalf("warnings %v, subscription error %v; want one warning and a kept error", summary.Warnings, summary.HasSubscriptionError)
	}
}
