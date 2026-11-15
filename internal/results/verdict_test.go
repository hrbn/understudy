package results

import (
	"maps"
	"slices"
	"testing"

	"github.com/hrbn/understudy/internal/outcome"
)

var testVerdictConfig = VerdictConfig{MinSamplesPerShape: 20, MinCoverage: 0.8, MaxUnverifiedFraction: 0.1}

// shapeWith returns a steady-state shape with reads eligible statements,
// shadowed of them shadowed, and the given classes.
func shapeWith(fingerprint string, reads, shadowed int64, classes map[outcome.Class]int64) Shape {
	counts := newCounts()
	counts.ByKind[outcome.Eligible] = reads
	counts.Shadowed = shadowed
	if classes == nil {
		classes = map[outcome.Class]int64{}
	}
	return Shape{
		Fingerprint: fingerprint, Counts: counts, Warmup: newCounts(),
		Classes: classes, WarmupClasses: map[outcome.Class]int64{},
	}
}

func TestVerdictPassesACoveredRunWithoutFailures(t *testing.T) {
	verdict := Compute(Summary{Shapes: []Shape{
		shapeWith("a", 1000, 1000, map[outcome.Class]int64{outcome.Match: 990, outcome.NotReproduced: 10}),
	}}, testVerdictConfig)
	if verdict.Result != Pass || len(verdict.Reasons) != 0 {
		t.Fatalf("verdict %v %v, want pass", verdict.Result, verdict.Reasons)
	}
	if verdict.Coverage != 1 || verdict.Candidates != 10 || verdict.UnverifiedFraction != 0 {
		t.Fatalf("coverage %v, candidates %d, unverified %v", verdict.Coverage, verdict.Candidates, verdict.UnverifiedFraction)
	}
}

func TestVerdictFailsOnAFailingClass(t *testing.T) {
	for _, test := range []struct {
		class  outcome.Class
		reason VerdictReason
	}{
		{outcome.Value, ConfirmedMismatch},
		{outcome.RowCount, ConfirmedMismatch},
		{outcome.Error, ConfirmedMismatch},
		{outcome.ColumnShape, ColumnShapeChange},
	} {
		verdict := Compute(Summary{Shapes: []Shape{
			shapeWith("b", 10, 10, map[outcome.Class]int64{test.class: 1}),
			shapeWith("a", 1000, 1000, nil),
		}}, testVerdictConfig)
		if verdict.Result != Fail || !slices.Equal(verdict.Reasons, []VerdictReason{test.reason}) {
			t.Errorf("%s: verdict %v %v, want fail for %s", test.class, verdict.Result, verdict.Reasons, test.reason)
		}
		if !slices.Equal(verdict.FailingShapes, []string{"b"}) {
			t.Errorf("%s: failing shapes %v, want [b]", test.class, verdict.FailingShapes)
		}
	}
}

func TestVerdictIgnoresWarnings(t *testing.T) {
	verdict := Compute(Summary{Shapes: []Shape{
		shapeWith("a", 100, 100, map[outcome.Class]int64{outcome.Representation: 100, outcome.UnverifiedShapeFailing: 0}),
	}}, testVerdictConfig)
	if verdict.Result != Pass {
		t.Fatalf("verdict %v %v; a representation difference only warns", verdict.Result, verdict.Reasons)
	}
}

func TestVerdictCoverageThreshold(t *testing.T) {
	// 80 covered reads and 20 in a shape with 19 shadowed executions: 80%.
	atThreshold := Summary{Shapes: []Shape{shapeWith("covered", 80, 80, nil), shapeWith("thin", 20, 19, nil)}}
	if verdict := Compute(atThreshold, testVerdictConfig); verdict.Result != Pass || verdict.Coverage != 0.8 {
		t.Fatalf("at 80%% coverage: verdict %v, coverage %v, want pass", verdict.Result, verdict.Coverage)
	}
	below := Summary{Shapes: []Shape{shapeWith("covered", 79, 79, nil), shapeWith("thin", 21, 19, nil)}}
	if verdict := Compute(below, testVerdictConfig); verdict.Result != NotEnoughEvidence ||
		!slices.Equal(verdict.Reasons, []VerdictReason{LowCoverage}) {
		t.Fatalf("at 79%% coverage: verdict %v %v, want not enough evidence for low coverage", verdict.Result, verdict.Reasons)
	}
}

func TestVerdictCountsUnknownKindAsUncovered(t *testing.T) {
	unknown := shapeWith(UnknownShape, 0, 0, nil)
	unknown.Counts.ByKind[outcome.Unknown] = 30
	summary := Summary{Shapes: []Shape{shapeWith("a", 70, 70, nil), unknown}}
	verdict := Compute(summary, testVerdictConfig)
	if verdict.EligibleReads != 100 || verdict.Coverage != 0.7 || verdict.Result != NotEnoughEvidence {
		t.Fatalf("eligible %d, coverage %v, verdict %v; dropped records must count as uncovered",
			verdict.EligibleReads, verdict.Coverage, verdict.Result)
	}
}

// A real shape can carry unknown-kind statements too: one from another
// database, or seen before the catalog loaded, keeps its fingerprint. They
// stay uncovered even when the shape has enough shadowed executions.
func TestVerdictCountsUnknownKindInACoveredShapeAsUncovered(t *testing.T) {
	shape := shapeWith("a", 20, 20, nil)
	shape.Counts.ByKind[outcome.Unknown] = 80
	verdict := Compute(Summary{Shapes: []Shape{shape}}, testVerdictConfig)
	if verdict.EligibleReads != 100 || verdict.CoveredReads != 20 || verdict.Result != NotEnoughEvidence {
		t.Fatalf("eligible %d, covered %d, verdict %v; want 100, 20 and not enough evidence",
			verdict.EligibleReads, verdict.CoveredReads, verdict.Result)
	}
}

func TestVerdictNeverCoversTheOtherShape(t *testing.T) {
	summary := Summary{Shapes: []Shape{shapeWith(OtherShape, 100, 100, nil)}}
	if verdict := Compute(summary, testVerdictConfig); verdict.Coverage != 0 || verdict.Result != NotEnoughEvidence {
		t.Fatalf("coverage %v, verdict %v; the other shape holds many shapes", verdict.Coverage, verdict.Result)
	}
}

func TestVerdictIgnoresWritesInCoverage(t *testing.T) {
	shape := shapeWith("a", 70, 70, nil)
	writes := shapeWith("w", 0, 0, nil)
	writes.Counts.ByKind[outcome.NotEligible] = 30_000
	if verdict := Compute(Summary{Shapes: []Shape{shape, writes}}, testVerdictConfig); verdict.Coverage != 1 {
		t.Fatalf("coverage %v; writes aren't in the denominator", verdict.Coverage)
	}
}

func TestVerdictWithNoReadsHasNoCoverage(t *testing.T) {
	if verdict := Compute(Summary{}, testVerdictConfig); verdict.Result != NotEnoughEvidence ||
		!slices.Equal(verdict.Reasons, []VerdictReason{LowCoverage}) {
		t.Fatalf("verdict %v %v, want not enough evidence for low coverage", verdict.Result, verdict.Reasons)
	}
}

func TestVerdictUnverifiedThreshold(t *testing.T) {
	// 100 candidates; the three unverified classes count, shape-failing
	// endings don't.
	atThreshold := map[outcome.Class]int64{
		outcome.NotReproduced: 85, outcome.Unresolved: 4, outcome.UnverifiedBudget: 3, outcome.UnverifiedChurning: 3,
		outcome.UnverifiedShapeFailing: 5, outcome.Match: 1000,
	}
	verdict := Compute(Summary{Shapes: []Shape{shapeWith("a", 1000, 1000, atThreshold)}}, testVerdictConfig)
	if verdict.Result != Pass || verdict.Candidates != 100 || verdict.UnverifiedFraction != 0.1 {
		t.Fatalf("verdict %v, candidates %d, unverified %v, want pass at 10%%",
			verdict.Result, verdict.Candidates, verdict.UnverifiedFraction)
	}
	above := maps.Clone(atThreshold)
	above[outcome.UnverifiedChurning] = 4
	verdict = Compute(Summary{Shapes: []Shape{shapeWith("a", 1000, 1000, above)}}, testVerdictConfig)
	if verdict.Result != NotEnoughEvidence || !slices.Equal(verdict.Reasons, []VerdictReason{TooManyUnverified}) {
		t.Fatalf("at 11 of 101: verdict %v %v, want not enough evidence for too many unverified", verdict.Result, verdict.Reasons)
	}
}

func TestVerdictSubscriptionErrorIsNotEnoughEvidence(t *testing.T) {
	summary := Summary{Shapes: []Shape{shapeWith("a", 100, 100, nil)}, HasSubscriptionError: true}
	if verdict := Compute(summary, testVerdictConfig); verdict.Result != NotEnoughEvidence ||
		!slices.Equal(verdict.Reasons, []VerdictReason{SubscriptionError}) {
		t.Fatalf("verdict %v %v, want not enough evidence for the subscription error", verdict.Result, verdict.Reasons)
	}
}

func TestVerdictIgnoresTheWarmup(t *testing.T) {
	shape := shapeWith("a", 100, 100, nil)
	shape.WarmupClasses[outcome.Value] = 1
	shape.Warmup.ByKind[outcome.Unknown] = 1000
	if verdict := Compute(Summary{Shapes: []Shape{shape}}, testVerdictConfig); verdict.Result != Pass {
		t.Fatalf("verdict %v %v; the warm-up is excluded", verdict.Result, verdict.Reasons)
	}
}
