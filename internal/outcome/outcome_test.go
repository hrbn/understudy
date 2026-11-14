package outcome

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReasonsUniqueAndRoundTrip(t *testing.T) {
	seen := map[string]Reason{}
	all := AllReasons()
	if len(all) != len(reasons) {
		t.Fatalf("AllReasons returned %d reasons, table has %d", len(all), len(reasons))
	}
	for _, reason := range all {
		text := reason.String()
		if strings.HasPrefix(text, "invalid") {
			t.Fatalf("reason %d has no name", reason)
		}
		if prev, ok := seen[text]; ok {
			t.Fatalf("reasons %d and %d share the name %q", prev, reason, text)
		}
		seen[text] = reason
		if reason.Outcome() != Skipped && reason.Outcome() != Dropped {
			t.Errorf("reason %s has outcome %s", reason, reason.Outcome())
		}
		roundTrip(t, reason)
	}
}

func TestClassesUniqueAndRoundTrip(t *testing.T) {
	seen := map[string]bool{}
	for _, class := range AllClasses() {
		text := class.String()
		if seen[text] {
			t.Fatalf("duplicate class name %q", text)
		}
		seen[text] = true
		roundTrip(t, class)
	}
	if !Unresolved.Unverified() || !UnverifiedBudget.Unverified() || !UnverifiedChurning.Unverified() {
		t.Error("unresolved, unverified_budget and unverified_churning must count toward the unverified fraction")
	}
	if UnverifiedShapeFailing.Unverified() {
		t.Error("unverified_shape_failing must not count toward the unverified fraction")
	}
}

func TestOutcomesAndKindsRoundTrip(t *testing.T) {
	for _, result := range []Outcome{Shadowed, Skipped, Dropped} {
		roundTrip(t, result)
	}
	for _, kind := range []Kind{Eligible, Unknown, NotEligible} {
		roundTrip(t, kind)
	}
}

func TestUnknownNameRejected(t *testing.T) {
	var reason Reason
	if err := json.Unmarshal([]byte(`"no_such_reason"`), &reason); err == nil {
		t.Fatal("expected an error for an unknown reason name")
	}
	if _, err := json.Marshal(Reason(0)); err == nil {
		t.Fatal("expected an error marshalling the zero reason")
	}
}

type jsonEnum interface {
	comparable
	String() string
}

func roundTrip[T jsonEnum](t *testing.T, value T) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", value, err)
	}
	var got T
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal %s: %v", data, err)
	}
	if got != value {
		t.Fatalf("round trip of %s gave %s", value, got)
	}
}
