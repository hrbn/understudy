package compare

import (
	"testing"

	"github.com/hrbn/understudy/internal/model"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		code model.SQLSTATE
		want Category
	}{
		{"", Infrastructure},
		{"08006", Infrastructure},
		{"53300", Infrastructure},
		{"57P01", Infrastructure},
		{"58030", Infrastructure},
		{"57014", TimeoutOrLock},
		{"55P03", TimeoutOrLock},
		{"40P01", TimeoutOrLock},
		{"40001", TimeoutOrLock},
		{"42501", Configuration},
		{"42P01", QueryError},
		{"42883", QueryError},
		{"42804", QueryError},
		{"25006", ReadOnlyViolation},
		{"22012", QueryError},
		{"23505", QueryError},
		{"57000", QueryError},
	}
	for _, tc := range cases {
		if got := Classify(tc.code); got != tc.want {
			t.Errorf("Classify(%q) = %s, want %s", tc.code, got, tc.want)
		}
	}
}
