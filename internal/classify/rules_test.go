package classify

import (
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/outcome"
)

func analyzeSQL(t *testing.T, snapshot *catalog.Snapshot, sql string, path catalog.SearchPath) analysis {
	t.Helper()
	parsed := parseSQL(sql, false)
	if parsed.isRejected || len(parsed.statements) != 1 {
		t.Fatalf("%q didn't parse to one statement", sql)
	}
	return analyzeStatement(parsed.statements[0].tree, snapshot, path, ruleConfig{
		deniedViews: map[string]bool{}, allowedFunctions: map[string]bool{},
	})
}

func TestRules(t *testing.T) {
	snapshot := loadFixtureCatalog(t)
	public := catalog.ParseSearchPath(`"$user", public`, "app")
	cases := []struct {
		name     string
		sql      string
		path     catalog.SearchPath
		rule     int
		want     outcome.Reason
		canWrite bool
	}{
		{name: "CTE name hides a table", sql: "WITH audit_log AS (SELECT id FROM accounts) SELECT id FROM audit_log", path: public},
		{name: "qualified name ignores the CTE", sql: "WITH audit_log AS (SELECT id FROM accounts) SELECT id FROM public.audit_log", path: public, rule: ruleRelations, want: outcome.RelationNotPublished},
		{name: "CTE scope ends with its SELECT", sql: "SELECT id FROM (WITH audit_log AS (SELECT id FROM accounts) SELECT id FROM audit_log) inner_rows, audit_log", path: public, rule: ruleRelations, want: outcome.RelationNotPublished},
		{name: "search path resolves the name", sql: "SELECT id FROM accounts", path: catalog.ParseSearchPath("audit", "app"), rule: ruleRelations, want: outcome.RelationNotPublished},
		{name: "unknown operator", sql: "SELECT id FROM accounts WHERE id @@@ 1", path: public, rule: ruleFunctions, want: outcome.VolatileFunction, canWrite: true},
		{name: "function in a subquery", sql: "SELECT id FROM accounts WHERE id IN (SELECT touch()::int)", path: public, rule: ruleFunctions, want: outcome.VolatileFunction, canWrite: true},
		{name: "write in a view body counts as volatile", sql: "SELECT archive_entries()", path: public, rule: ruleFunctions, want: outcome.VolatileFunction, canWrite: true},
		{name: "float overload outside the target list", sql: "SELECT id FROM accounts ORDER BY sum(id)", path: public, rule: ruleDeterminism, want: outcome.FloatAggregate},
		{name: "set operation has no output aggregates", sql: "SELECT sum(amount) FROM ledger_entries UNION SELECT 1", path: public, rule: ruleDeterminism, want: outcome.FloatAggregate},
		{name: "star target has no output aggregates", sql: "SELECT *, sum(amount) FROM ledger_entries GROUP BY id", path: public, rule: ruleDeterminism, want: outcome.FloatAggregate},
		{name: "LIMIT in a view", sql: "SELECT id FROM chain_1 LIMIT 1", path: public, rule: ruleLimit, want: outcome.LimitNotUnique},
		{name: "LIMIT with an aliased unique order", sql: "SELECT a.id FROM accounts a ORDER BY a.id DESC LIMIT 3", path: public},
		{name: "LIMIT ordered by an expression", sql: "SELECT id FROM accounts ORDER BY id + 0 LIMIT 3", path: public, rule: ruleLimit, want: outcome.LimitNotUnique},
		{name: "LIMIT on part of a two-column key", sql: "SELECT id FROM ledger_entries ORDER BY account_id LIMIT 3", path: public, rule: ruleLimit, want: outcome.LimitNotUnique},
		{name: "FETCH FIRST", sql: "SELECT id FROM ledger_entries ORDER BY note FETCH FIRST 3 ROWS ONLY", path: public, rule: ruleLimit, want: outcome.LimitNotUnique},
		{name: "one-argument age", sql: "SELECT age(created_at) FROM ledger_entries", path: public, rule: ruleFunctions, want: outcome.DeniedFunction},
		{name: "deny-list applies in any schema", sql: "SELECT public.now()", path: public, rule: ruleFunctions, want: outcome.DeniedFunction, canWrite: true},
		{name: "regclass alone is allowed", sql: "SELECT 'accounts'::regclass::text", path: public},
		{name: "time literal in a cast", sql: "SELECT id FROM ledger_entries WHERE created_at < 'tomorrow'", path: public, rule: ruleFunctions, want: outcome.TimeLiteral},
		{name: "system column through an alias", sql: "SELECT a.xmin FROM accounts a", path: public, rule: ruleRelations, want: outcome.SystemColumn},
		{name: "JSON aggregate syntax", sql: "SELECT JSON_ARRAYAGG(id) FROM accounts", path: public, rule: ruleDeterminism, want: outcome.NondeterministicAggregate},
		{name: "partitioned table published leaf by leaf", sql: "SELECT id FROM events", path: public},
		{name: "ONLY skips the unpublished child", sql: "SELECT id FROM ONLY orders", path: public},
		{name: "inheritance includes the unpublished child", sql: "SELECT id FROM orders", path: public, rule: ruleRelations, want: outcome.RelationNotPublished},
		{name: "plain VALUES", sql: "VALUES (1), (2)", path: public},
		{name: "TABLE", sql: "TABLE accounts", path: public},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			analyzed := analyzeSQL(t, snapshot, test.sql, test.path)
			if analyzed.kind != outcome.Eligible {
				t.Fatalf("kind = %v, reasons = %v", analyzed.kind, analyzed.reasons)
			}
			for rule := ruleFunctions; rule < ruleCount; rule++ {
				want := outcome.Reason(0)
				if rule == test.rule {
					want = test.want
				}
				if analyzed.reasons[rule] != want {
					t.Errorf("rule %d = %v, want %v", rule, analyzed.reasons[rule], want)
				}
			}
			if analyzed.canWrite != test.canWrite {
				t.Errorf("canWrite = %v, want %v", analyzed.canWrite, test.canWrite)
			}
		})
	}
}

func TestOutputAggregatePositions(t *testing.T) {
	snapshot := loadFixtureCatalog(t)
	analyzed := analyzeSQL(t, snapshot, "SELECT account_id, sum(amount), count(*) FROM ledger_entries GROUP BY account_id", nil)
	if len(analyzed.outputAggregates) != 2 || analyzed.outputAggregates[0] != 1 || analyzed.outputAggregates[1] != 2 {
		t.Errorf("output aggregates = %v, want [1 2]", analyzed.outputAggregates)
	}
}

func TestNonStandardStrings(t *testing.T) {
	// With standard_conforming_strings off, a backslash escapes the quote,
	// so this is one string literal, not a string and a second statement.
	sql := `SELECT 'a\'; DELETE FROM accounts; --' FROM accounts`
	if parsed := parseSQL(sql, true); parsed.isRejected || len(parsed.statements) != 1 {
		t.Errorf("non-standard parse: rejected = %v, statements = %d", parsed.isRejected, len(parsed.statements))
	}
	if parsed := parseSQL(sql, false); !parsed.isRejected && len(parsed.statements) == 1 {
		t.Error("standard parse saw one statement")
	}
}

func TestNormalizedTextMasksLiterals(t *testing.T) {
	parsed := parseSQL("SELECT name FROM accounts WHERE id = 42 AND name = 'alice'", false)
	if len(parsed.statements) != 1 {
		t.Fatalf("statements = %d", len(parsed.statements))
	}
	normalized := parsed.statements[0].normalized
	if strings.Contains(normalized, "42") || strings.Contains(normalized, "alice") {
		t.Errorf("normalized = %q still holds a literal", normalized)
	}
	// Comments survive Normalize, and applications put identifying data in
	// them, so they're removed.
	for _, sql := range []string{
		"SELECT /* customer: alice@example.com */ name FROM accounts WHERE id = 42",
		"SELECT name FROM accounts WHERE id = 42 -- customer: alice@example.com",
		"SELECT name/* customer: alice@example.com */FROM accounts WHERE id = 42",
		"SELECT name FROM accounts /* a /* nested alice@example.com */ comment */ WHERE id = 42",
		"-- customer: alice@example.com\nSELECT name FROM accounts WHERE id = 42",
	} {
		const want = "SELECT name FROM accounts WHERE id = $1"
		if normalized := parseSQL(sql, false).statements[0].normalized; normalized != want {
			t.Errorf("%q normalized to %q, want %q", sql, normalized, want)
		}
	}
	// Normalize leaves the literals of some statements in place. Their text
	// is refused rather than shown.
	for _, sql := range []string{
		"COMMENT ON TABLE accounts IS 'secret'",
		"COPY accounts FROM '/secret/path'",
		"CREATE TABLE z (a int DEFAULT 42, b text CHECK (b <> 'secret'))",
		"PREPARE p AS SELECT name FROM accounts WHERE id = 123456789",
	} {
		if normalized := parseSQL(sql, false).statements[0].normalized; normalized != "" {
			t.Errorf("%q normalized to %q, want no text: it keeps a literal", sql, normalized)
		}
	}
	// The integers Normalize keeps in a SELECT are type modifiers and
	// positions, which the text keeps.
	const structural = "SELECT amount::numeric(18,2) FROM accounts WHERE id = 7 ORDER BY 1 LIMIT 10"
	if normalized := parseSQL(structural, false).statements[0].normalized; normalized != "SELECT amount::numeric(18,2) FROM accounts WHERE id = $1 ORDER BY 1 LIMIT $2" {
		t.Errorf("%q normalized to %q", structural, normalized)
	}
	// Normalize can't lex with standard_conforming_strings off, so a
	// non-standard statement keeps no text rather than risk a half-masked
	// literal.
	if parsed := parseSQL(`SELECT 'it\'s' FROM accounts`, true); parsed.statements[0].normalized != "" {
		t.Errorf("non-standard statement normalized to %q, want empty", parsed.statements[0].normalized)
	}
}
